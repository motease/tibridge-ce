// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package mysqlbinlog

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// maxSourceCommitID is the length of the source_commit_id column of the
// checkpoint table.
const maxSourceCommitID = 64

// maxTxnBytes bounds the values of a transaction held in memory, like
// Config.MaxTxnRows bounds its rows.
const maxTxnBytes = 32 << 20

// assembler turns binlog events into the committed transactions of the
// captured tables. The binlog holds every transaction as one contiguous group
// of events in commit order: a GTID event, then either a BEGIN, the rows and
// an XID (or COMMIT), or a single statement such as DDL. The end of a group is
// where streaming can resume.
type assembler struct {
	// One floor per waiting table. Traffic on unrelated tables does not
	// invalidate an offer even if it continually advances the binlog.
	joinFloor       map[string]gate
	lastWorkerWrite gate

	joined  map[*Table]gate
	planDDL func(database, statement string, sqlMode uint64) (DDLPlan, error)

	server   string
	captured *capturedTables
	// views are the Views of a View applier; named are those that DDL
	// named since takeViews, whose definitions may have changed, and
	// namedGTIDs the GTIDs of those statements.
	views      []*Table
	named      []*Table
	namedGTIDs []string
	// tracked is set for a binlog without column names, whose captured
	// tables are tracked; retracked are the tables whose tracked definitions
	// DDL changed since takeRetracked, which hold from retrackedEnd.
	tracked       bool
	fixedMetadata bool
	collations    map[string]string
	retracked     []*Table
	retrackedEnd  uint64

	charsets                map[uint64]string
	loc                     *time.Location
	maxRows                 int
	completeBytes           int
	spillLarge              bool
	completeGTIDs           bool
	strictViews             bool // A sealed read-only task cannot cross any watched View DDL.
	originTable, originSite string
	originSites             []string

	// seq is the CommitSeq of the last transaction handed out.
	seq uint64
	// file and end are the binlog file and the end of the last complete
	// group, reported is the position last handed to the sink.
	file         string
	end          uint64
	reportedFile string
	reportedEnd  uint64
	prefix       *binlogPrefix
	endSeal      string
	reportedSeal string

	group    *group
	decoders map[*replication.TableMapEvent]*tableDecoder
	// payload parses the events of compressed transactions: those go-mysql
	// parses itself ignore the time zone of TIMESTAMP values.
	payload *replication.BinlogParser
}

// group is the open event group of one transaction.
type group struct {
	waiting map[string]bool
	start   uint64
	// begun is set by BEGIN: statements up to the COMMIT belong to the
	// transaction.
	begun      bool
	gtid       string
	commitTime string
	rows       []externalsource.RowChange
	// size is the length of the values of rows.
	size int
	// flushed is set when part of the rows were applied already, parts
	// counts those parts.
	flushed bool
	parts   int
	origin  bool
	spill   *binlogRowSpill
}

func newAssembler(cfg *Config, file string, pos uint64, seq uint64) *assembler {
	return &assembler{
		planDDL:  cfg.PlanDDL,
		server:   cfg.ServerUUID,
		captured: newCapturedTables(cfg.Tables, cfg.FoldCase),
		views:    capturedViews(cfg),
		tracked:  cfg.History != nil, fixedMetadata: cfg.OceanBaseBinlog != nil, collations: cfg.Collations,
		charsets:    cfg.Charsets,
		loc:         cfg.StreamLocation,
		maxRows:     cfg.MaxTxnRows,
		originTable: cfg.OriginTable, originSite: cfg.OriginSite,
		originSites:   append([]string(nil), cfg.OriginSites...),
		completeBytes: cfg.CompleteTxnBytes,
		spillLarge:    cfg.SpillLargeTransactions && cfg.OriginTable == "" && (!cfg.completeGTIDs || cfg.failoverSeed != nil),
		completeGTIDs: cfg.completeGTIDs,
		strictViews:   cfg.readOnlyPoint != nil,
		seq:           seq,
		file:          file, end: pos,
		reportedFile: file, reportedEnd: pos,
		decoders: make(map[*replication.TableMapEvent]*tableDecoder),
	}
}

// event takes the next binlog event and returns the transactions it
// completes, and the part of a large transaction it fills.
func (a *assembler) event(ev *replication.BinlogEvent) ([]*externalsource.Txn, error) {
	var end uint64
	if a.prefix != nil {
		if err := a.prefix.add(ev); err != nil {
			return nil, err
		}
		end = a.prefix.offset
		if _, err := (position{server: a.server, file: a.prefix.file, pos: a.prefix.offset}).withSeal(a.prefix.sum()); err != nil {
			return nil, err
		}
	} else {
		end = uint64(ev.Header.LogPos)
	}
	return a.eventAt(ev, end)
}

func (a *assembler) eventAt(ev *replication.BinlogEvent, end uint64) ([]*externalsource.Txn, error) {
	switch e := ev.Event.(type) {
	case *replication.RotateEvent:
		if a.prefix != nil && syntheticRotate(ev.Header) {
			return nil, nil
		} // Matching new-file introduction was checked by prefix.add.
		if a.group != nil {
			return nil, errUnsupported(fmt.Sprintf("the binlog rotated to %s inside the transaction at %s:%d",
				e.NextLogName, a.file, a.group.start))
		}
		if a.prefix != nil {
			order, err := comparePhysicalFiles(a.file, string(e.NextLogName))
			if err != nil {
				return nil, err
			}
			if order >= 0 || e.Position != 4 {
				return nil, errPositionLost("Binlog content stream rotated backwards")
			}
			a.prefix, err = newBinlogPrefix(a.server, string(e.NextLogName))
			if err != nil {
				return nil, err
			}
			a.endSeal = ""
		}
		a.file, a.end = string(e.NextLogName), e.Position
		return nil, nil
	case *replication.FormatDescriptionEvent:
		return nil, a.setFormat(ev.RawData)
	case *replication.TransactionPayloadEvent:
		if a.payload == nil {
			return nil, errUnsupported("a compressed transaction came before the format description event")
		}
		var txns []*externalsource.Txn
		for _, inner := range e.Events {
			pe, err := a.payload.Parse(inner.RawData)
			if err != nil {
				return nil, errUnsupported(fmt.Sprintf("decode the compressed transaction at %s:%d: %v", a.file, end, err))
			}
			t, err := a.handle(pe, end, true)
			if err != nil {
				return nil, err
			}
			txns = append(txns, t...)
		}
		if a.completeGTIDs && len(txns) > 0 && (len(txns) != 1 || a.group != nil) {
			return nil, errUnsupported("complete GTID coverage requires one complete transaction per compressed payload")
		}
		return txns, nil
	}
	if a.prefix != nil && ev.Header.EventType == replication.PREVIOUS_GTIDS_EVENT && a.group == nil {
		a.end, a.endSeal = end, a.prefix.sum()
	}
	if a.prefix != nil && ev.Header.EventType == replication.STOP_EVENT && a.group == nil {
		// MySQL shutdown closes the old file with STOP instead of a
		// physical ROTATE. Account for these bytes at the sealed boundary.
		a.end, a.endSeal = a.prefix.offset, a.prefix.sum()
	}
	return a.handle(ev, end, false)
}

// setFormat prepares the parser of compressed transactions from the format
// description event of the binlog file: their events have no checksums.
func (a *assembler) setFormat(raw []byte) error {
	fde := bytes.Clone(raw)
	if len(fde) < replication.EventHeaderSize+5 {
		return errUnsupported("invalid format description event")
	}
	fde[len(fde)-5] = replication.BINLOG_CHECKSUM_ALG_OFF
	p := replication.NewBinlogParser()
	p.SetTimestampStringLocation(a.loc)
	p.SetVerifyChecksum(false)
	if _, err := p.Parse(fde); err != nil {
		return errUnsupported(fmt.Sprintf("decode the format description event: %v", err))
	}
	a.payload = p
	return nil
}

// handle takes an event that ends at end; an event of a compressed
// transaction ends with the transaction payload.
func (a *assembler) handle(ev *replication.BinlogEvent, end uint64, inPayload bool) ([]*externalsource.Txn, error) {
	start := end - uint64(ev.Header.EventSize)
	if inPayload {
		start = end
	}
	switch e := ev.Event.(type) {
	case *replication.GtidTaggedLogEvent:
		if a.completeGTIDs {
			return nil, errUnsupported("complete GTID coverage currently requires untagged MySQL 8.0 GTIDs")
		}
		return nil, a.begin(start, gtidString(e.SID, e.Tag, e.GNO), e.OriginalCommitTimestamp)
	case *replication.GTIDEvent:
		if a.completeGTIDs && ev.Header.EventType == replication.ANONYMOUS_GTID_EVENT {
			return nil, errUnsupported("complete GTID coverage cannot accept anonymous transactions")
		}
		return nil, a.begin(start, gtidString(e.SID, "", e.GNO), e.OriginalCommitTimestamp)
	case *replication.QueryEvent:
		return a.query(e, start, end)
	case *replication.RowsEvent:
		return a.rows(ev.Header.EventType, e)
	case *replication.XIDEvent:
		return a.finish(end)
	case *replication.GenericEvent:
		switch ev.Header.EventType {
		case replication.XA_PREPARE_LOG_EVENT:
			return nil, a.xaPrepared(end)
		case replication.INCIDENT_EVENT:
			return nil, errPositionLost(fmt.Sprintf("the source wrote an incident event at %s:%d, so its binlog may lack changes; "+
				"delete the checkpoint and restart to take a new snapshot", a.file, end))
		}
	}
	// FORMAT_DESCRIPTION, PREVIOUS_GTIDS, ROWS_QUERY, heartbeats and other
	// events carry nothing to apply.
	return nil, nil
}

func (a *assembler) begin(start uint64, gtid string, commitMicros uint64) error {
	if a.completeGTIDs {
		if a.completeBytes <= 0 {
			return errUnsupported("complete GTID coverage requires a complete transaction budget")
		}
		if _, err := singleGTID(gtid); err != nil {
			return err
		}
	}
	if a.group != nil {
		return errUnsupported(fmt.Sprintf("the transaction at %s:%d has no end before the next one at %d", a.file, a.group.start, start))
	}
	a.group = &group{start: start, gtid: gtid}
	if commitMicros > 0 {
		a.group.commitTime = time.UnixMicro(int64(commitMicros)).UTC().Format("2006-01-02 15:04:05.000000")
	}
	return nil
}

func (a *assembler) query(e *replication.QueryEvent, start, end uint64) ([]*externalsource.Txn, error) {
	query := clientText(e.Query, e.StatusVars)
	if a.completeGTIDs && a.group == nil {
		return nil, errUnsupported("complete GTID coverage found a statement without its GTID")
	}
	switch classifyTxnStatement(query) {
	case txnBegin:
		if a.group == nil {
			a.group = &group{start: start}
		}
		a.group.begun = true
		return nil, nil
	case txnCommit, txnRollback:
		// A rolled back group holds the changes of non-transactional tables,
		// which the rollback kept.
		return a.finish(end)
	case txnInside:
		return nil, nil
	case xaCommitPrepared:
		if a.completeGTIDs {
			return nil, errUnsupported("complete GTID coverage does not support XA transactions")
		}
		// The rows were checked when the transaction was prepared.
		return a.finish(end)
	}
	if a.strictViews && changesWatchedView(a.views, string(e.Schema), query, statusSQLMode(e.StatusVars), a.captured.foldCase) {
		return nil, errSchema("statement may change a watched View; checkpoint retained; review the definition before rebuilding the View task")
	}
	if a.planDDL != nil {
		plan, err := a.planDDL(string(e.Schema), query, uint64(statusSQLMode(e.StatusVars)))
		if err != nil {
			return nil, err
		}
		if plan != nil {
			g := a.group
			if g == nil {
				g = &group{start: start}
			}
			if g.begun || len(g.rows) != 0 || g.spill != nil || g.flushed {
				return nil, errSchema("DDL must have an exclusive source transaction")
			}
			txn := a.txn(g, end)
			tables, err := plan(txn)
			if err != nil {
				return nil, err
			}
			if len(tables) == 0 {
				return nil, errSchema("DDL must retain the origin ledger definition")
			}
			a.captured = newCapturedTables(tables, a.captured.foldCase)
			a.group, a.end = nil, end
			a.reportedFile, a.reportedEnd = a.file, end
			clear(a.decoders)
			return []*externalsource.Txn{txn}, nil
		}
	}
	altered, err := a.captured.checkStatement(string(e.Schema), query, statusSQLMode(e.StatusVars))
	if err != nil {
		return nil, err
	}
	if len(altered) > 0 && a.completeBytes > 0 {
		return nil, errSchema(fmt.Sprintf("captured MySQL table structure changed (%s) at %s:%d",
			strings.Join(altered, ", "), a.file, start))
	}
	if len(altered) > 0 {
		if a.originTable != "" {
			return nil, errSchema("bidirectional binlog capture requires a coordinated schema barrier before captured-table DDL")
		}
		log.Warn("mysql binlog DDL changed captured tables, their target tables must be changed the same way",
			zap.Strings("tables", altered), zap.String("position", fmt.Sprintf("%s:%d", a.file, end)),
			zap.String("statement", abbreviate(query)))
	}
	if a.tracked {
		changed, err := a.captured.track(string(e.Schema), query, statusSQLMode(e.StatusVars), a.collations)
		if err != nil {
			return nil, err
		}
		if len(changed) > 0 {
			a.retracked, a.retrackedEnd = append(a.retracked, changed...), end
		}
	}
	if named := namedViews(a.views, query); len(named) > 0 {
		a.named = append(a.named, named...)
		if a.group != nil && a.group.gtid != "" {
			a.namedGTIDs = append(a.namedGTIDs, a.group.gtid)
		}
	}
	if a.group != nil && a.group.begun {
		return nil, nil
	}
	// DDL and other statements are transactions by themselves.
	return a.finish(end)
}

func (a *assembler) rows(typ replication.EventType, e *replication.RowsEvent) ([]*externalsource.Txn, error) {
	if e.Table == nil {
		return nil, errUnsupported(fmt.Sprintf("binlog rows at %s without a table map", a.file))
	}
	if a.completeGTIDs && a.group == nil {
		return nil, errUnsupported("complete GTID coverage found row events without their GTID")
	}
	t := a.captured.get(string(e.Table.Schema), string(e.Table.Table))
	if t == nil && len(a.joinFloor) > 0 && a.group != nil {
		key := a.captured.key(string(e.Table.Schema), string(e.Table.Table))
		if _, ok := a.joinFloor[key]; ok {
			if a.group.waiting == nil {
				a.group.waiting = map[string]bool{}
			}
			a.group.waiting[key] = true
		}
	}
	if t == nil || a.copiedByWorker(t) {
		return nil, nil
	}
	if a.group == nil {
		return nil, errUnsupported(fmt.Sprintf("binlog rows of %s at %s outside a transaction", t, a.file))
	}
	d, ok := a.decoders[e.Table]
	if !ok {
		var err error
		if d, err = newTableDecoder(t, e.Table, a.charsets, a.tracked || a.fixedMetadata); err != nil {
			return nil, err
		}
		a.decoders[e.Table] = d
	}
	for _, skipped := range e.SkippedColumns {
		if len(skipped) > 0 {
			return nil, errUnsupported(fmt.Sprintf("a binlog row of %s lacks columns; the source must set binlog_row_image=FULL", t))
		}
	}
	source := t.source()
	first := len(a.group.rows)
	switch typ {
	case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		for _, r := range e.Rows {
			after, err := d.row(r)
			if err != nil {
				return nil, err
			}
			a.group.rows = append(a.group.rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: after})
			if err := a.accountSharedRow(); err != nil {
				return nil, err
			}
		}
	case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		for _, r := range e.Rows {
			before, err := d.row(r)
			if err != nil {
				return nil, err
			}
			a.group.rows = append(a.group.rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpDelete, Before: before})
			if err := a.accountSharedRow(); err != nil {
				return nil, err
			}
		}
	case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		if len(e.Rows)%2 != 0 {
			return nil, errUnsupported(fmt.Sprintf("a binlog update of %s has an odd number of row images", t))
		}
		for i := 0; i < len(e.Rows); i += 2 {
			before, err := d.row(e.Rows[i])
			if err != nil {
				return nil, err
			}
			after, err := d.row(e.Rows[i+1])
			if err != nil {
				return nil, err
			}
			a.group.rows = append(a.group.rows, externalsource.RowChange{
				SourceTable: source, Op: externalsource.OpUpdate, Before: before, After: after,
			})
			if err := a.accountSharedRow(); err != nil {
				return nil, err
			}
		}
	default:
		return nil, errUnsupported(fmt.Sprintf("binlog event %s of %s is not supported; the source must not set "+
			"binlog_row_value_options=PARTIAL_JSON", typ, t))
	}
	if source == a.originTable {
		for _, r := range a.group.rows[first:] {
			if err := a.checkOrigin(r); err != nil {
				return nil, err
			}
		}
	}
	if a.completeBytes > 0 {
		return nil, nil
	}
	for _, r := range a.group.rows[first:] {
		a.group.size += valuesSize(r.Before) + valuesSize(r.After)
	}
	if a.originTable != "" && a.group.size+len(a.group.rows)*rowCost >= maxTxnBytes {
		return nil, errUnsupported("bidirectional binlog transaction exceeds the memory limit; no partial transaction was delivered")
	}
	if a.maxRows > 0 && len(a.group.rows) >= a.maxRows || a.group.size >= maxTxnBytes {
		if a.originTable != "" {
			return nil, errUnsupported("bidirectional binlog transaction exceeds the capture limit; no partial transaction was delivered")
		}
		// A restart from the start of the transaction applies all of it
		// again, which converges since every row is written in safe mode.
		g := a.group
		txn := a.txn(g, g.start)
		g.rows, g.size, g.flushed = nil, 0, true
		g.parts++
		return []*externalsource.Txn{txn}, nil
	}
	return nil, nil
}

// takeRetracked returns the tracked definitions that DDL changed since the
// last call, and the position of the binlog file they hold from.
func (a *assembler) takeRetracked() ([]*Table, uint64) {
	tables := a.retracked
	a.retracked = nil
	return tables, a.retrackedEnd
}

// takeViews returns the Views that statements named since the last call,
// and the GTIDs of those statements.
func (a *assembler) takeViews() ([]*Table, []string) {
	named, gtids := a.named, a.namedGTIDs
	a.named, a.namedGTIDs = nil, nil
	return named, gtids
}

func valuesSize(cols []externalsource.Column) int {
	n := 0
	for _, c := range cols {
		n += len(c.Value)
	}
	return n
}

// finish ends the open group at end and returns its transaction, if it
// changed captured tables, or every complete GTID in watermark mode.
func (a *assembler) finish(end uint64) ([]*externalsource.Txn, error) {
	g := a.group
	if a.completeGTIDs && (g == nil || g.gtid == "" || g.flushed) {
		return nil, errUnsupported("complete GTID coverage found an incomplete transaction boundary")
	}
	if g != nil {
		for k := range g.waiting {
			a.joinFloor[k] = gate{file: a.file, pos: end}
		}
	}
	if g != nil && g.spill != nil {
		if err := g.restoreSpill(); err != nil {
			return nil, err
		}
	}
	a.group = nil
	a.end = end
	if a.prefix != nil {
		a.endSeal = a.prefix.sum()
	}
	clear(a.decoders)
	if g == nil || len(g.rows) == 0 && !g.flushed && !a.completeGTIDs {
		return nil, nil
	}
	txn := a.txn(g, end)
	if g.origin {
		txn.Rows = nil
	}
	a.reportedFile, a.reportedEnd, a.reportedSeal = a.file, end, a.endSeal
	return []*externalsource.Txn{txn}, nil
}

func (a *assembler) xaPrepared(end uint64) error {
	if a.completeGTIDs {
		return errUnsupported("complete GTID coverage does not support XA transactions")
	}
	g := a.group
	a.group = nil
	a.end = end
	if a.prefix != nil {
		a.endSeal = a.prefix.sum()
	}
	clear(a.decoders)
	if g != nil && (len(g.rows) > 0 || g.flushed || g.spill != nil) {
		g.closeSpill()
		return errUnsupported(fmt.Sprintf("the XA transaction at %s:%d changes captured tables; XA transactions are not supported", a.file, g.start))
	}
	return nil
}

func (a *assembler) txn(g *group, end uint64) *externalsource.Txn {
	a.seq++
	return &externalsource.Txn{
		CommitSeq:      a.seq,
		Position:       (position{server: a.server, file: a.file, pos: end, seal: a.endSeal}).encode(),
		SourceCommitID: g.gtid,
		CommitTime:     g.commitTime,
		Rows:           g.rows,
		// the group starts where a restart reads it again, its parts
		// alike
		ID: fmt.Sprintf("%s:%s:%d/%d", a.server, a.file, g.start, g.parts),
	}
}

// heartbeat returns a transaction without rows that moves the checkpoint to
// the end of the last group, when it is ahead of the last reported position,
// so that a restart does not read the groups of other tables again.
func (a *assembler) heartbeat() *externalsource.Txn {
	if !a.pending() {
		return nil
	}
	a.seq++
	a.reportedFile, a.reportedEnd, a.reportedSeal = a.file, a.end, a.endSeal
	return &externalsource.Txn{CommitSeq: a.seq, Position: (position{server: a.server, file: a.file, pos: a.end, seal: a.endSeal}).encode()}
}

// tick returns a transaction without rows at the last reported position:
// the sink may flush what it holds when it comes.
func (a *assembler) tick() *externalsource.Txn {
	a.seq++
	return &externalsource.Txn{CommitSeq: a.seq, Position: (position{server: a.server, file: a.reportedFile, pos: a.reportedEnd, seal: a.reportedSeal}).encode()}
}

// pending reports whether a heartbeat would move the checkpoint.
func (a *assembler) pending() bool {
	return a.group == nil && (a.prefix == nil || a.endSeal != "") && (a.file != a.reportedFile || a.end != a.reportedEnd)
}

// gtidString formats a GTID; an anonymous one is empty, as is one longer
// than the checkpoint keeps.
func gtidString(sid []byte, tag string, gno int64) string {
	if len(sid) != 16 || gno == 0 {
		return ""
	}
	h := hex.EncodeToString(sid)
	s := h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32] + ":"
	if tag != "" {
		s += tag + ":"
	}
	s += strconv.FormatInt(gno, 10)
	if len(s) > maxSourceCommitID {
		return ""
	}
	return s
}

// Enforce the in-memory budget after each decoded row, even within one event.
func (a *assembler) accountSharedRow() error {
	if a.completeBytes <= 0 {
		return nil
	}
	r := a.group.rows[len(a.group.rows)-1]
	a.group.size += valuesSize(r.Before) + valuesSize(r.After)
	if a.group.size+256*len(a.group.rows) > a.completeBytes || a.maxRows > 0 && len(a.group.rows) > a.maxRows {
		if a.spillLarge {
			return a.group.spillRows()
		}
		return errUnsupported(fmt.Sprintf("MySQL transaction exceeds complete transaction budget (%d bytes, %d rows); no partial transaction was published", a.completeBytes, a.maxRows))
	}
	return nil
}

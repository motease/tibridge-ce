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

package oraclelogminer

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"go.uber.org/zap"
)

// LogMiner operation codes (V$LOGMNR_CONTENTS.OPERATION_CODE).
const (
	opInternal     = 0
	opInsert       = 1
	opDelete       = 2
	opUpdate       = 3
	opDDL          = 5
	opStart        = 6
	opCommit       = 7
	opLobLocator   = 9
	opLobWrite     = 10
	opLobTrim      = 11
	opSelectUpdate = 25 // SELECT_FOR_UPDATE
	opLobEraseDoc  = 28 // LOB_ERASE in the documentation of V$LOGMNR_CONTENTS
	opLobErase     = 29 // LOB_ERASE in the contents of Oracle 12.2 and 19c
	opMissingSCN   = 34
	opRollback     = 36
	opXMLBegin     = 68
	opXMLWrite     = 70
	opXMLEnd       = 71
	opUnsupported  = 255
	positionFile   = "scn"
	ordinalBits    = 16
	maxOrdinal     = uint64(1)<<ordinalBits - 1
	maxSCN         = uint64(1)<<(64-ordinalBits) - 1
	heartbeatOrder = maxOrdinal
)

// minedRow is one row of V$LOGMNR_CONTENTS.
type minedRow struct {
	SCN uint64
	// Thread is the redo thread of the row, the instance of a RAC database.
	Thread    uint64
	Op        int
	XID       string
	Owner     string
	Table     string
	CSF       bool
	Redo      string
	Timestamp string
	// Rollback marks a change that undoes an earlier change of its
	// transaction, written by a rollback to a savepoint.
	Rollback bool
	RowID    string
	// Mismatch marks a change written with an older definition of its table
	// than the online dictionary holds (STATUS 2, INFO "Dictionary
	// Mismatch"): its SQL names the columns COL 1, COL 2, ... by position
	// and writes raw values.
	Mismatch bool
	// DataObj and DataObjV are the object of the change (DATA_OBJ#) and the
	// version of its definition (DATA_OBJV#), which name the table of a
	// change mined without a dictionary; DataObjD is its data object
	// (DATA_OBJD#), which completes the ROWID of a LOB locator.
	DataObj, DataObjV, DataObjD uint64
}

// CommitSeq orders LogMiner transactions: commit SCN in the high bits and
// the position of the commit among the commits at that SCN in the low bits.
func CommitSeq(scn, ordinal uint64) (uint64, error) {
	if scn > maxSCN || ordinal > maxOrdinal {
		return 0, fmt.Errorf("SCN %d ordinal %d exceed the commit sequence range", scn, ordinal)
	}
	return scn<<ordinalBits | ordinal, nil
}

// emptyRowID is the ROWID that LogMiner reports for a change without one, such
// as the insert of a row with LOB columns and the LOB operations on it.
const emptyRowID = "AAAAAAAAAAAAAAAAAA"

// restartPosition is where mining resumes: every open transaction and every
// later commit is at or after this SCN.
func restartPosition(scn uint64) externalsource.Position {
	return externalsource.Position{File: positionFile, Offset: scn}
}

type openTxn struct {
	ddlCatalogRows []ddlProducerRow
	ddl            []DDLRecord
	ddlBytes       int
	// originTable identifies rows whose undo must survive journal truncation.
	originTable string
	firstSCN    uint64
	// start is the SCN of the start of the transaction, 0 when it was not
	// mined.
	start uint64
	// recoveryStart is optional context for precise redecoding. Unlike the
	// LOB start it does not move the normal or journal restart boundary back.
	recoveryStart uint64
	// rows holds the transaction's changes, bounded in memory and spilled to
	// disk when it grows: each spilledRow aligns the row, its ROWID, its SCN
	// and the SCN of the rollback that reversed it (0 when it stands).
	rows *txnRows
	// locator is the table of the latest LOB locator: the LOB operations
	// that follow it write the LOB of its row.
	locator string
	// xml is an in-progress XML document. Only its identity is buffered;
	// the value is read after commit through the ordinary LOB path.
	xml      string
	xmlStart uint64
	// redecode marks a transaction with LOB changes that LogMiner could not
	// decode: they are mined again from its start once it commits.
	redecode bool
	// coveredErr is the failure of a change of a table that a resnapshot
	// copies again, which fails the transaction only if it commits after
	// the copies (resnapshotCover).
	coveredErr error
	// byRowID holds the rows of the LOB changes that LogMiner could not
	// decode although the session mined the transaction from its start, as
	// Oracle 11g writes some: they are read by ROWID at commit, as mining it
	// again would.
	byRowID []lobRowID
	// err is the failure of a change at or below the covered SCN, which
	// fails the transaction only if it commits above what is covered.
	err error
	// unlocated holds the tables of the LOB operations mined without a
	// dictionary whose rows nothing named: the rows the transaction locked
	// in them are read by ROWID at commit (assembler.locks).
	unlocated map[string]bool
	// undecoded lists the tracked tables of the changes that LogMiner
	// could not decode, passed on (Config.SkipUndecoded).
	undecoded []string
}

// txnStart is the start of an open transaction.
type txnStart struct {
	scn uint64
	at  time.Time
}

// redecodeTxn is a committed transaction to mine again from its start, or
// whose rows to read by ROWID when the session mined it from there.
type redecodeTxn struct {
	xid    string
	start  uint64
	rowIDs []lobRowID
}

// redecode reports whether the transaction is mined again, rather than only
// read by ROWID.
func (r redecodeTxn) redecode() bool { return len(r.rowIDs) == 0 }

// stable reports whether every LogMiner session decodes a row the same way:
// one that did not mine a transaction from its start leaves out the SQL of
// its LOB changes, or writes them otherwise, on the tables with LOB columns.
func (a *assembler) stable(r minedRow) bool {
	switch r.Op {
	case opCommit, opRollback, opStart, opDDL:
		return true
	}
	return a.lobs[strings.ToUpper(r.Owner+"."+strings.TrimSpace(r.Table))] == nil
}

// assembler turns mined rows, in redo order, into committed transactions.
// Only transactions that changed a tracked table are buffered.
type assembler struct {
	rowLocators bool
	// Complete captures retain every START and order every COMMIT, including
	// commits with no selected DML. An unknown start must be reconstructed
	// before its commit is admitted, rather than silently treated as irrelevant.
	completeTransactions bool
	completeTransaction  func(minedRow) error
	tracked              map[string]struct{} // OWNER.TABLE
	views                map[string]struct{} // OWNER.VIEW
	catalog              string              // prefix of emitted source table names
	maxRows              int
	spillRows            int
	ignoreTableDDL       func(table, ddl string) (bool, error)
	// Native DDL grouping is private until public barriers and committed-journal
	// recovery are integrated; nil preserves legacy stop-on-DDL behavior.
	ddlRewrites  []ddlRewrite
	ddlProducer  *ddlCatalogProducer
	ddlSchemas   map[string]bool
	ddlMaxBytes  int
	committedDDL map[uint64]committedDDL
	originTable  string
	originSite   string
	originSites  []string
	// lobs holds the tracked tables with LOB columns.
	lobs map[string]*lobTable
	// nodict rewrites the changes mined without a dictionary; locks holds,
	// by transaction, the rows of the tables with LOB columns that it locked
	// (SELECT_FOR_UPDATE, or INTERNAL with a ROWID), whose LOB a locator
	// mined without a dictionary may write without naming the row.
	nodict *nodictDict
	locks  map[string][]lobRowID
	// LogMiner decodes the LOB operations of a transaction only in a session
	// that mines it from its start. When LOB changes are captured, starts
	// holds the start of every open transaction, tracked or not, which the
	// restart position keeps for up to lookback; redecode holds, by commit
	// sequence, the committed transactions to mine again from their start.
	// strict fails on a LOB change that cannot be decoded instead, when a
	// transaction is mined from its start, unless the change names its row
	// in a table whose LOB changes are passed on: byRowID holds those rows,
	// to read by ROWID (Oracle 11g writes some LOB changes that LogMiner
	// cannot decode at all).
	starts    map[string]txnStart
	lastStart time.Time
	lookback  time.Duration
	redecode  map[uint64]redecodeTxn
	strict    bool
	byRowID   []lobRowID
	// recoveryStarts caches optional START evidence without retaining unrelated
	// transactions in the restart position, unlike LOB and fusion tracking.
	recoveryStarts bool
	// undecodedTxns retains the live Oracle identity until delivery so an optional
	// bounded retry cannot confuse transactions committed at the same SCN.
	undecodedTxns map[uint64]undecodedTxn
	// fromSCN is the SCN the LogMiner session that reads the rows started
	// at: it mines every transaction that starts later from its start.
	fromSCN uint64
	// completedXID is the last transaction a partial ID was completed to,
	// which is logged once (completeXID).
	completedXID string
	// skipUndecoded passes the changes of tracked tables that LogMiner
	// cannot decode on as the Undecoded of their transactions
	// (Config.SkipUndecoded).
	skipUndecoded   bool
	runtimePolicies *externalsource.RuntimePolicies

	// covered is the commit sequence up to which every commit is in the
	// target already: the snapshot, or the checkpoint mining restarts from.
	// Mining starts below it, so that the transactions that span it are
	// read from their first change, and the DDL and the changes that cannot
	// be decoded below it belong to what the target holds.
	covered uint64
	// resnap leaves out the changes and DDL of the objects that a
	// resnapshot copies again, up to its SCN.
	resnap *resnapshotCover

	open map[string]*openTxn
	// rolledBack keeps the transactions that rolled back, while a restart
	// position may still be taken below their rollback (restartSCN). A
	// continuous session reads rows past what it proved read; when it falls
	// behind, windows mine again from the restart position with a new
	// assembler that covers only what was proved, and read such a rollback
	// again: they must mine the changes it undoes too.
	rolledBack []rolledBackTxn
	csf        *minedRow
	commitSCN  uint64
	ordinal    uint64
	// pending holds the commits of tracked transactions read at one SCN
	// until every row of that SCN is read.
	pending []minedRow
}

func newAssembler(tables, views []string, catalog string, maxRows int) *assembler {
	a := &assembler{
		tracked: make(map[string]struct{}, len(tables)), views: make(map[string]struct{}, len(views)),
		catalog: catalog, maxRows: maxRows, spillRows: defaultSpillRows, open: make(map[string]*openTxn),
	}
	for _, t := range tables {
		a.tracked[strings.ToUpper(t)] = struct{}{}
	}
	for _, v := range views {
		a.views[strings.ToUpper(v)] = struct{}{}
	}
	return a
}

// close frees the spill files of the transactions still open when the
// assembler stops: a restart re-mines them from redo, never from the spill.
func (a *assembler) close() {
	for _, t := range a.open {
		t.rows.close()
	}
}

// rolledBackTxn is a transaction that rolled back at scn, whose first
// change, or start, was at first.
type rolledBackTxn struct{ scn, first uint64 }

// trackStarts keeps the start of every open transaction for up to lookback.
func (a *assembler) trackStarts(lookback time.Duration) {
	a.starts, a.lookback, a.redecode = map[string]txnStart{}, lookback, map[uint64]redecodeTxn{}
	a.recoveryStarts = false
}

const maxRecoveryStarts = 16384

func (a *assembler) trackRecoveryStarts() {
	a.starts = make(map[string]txnStart)
	a.recoveryStarts = true
}

// restartSCN is the lowest SCN a restart must mine from so that every open
// transaction is seen from its first tracked change, and from its start when
// LOB changes are captured, unless it started more than lookback ago; upper is
// the bound when no transaction is open. Every row below upper is covered, so
// is every commit: a transaction that rolled back at upper or later is open
// for the restart, which reads its rollback again; one that rolled back below
// it is forgotten (upper only grows).
func (a *assembler) restartSCN(upper uint64) uint64 {
	low := upper
	for _, t := range a.open {
		low = min(low, t.firstSCN)
		if t.start != 0 {
			low = min(low, t.start)
		}
	}
	kept := a.rolledBack[:0]
	for _, r := range a.rolledBack {
		if r.scn >= upper {
			low = min(low, r.first)
			kept = append(kept, r)
		}
	}
	a.rolledBack = kept
	if a.recoveryStarts {
		return low
	}
	for _, s := range a.starts {
		if a.completeTransactions || a.lastStart.Sub(s.at) <= a.lookback {
			low = min(low, s.scn)
		}
	}
	return low
}

// takeRedecode returns, and forgets, whether the transaction of seq has to be
// mined again from its start.
func (a *assembler) takeRedecode(seq uint64) (redecodeTxn, bool) {
	r, ok := a.redecode[seq]
	delete(a.redecode, seq)
	return r, ok
}

// add consumes one row and returns the transactions whose commits it
// completes. A commit is held until a row of a later SCN, or the end of the
// window (flush), shows that every row of its SCN was read: LogMiner merges
// the redo threads of a RAC database by SCN, but brings the commits of
// several threads at one SCN in no fixed order, and a commit must get the
// same commit sequence whenever its redo is mined again.
func (a *assembler) add(r minedRow) ([]*externalsource.Txn, error) {
	var txns []*externalsource.Txn
	if err := a.addOrdered(r, func(completed []*externalsource.Txn) error { txns = completed; return nil }); err != nil {
		return nil, err
	}
	return txns, nil
}

// addOrdered delivers older commits before translating the next redo row.
// Publication may install a frozen decoder or reject a DDL barrier; either
// outcome must precede any use of the following structure.
func (a *assembler) addOrdered(r minedRow, deliver func([]*externalsource.Txn) error) error {
	if len(a.pending) != 0 && r.SCN != a.pending[0].SCN {
		completed, err := a.flush()
		if err != nil {
			return err
		}
		if err = deliver(completed); err != nil {
			return err
		}
	}
	return a.consume(r)
}

// flush completes the held commits ordered by redo thread; the commits of one
// thread keep their redo order.
func (a *assembler) flush() ([]*externalsource.Txn, error) {
	sort.SliceStable(a.pending, func(i, j int) bool { return a.pending[i].Thread < a.pending[j].Thread })
	var txns []*externalsource.Txn
	for _, r := range a.pending {
		txn, err := a.commit(r)
		if err != nil {
			return nil, err
		}
		if txn != nil {
			txns = append(txns, txn)
		}
	}
	a.pending = a.pending[:0]
	return txns, nil
}

// release completes the held commits at or below upTo in SCN order, those of
// one SCN ordered by redo thread as flush orders them. A continuous session
// holds commits until it proves that every row up to their SCN was read,
// which windows prove at their end (Config.Stream).
func (a *assembler) release(upTo uint64) ([]*externalsource.Txn, error) {
	sort.SliceStable(a.pending, func(i, j int) bool {
		if a.pending[i].SCN != a.pending[j].SCN {
			return a.pending[i].SCN < a.pending[j].SCN
		}
		return a.pending[i].Thread < a.pending[j].Thread
	})
	n := 0
	for n < len(a.pending) && a.pending[n].SCN <= upTo {
		n++
	}
	var txns []*externalsource.Txn
	for _, r := range a.pending[:n] {
		txn, err := a.commit(r)
		if err != nil {
			return nil, err
		}
		if txn != nil {
			txns = append(txns, txn)
		}
	}
	a.pending = append(a.pending[:0], a.pending[n:]...)
	return txns, nil
}

// consume applies one row to the open transactions.
func (a *assembler) consume(r minedRow) error {
	if r.Op == opMissingSCN {
		return errPositionLost(fmt.Sprintf("LogMiner reports missing redo at SCN %d; restore continuous archives before resuming", r.SCN))
	}
	// Statements longer than 4000 bytes are split over rows with CSF = 1.
	if a.csf != nil {
		if r.XID != a.csf.XID || r.SCN != a.csf.SCN {
			return fmt.Errorf("SQL_REDO continuation of transaction %s at SCN %d is interrupted", a.csf.XID, a.csf.SCN)
		}
		a.csf.Redo += r.Redo
		a.csf.CSF = r.CSF
		r = *a.csf
		a.csf = nil
	}
	if r.CSF {
		cp := r
		a.csf = &cp
		return nil
	}
	if folded, err := a.foldDDLRewrite(r); err != nil {
		return err
	} else if folded {
		return nil
	}
	if a.nodict != nil {
		if err := a.nodict.translate(&r); err != nil {
			return a.deferred(r, err)
		}
	}
	a.completeXID(&r)

	switch r.Op {
	case opInsert, opUpdate, opDelete:
		if a.ddlProducer != nil {
			table, _, _ := a.ddlProducer.names()
			if r.Owner+"."+r.Table == table {
				return a.captureDDLProducer(r)
			}
		}
		return a.deferred(r, a.change(r))
	case opStart:
		if a.starts != nil {
			if a.recoveryStarts && len(a.starts) >= maxRecoveryStarts {
				// This is optional evidence. Tracked transactions already own
				// their START; a cache miss uses bounded redo recovery instead.
				clear(a.starts)
			}
			at, _ := time.Parse(time.DateTime, r.Timestamp)
			a.starts[r.XID] = txnStart{scn: r.SCN, at: at}
			if at.After(a.lastStart) {
				a.lastStart = at
			}
		}
		return nil
	case opCommit:
		if _, ok := a.open[r.XID]; ok || a.ddlProducer != nil || a.completeTransactions {
			if (a.ddlProducer != nil || a.completeTransactions) && uint64(len(a.pending)) >= heartbeatOrder {
				return errUnsupported("Oracle global commit ordering exceeds its pending transaction budget")
			}
			a.pending = append(a.pending, r)
		} else {
			delete(a.locks, r.XID)
		}
		if !a.completeTransactions {
			delete(a.starts, r.XID)
		}
		return nil
	case opRollback:
		if t, ok := a.open[r.XID]; ok {
			first := t.firstSCN
			if t.start != 0 {
				first = min(first, t.start)
			}
			a.rolledBack = append(a.rolledBack, rolledBackTxn{scn: r.SCN, first: first})
			t.rows.close()
		}
		delete(a.open, r.XID)
		delete(a.starts, r.XID)
		delete(a.locks, r.XID)
		return nil
	case opInternal, opSelectUpdate:
		if a.nodict != nil {
			a.lockedRow(r)
		}
		return nil
	case opDDL:
		if a.ddlSchemas[strings.ToUpper(strings.TrimSpace(r.Owner))] {
			return a.captureDDL(r)
		}
		if seq, err := CommitSeq(r.SCN, heartbeatOrder); err == nil && seq <= a.covered {
			// The snapshot, or the target at the checkpoint, has its effect.
			return nil
		}
		table := strings.ToUpper(r.Owner + "." + strings.TrimSpace(r.Table))
		if _, ok := a.tracked[table]; ok {
			if keepsTable(r.Redo) || a.resnap.covers(table, r.SCN) {
				return nil
			}
			if a.ignoreTableDDL != nil {
				ignore, err := a.ignoreTableDDL(strings.ToUpper(r.Owner+"."+strings.TrimSpace(r.Table)), r.Redo)
				if err != nil {
					return err
				}
				if ignore {
					return nil
				}
			}
			return errSchemaChange(table, r.SCN, fmt.Sprintf("DDL on tracked table %s.%s at SCN %d: %s; apply it to the target and restart",
				r.Owner, r.Table, r.SCN, clip(r.Redo)))
		}
		if view, ok := ddlView(r.Owner, r.Redo); ok {
			if _, watched := a.views[view]; watched && !a.resnap.covers(view, r.SCN) {
				return errSchemaChange(view, r.SCN, fmt.Sprintf("DDL on View %s at SCN %d: %s; its target rows follow the old definition, "+
					"delete the checkpoint and restart to take a new snapshot", view, r.SCN, clip(r.Redo)))
			}
		}
		return nil
	case opLobLocator, opLobWrite, opLobTrim, opLobErase, opLobEraseDoc:
		return a.deferred(r, a.lobOperation(r))
	case opXMLBegin, opXMLWrite, opXMLEnd:
		return a.deferred(r, a.xmlOperation(r))
	case opUnsupported:
		table := strings.ToUpper(r.Owner + "." + strings.TrimSpace(r.Table))
		if a.lobs[table] != nil {
			return a.undecoded(r, table)
		}
		if _, tracked := a.tracked[table]; tracked && a.allowsUndecoded() {
			t := a.txn(r.XID, r.SCN)
			if !slices.Contains(t.undecoded, table) {
				log.Warn("oracle logminer cannot decode a change, it passes the table on to be read again",
					zap.String("table", table), zap.Uint64("scn", r.SCN), zap.String("xid", r.XID), zap.String("redo", clip(r.Redo)))
				t.undecoded = append(t.undecoded, table)
			}
			return nil
		}
		return a.deferred(r, errUndecodable(fmt.Sprintf("LogMiner cannot decode a change on %s.%s at SCN %d: %s",
			r.Owner, r.Table, r.SCN, clip(r.Redo))))
	default:
		return nil
	}
}

// deferred keeps the failure of a change at or below the covered SCN on its
// transaction instead of failing: a transaction that commits within what is
// covered is not applied, and one that commits above fails then. Such a
// change can be one that the dictionary of today cannot decode, made before
// a DDL, or the undo of a change below the first SCN mined.
func (a *assembler) deferred(r minedRow, err error) error {
	if err == nil {
		return nil
	}
	// A change of a table copied again, made before its DDL, which the
	// dictionary of today may not decode, belongs to the copies, also where
	// it is below the checkpoint in a transaction open across it, as the
	// DDL itself is when it fills a new column in every row.
	if a.resnap.covers(r.Owner+"."+strings.TrimSpace(r.Table), r.SCN) {
		if t := a.txn(r.XID, r.SCN); t.coveredErr == nil {
			t.coveredErr = err
		}
		return nil
	}
	if r.SCN > a.covered>>ordinalBits {
		return err
	}
	if t := a.txn(r.XID, r.SCN); t.err == nil {
		t.err = err
	}
	return nil
}

func (a *assembler) change(r minedRow) error {
	table := strings.ToUpper(r.Owner + "." + r.Table)
	if _, ok := a.tracked[table]; !ok {
		return nil
	}
	if r.Mismatch {
		// The DDL that changed the table comes later in the redo: the
		// capture was behind it, as when it was stopped.
		return errSchemaChange(table, r.SCN, fmt.Sprintf("%s changed after SCN %d: LogMiner decodes the change at that SCN with the "+
			"current definition of the table only (%s); take a new snapshot of the table", table, r.SCN, redoShape(r.Redo)))
	}
	lob := a.lobs[table]
	if r.Rollback {
		return a.undo(table, r, lob)
	}
	if lob != nil && strings.TrimSpace(r.Redo) == "" {
		return a.undecoded(r, table)
	}
	st, err := parseRedo(r.Redo)
	if err != nil {
		// A window that started inside a transaction may decode a LOB
		// change as an update whose condition holds a LOB value.
		if lob != nil && errors.Is(err, errLOBCondition) {
			return a.undecoded(r, table)
		}
		return errUndecodable(fmt.Sprintf("%s at SCN %d: %v", table, r.SCN, err))
	}
	if strings.ToUpper(st.table) != table {
		return errUndecodable(fmt.Sprintf("SQL_REDO of %s at SCN %d names %s", table, r.SCN, st.table))
	}
	// LogMiner writes a LOB as EMPTY_CLOB() or EMPTY_BLOB(), or with the
	// value it keeps in the row, and the other values in LOB operations:
	// the images never hold LOB values.
	var lobs []string
	switch {
	case lob != nil:
		lobs = lob.strip(&st)
	case len(st.lobs) != 0:
		return errUndecodable(fmt.Sprintf("LOB change on %s at SCN %d: columns %s are not LOB columns of the table",
			table, r.SCN, strings.Join(st.lobs, ", ")))
	}
	row := externalsource.RowChange{SourceTable: a.catalog + table, Op: st.op}
	// Dictionaryless DML has already passed translation and version checks.
	// Only a known matching object may retain physical evidence; the consumer
	// independently verifies heap identity before using it. LOBs stay ordinary.
	locatorObject := a.nodict == nil
	if a.rowLocators && a.nodict != nil {
		if object := a.nodict.objects[r.DataObj]; object != nil {
			locatorObject = object.owner+"."+object.name == table && object.versions[r.DataObj] == r.DataObjV
		}
	}
	if a.rowLocators && locatorObject && lob == nil && len(st.lobs) == 0 && r.DataObjD != 0 {
		rowID := withDataObject(r.RowID, r.DataObjD)
		if physicalRowID(rowID) {
			row.OracleLocator = &externalsource.OracleRowLocator{RowID: rowID, DataObjectID: r.DataObjD}
		}
	}
	switch st.op {
	case externalsource.OpInsert:
		row.After = st.values
	case externalsource.OpDelete:
		row.Before = st.where
	case externalsource.OpUpdate:
		// The where clause holds the before image; the after image is the
		// before image with the set columns replaced. Tables need ALL
		// column supplemental logging for both images to be complete.
		row.Before = st.where
		row.After = mergeColumns(st.where, st.set)
	}
	if lob != nil && lob.mode != lobSkip {
		row.LOBs = lobs
	}
	// A row read again at commit is found by its key; an image without it
	// is decoded from a window that started inside the change.
	if lob != nil && (!lob.hasKey(row.Before) || !lob.hasKey(row.After)) {
		return a.undecoded(r, table)
	}
	if a.originTable != "" && row.SourceTable == a.originTable {
		if err := oraclebidir.Marker(row); err != nil {
			return err
		}
	}
	t := a.txn(r.XID, r.SCN)
	if len(lobs) != 0 && st.op == externalsource.OpUpdate && len(st.set) == 0 {
		filled, err := a.fills(t, row, r.RowID)
		if err != nil {
			return err
		}
		if filled {
			return nil
		}
	}
	if err := a.record(t, r.XID, row, r.RowID, r.SCN); err != nil {
		return err
	}
	if row.SourceTable == a.originTable {
		t.originTable = a.originTable
	}
	return nil
}

// lobOperation handles a LOB operation: a locator selects the LOB of a row,
// and the LOB writes, trims and erases that follow change it. The locator
// becomes an update of its row that names the LOB column; the value is read
// at commit, or by the consumer.
func (a *assembler) lobOperation(r minedRow) error {
	table := strings.ToUpper(r.Owner + "." + strings.TrimSpace(r.Table))
	if _, ok := a.tracked[table]; !ok {
		return nil
	}
	lob := a.lobs[table]
	switch {
	case lob == nil:
		return errUndecodable(fmt.Sprintf("LOB change on %s at SCN %d, which has no LOB columns", table, r.SCN))
	case lob.mode == lobSkip || r.Rollback:
		// Nobody reads the LOB columns; or the change is undone, and the
		// row is read as it is at commit.
		return nil
	case a.nodict != nil:
		if r.DataObj != 0 && r.Mismatch {
			return errSchemaChange(table, r.SCN, fmt.Sprintf("%s LOB object version differs at SCN %d; cannot read the historical row using the current definition", table, r.SCN))
		}
		// Without a dictionary LogMiner names no row of a LOB operation, but
		// its locator carries the ROWID without the data object, which
		// DATA_OBJD# completes, and the LOB writes after it the whole ROWID:
		// the row is read by ROWID at commit.
		t := a.txn(r.XID, r.SCN)
		rowID := withDataObject(r.RowID, r.DataObjD)
		switch l := (lobRowID{table: table, rowID: rowID}); {
		case !physicalRowID(rowID):
			// The row was locked first, by a statement or SELECT FOR
			// UPDATE: the rows the transaction locked are read.
			if t.unlocated == nil {
				t.unlocated = map[string]bool{}
			}
			t.unlocated[table] = true
		case !slices.Contains(t.byRowID, l):
			t.byRowID = append(t.byRowID, l)
		}
		return nil
	}
	t, ok := a.open[r.XID]
	if r.Op != opLobLocator {
		if !ok || t.locator != table {
			return a.undecoded(r, table)
		}
		return nil
	}
	if strings.TrimSpace(r.Redo) == "" {
		return a.undecoded(r, table)
	}
	column, st, err := parseLocator(r.Redo)
	if err != nil {
		return errUndecodable(fmt.Sprintf("%s at SCN %d: %v", table, r.SCN, err))
	}
	if strings.ToUpper(st.table) != table {
		return errUndecodable(fmt.Sprintf("SQL_REDO of %s at SCN %d names %s", table, r.SCN, st.table))
	}
	lob.strip(&st)
	if !lob.hasKey(st.where) {
		return a.undecoded(r, table)
	}
	t = a.txn(r.XID, r.SCN)
	t.locator = table
	row := externalsource.RowChange{
		SourceTable: a.catalog + table, Op: externalsource.OpUpdate,
		Before: st.where, After: st.where, LOBs: []string{column},
	}
	filled, err := a.fills(t, row, r.RowID)
	if err != nil {
		return err
	}
	if filled {
		return nil
	}
	return a.record(t, r.XID, row, r.RowID, r.SCN)
}

// undecoded handles a LOB change that LogMiner could not decode: a session
// that did not mine its transaction from its start leaves the SQL of the
// change out, or its LOB locator. The transaction is mined again from its
// start once it commits. Mined from its start, a change that names its row
// has the row read by ROWID instead (readByRowID): Oracle 11g writes LOB
// changes that LogMiner never decodes.
func (a *assembler) undecoded(r minedRow, table string) error {
	if lt := a.lobs[table]; lt != nil && lt.hasLong {
		// A late ROWID lookup can read a surviving row, but cannot identify a
		// deleted one. LONG needs a decoded key before advancing the checkpoint.
		return errUndecodable(fmt.Sprintf("LogMiner did not decode the key of a LONG change on %s at SCN %d", table, r.SCN))
	}
	if lt := a.lobs[table]; lt != nil && lt.hasZonedTime {
		return errUndecodable(fmt.Sprintf("LogMiner did not decode the key of a time zone change on %s at SCN %d", table, r.SCN))
	}
	if a.strict && a.lobs[table].mode != lobSkip && physicalRowID(r.RowID) {
		a.txn(r.XID, r.SCN)
		a.byRowID = append(a.byRowID, lobRowID{table: table, rowID: r.RowID})
		return nil
	}
	if a.redecode == nil || a.strict {
		return errUndecodable(fmt.Sprintf("LogMiner cannot decode a LOB change of %s at SCN %d in transaction %s: %s",
			table, r.SCN, r.XID, redoShape(r.Redo)))
	}
	t := a.txn(r.XID, r.SCN)
	if a.fromSCN != 0 && t.start >= a.fromSCN && a.lobs[table].mode != lobSkip && physicalRowID(r.RowID) {
		t.byRowID = append(t.byRowID, lobRowID{table: table, rowID: r.RowID})
		return nil
	}
	if !t.redecode {
		log.Info("oracle logminer cannot decode a LOB change in this window, it mines the transaction again from its start once it commits",
			zap.String("table", table), zap.Uint64("scn", r.SCN), zap.String("xid", r.XID), zap.Int("operation", r.Op),
			zap.String("sql", redoShape(r.Redo)))
	}
	t.redecode = true
	return nil
}

// txn returns the open transaction xid, which starts at scn when it is new.
func (a *assembler) txn(xid string, scn uint64) *openTxn {
	t, ok := a.open[xid]
	if !ok {
		t = &openTxn{firstSCN: scn, start: a.starts[xid].scn, rows: newTxnRows(a.spillRows)}
		if a.recoveryStarts {
			t.recoveryStart, t.start = t.start, 0
		}
		a.open[xid] = t
	}
	return t
}

func (a *assembler) record(t *openTxn, xid string, row externalsource.RowChange, rowID string, scn uint64) error {
	if len(t.ddl) != 0 || len(t.ddlCatalogRows) != 0 {
		return errUnsupported("Oracle DDL and captured business DML in one transaction require mixed replay")
	}
	if a.maxRows > 0 && t.rows.len() >= a.maxRows {
		return errMaxTxnRows(xid, a.maxRows)
	}
	return t.rows.append(row, rowID, scn)
}

// netRows returns the rows not undone by a rollback to a savepoint, in redo
// order. The undone rows stay in the transaction so a restart that resumes
// before an undo can match it again.
func (t *openTxn) netRows() ([]externalsource.RowChange, error) {
	s, err := t.rows.snapshot()
	if err != nil {
		return nil, err
	}
	out := make([]externalsource.RowChange, 0, len(s))
	for _, r := range s {
		if r.UndoneAt == 0 {
			out = append(out, r.Row)
		}
	}
	return out, nil
}

// fills merges row, a change that only writes LOB columns, into the change
// before it when that change left the row as row shows it. LogMiner writes
// the LOB values of an inserted row as an update, or LOB operations, after
// the insert, which it reports without a ROWID: the insert takes the ROWID of
// the update, so that a rollback to a savepoint matches it.
func (a *assembler) fills(t *openTxn, row externalsource.RowChange, rowID string) (bool, error) {
	// The tail stays in hot memory, so the last standing row is almost always
	// there and fills never touches disk.
	for i := len(t.rows.hot) - 1; i >= 0; i-- {
		if t.rows.hot[i].UndoneAt != 0 {
			continue
		}
		return fillMerge(&t.rows.hot[i], row, rowID), nil
	}
	// Every hot row is undone: the last standing row is in the spilled prefix.
	s, err := t.rows.snapshot()
	if err != nil {
		return false, err
	}
	for i := len(s) - 1; i >= 0; i-- {
		if s[i].UndoneAt != 0 {
			continue
		}
		if !fillMerge(&s[i], row, rowID) {
			return false, nil
		}
		return true, t.rows.restoreRows(s)
	}
	return false, nil
}

// fillMerge merges a LOB-only change into the row that left it as it shows,
// reporting whether it merged.
func fillMerge(last *spilledRow, row externalsource.RowChange, rowID string) bool {
	if last.Row.SourceTable != row.SourceTable || last.Row.Op == externalsource.OpDelete || !sameColumns(last.Row.After, row.After) {
		return false
	}
	for _, c := range row.LOBs {
		if !slices.Contains(last.Row.LOBs, c) {
			last.Row.LOBs = append(last.Row.LOBs, c)
		}
	}
	if (last.RowID == "" || last.RowID == emptyRowID) && rowID != "" && rowID != emptyRowID {
		last.RowID = rowID
	}
	return true
}

// partialSequence is the sequence of a transaction ID that LogMiner reports
// without it (RAWTOHEX(XID) ends in it): the undo segment and slot are known,
// the sequence is not.
const partialSequence = "FFFFFFFF"

// completeXID gives a row whose transaction ID lacks its sequence the ID of
// the open transaction in the same undo segment and slot, which only one
// transaction holds at a time. LogMiner reports so the undo of a rollback
// at times, which would otherwise match no change of the transaction.
func (a *assembler) completeXID(r *minedRow) {
	if len(r.XID) != 16 || !strings.HasSuffix(r.XID, partialSequence) {
		return
	}
	if _, ok := a.open[r.XID]; ok {
		return
	}
	for xid := range a.open {
		if len(xid) == 16 && xid[:8] == r.XID[:8] && !strings.HasSuffix(xid, partialSequence) {
			if a.completedXID == xid {
				r.XID = xid
				return
			}
			a.completedXID = xid
			log.Warn("oracle logminer completes a transaction ID that LogMiner reports without its sequence",
				zap.String("partial", r.XID), zap.String("xid", xid), zap.Uint64("scn", r.SCN), zap.Int("operation", r.Op))
			r.XID = xid
			return
		}
	}
}

// undo drops the latest change to the row that a rollback to a savepoint
// reverses. Changes to other rows can appear between the original change and
// its undo, including changes made after the savepoint by the same transaction.
// A table with LOB columns is read as it is at commit, by the capture or by
// its consumer, so an undo that restores LOB columns only, or that matches no
// change, such as that of an insert without a ROWID, is left out.
func (a *assembler) undo(table string, r minedRow, lob *lobTable) error {
	if lob != nil && lob.undoesLOB(r.Redo) {
		return nil
	}
	t, ok := a.open[r.XID]
	if !ok || strings.TrimSpace(r.RowID) == "" {
		if lob != nil {
			return nil
		}
		if a.rollbackReread(table, r) {
			return nil
		}
		return errUnsupported(fmt.Sprintf("a rollback in transaction %s at SCN %d cannot match a change of %s with ROWID %q",
			r.XID, r.SCN, table, r.RowID))
	}
	nomatch := func() error {
		if lob != nil {
			return nil
		}
		if a.rollbackReread(table, r) {
			return nil
		}
		return errUnsupported(fmt.Sprintf("a rollback in transaction %s at SCN %d cannot match a change of %s with ROWID %q",
			r.XID, r.SCN, table, r.RowID))
	}
	// The tail stays in hot memory, so the undo usually matches there.
	for i := len(t.rows.hot) - 1; i >= 0; i-- {
		sr := &t.rows.hot[i]
		if sr.RowID != r.RowID || sr.Row.SourceTable != a.catalog+table || sr.UndoneAt != 0 {
			continue
		}
		if !undoMatches(sr.Row.Op, r.Op) {
			return nomatch()
		}
		sr.UndoneAt = r.SCN
		return nil
	}
	// The matching row may be in the spilled prefix.
	s, err := t.rows.snapshot()
	if err != nil {
		return err
	}
	for i := len(s) - 1; i >= 0; i-- {
		sr := &s[i]
		if sr.RowID != r.RowID || sr.Row.SourceTable != a.catalog+table || sr.UndoneAt != 0 {
			continue
		}
		if !undoMatches(sr.Row.Op, r.Op) {
			return nomatch()
		}
		sr.UndoneAt = r.SCN
		return t.rows.restoreRows(s)
	}
	return nomatch()
}

// rollbackReread is only enabled for consumers that reconcile every affected
// View before acknowledging the transaction. An unmatched undo cannot be used
// as a row image. Retain it as a committed invalidation instead; a full rollback
// discards this marker with the transaction, and ordinary table capture still
// fails closed. The journal already persists Undecoded with the open transaction.
func (a *assembler) rollbackReread(table string, r minedRow) bool {
	if !a.allowsUndecoded() {
		return false
	}
	t := a.txn(r.XID, r.SCN)
	if !slices.Contains(t.undecoded, table) {
		t.undecoded = append(t.undecoded, table)
		log.Warn("oracle logminer requires a complete View reread after an unmatched rollback",
			zap.String("table", table), zap.String("xid", r.XID), zap.Uint64("scn", r.SCN),
			zap.String("rowID", r.RowID), zap.Int("operation", r.Op))
	}
	return true
}

func (a *assembler) allowsUndecoded() bool {
	return allowsUndecoded(a.skipUndecoded, a.runtimePolicies)
}

func allowsUndecoded(skip bool, policies *externalsource.RuntimePolicies) bool {
	if !skip {
		return false
	}
	if policies != nil {
		p := policies.Current().Policy
		return p.SelfHealMode == "legacy" && p.ViewCatchUpLagMS > 0
	}
	return true
}

func undoMatches(original externalsource.OpType, inverse int) bool {
	switch inverse {
	case opInsert:
		return original == externalsource.OpDelete
	case opDelete:
		return original == externalsource.OpInsert
	case opUpdate:
		return original == externalsource.OpUpdate
	default:
		return false
	}
}

func (a *assembler) commit(r minedRow) (*externalsource.Txn, error) {
	// Native DDL preparation and business mining select different row sets,
	// but contentsQuery includes the same global commit records. Count those
	// records even when this projection has no open transaction for the XID.
	if r.SCN == a.commitSCN {
		a.ordinal++
	} else {
		a.commitSCN, a.ordinal = r.SCN, 0
	}
	if a.ordinal >= heartbeatOrder {
		return nil, errUnsupported(fmt.Sprintf("more than %d transactions commit at SCN %d", heartbeatOrder, r.SCN))
	}
	seq, err := CommitSeq(r.SCN, a.ordinal)
	if err != nil {
		return nil, errUnsupported(err.Error())
	}
	if a.completeTransactions {
		// Assign the global ordinal first: a checkpoint may cover only the
		// first commit at this SCN. Covered commits need no missing-START repair.
		if seq > a.covered && a.starts[r.XID].scn == 0 {
			if a.completeTransaction == nil {
				return nil, incompleteTransaction(r)
			}
			if err := a.completeTransaction(r); err != nil {
				return nil, err
			}
			if a.starts[r.XID].scn == 0 {
				return nil, incompleteTransaction(r)
			}
		}
		a.txn(r.XID, r.SCN)
		delete(a.starts, r.XID)
	}
	t, ok := a.open[r.XID]
	if !ok {
		return nil, nil
	}
	delete(a.open, r.XID)
	defer t.rows.close()
	locks := a.locks[r.XID]
	delete(a.locks, r.XID)
	for _, l := range locks {
		if t.unlocated[l.table] && !slices.Contains(t.byRowID, l) {
			t.byRowID = append(t.byRowID, l)
		}
	}
	if activeDDLProducerRows(t.ddlCatalogRows) && len(t.ddl) == 0 {
		return nil, errUnsupported("Oracle DDL catalog committed without native DDL records")
	}
	if len(t.ddl) != 0 {
		return a.commitDDL(r, t, seq)
	}
	if len(t.ddlCatalogRows) != 0 && !activeDDLProducerRows(t.ddlCatalogRows) && t.rows.len() == 0 {
		return nil, nil
	}
	// Marker rows use the same spill/journal/undo records as business rows.
	// A rolled-back marker followed by COMMIT is unsafe: stopping is preferable
	// to allowing the remaining remote rows to circulate as local writes.
	if a.originTable != "" {
		filtered, err := a.originFiltered(t)
		if err != nil {
			return nil, err
		}
		if filtered {
			return &externalsource.Txn{CommitSeq: seq, Position: restartPosition(a.restartSCN(r.SCN)),
				SourceCommitID: strconv.FormatUint(r.SCN, 10), CommitTime: r.Timestamp, ID: strconv.FormatUint(seq, 10)}, nil
		}
	}
	if seq > a.covered {
		for table := range t.unlocated {
			if !slices.ContainsFunc(t.byRowID, func(r lobRowID) bool { return r.table == table }) {
				return nil, errUndecodable(fmt.Sprintf("unlocated LOB change on %s at commit SCN %d; no ROWID or locked row was captured", table, r.SCN))
			}
		}
	}
	if t.xml != "" && seq > a.covered {
		return nil, errUndecodable(fmt.Sprintf("incomplete XML document on %s at commit SCN %d", t.xml, r.SCN))
	}
	if t.err != nil {
		if seq <= a.covered {
			return nil, nil
		}
		return nil, t.err
	}
	if a.resnap != nil && r.SCN <= a.resnap.scn {
		if a.ordinal > resnapshotBase {
			return nil, errUnsupported(fmt.Sprintf("more than %d tracked transactions commit at SCN %d", resnapshotBase, r.SCN))
		}
		// The copies hold the changes of their tables.
		if err := a.resnap.keep(a.catalog, t); err != nil {
			return nil, err
		}
	} else if t.coveredErr != nil {
		return nil, t.coveredErr
	}
	if t.redecode {
		a.redecode[seq] = redecodeTxn{xid: r.XID, start: t.start}
	} else if len(t.byRowID) != 0 {
		if a.strict {
			// A strict replay already mined the whole transaction. Its caller
			// reads these rows before publishing, rather than replaying again.
			a.byRowID = append(a.byRowID, t.byRowID...)
		} else {
			a.redecode[seq] = redecodeTxn{xid: r.XID, start: t.start, rowIDs: t.byRowID}
		}
	}
	rows, err := t.netRows()
	if err != nil {
		return nil, err
	}
	if len(t.undecoded) != 0 {
		if a.undecodedTxns == nil {
			a.undecodedTxns = make(map[uint64]undecodedTxn)
		}
		first := t.firstSCN
		start := t.start
		if start == 0 {
			start = t.recoveryStart
		}
		if start != 0 {
			first = min(first, start)
		}
		a.undecodedTxns[seq] = undecodedTxn{xid: r.XID, firstSCN: first, startSCN: start}
	}
	id := strconv.FormatUint(seq, 10)
	if a.originTable != "" {
		id = fmt.Sprintf("%d:%d:%s", r.SCN, r.Thread, r.XID)
	}
	return &externalsource.Txn{
		CommitSeq:      seq,
		Position:       restartPosition(a.restartSCN(r.SCN)),
		SourceCommitID: strconv.FormatUint(r.SCN, 10),
		CommitTime:     r.Timestamp,
		Rows:           rows,
		Undecoded:      t.undecoded,
		// XID, commit SCN and thread are independent of the tracked table set.
		ID: id,
	}, nil
}

// heartbeat returns an empty transaction that moves the checkpoint to the
// end of a mined window.
func (a *assembler) heartbeat(windowEnd uint64) (*externalsource.Txn, error) {
	for _, r := range a.pending {
		// The commits would sort below the heartbeat and be skipped.
		if r.SCN <= windowEnd {
			return nil, fmt.Errorf("%d commits from SCN %d are held at the end of the window", len(a.pending), r.SCN)
		}
	}
	seq, err := CommitSeq(windowEnd, heartbeatOrder)
	if err != nil {
		return nil, errUnsupported(err.Error())
	}
	return &externalsource.Txn{CommitSeq: seq, Position: restartPosition(a.restartSCN(windowEnd + 1))}, nil
}

// keepsTable reports whether a DDL leaves the rows and columns of its table
// unchanged. LogMiner reports privileges, comments, statistics, auditing,
// indexes and supplemental logging as DDL on the table too.
func keepsTable(ddl string) bool {
	s := strings.ToUpper(strings.Join(strings.Fields(ddl), " "))
	for _, prefix := range []string{
		"GRANT ", "REVOKE ", "COMMENT ON ", "ANALYZE ", "AUDIT ", "NOAUDIT ",
		"CREATE INDEX ", "CREATE UNIQUE INDEX ", "CREATE BITMAP INDEX ", "DROP INDEX ", "ALTER INDEX ",
	} {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return strings.HasPrefix(s, "ALTER TABLE ") &&
		(strings.Contains(s, " ADD SUPPLEMENTAL LOG ") || strings.Contains(s, " DROP SUPPLEMENTAL LOG "))
}

// viewDDLRE matches DDL that replaces, drops or renames a View; ALTER VIEW
// only compiles it or changes its constraints. It captures the name, whose
// unquoted form may hold letters of the database character set, as 患者视图.
var viewDDLRE = regexp.MustCompile(`(?is)^\s*(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:NO\s*)?FORCE\s+)?` +
	`(?:(?:NON)?EDITIONABLE\s+|EDITIONING\s+)*VIEW|DROP\s+VIEW|RENAME)\s+` +
	`((?:"[^"]+"|[\p{L}\p{N}_$#]+)(?:\s*\.\s*(?:"[^"]+"|[\p{L}\p{N}_$#]+))?)`)

// ddlView returns OWNER.NAME, upper-cased like every tracked name, of the
// View that a DDL replaces, drops or renames; owner is the schema LogMiner
// reports for the DDL.
func ddlView(owner, ddl string) (string, bool) {
	m := viewDDLRE.FindStringSubmatch(ddl)
	if m == nil {
		return "", false
	}
	var parts []string
	for _, p := range strings.Split(m[1], ".") {
		parts = append(parts, strings.ToUpper(strings.Trim(strings.TrimSpace(p), `"`)))
	}
	if len(parts) == 1 {
		parts = append([]string{strings.ToUpper(owner)}, parts...)
	}
	return parts[0] + "." + parts[1], true
}

// sameColumns reports whether two images hold the same columns and values.
func sameColumns(a, b []externalsource.Column) bool {
	if len(a) != len(b) {
		return false
	}
	values := make(map[string]externalsource.Column, len(a))
	for _, c := range a {
		values[c.Name] = c
	}
	for _, c := range b {
		v, ok := values[c.Name]
		if !ok || v.Null != c.Null || v.Value != c.Value {
			return false
		}
	}
	return true
}

// mergeColumns returns base with the columns of changes replacing or
// appending to it.
func mergeColumns(base, changes []externalsource.Column) []externalsource.Column {
	out := make([]externalsource.Column, len(base), len(base)+len(changes))
	copy(out, base)
	for _, c := range changes {
		replaced := false
		for i := range out {
			if out[i].Name == c.Name {
				out[i], replaced = c, true
				break
			}
		}
		if !replaced {
			out = append(out, c)
		}
	}
	return out
}

// redoShape is the text of a SQL_REDO without its values, which may hold the
// content of LOBs, for messages: every string literal becomes '?'.
func redoShape(redo string) string {
	var b strings.Builder
	for i := 0; i < len(redo) && b.Len() < 300; i++ {
		if redo[i] != '\'' {
			b.WriteByte(redo[i])
			continue
		}
		for i++; i < len(redo); i++ {
			if redo[i] == '\'' {
				if i+1 < len(redo) && redo[i+1] == '\'' {
					i++
					continue
				}
				break
			}
		}
		b.WriteString("'?'")
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

func clip(s string) string {
	if len(s) > 200 {
		return s[:200] + "..."
	}
	return s
}

func (a *assembler) originFiltered(t *openTxn) (bool, error) {
	rows, err := t.rows.snapshot()
	if err != nil {
		return false, err
	}
	markers := 0
	for _, r := range rows {
		if r.Row.SourceTable != a.originTable {
			continue
		}
		if r.UndoneAt != 0 {
			return false, errUnsupported("origin marker was rolled back but its transaction committed")
		}
		if err := oraclebidir.Marker(r.Row); err != nil {
			return false, err
		}
		if a.originSite != "" || len(a.originSites) != 0 {
			for _, c := range r.Row.After {
				if c.Name == "ORIGIN_SITE" && c.Value != a.originSite && !slices.Contains(a.originSites, c.Value) {
					return false, errUnsupported("origin marker belongs to an unexpected site")
				}
			}
		}
		markers++
	}
	if markers > 1 {
		return false, errUnsupported("multiple origin markers in one transaction")
	}
	return markers == 1, nil
}

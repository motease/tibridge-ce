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
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// snapshotPrefix marks a checkpoint inside the initial snapshot. The position
// is "snapshot:<restart SCN>" with the snapshot SCN as its offset, followed
// by snapshotCurrent when the snapshot copies the rows as they are.
const snapshotPrefix = "snapshot:"

// snapshotMappedColumns identifies batches written with ignored columns
// removed from the SELECT and visible XMLTYPE columns included.
const snapshotMappedColumns = "/mapped-columns"
const snapshotZonedColumns = "/zoned-columns"

// snapshotSlices marks a checkpoint of a parallel snapshot read as of its SCN,
// "snapshot:<restart SCN>/slices:<digest of the slices>.<slices done>"
// (parallelsnapshot.Encode): a restart reads the slices not done yet.
const snapshotSlices = "/slices:"

// snapshotCurrent marks a snapshot that copies the rows as they are when it
// reads them, not as of its SCN (Flashback). Its batches differ from one
// read to the next, so it cannot resume: it starts over (CurrentSnapshot).
const snapshotCurrent = "/current"

// snapshotUncounted marks a serial snapshot that sizes its batches by their
// ordinals alone (grownBatchRows), not by counting the rows of its tables
// first: a restart cuts the same batches. A serial snapshot without it
// counted them, and counts them again when it resumes.
const snapshotUncounted = "/uncounted"

// maxSnapshotBatches keeps snapshot batches below the heartbeat ordinal.
const maxSnapshotBatches = 60000

// snapshotBatchBytes bounds the values of a snapshot batch, which rows of
// large LOBs reach long before its row count.
const snapshotBatchBytes = 64 << 20

// DefaultSnapshotLookback is how long before the snapshot mining restarts by
// default (PrepareSnapshot).
const DefaultSnapshotLookback = 5 * time.Minute

// CompletedSnapshotCheckpoint keeps the redo floor separate from coverage so
// transactions opened before the snapshot and committed after it are replayed.
func CompletedSnapshotCheckpoint(scn, restart uint64) (externalsource.Checkpoint, error) {
	if scn == 0 || restart == 0 || restart > scn {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("baseline requires a positive snapshot SCN and an earlier redo floor")
	}
	seq, err := CommitSeq(scn, heartbeatOrder)
	if err != nil {
		return externalsource.Checkpoint{}, errUnsupported(err.Error())
	}
	return externalsource.Checkpoint{Position: restartPosition(restart), CommitSeq: seq}, nil
}

// snapshotProbes bounds how often PrepareSnapshot picks a later SCN,
// snapshotProbeDelay apart, while a snapshot object cannot be read as of the
// SCN yet. Repeated reads at the same boundary do not consume a probe: a
// physical standby's readable flashback SCN can stay unchanged for minutes.
const snapshotProbes = 15

var snapshotProbeDelay = 2 * time.Second

// PrepareSnapshot picks the snapshot SCN and the SCN that mining restarts from
// afterwards, and returns the checkpoint to persist before the snapshot writes
// anything. Mining restarts at the first change of the oldest transaction that
// was open at the snapshot SCN, and at least lookback before the snapshot, so
// that the changes before that SCN of a transaction that commits after it are
// not lost; commits at or before the snapshot SCN are skipped by their commit
// sequence.
//
// The objects, OWNER.NAME in pdb (empty for a non-CDB), are read as of the
// SCN first: one created or altered moments before cannot be read as of it
// yet (ORA-01466), and a later SCN is picked until all of them can.
//
// Where flashback does not read the objects as of the SCN, the snapshot
// copies them as they are when it reads them, all after the SCN: the
// changes committed after it are streamed, in safe mode, so the target
// converges all the same.
func PrepareSnapshot(ctx context.Context, db *sql.DB, pdb string, objects []string, lookback time.Duration,
	flashback Flashback,
) (_ externalsource.Checkpoint, err error) {
	defer func() { err = ClassifyError(err) }()
	waitingReplay := false
	probe, previousSCN := 0, uint64(0)
	for {
		ckpt, err := pickSnapshot(ctx, db, lookback, flashback != FlashbackOff)
		var pending *standbySnapshotPending
		if errors.As(err, &pending) {
			if !waitingReplay {
				log.Warn("oracle logminer waits for standby archives to cover the snapshot replay lookback",
					zap.Duration("lookback", lookback))
				waitingReplay = true
			}
			select {
			case <-ctx.Done():
				return externalsource.Checkpoint{}, ctx.Err()
			case <-time.After(snapshotProbeDelay):
			}
			continue
		}
		if err != nil {
			return externalsource.Checkpoint{}, err
		}
		if flashback == FlashbackOff {
			ckpt.Position.File += snapshotCurrent
			return ckpt, nil
		}
		newSCN := ckpt.Position.Offset != previousSCN
		if newSCN {
			probe++
			previousSCN = ckpt.Position.Offset
		}
		err = readableAt(ctx, db, pdb, objects, ckpt.Position.Offset)
		if flashback != FlashbackOn && flashbackRefused(err) {
			log.Warn("oracle logminer copies the snapshot as the rows are, the capture user has no FLASHBACK privilege; "+
				"the changes committed after the snapshot SCN are streamed again, so the target converges",
				zap.Uint64("scn", ckpt.Position.Offset), zap.Error(err))
			ckpt.Position.File += snapshotCurrent
			return ckpt, nil
		}
		var oe *network.OracleError
		if !errors.As(err, &oe) || oe.ErrCode != 1466 || probe == snapshotProbes {
			return ckpt, err
		}
		if newSCN {
			log.Info("oracle logminer picks a later snapshot SCN, an object changed after this one",
				zap.Uint64("scn", ckpt.Position.Offset), zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return externalsource.Checkpoint{}, ctx.Err()
		case <-time.After(snapshotProbeDelay):
		}
	}
}

// readableAt reads a row of every object as of scn. A View is read through
// its base tables: a View that joins or aggregates computes all its rows
// before its first one, for minutes, while a base table returns its first
// row at once, and a View is read as of an SCN exactly when its base tables
// are. A View whose base tables cannot be told or read is read itself.
func readableAt(ctx context.Context, db *sql.DB, pdb string, objects []string, scn uint64) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if pdb != "" {
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(pdb))); err != nil {
			return err
		}
	}
	read := map[string]bool{}
	readAt := func(owner, name string) error {
		if read[owner+"."+name] {
			return nil
		}
		var one int
		err := conn.QueryRowContext(ctx, fmt.Sprintf("SELECT 1 FROM %s.%s AS OF SCN :1 WHERE ROWNUM = 1",
			quoteOracle(owner), quoteOracle(name)), scn).Scan(&one)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		read[owner+"."+name] = true
		return nil
	}
	for _, o := range objects {
		owner, name, err := SplitTable(o)
		if err != nil {
			return err
		}
		tables, err := viewBaseTables(ctx, conn, owner, name)
		if err != nil {
			return err
		}
		if len(tables) == 0 {
			if err := readAt(owner, name); err != nil {
				return err
			}
			continue
		}
		for _, t := range tables {
			err = readAt(t[0], t[1])
			var oe *network.OracleError
			if errors.As(err, &oe) && oe.ErrCode == 942 {
				// the View reads a table the capture user cannot
				err = readAt(owner, name)
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// viewBaseTables returns the tables, OWNER and NAME, that a View reads
// directly or through nested Views, without the tables of the dictionary;
// none for a table.
func viewBaseTables(ctx context.Context, conn *sql.Conn, owner, name string) ([][2]string, error) {
	var tables [][2]string
	seen := map[[2]string]bool{{owner, name}: true}
	for views := [][2]string{{owner, name}}; len(views) > 0; {
		view := views[0]
		views = views[1:]
		rows, err := conn.QueryContext(ctx, `SELECT REFERENCED_OWNER, REFERENCED_NAME, REFERENCED_TYPE FROM ALL_DEPENDENCIES
 WHERE OWNER = :1 AND NAME = :2 AND TYPE = 'VIEW' AND REFERENCED_TYPE IN ('TABLE', 'VIEW')
 AND REFERENCED_LINK_NAME IS NULL AND REFERENCED_OWNER NOT IN ('SYS', 'PUBLIC')
 ORDER BY REFERENCED_OWNER, REFERENCED_NAME`, view[0], view[1])
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ref [2]string
			var typ string
			if err := rows.Scan(&ref[0], &ref[1], &typ); err != nil {
				rows.Close()
				return nil, err
			}
			if seen[ref] {
				continue
			}
			seen[ref] = true
			if typ == "VIEW" {
				views = append(views, ref)
			} else {
				tables = append(tables, ref)
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return tables, nil
}

// pickSnapshot picks the snapshot SCN and the SCN mining restarts at. asOf
// says the snapshot copies the rows as of an SCN (a flashback read): only
// then does a physical standby cap the snapshot to the SCN it maps to a time.
func pickSnapshot(ctx context.Context, db *sql.DB, lookback time.Duration, asOf bool) (externalsource.Checkpoint, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	defer conn.Close()
	// Each instance of a RAC database advances its own SCN and lists its own
	// transactions, so the SCNs are the lowest of all instances, and the
	// transactions those of all of them.
	var before, scn uint64
	var oldest sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT MIN(CURRENT_SCN) FROM GV$DATABASE").Scan(&before); err != nil {
		return externalsource.Checkpoint{}, err
	}
	if before == 0 {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceFeed.GenWithStackByArgs(
			"cannot choose a snapshot boundary: GV$DATABASE returned CURRENT_SCN 0")
	}
	// A transaction open at the snapshot SCN either started before the
	// first SCN above, and is then still open below, or started after it.
	// Zero is not a replay boundary. Filter it before MIN so it cannot
	// hide an older, positive start SCN of another transaction or instance.
	if err := conn.QueryRowContext(ctx, "SELECT TO_CHAR(MIN(START_SCN)) FROM GV$TRANSACTION WHERE START_SCN > 0").Scan(&oldest); err != nil {
		return externalsource.Checkpoint{}, err
	}
	if err := conn.QueryRowContext(ctx, "SELECT MIN(CURRENT_SCN) FROM GV$DATABASE").Scan(&scn); err != nil {
		return externalsource.Checkpoint{}, err
	}
	if scn <= 1 || scn < before {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceFeed.GenWithStackByArgs(
			fmt.Sprintf("cannot choose a snapshot boundary: CURRENT_SCN changed from %d to %d", before, scn))
	}
	// A commit after the query can still get the SCN it returned, and would
	// be neither in the snapshot nor streamed: snapshot the SCN below it.
	scn--
	restart := before
	if oldest.Valid {
		o, err := strconv.ParseUint(oldest.String, 10, 64)
		if err != nil {
			return externalsource.Checkpoint{}, err
		}
		if o > 0 {
			restart = min(restart, o)
		}
	}
	// A physical standby reads as of an SCN some minutes old at the latest,
	// and lists none of the transactions of the primary: the lookback alone
	// streams those open at the snapshot SCN. A snapshot that copies the rows
	// as they are, not as of an SCN, reads them at the current SCN and must
	// not be capped, or the redo of the lag is mined again.
	standby, err := isStandby(ctx, conn)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	if standby && asOf {
		limit, err := standbyFlashbackSCN(ctx, conn, scn)
		if err != nil {
			return externalsource.Checkpoint{}, err
		}
		if limit == 0 {
			return externalsource.Checkpoint{}, errUnsupported(fmt.Sprintf(
				"the physical standby maps no SCN at or below %d to a time, and reads as of none", scn))
		}
		scn = limit
		restart = min(restart, scn)
		if lookback > 0 {
			back, err := scnBeforeSCN(ctx, conn, scn, lookback)
			back, err = standbySnapshotLookback(ctx, conn, scn, lookback, back, err)
			if err != nil {
				return externalsource.Checkpoint{}, err
			}
			restart = min(restart, back)
		}
		lookback = 0
	}
	// The instances of a RAC database advance their SCNs apart: a
	// transaction that a faster instance commits above the lowest current
	// SCN, just before the queries, is neither open in them nor in the
	// snapshot, and its changes can be below the first SCN. Mining restarts
	// lookback before the snapshot too, which streams such a transaction,
	// and any other that spans the snapshot, from its first change.
	if lookback > 0 {
		back, err := scnBefore(ctx, conn, lookback)
		// The standby's transaction view cannot replace the primary's open
		// starts. Silently dropping a requested lookback here can snapshot an
		// old row, miss its earlier redo, then acknowledge its later commit.
		// Use archive times when the standby's time-to-SCN mapping is missing;
		// keep the existing primary fallback (e.g. a young database).
		if standby {
			back, err = standbySnapshotLookback(ctx, conn, scn, lookback, back, err)
			if err != nil {
				return externalsource.Checkpoint{}, err
			}
		}
		var oe *network.OracleError
		if !standby && errors.As(err, &oe) && (oe.ErrCode == 8180 || oe.ErrCode == 8181) {
			log.Warn("oracle logminer restarts mining after the snapshot without its lookback, the database keeps no SCN of that time",
				zap.Duration("lookback", lookback), zap.Error(err))
			err = nil
		}
		if err != nil {
			return externalsource.Checkpoint{}, errors.WrapError(errors.ErrExternalSourceFeed, err,
				"cannot establish snapshot replay lookback")
		}
		if back > 0 {
			restart = min(restart, back)
		}
	}
	seq, err := CommitSeq(scn, 0)
	if err != nil {
		return externalsource.Checkpoint{}, errUnsupported(err.Error())
	}
	return externalsource.Checkpoint{
		Position:  externalsource.Position{File: snapshotPrefix + strconv.FormatUint(restart, 10), Offset: scn},
		CommitSeq: seq,
	}, nil
}

// scnBefore returns an SCN of the database lookback ago. The caller decides
// whether a missing mapping is safe; a standby must not drop its lookback.
func scnBefore(ctx context.Context, conn *sql.Conn, lookback time.Duration) (uint64, error) {
	var scn sql.NullString
	err := conn.QueryRowContext(ctx, "SELECT TO_CHAR(TIMESTAMP_TO_SCN(SYSTIMESTAMP - NUMTODSINTERVAL(:1, 'SECOND'))) FROM DUAL",
		int64(lookback/time.Second)).Scan(&scn)
	if err != nil || !scn.Valid {
		return 0, err
	}
	return strconv.ParseUint(scn.String, 10, 64)
}

// scnBeforeSCN returns an SCN lookback before the time of scn, preserving
// mapping errors so the caller cannot mistake missing coverage for success.
func scnBeforeSCN(ctx context.Context, conn *sql.Conn, scn uint64, lookback time.Duration) (uint64, error) {
	var back sql.NullString
	err := conn.QueryRowContext(ctx,
		"SELECT TO_CHAR(TIMESTAMP_TO_SCN(SCN_TO_TIMESTAMP(:1) - NUMTODSINTERVAL(:2, 'SECOND'))) FROM DUAL",
		int64(scn), int64(lookback/time.Second)).Scan(&back)
	if err != nil || !back.Valid {
		return 0, err
	}
	return strconv.ParseUint(back.String, 10, 64)
}

// CurrentSnapshot reports whether a checkpoint is inside a snapshot that
// copies the rows as they are (snapshotCurrent). Such a snapshot cannot
// resume; a new one has to replace it, into emptied targets.
func CurrentSnapshot(p externalsource.Position) bool {
	return strings.HasPrefix(p.File, snapshotPrefix) && strings.HasSuffix(p.File, snapshotCurrent)
}

// IsSnapshotPosition reports a valid LogMiner snapshot checkpoint.
func IsSnapshotPosition(p externalsource.Position) bool {
	_, _, snapshot, err := parseSnapshotPosition(p)
	return snapshot && err == nil
}

// ValidateCheckpointPosition rejects a checkpoint whose replay boundary is
// unknown. A current-read snapshot may instead be replaced by the caller's
// full snapshot protocol before Run; an existing stream must never silently
// restart at the current SCN or at the SCN encoded in its commit sequence.
func ValidateCheckpointPosition(p externalsource.Position) error {
	if p.IsZero() {
		return nil
	}
	_, _, snapshot, err := parseSnapshotPosition(p)
	if snapshot || err != nil {
		return err
	}
	if p.File != positionFile {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("checkpoint position %s was not written by the LogMiner source", p))
	}
	if p.Offset == 0 {
		return zeroSCNCheckpoint(p)
	}
	return nil
}

func zeroSCNCheckpoint(p externalsource.Position) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
		"checkpoint %s has a zero snapshot or restart SCN; its replay boundary cannot be recovered safely; "+
			"take a new full snapshot with reset targets and a new checkpoint; do not advance this checkpoint to the current SCN", p)))
}

// parseSnapshotPosition returns the snapshot SCN and the restart SCN.
func parseSnapshotPosition(p externalsource.Position) (uint64, uint64, bool, error) {
	rest, ok := strings.CutPrefix(p.File, snapshotPrefix)
	if !ok {
		return 0, 0, false, nil
	}
	restartText, _, _ := strings.Cut(strings.TrimSuffix(rest, snapshotCurrent), "/")
	restart, err := strconv.ParseUint(restartText, 10, 64)
	if err != nil {
		return 0, 0, true, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid snapshot checkpoint position %s", p))
	}
	if restart == 0 || p.Offset == 0 {
		return 0, 0, true, zeroSCNCheckpoint(p)
	}
	return p.Offset, restart, true, nil
}

type snapshotTable struct {
	owner, table string
	orderBy      []string
	// unordered copies without ordering (SnapshotTable.Unordered).
	unordered bool
	reader    *RowReader
	// rows are the rows a counted copy counted, and estimate the rows the
	// statistics of the table tell otherwise.
	rows, estimate int64
	damengView     bool
	// types are the types of the columns of the object, as describe read
	// them; query is read in place of the object (SnapshotTable.Query).
	types                                     []string
	query                                     string
	boundColumn, boundExpression, boundMarker string
	clockSCN                                  bool
}

// tableRowsEstimate returns the rows of a table its statistics tell, 0
// without them; it reads no row.
func tableRowsEstimate(ctx context.Context, conn *sql.Conn, owner, table string) int64 {
	var rows sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT NUM_ROWS FROM ALL_TABLES WHERE OWNER = :1 AND TABLE_NAME = :2",
		owner, table).Scan(&rows); err != nil {
		return 0
	}
	return rows.Int64
}

// snapshot copies every table as of scn in deterministic batches; batches at
// or before the checkpoint are skipped by the applier. asIs copies the rows
// as they are instead (snapshotCurrent), from the first batch.
func (m *miner) snapshot(ctx context.Context, db *sql.DB, scn uint64, asIs bool, sink externalsource.TxnSink) error {
	objects := m.cfg.Snapshot
	if len(objects) == 0 {
		for _, t := range m.cfg.Tables {
			if t == m.cfg.OriginTable {
				continue
			}
			objects = append(objects, SnapshotTable{Name: t})
		}
	}
	// A snapshot resumes as it started: one serial snapshot copied batches
	// of has no slices in its checkpoint.
	_, slices, _ := strings.Cut(m.snapshotFile, snapshotSlices)
	byObject := strings.Contains(m.snapshotFile, snapshotObjects)
	serialStarted := slices == "" && !byObject && m.snapshotSeq&maxOrdinal != 0 && !asIs
	if !m.cfg.Dameng {
		// a snapshot resumes as it started: object by object, or with
		// every object planned first (slices)
		// A single reader can still bound the source queries by ranges.
		// View impact columns are hints only: oracleslice must prove indexed
		// predicate pushdown before enabling them.
		partitioned := m.cfg.SnapshotParallel.Slices > 1
		for _, object := range objects {
			partitioned = partitioned || len(object.SliceColumns) != 0
		}
		parallel := (m.cfg.SnapshotParallel.Workers > 1 || partitioned || m.cfg.SnapshotShards != nil) && !serialStarted
		switch {
		case m.cfg.SnapshotShards != nil && !asIs && m.cfg.SnapshotParallel.Progress != nil || byObject || slices == "" && parallel && m.cfg.SnapshotParallel.Progress != nil:
			return m.copyParallelObjects(ctx, db, objects, scn, asIs, sink, nil)
		case slices != "" || parallel:
			return m.copyParallel(ctx, db, objects, scn, asIs, sink)
		}
	}
	// Counting a large table reads all of it before the copy does.
	counted := serialStarted && !strings.Contains(m.snapshotFile, snapshotUncounted)
	if serialStarted && !m.cfg.Dameng && m.cfg.SnapshotParallel.Workers > 1 {
		log.Warn("oracle logminer snapshot resumes the serial snapshot its checkpoint started, one object after another; "+
			"--snapshot-concurrency applies to a new snapshot of the task",
			zap.String("checkpoint", m.snapshotFile), zap.Bool("counted", counted),
			zap.Int("workers", m.cfg.SnapshotParallel.Workers))
	}
	if !asIs && !counted && !strings.Contains(m.snapshotFile, snapshotUncounted) {
		m.snapshotFile += snapshotUncounted
	}
	return m.copyObjects(ctx, db, objects, scn, asIs, counted, 0, externalsource.Position{File: m.snapshotFile, Offset: scn}, sink)
}

func (m *miner) checkSnapshotProjection(lobs map[string]*lobTable) error {
	mapped := len(m.cfg.IgnoreColumns) != 0
	zoned := false
	for _, lt := range lobs {
		mapped = mapped || lt.hasXML
		zoned = zoned || lt.hasZonedTime
	}
	if zoned && CurrentSnapshot(externalsource.Position{File: m.snapshotFile}) {
		return errUnsupported("snapshot of time zone columns requires a fixed Flashback SCN")
	}
	var missing string
	if mapped && !strings.Contains(m.snapshotFile, snapshotMappedColumns) {
		missing += snapshotMappedColumns
	}
	if zoned && !strings.Contains(m.snapshotFile, snapshotZonedColumns) {
		missing += snapshotZonedColumns
	}
	if missing == "" || CurrentSnapshot(externalsource.Position{File: m.snapshotFile}) {
		return nil
	}
	if m.snapshotSeq&maxOrdinal != 0 || strings.Contains(m.snapshotFile, snapshotSlices) || strings.Contains(m.snapshotFile, snapshotObjects) {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"the incomplete Oracle snapshot predates its current column projection; restart the full snapshot to avoid skipping rows with changed batch boundaries"))
	}
	m.snapshotFile += missing
	return nil
}

// growBatchesFrom is the ordinal from which the batches of a copy that
// counts none of its rows double every growBatchesEvery batches, so that the
// ordinals below the heartbeat last however many rows it holds. The sizes
// follow from the ordinals alone: a restart cuts the same batches.
const (
	growBatchesFrom  = heartbeatOrder - 10000
	growBatchesEvery = 250
	maxBatchGrowth   = 20
)

// grownBatchRows is the batch size at ordinal of a copy of uncounted rows
// that starts at batchRows.
func grownBatchRows(batchRows int64, ordinal uint64) int64 {
	if ordinal < growBatchesFrom {
		return batchRows
	}
	return batchRows << min(maxBatchGrowth, (ordinal-growBatchesFrom)/growBatchesEvery+1)
}

// copyObjects copies objects as of scn, or as they are (asIs), in batches
// ordered after the commits at scn whose ordinals are below base, each
// checkpointed at pos. counted sizes the batches by the rows of the tables,
// which it counts first; otherwise by their ordinals (grownBatchRows), and
// the statistics of the tables estimate their rows for the progress logs.
func (m *miner) copyObjects(ctx context.Context, db *sql.DB, objects []SnapshotTable, scn uint64, asIs, counted bool,
	base uint64, pos externalsource.Position, sink externalsource.TxnSink,
) error {
	conn, err := m.snapshotConn(ctx, db)
	if err != nil {
		return err
	}
	defer conn.Close()
	var tables []*snapshotTable
	var total, estimate int64
	// uncounted holds when the copy holds a View, whose rows are not
	// counted: a View computes all its rows to count them, which can take as
	// long as copying them.
	uncounted := !counted
	for i, o := range objects {
		owner, table, err := SplitTable(o.Name)
		if err != nil {
			return err
		}
		view := slices.ContainsFunc(m.cfg.Views, func(v string) bool { return strings.EqualFold(v, owner+"."+table) })
		st := &snapshotTable{owner: owner, table: table, orderBy: o.OrderBy, unordered: o.Unordered, damengView: m.cfg.Dameng && view}
		if err := st.describe(ctx, conn, m.cfg.LOBMaxBytes, m.cfg.Dameng, m.cfg.IgnoreColumns[strings.ToUpper(owner+"."+table)]); err != nil {
			return err
		}
		if err := st.useQuery(ctx, conn, o, m.cfg.LOBMaxBytes, m.cfg.Dameng); err != nil {
			return err
		}
		switch {
		case view:
			uncounted = true
		case counted:
			from, args := st.snapshotFrom(scn, asIs, m.cfg.Dameng)
			if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+from, args...).Scan(&st.rows); err != nil {
				return err
			}
		default:
			st.estimate = tableRowsEstimate(ctx, conn, owner, table)
		}
		total += st.rows
		estimate += st.estimate
		tables = append(tables, st)
		if i+1 < len(objects) {
			if err := m.cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return err
			}
		}
	}
	batchRows := max(int64(1000), total/maxSnapshotBatches+1)
	size := batchRows
	if uncounted {
		size = grownBatchRows(batchRows, base+1)
	}
	catalog := ""
	if m.cfg.PDB != "" {
		catalog = strings.ToUpper(m.cfg.PDB) + "."
	}
	batch := uint64(0)
	var (
		current             *snapshotTable
		tableRead, readRows int64
		loggedRows          int64
		start, lastLogged   = time.Now(), time.Now()
	)
	flush := func(rows []externalsource.RowChange) error {
		batch++
		seq, err := CommitSeq(scn, base+batch)
		if err != nil || base+batch >= heartbeatOrder {
			return errSnapshotBatches(scn)
		}
		if uncounted {
			size = grownBatchRows(batchRows, base+batch+1)
		}
		// Batches the checkpoint covers are read again but not applied.
		_, err = sink.Apply(ctx, &externalsource.Txn{
			CommitSeq: seq,
			Position:  pos,
			Rows:      rows,
			Snapshot:  true,
		})
		if err != nil {
			return err
		}
		tableRead += int64(len(rows))
		readRows += int64(len(rows))
		if m.cfg.Progress > 0 && time.Since(lastLogged) >= m.cfg.Progress {
			// rowsPerSecond averages the whole snapshot, the wait for the
			// first row included; windowRowsPerSecond covers the rows read
			// since the previous report.
			window := time.Since(lastLogged)
			log.Info("oracle logminer snapshot progress",
				zap.String("table", current.owner+"."+current.table), zap.Uint64("scn", scn),
				zap.Int64("tableRowsRead", tableRead), zap.Int64("tableRows", current.rows),
				zap.Int64("tableEstimatedRows", current.estimate),
				zap.Int64("rowsRead", readRows), zap.Int64("totalRows", total), zap.Int64("estimatedRows", estimate),
				zap.Int64("rowsPerSecond", int64(float64(readRows)/time.Since(start).Seconds())),
				zap.Int64("windowRowsPerSecond", int64(float64(readRows-loggedRows)/window.Seconds())))
			lastLogged, loggedRows = time.Now(), readRows
		}
		return m.cfg.SnapshotPacer.AfterBatch(ctx)
	}
	var lobConn *sql.Conn
	defer func() {
		if lobConn != nil {
			lobConn.Close()
		}
	}()
	for i, st := range tables {
		current, tableRead = st, 0
		if st.unordered {
			// Its batches hold other rows each time it is read: those the
			// checkpoint covers cannot be skipped. It is read again whole, in
			// batches after them, writing its rows again with the same keys.
			resumed := uint64(0)
			if m.snapshotSeq>>ordinalBits == scn && m.snapshotSeq&maxOrdinal > base+batch {
				resumed = m.snapshotSeq&maxOrdinal - base
				batch = resumed
				if uncounted {
					size = grownBatchRows(batchRows, base+batch+1)
				}
			}
			log.Info("oracle logminer snapshot reads a View in one pass, unordered: ordering it "+
				"would compute every row before the first comes; a copy that stops reads it again",
				zap.String("table", st.owner+"."+st.table), zap.Uint64("scn", scn), zap.Uint64("afterBatch", base+resumed))
		}
		c := conn
		if st.reader.HasLOB() && m.cfg.LOBDB != nil {
			if lobConn == nil {
				if lobConn, err = m.snapshotConn(ctx, m.cfg.LOBDB); err != nil {
					return err
				}
			}
			c = lobConn
		}
		copied, err := st.copy(ctx, c, scn, asIs, catalog, func() int64 { return size }, m.cfg.Dameng, m.cfg.SnapshotStallLimit, flush)
		if err != nil {
			return err
		}
		m.logSnapshotTable(sink, st.owner+"."+st.table, scn, copied)
		if i+1 < len(tables) {
			if err := m.cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return err
			}
		}
	}
	log.Info("oracle logminer snapshot finished",
		zap.Int("tables", len(tables)), zap.Int64("rows", readRows), zap.Uint64("scn", scn))
	return nil
}

// An isolated conversion failure still consumes the table's batch ordinals.
// Its source reads are not evidence of a successful copy.
func (m *miner) logSnapshotTable(sink externalsource.TxnSink, name string, scn uint64, rows int64, extra ...zap.Field) {
	if isolated, ok := sink.(interface{ SnapshotExcluded(string) bool }); ok {
		source := name
		if m.cfg.PDB != "" {
			source = strings.ToUpper(m.cfg.PDB) + "." + source
		}
		if isolated.SnapshotExcluded(source) {
			log.Warn("oracle logminer skipped isolated snapshot table", zap.String("table", name), zap.Uint64("scn", scn), zap.Int64("rowsRead", rows))
			return
		}
	}
	fields := []zap.Field{zap.String("table", name), zap.Uint64("scn", scn), zap.Int64("rows", rows)}
	log.Info("oracle logminer snapshot copied a table", append(fields, extra...)...)
}

// snapshotConn opens a session of db with the text formats of the capture,
// in the PDB.
func (m *miner) snapshotConn(ctx context.Context, db *sql.DB) (*sql.Conn, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	if err := SetSessionFormats(ctx, conn); err != nil {
		conn.Close()
		return nil, err
	}
	if m.cfg.PDB != "" {
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(m.cfg.PDB))); err != nil {
			conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

func (st *snapshotTable) describe(ctx context.Context, conn *sql.Conn, maxLOB int64, dameng bool, ignored []string) error {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND `+oracleschema.ReplicatedColumnsSQL+` ORDER BY COLUMN_ID`, st.owner, st.table)
	if err != nil {
		return err
	}
	defer rows.Close()
	var names, types []string
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return err
		}
		if slices.Contains(ignored, strings.ToUpper(name)) {
			continue
		}
		names = append(names, name)
		types = append(types, typ)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(names) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s is not visible to the capture user", st.owner, st.table))
	}
	st.types = types
	if dameng {
		st.reader, err = NewDamengRowReader(names, types, maxLOB)
	} else {
		st.reader, err = NewRowReader(names, types, maxLOB)
	}
	if err != nil {
		return errUnsupported(fmt.Sprintf("%s.%s: %v", st.owner, st.table, err))
	}
	return nil
}

// useQuery reads the object by its query (SnapshotTable.Query) when the
// query reads: the columns of the object, then those of o.Extra. A query
// that does not read is logged, and the object is read.
func (st *snapshotTable) useQuery(ctx context.Context, conn *sql.Conn, o SnapshotTable, maxLOB int64, dameng bool) error {
	if o.ClockSCN && (o.Query == "" || dameng) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN clock snapshot requires an Oracle View query")
	}
	if o.Query == "" || dameng {
		return nil
	}
	names, types := slices.Clone(st.reader.Names()), slices.Clone(st.types)
	for _, c := range o.Extra {
		names, types = append(names, c.Name), append(types, c.DataType)
	}
	reader, err := NewRowReader(names, types, maxLOB)
	query := o.Query
	if o.BoundMarker != "" {
		query = strings.ReplaceAll(query, o.BoundMarker, "1 = 1")
		o.queryRequired = true
	}
	if err == nil {
		var rows *sql.Rows
		if rows, err = conn.QueryContext(ctx, "SELECT "+reader.SelectList()+" FROM ("+query+") VCDC_VIEW WHERE 1 = 0"); err == nil {
			err = rows.Close()
		}
	}
	if err != nil {
		if o.ClockSCN {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "SCN clock View query cannot fall back to the physical View")
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if o.queryRequired {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "cannot read persisted snapshot clock query for "+o.Name)
		}
		log.Warn("oracle logminer snapshot reads an object by its name, its query does not read",
			zap.String("object", st.owner+"."+st.table), zap.Error(err))
		return nil
	}
	st.reader, st.query = reader, o.Query
	st.clockSCN = o.ClockSCN
	st.boundColumn, st.boundExpression, st.boundMarker = o.BoundColumn, o.BoundExpression, o.BoundMarker
	return nil
}

// readAt flashes the session of conn back to scn for a query read in place
// of the object (SnapshotTable.Query), which AS OF cannot flash back, until
// done.
func (st *snapshotTable) readAt(ctx context.Context, conn *sql.Conn, scn uint64, asIs bool) (func(), error) {
	if st.query == "" || asIs {
		return func() {}, nil
	}
	if _, err := conn.ExecContext(ctx, "BEGIN DBMS_FLASHBACK.ENABLE_AT_SYSTEM_CHANGE_NUMBER(:1); END;", scn); err != nil {
		return nil, err
	}
	return func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(cleanup, "BEGIN DBMS_FLASHBACK.DISABLE; END;"); err != nil {
			// Never return a session still reading a historical SCN to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			log.Warn("oracle logminer snapshot cannot end the flashback of its session",
				zap.String("object", st.owner+"."+st.table), zap.Error(err))
		}
	}, nil
}

// copy streams the table as of scn in ROWID or key order, which is fixed for
// a given SCN, so a resumed snapshot produces the same batches, or as it is
// (asIs); an unordered one in the order the query gives. A batch ends at
// batchRows() rows or snapshotBatchBytes of values.
func (st *snapshotTable) copy(ctx context.Context, conn *sql.Conn, scn uint64, asIs bool, catalog string, batchRows func() int64,
	dameng bool, stall time.Duration, flush func([]externalsource.RowChange) error,
) (copied int64, readErr error) {
	var clockErr error
	if st, clockErr = st.atClock(ctx, conn, scn, asIs, dameng); clockErr != nil {
		return 0, clockErr
	}
	// Watched until every deferred close below has returned.
	queryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch, stopWatch := watchSnapshot(st.owner+"."+st.table, stall, cancel)
	defer stopWatch()
	order := "ROWID"
	if len(st.orderBy) > 0 {
		cols := make([]string, len(st.orderBy))
		for i, c := range st.orderBy {
			cols[i] = quoteOracle(spellColumn(st.reader.Names(), c))
		}
		order = strings.Join(cols, ", ")
	}
	done, err := st.readAt(ctx, conn, scn, asIs)
	if err != nil {
		return 0, err
	}
	defer done()
	from, args := st.snapshotFrom(scn, asIs, dameng)
	if err := st.checkLong(ctx, conn, asIs, from, args); err != nil {
		return 0, err
	}
	q := fmt.Sprintf("SELECT %s FROM %s ORDER BY %s", st.reader.SelectList(), from, order)
	if st.unordered {
		q, order = fmt.Sprintf("SELECT %s FROM %s", st.reader.SelectList(), from), "query"
	}
	started := time.Now()
	phase := "open query"
	var queryTime, firstRowTime, flushTime time.Duration
	log.Info("oracle logminer snapshot starts reading an object", zap.String("table", st.owner+"."+st.table),
		zap.Uint64("scn", scn), zap.Bool("currentRead", asIs), zap.String("order", order))
	defer func() {
		fields := []zap.Field{
			zap.String("table", st.owner+"."+st.table), zap.String("phase", phase),
			zap.Int64("rowsRead", copied), zap.Duration("queryOpenTime", queryTime),
			zap.Duration("firstRowTime", firstRowTime), zap.Duration("flushTime", flushTime), zap.Duration("elapsed", time.Since(started)),
		}
		if readErr != nil && ctx.Err() == nil && queryCtx.Err() != nil {
			// the watch canceled it: a stall, never a stop of the process
			readErr = errors.ErrExternalSourceCapture.GenWithStackByArgs(fmt.Sprintf(
				"the snapshot read of %s.%s made no progress at the source for %s: %v", st.owner, st.table, stall, readErr))
		}
		if readErr != nil {
			log.Warn("oracle logminer snapshot object read failed", append(fields, zap.Error(readErr))...)
			if ctx.Err() == nil {
				readErr = &snapshotReadFailure{err: readErr}
			}
		} else {
			log.Info("oracle logminer snapshot object read completed", fields...)
		}
	}()
	rows, err := conn.QueryContext(queryCtx, q, args...)
	queryTime = time.Since(started)
	if err != nil {
		return 0, err
	}
	watch.progress()
	defer rows.Close()
	phase = "fetch rows"
	source := catalog + st.owner + "." + st.table
	var (
		batch      []externalsource.RowChange
		batchBytes int64
	)
	write := func() error {
		phase = "flush target"
		at := time.Now()
		err := watch.flush(func() error { return flush(batch) })
		flushTime += time.Since(at)
		if err == nil {
			phase = "fetch rows"
		}
		return err
	}
	for rows.Next() {
		watch.progress()
		if copied == 0 {
			firstRowTime = time.Since(started)
			log.Info("oracle logminer snapshot received the first row", zap.String("table", st.owner+"."+st.table), zap.Duration("elapsed", firstRowTime))
		}
		phase = "scan row"
		cols, err := st.reader.Scan(rows)
		if err != nil {
			if errors.ErrExternalSourceConvertValue.Equal(err) {
				return copied, errors.Annotatef(err, "snapshot of %s.%s, row %d in %s order", st.owner, st.table, copied+1, order)
			}
			return copied, err
		}
		batch = append(batch, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: cols})
		batchBytes += valueBytes(cols)
		copied++
		if int64(len(batch)) >= batchRows() || batchBytes >= snapshotBatchBytes {
			if err := write(); err != nil {
				return copied, err
			}
			batch, batchBytes = nil, 0
		}
		phase = "fetch rows"
	}
	if err := rows.Err(); err != nil {
		return copied, err
	}
	if len(batch) > 0 {
		if err := write(); err != nil {
			return copied, err
		}
	}
	phase = "complete"
	return copied, nil
}

func (st *snapshotTable) checkLong(ctx context.Context, conn *sql.Conn, asIs bool, from string, args []any) error {
	if st.reader.longColumn() == "" {
		return nil
	}
	if asIs {
		return errUnsupported(fmt.Sprintf("%s.%s: snapshot of LONG requires a fixed Flashback SCN", st.owner, st.table))
	}
	if err := st.reader.checkLong(ctx, conn, from, args...); err != nil {
		return errors.Annotatef(err, "validate LONG sizes in snapshot of %s.%s", st.owner, st.table)
	}
	return nil
}

func (st *snapshotTable) snapshotFrom(scn uint64, asIs, dameng bool) (string, []any) {
	if st.query != "" {
		// flashed back by its session (readAt)
		query := st.query
		if st.boundMarker != "" {
			query = strings.ReplaceAll(query, st.boundMarker, "1 = 1")
		}
		return "(" + query + ") VCDC_VIEW", nil
	}
	name := quoteOracle(st.owner) + "." + quoteOracle(st.table)
	if st.damengView || asIs {
		// DM8 cannot flash back a View. Redo is replayed from before this
		// snapshot, so changes committed while it is copied are refreshed.
		return name, nil
	}
	flashback, args := snapshotSCN(scn, dameng)
	return name + " AS OF SCN " + flashback, args
}

func snapshotSCN(scn uint64, dameng bool) (string, []any) {
	if dameng {
		return strconv.FormatUint(scn, 10), nil
	}
	return ":1", []any{scn}
}

// SelectExpr formats a column of an Oracle table as the text LogMiner writes
// in SQL_REDO under the session NLS settings of the miner. A number is read
// in the TM9 format, whose 64 characters hold its 38 significant digits:
// TO_CHAR without a format writes at most 40 characters and rounds the
// digits of a longer number.
func SelectExpr(name, dataType string) (string, error) {
	return selectExpr(name, dataType, false)
}

// DamengSelectExpr is SelectExpr for a column of a Dameng table, whose
// numbers are read by TO_CHAR without a format.
func DamengSelectExpr(name, dataType string) (string, error) {
	return selectExpr(name, dataType, true)
}

func selectExpr(name, dataType string, dameng bool) (string, error) {
	q := quoteOracle(name)
	switch t := strings.ToUpper(dataType); {
	case !dameng && (t == "NUMBER" || t == "FLOAT" || t == "INTEGER" || t == "INT" || t == "SMALLINT" ||
		t == "DECIMAL" || t == "NUMERIC"):
		return "TO_CHAR(" + q + ", 'TM9')", nil
	case t == "DATE":
		return "TO_CHAR(" + q + ", 'YYYY-MM-DD HH24:MI:SS')", nil
	case !dameng && oracleschema.PreserveZonedTimestamp(t):
		return "TRIM(TO_CHAR(" + q + `, 'SYYYY-MM-DD"T"HH24:MI:SS.FF9 TZH:TZM TZR'))`, nil
	case !dameng && oracleschema.UTCZonedTimestamp(t):
		if !strings.HasSuffix(t, " WITH LOCAL TIME ZONE") {
			return "TRIM(TO_CHAR(SYS_EXTRACT_UTC(" + q + "), 'SYYYY-MM-DD HH24:MI:SS.FF6'))", nil
		}
		return "TRIM(TO_CHAR(SYS_EXTRACT_UTC(" + q + " AT TIME ZONE '+00:00'), 'SYYYY-MM-DD HH24:MI:SS.FF6'))", nil
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "WITH TIME ZONE") && !strings.Contains(t, "LOCAL"),
		dameng && t == "DATETIME WITH TIME ZONE":
		return "TO_CHAR(" + q + ", 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')", nil
	case strings.HasPrefix(t, "TIMESTAMP"), dameng && (t == "DATETIME" || strings.HasPrefix(t, "DATETIME(")):
		// Dameng names TIMESTAMP DATETIME as well.
		return "TO_CHAR(" + q + ", 'YYYY-MM-DD HH24:MI:SS.FF9')", nil
	case t == "RAW" || t == "BINARY" || t == "VARBINARY":
		return "RAWTOHEX(" + q + ")", nil
	case t == "ROWID":
		return "ROWIDTOCHAR(" + q + ")", nil
	case t == "UROWID":
		return "CAST(" + q + " AS VARCHAR2(4000))", nil
	case t == "XMLTYPE" || t == "SYS.XMLTYPE":
		return "XMLSERIALIZE(CONTENT " + q + " AS CLOB)", nil
	case t == "BFILE":
		return q, nil
	case t == "LONG":
		return q, nil
	case dameng && t == "BIT":
		// Dameng has no TO_CHAR of a BIT.
		return "CAST(" + q + " AS INT)", nil
	case dameng && (t == "DOUBLE" || t == "REAL" || t == "FLOAT" || t == "DOUBLE PRECISION" ||
		t == "BINARY_DOUBLE" || t == "BINARY_FLOAT"):
		// Dameng's TO_CHAR overflows on large doubles, and a cast keeps
		// 16 digits; the driver reads the number and writes its shortest
		// exact text.
		return q, nil
	case t == "NUMBER" || t == "FLOAT" || t == "INTEGER" || t == "BINARY_FLOAT" || t == "BINARY_DOUBLE" ||
		t == "INT" || t == "BIGINT" || t == "SMALLINT" || t == "TINYINT" || t == "DECIMAL" ||
		t == "NUMERIC" || t == "DOUBLE" || t == "REAL" || t == "BIT" ||
		strings.HasPrefix(t, "INTERVAL"):
		return "TO_CHAR(" + q + ")", nil
	case t == "CHAR" || t == "VARCHAR2" || t == "NCHAR" || t == "NVARCHAR2" ||
		t == "VARCHAR" || t == "NVARCHAR" || t == "TEXT":
		return q, nil
	default:
		return "", fmt.Errorf("column %s has unsupported type %s", name, dataType)
	}
}

// spellColumn returns name as the dictionary spells it among names: the same
// name, its upper case, or the only name equal to it ignoring case. A View
// column aliased in quotes keeps its lower case ("chrg_no"), which the target
// key names in any case. Otherwise it is the upper case, as before.
func spellColumn(names []string, name string) string {
	upper := strings.ToUpper(name)
	if slices.Contains(names, name) {
		return name
	}
	if slices.Contains(names, upper) {
		return upper
	}
	found := ""
	for _, n := range names {
		if strings.EqualFold(n, name) {
			if found != "" {
				return upper
			}
			found = n
		}
	}
	if found != "" {
		return found
	}
	return upper
}

func quoteOracle(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

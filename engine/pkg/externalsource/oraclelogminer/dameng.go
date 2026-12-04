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

// TenSafe modified this file for TiBridge Community Edition.

package oraclelogminer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/damengdriver"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

const (
	damengPositionFile   = "dm-scn"
	damengSnapshotPrefix = "dm-snapshot:"
)

// ExportDamengCheckpoint binds an externally established committed boundary
// to redo preceding every transaction that can commit after that boundary.
func ExportDamengCheckpoint(scn, restart uint64) (externalsource.Checkpoint, error) {
	if restart == 0 || scn == 0 || restart > scn {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng handoff requires 0 < restart SCN <= committed SCN")
	}
	seq, err := CommitSeq(scn, heartbeatOrder)
	if err != nil {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(err.Error())
	}
	return externalsource.Checkpoint{Position: externalsource.Position{File: damengPositionFile, Offset: restart}, CommitSeq: seq}, nil
}

// DamengConfig captures a Dameng database through DBMS_LOGMNR. Dameng and
// Oracle emit the same SQL_REDO shapes and operation codes, so the transaction
// assembler and snapshot row reader are shared. The mining sessions and redo
// log discovery are database specific.
type DamengConfig struct {
	DB              *sql.DB
	Tables          []string
	Snapshot        []SnapshotTable
	Views           []string
	ViewDefinitions map[string]string
	StartSCN        uint64
	PollInterval    time.Duration
	MaxWindow       uint64
	Lag             time.Duration
	MaxTxnRows      int
	LOBMaxBytes     int64
	LOBTxnMaxBytes  int64
	IgnoreColumns   map[string][]string
	Progress        time.Duration
	SnapshotPacer   externalsource.SnapshotPacer
	// The ledger is mined with whole transactions, but never copied as business
	// data. Sites are hashes of explicitly authorized physical source identities.
	OriginTable string
	OriginSites []string
}

// RetryableDamengError reports connection failures that may be wrapped in a
// feed error by a catalog or LogMiner query. The supervisor must reopen every
// source session from the durable checkpoint after either driver error.
func RetryableDamengError(err error) bool {
	return errors.Is(err, driver.ErrBadConn) || damengdriver.IsRetryable(err)
}

// CheckDameng rejects settings that omit row images or the history required
// for a consistent snapshot. These settings are read from the running server,
// since changes to dm.ini may still be waiting for a restart.
func CheckDameng(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT PARA_NAME, PARA_VALUE FROM V$DM_INI
 WHERE PARA_NAME IN ('ARCH_INI', 'RLOG_APPEND_LOGIC', 'RLOG_LLOG_COMPRESS', 'ENABLE_FLASHBACK', 'COMPATIBLE_MODE')`)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read Dameng LogMiner settings")
	}
	defer rows.Close()
	settings := map[string]string{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "scan Dameng LogMiner setting")
		}
		settings[strings.ToUpper(key)] = strings.TrimSpace(value)
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read Dameng LogMiner settings")
	}
	for _, expected := range []struct{ name, value string }{
		{"ARCH_INI", "1"},
		{"RLOG_APPEND_LOGIC", "2"},
		{"RLOG_LLOG_COMPRESS", "0"},
		{"ENABLE_FLASHBACK", "1"},
		{"COMPATIBLE_MODE", "2"},
	} {
		if settings[expected.name] != expected.value {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("Dameng %s must be %s (running value %q)", expected.name, expected.value, settings[expected.name]))
		}
	}
	return nil
}

// CheckDamengTables verifies that tables with LOB columns can be read by key
// at commit and that the configured undo window is long enough for capture.
func CheckDamengTables(ctx context.Context, db *sql.DB, tables []string, ignoreColumns map[string][]string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check Dameng LOB tables")
	}
	defer conn.Close()
	lobs, err := describeLOBTables(ctx, conn, &Config{DB: db, Dameng: true, Tables: tables, ReadLOB: true, IgnoreColumns: ignoreColumns})
	if err != nil {
		return err
	}
	if len(lobs) == 0 {
		return nil
	}
	var retention string
	if err := conn.QueryRowContext(ctx, "SELECT PARA_VALUE FROM V$DM_INI WHERE PARA_NAME = 'UNDO_RETENTION'").Scan(&retention); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read Dameng UNDO_RETENTION")
	}
	seconds, err := strconv.ParseFloat(strings.TrimSpace(retention), 64)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse Dameng UNDO_RETENTION")
	}
	if seconds < 600 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("Dameng tables with LOB columns need UNDO_RETENTION of at least 600 seconds (running value %s); it must exceed archive and capture lag", retention))
	}
	return nil
}

// PrepareDamengSnapshot records the point in time of an initial copy before
// any target row is written. Redo is replayed from the first change of the
// oldest transaction open at the snapshot SCN (damengRestart).
func PrepareDamengSnapshot(ctx context.Context, db *sql.DB, tables []string) (externalsource.Checkpoint, error) {
	first, scn, err := damengRestart(ctx, db)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	for _, table := range tables {
		owner, name, err := SplitTable(table)
		if err != nil {
			return externalsource.Checkpoint{}, err
		}
		query := fmt.Sprintf("SELECT COUNT(*) FROM %s.%s AS OF SCN %d WHERE ROWNUM = 1", quoteOracle(owner), quoteOracle(name), scn)
		var count int
		if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil {
			return externalsource.Checkpoint{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Dameng snapshot at SCN")
		}
	}
	seq, err := CommitSeq(scn, 0)
	if err != nil {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceFeed.GenWithStackByArgs(err.Error())
	}
	return externalsource.Checkpoint{
		Position:  externalsource.Position{File: damengSnapshotPrefix + strconv.FormatUint(first, 10), Offset: scn},
		CommitSeq: seq,
	}, nil
}

// damengWritingTransactions finds the first LSN of the open transactions
// that wrote: V$TRX.START_LSN precedes their first change.
const damengWritingTransactions = `SELECT MIN(START_LSN) FROM V$TRX
WHERE START_LSN > 0 AND (INS_CNT + DEL_CNT + UPD_CNT + UPD_INS_CNT > 0 OR N_PAGES > 0)`

// damengArchiveWait bounds the wait for the archive to reach the LSN of the
// redo flushed when the open transactions were read.
const damengArchiveWait = time.Minute

// damengRestart returns the snapshot SCN and the SCN redo is replayed from:
// the first change of every transaction open at the snapshot SCN, and no
// earlier than needed. The order of the reads makes it safe: a transaction
// that writes after the first read starts no earlier than it; one that wrote
// before the open transactions are read is among them, or committed before
// the redo flushed then, which the snapshot SCN covers. Without access to
// V$TRX or V$RLOG it replays from the oldest archive.
func damengRestart(ctx context.Context, db *sql.DB) (restart, scn uint64, err error) {
	var oldest sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG").Scan(&oldest); err != nil {
		return 0, 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "find Dameng restart SCN")
	}
	before, err := damengCurrentSCN(ctx, db)
	if err != nil {
		return 0, 0, err
	}
	restart = before
	var open, flushed sql.NullInt64
	err = db.QueryRowContext(ctx, damengWritingTransactions).Scan(&open)
	if err == nil {
		err = db.QueryRowContext(ctx, "SELECT CUR_LSN FROM V$RLOG").Scan(&flushed)
	}
	if err != nil {
		log.Warn("dameng snapshot cannot read open transactions; replaying from the oldest archive",
			zap.Error(err))
		restart, flushed = uint64(oldest.Int64), sql.NullInt64{}
	} else if open.Valid && uint64(open.Int64) < restart {
		restart = uint64(open.Int64)
	}
	deadline := time.Now().Add(damengArchiveWait)
	for {
		current, err := damengCurrentSCN(ctx, db)
		if err != nil {
			return 0, 0, err
		}
		if !flushed.Valid || current >= uint64(flushed.Int64) {
			scn = current - 1
			break
		}
		if time.Now().After(deadline) {
			return 0, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
				"Dameng archive reached LSN %d, not the flushed LSN %d, in %s", current, flushed.Int64, damengArchiveWait))
		}
		if err := sleep(ctx, 200*time.Millisecond); err != nil {
			return 0, 0, err
		}
	}
	if scn < 1 {
		return 0, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs("Dameng has no usable archived SCN")
	}
	if !oldest.Valid || oldest.Int64 == 0 || uint64(oldest.Int64) > scn {
		return 0, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs("Dameng has no archive covering the snapshot SCN")
	}
	if restart < uint64(oldest.Int64) {
		return 0, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
			"a Dameng transaction open since LSN %d started before the oldest archive (LSN %d)", restart, oldest.Int64))
	}
	log.Info("dameng snapshot restart point", zap.Uint64("snapshotSCN", scn), zap.Uint64("restartSCN", restart),
		zap.Int64("oldestArchive", oldest.Int64))
	return min(restart, scn), scn, nil
}

func damengCurrentSCN(ctx context.Context, db *sql.DB) (uint64, error) {
	var scn sql.NullInt64
	err := db.QueryRowContext(ctx, "SELECT MAX(CLSN) FROM V$ARCH_FILE").Scan(&scn)
	if err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Dameng current SCN")
	}
	if !scn.Valid || scn.Int64 <= 0 {
		return 0, errors.ErrExternalSourceFeed.GenWithStackByArgs("Dameng has no active archive; enable ARCH_INI and local archiving")
	}
	return uint64(scn.Int64), nil
}

// The shared snapshot reader persists its batching mode in the position.
// Preserve that suffix for resumed batches, but parse only the native restart
// SCN here. Unknown modes cannot safely reproduce the same batch sequence.
func damengSnapshotRestart(p externalsource.Position) (uint64, error) {
	rest, found := strings.CutPrefix(p.File, damengSnapshotPrefix)
	restart, err := strconv.ParseUint(strings.TrimSuffix(rest, snapshotUncounted), 10, 64)
	if !found || err != nil || restart == 0 || p.Offset == 0 || restart > p.Offset {
		return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid Dameng snapshot checkpoint")
	}
	return restart, nil
}

// RunDameng copies a prepared snapshot, then mines committed changes in SCN
// order. The checkpoint retains the first change of every open transaction.
func RunDameng(ctx context.Context, cfg DamengConfig, start externalsource.Checkpoint, sink externalsource.TxnSink) error {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.MaxWindow == 0 {
		cfg.MaxWindow = 200000
	}
	if len(cfg.Tables) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Dameng LogMiner needs at least one tracked table")
	}
	dmAssembler, err := newDamengAssembler(cfg)
	if err != nil {
		return err
	}
	asm := dmAssembler.assembler
	defer func() { asm.close() }()
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "open Dameng mining session")
	}
	defer conn.Close()
	if err := SetSessionFormats(ctx, conn); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "set Dameng mining session formats")
	}
	lobConn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "open Dameng LOB session")
	}
	defer lobConn.Close()
	if err := SetSessionFormats(ctx, lobConn); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "set Dameng LOB session formats")
	}
	lobCfg := &Config{
		DB: cfg.DB, Dameng: true, Tables: cfg.Tables, ReadLOB: true,
		IgnoreColumns: cfg.IgnoreColumns, LOBMaxBytes: cfg.LOBMaxBytes,
	}
	lobs, err := describeLOBTables(ctx, lobConn, lobCfg)
	if err != nil {
		return err
	}
	maxLOBTxn := cfg.LOBTxnMaxBytes
	if maxLOBTxn <= 0 {
		maxLOBTxn = DefaultLOBTxnMaxBytes
	}
	reader := &lobReader{conn: lobConn, tables: lobs, dameng: true, maxTxn: maxLOBTxn}
	var lo, snapshotSCN uint64
	var inSnapshot bool
	switch {
	case strings.HasPrefix(start.Position.File, damengSnapshotPrefix):
		inSnapshot = true
		snapshotSCN = start.Position.Offset
		lo, err = damengSnapshotRestart(start.Position)
		if err != nil {
			return err
		}
		m := &miner{
			cfg: Config{
				DB: cfg.DB, Dameng: true, Tables: cfg.Tables, Snapshot: cfg.Snapshot, Views: cfg.Views,
				LOBMaxBytes: cfg.LOBMaxBytes, Progress: cfg.Progress, SnapshotPacer: cfg.SnapshotPacer,
			},
			snapshotFile: start.Position.File, snapshotSeq: start.CommitSeq,
		}
		if err := m.snapshot(ctx, cfg.DB, snapshotSCN, false, sink); err != nil {
			return err
		}
		seq, _ := CommitSeq(snapshotSCN, heartbeatOrder)
		if _, err := sink.Apply(ctx, &externalsource.Txn{
			CommitSeq: seq,
			Position:  externalsource.Position{File: damengPositionFile, Offset: lo},
		}); err != nil {
			return err
		}
	case !start.Position.IsZero():
		if start.Position.File != damengPositionFile {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("checkpoint is not from the Dameng source")
		}
		lo = start.Position.Offset
	case cfg.StartSCN != 0:
		lo = cfg.StartSCN
	default:
		lo, err = damengCurrentSCN(ctx, cfg.DB)
		if err != nil {
			return err
		}
	}
	asm.lobs = lobs
	if inSnapshot {
		asm.covered, _ = CommitSeq(snapshotSCN, heartbeatOrder)
	} else {
		asm.covered = start.CommitSeq
	}
	log.Info("dameng logminer capture started", zap.Uint64("startSCN", lo), zap.Strings("tables", cfg.Tables))
	clock := &scnClock{lag: cfg.Lag}
	var lastHeartbeat time.Time
	var lastViewCheck time.Time
	var pendingHeartbeat *externalsource.Txn
	rebuildFrom := lo
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		if pendingHeartbeat != nil && time.Since(lastHeartbeat) >= time.Second {
			if _, err := sink.Apply(ctx, pendingHeartbeat); err != nil {
				return err
			}
			pendingHeartbeat, lastHeartbeat = nil, time.Now()
		}
		if len(cfg.ViewDefinitions) != 0 && time.Since(lastViewCheck) >= 30*time.Second {
			if err := checkDamengViewDefinitions(ctx, cfg.DB, cfg.ViewDefinitions); err != nil {
				return err
			}
			lastViewCheck = time.Now()
		}
		current, err := damengCurrentSCN(ctx, cfg.DB)
		if err != nil {
			return err
		}
		if current <= lo {
			if err := sleep(ctx, cfg.PollInterval); err != nil {
				return nil
			}
			continue
		}
		now := time.Now()
		clock.observe(now, current-1)
		hi := min(clock.safe(now), current-1, lo+cfg.MaxWindow-1)
		if hi < lo {
			if err := sleep(ctx, cfg.PollInterval); err != nil {
				return nil
			}
			continue
		}
		logs, covered, err := damengLogs(ctx, conn, rebuildFrom, hi)
		if err != nil {
			return err
		}
		if covered < lo {
			if err := sleep(ctx, cfg.PollInterval); err != nil {
				return nil
			}
			continue
		}
		hi = min(hi, covered)
		emitted := 0
		apply := func(txns []*externalsource.Txn) error {
			for _, txn := range txns {
				if txn.CommitSeq <= asm.covered {
					continue
				}
				txn.Position.File = damengPositionFile
				if len(lobs) != 0 && txn.CommitSeq > sink.Watermark().CommitSeq {
					if err := reader.complete(ctx, txn); err != nil {
						return err
					}
				}
				if _, err := sink.Apply(ctx, txn); err != nil {
					return err
				}
				emitted++
			}
			return nil
		}
		if err := mineDamengRows(ctx, conn, logs, rebuildFrom, hi, func(r minedRow) error {
			txns, err := dmAssembler.add(r)
			if err != nil {
				return err
			}
			return apply(txns)
		}); err != nil {
			return err
		}
		txns, err := asm.flush()
		if err != nil {
			return err
		}
		if err := apply(txns); err != nil {
			return err
		}
		pendingHeartbeat, err = asm.heartbeat(hi)
		if err != nil {
			return err
		}
		pendingHeartbeat.Position.File = damengPositionFile
		if emitted != 0 || time.Since(lastHeartbeat) >= time.Second {
			if _, err := sink.Apply(ctx, pendingHeartbeat); err != nil {
				return err
			}
			pendingHeartbeat, lastHeartbeat = nil, time.Now()
		}
		// DM marks the original DML as rolled back only when the mining
		// interval also contains the later savepoint rollback. An open row
		// decoded in an earlier window cannot be kept unchanged until COMMIT.
		// Rebuild open transactions from their safe floor, using the new upper
		// bound; covered commits retain their ordinal but are never reapplied.
		// lo advances independently so a long transaction cannot pin MaxWindow.
		rebuildFrom = asm.restartSCN(hi + 1)
		coveredSeq, err := CommitSeq(hi, heartbeatOrder)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "advance Dameng mining window")
		}
		coveredSeq = max(coveredSeq, asm.covered)
		asm.close()
		dmAssembler, err = newDamengAssembler(cfg)
		if err != nil {
			return err
		}
		asm = dmAssembler.assembler
		asm.lobs, asm.covered = lobs, coveredSeq
		lo = hi + 1
	}
}

func checkDamengViewDefinitions(ctx context.Context, db *sql.DB, definitions map[string]string) error {
	for source, want := range definitions {
		owner, name, err := SplitTable(source)
		if err != nil {
			return err
		}
		var current string
		err = db.QueryRowContext(ctx, "SELECT TEXT FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2", owner, name).Scan(&current)
		if err == sql.ErrNoRows || err == nil && current != want {
			return errSchema("View " + source + " was replaced or dropped")
		}
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "read Dameng View "+source+" definition")
		}
	}
	return nil
}

type damengLog struct {
	name        string
	first, last uint64
}

// damengLogs verifies that every SCN in the selected interval is covered by
// the archives. A missing file is fatal rather than silently advancing the
// checkpoint over a gap.
func damengLogs(ctx context.Context, conn *sql.Conn, lo, hi uint64) ([]damengLog, uint64, error) {
	rows, err := conn.QueryContext(ctx, `SELECT NAME, FIRST_CHANGE#, NEXT_CHANGE# FROM V$ARCHIVED_LOG
 WHERE NEXT_CHANGE# >= :1 AND FIRST_CHANGE# <= :2 ORDER BY FIRST_CHANGE#`, lo, hi)
	if err != nil {
		return nil, 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "list Dameng archive logs")
	}
	defer rows.Close()
	var logs []damengLog
	covered := lo - 1
	for rows.Next() {
		var l damengLog
		if err := rows.Scan(&l.name, &l.first, &l.last); err != nil {
			return nil, 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "scan Dameng archive log")
		}
		if l.last < l.first {
			return nil, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs(
				fmt.Sprintf("Dameng archive %s has invalid SCN range [%d,%d]", l.name, l.first, l.last))
		}
		if l.first > covered+1 {
			return nil, 0, errors.ErrExternalSourceFeed.GenWithStackByArgs(
				fmt.Sprintf("Dameng archive gap at SCN %d; restore the missing log before resuming", covered+1))
		}
		// In DM8 NEXT_CHANGE# is the maximum LSN in this archive. The next
		// archive may start there or at its successor; a larger jump is a gap.
		covered = max(covered, l.last)
		logs = append(logs, l)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Dameng archive logs")
	}
	return logs, covered, nil
}

// Origin-aware capture must see rolled-back marker records before normal DML
// filtering. Otherwise a savepoint rollback can make remote writes look local.
func mineDamengRows(ctx context.Context, conn *sql.Conn, logs []damengLog, lo, hi uint64, fn func(minedRow) error) error {
	for i, l := range logs {
		option := 3 // DBMS_LOGMNR.ADDFILE
		if i == 0 {
			option = 1 // DBMS_LOGMNR."NEW" is a quoted identifier in DM8.
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf("BEGIN DBMS_LOGMNR.ADD_LOGFILE(:1, OPTIONS=>%d); END;", option), l.name); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "add Dameng archive log")
		}
	}
	if _, err := conn.ExecContext(ctx, `BEGIN DBMS_LOGMNR.START_LOGMNR(
  STARTSCN=>:1, ENDSCN=>:2, OPTIONS=>DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.NO_ROWID_IN_STMT); END;`, lo, hi); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "start Dameng LogMiner")
	}
	defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "BEGIN DBMS_LOGMNR.END_LOGMNR(); END;") }()
	rows, err := conn.QueryContext(ctx, `SELECT SCN, NVL(THREAD#, 0), OPERATION_CODE, NVL(RAWTOHEX(XID), ' '),
       NVL(SEG_OWNER, ' '), NVL(TABLE_NAME, ' '), NVL(CSF, 0), NVL(SQL_REDO, ' '),
       TO_CHAR(TIMESTAMP, 'YYYY-MM-DD HH24:MI:SS'), NVL(ROLL_BACK, 0), NVL(ROW_ID, ' ')
  FROM V$LOGMNR_CONTENTS
 WHERE SCN BETWEEN :1 AND :2 AND OPERATION_CODE IN (1, 2, 3, 5, 6, 7, 9, 10, 11, 28, 29, 36, 255)
 ORDER BY SCN, THREAD#, RS_ID, SSN`, lo, hi)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "query Dameng LogMiner contents")
	}
	defer rows.Close()
	for rows.Next() {
		var r minedRow
		var csf, rollback int
		if err := rows.Scan(&r.SCN, &r.Thread, &r.Op, &r.XID, &r.Owner, &r.Table,
			&csf, &r.Redo, &r.Timestamp, &rollback, &r.RowID); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "scan Dameng LogMiner row")
		}
		r.CSF, r.Rollback = csf != 0, rollback != 0
		if err := fn(r); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read Dameng LogMiner contents")
	}
	return nil
}

// keepDamengRow normalizes DM8's ROLL_BACK column before rows reach the
// Oracle-compatible transaction assembler. DM8 marks the original DML of a
// rolled-back change with ROLL_BACK=1; it does not emit an inverse DML that
// needs to match the original by ROWID. Its operation 36 has ROLL_BACK=0 for
// rollback to a savepoint and 1 for a full transaction rollback.
func keepDamengRow(r minedRow) bool {
	if r.Rollback && (r.Op == opInsert || r.Op == opUpdate || r.Op == opDelete) {
		return false
	}
	return r.Op != opRollback || r.Rollback
}

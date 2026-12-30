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

// Package postgreslogical captures the changes of PostgreSQL tables with
// logical replication: the built-in pgoutput plugin sends the committed
// transactions of a publication, in commit order, through a replication slot
// that keeps the WAL until the applier confirms it.
package postgreslogical

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// Checkpoint positions: "lsn" is where streaming resumes, the end of the
// last transaction applied; "snapshot" is an initial snapshot in progress,
// whose offset is the consistent point of the slot that streaming starts at
// afterwards.
const (
	positionFile         = "lsn"
	snapshotPositionFile = "snapshot"
)

func lsnPosition(lsn pglogrepl.LSN) externalsource.Position {
	return externalsource.Position{File: positionFile, Offset: uint64(lsn)}
}

// SnapshotPosition is the checkpoint position of a snapshot that streams
// from lsn afterwards.
func SnapshotPosition(lsn pglogrepl.LSN) externalsource.Position {
	return externalsource.Position{File: snapshotPositionFile, Offset: uint64(lsn)}
}

// StreamPosition is the checkpoint position of streaming from lsn.
func StreamPosition(lsn pglogrepl.LSN) externalsource.Position { return lsnPosition(lsn) }

func errPositionLost(msg string) error { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errUnsupported(msg string) error  { return errors.ErrExternalSourceFeed.GenWithStackByArgs(msg) }
func errSchema(msg string) error       { return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(msg) }

// ClassifyError marks missing relations separately so recovery can wait for
// a replacement under the same name. Connection errors remain retryable.
func ClassifyError(err error) error {
	var pe *pgconn.PgError
	if err == nil || !errors.As(err, &pe) {
		return err
	}
	switch pe.Code {
	case "28000", "28P01", "3D000", "42501", "42703", "42704", "55000":
		// authentication, missing database, missing privileges, missing
		// columns, publications or slots, wal_level below logical
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err,
			"the PostgreSQL user cannot run the capture: "+pe.Message)
	case "42P01":
		return errors.WrapError(errors.ErrExternalSourceObjectMissing, err,
			"a captured PostgreSQL relation does not exist: "+pe.Message)
	}
	return err
}

// Config configures a logical replication source.
type Config struct {
	LiveJoin *LiveJoin
	// ConsistentSnapshot imports one exported snapshot for every initial object.
	ConsistentSnapshot bool
	// SnapshotStartTimeout bounds DDL guards, export/import and reader setup,
	// not the subsequent copy, reconciliation or streaming. Zero disables it.
	SnapshotStartTimeout time.Duration
	// ResumeSnapshot reconciles an interrupted initial copy against the new
	// exported snapshot. It must emit only snapshot transactions after markerSeq
	// and below marker.Offset, drain and verify all targets before returning.
	// The coordinator keeps the export alive and streams concurrent WAL into
	// its spool; only successful reconciliation may publish the new log boundary.
	ResumeSnapshot SnapshotRecovery
	// SnapshotWorkers reads independent initial jobs on sessions importing
	// the same exported snapshot. Zero/one is serial; at most eight are allowed.
	SnapshotWorkers int
	// SnapshotSlices splits eligible tables/Views into at most this many
	// ranges within the imported snapshot. Zero/one keeps whole objects.
	SnapshotSlices int
	// PlanViewSnapshot proves and plans integer output ranges in a private
	// connection importing the supplied snapshot. Nil leaves Views whole.
	PlanViewSnapshot func(context.Context, string, Table, int) (*SnapshotValuePartition, string, error)
	// PrepareViewSnapshotQueries supplies proven full-result queries before
	// the first marker. Interrupted copies use ResumeSnapshot instead.
	PrepareViewSnapshotQueries SnapshotViewQueryFactory
	snapshotViewQueries        map[uint32]SnapshotViewQuery
	snapshotJobs               []snapshotJob
	snapshotRange              *snapshotBlockRange
	viewSnapshotRange          *snapshotValueRange
	consistentRead             bool

	// DDLPrefix enables transactional logical messages for ordered DDL. The
	// planner uses retained message contents and the last durable catalog, not
	// current SQL metadata. VerifyDDL checks the bound event producer, without
	// comparing today's table membership to a possibly older WAL position.
	DDLPrefix  string
	PrepareDDL func(context.Context, *externalsource.Txn, [][]byte) (*DDLPlan, error)
	VerifyDDL  func(context.Context) error
	// CommonRelations enables the strict public protocol: exact catalog names,
	// pinned column layouts, bounded whole transactions and no WAL-end guessing.
	CommonRelations                                  map[uint32][]Column
	MaxTxnRows                                       int
	MaxTxnBytes                                      int64
	ConsistentSnapshotDir, ConsistentSnapshotBinding string
	ConsistentSnapshotMaxBytes                       int64
	// CompleteTxnBytes and MaxTxnRows bound a whole shared transaction before publication; zero keeps existing behavior.
	CompleteTxnBytes int
	// ValidateRelation checks the fixed producer schema before any row decoding.
	ValidateRelation func(*pglogrepl.RelationMessage, map[uint32]uint32) error
	// Stream replaces incremental capture, preserving the private snapshot.
	Stream func(context.Context, externalsource.Checkpoint, externalsource.TxnSink) error
	// Conn connects to the database of the tables; Run adds replication
	// = database for the replication connection.
	Conn *pgconn.Config
	// Database is the database of the tables, the first part of the source
	// table names.
	Database string
	// RowKeyTables are the tables, as SourceName names them, whose targets
	// are keyed by externalsource.RowKeyColumn: the snapshot copies them in
	// an exported snapshot, at a gate kept in Gates, and the stream skips
	// their changes up to it (exportSnapshot).
	RowKeyTables map[string]bool
	Gates        externalsource.RowKeyGates
	gates        *gates
	Slot         string
	Publication  string
	// Tables are the captured tables, as Setup resolved them.
	Tables []Table
	// Snapshot are the relations the initial snapshot copies, such as the
	// Views of a View applier; empty copies Tables.
	Snapshot []Table
	// Views must keep their definitions: streaming stops when one of them
	// is replaced or dropped.
	Views []View
	// Files are the files of the tables at the snapshot (TableFiles), when
	// the server does not publish TRUNCATE: streaming stops when one of them
	// changed.
	Files map[uint32]uint32
	// StatusInterval is how often the applied position is confirmed to the
	// server, which then keeps no older WAL for the slot.
	StatusInterval time.Duration
	// ReceiveTimeout fails a replication connection that stays silent,
	// although the server sends keepalives in every wal_sender_timeout.
	ReceiveTimeout time.Duration
	// SnapshotBatchRows is the number of rows of one snapshot transaction.
	SnapshotBatchRows int
	// Progress is how often the snapshot logs how far it got; 0 disables it.
	Progress time.Duration
	// SnapshotPacer spaces batches and objects in the serial snapshot queue.
	SnapshotPacer externalsource.SnapshotPacer
	// LargeObjects names, by the source table of a row (DB.SCHEMA.TABLE),
	// the columns that hold OIDs of large objects, whose contents are read
	// and replicated instead.
	LargeObjects map[string]map[string]bool
	// LOBMaxBytes bounds a large object, and LOBTxnMaxBytes the large
	// objects read for one transaction: a larger one stops the applier.
	LOBMaxBytes, LOBTxnMaxBytes int64
}

// SnapshotRecovery repairs an eligible target against a replacement snapshot
// without acknowledging its WAL boundary before complete durable verification.
type SnapshotRecovery func(ctx context.Context, snapshotID string, marker externalsource.Position, markerSeq uint64) error

// persisted is implemented by a sink that knows which checkpoint is durable.
// The server drops the WAL of every position it is told about, so only a
// durable position may be confirmed: a restart resumes from the checkpoint,
// and the slot must still hold everything after it.
type persisted interface {
	Persisted() externalsource.Checkpoint
}

// Run copies the tables when start is a snapshot position, then streams the
// changes of the publication from the slot until ctx is done or an error
// occurs.
func Run(ctx context.Context, cfg Config, start externalsource.Checkpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if cfg.SnapshotStartTimeout < 0 || cfg.SnapshotStartTimeout > 24*time.Hour {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("PostgreSQL snapshot start timeout must be between 0 and 24h")
	}
	if cfg.PrepareViewSnapshotQueries != nil && (!cfg.ConsistentSnapshot || cfg.Stream != nil) {
		return errUnsupported("prepared View snapshot queries require a dedicated consistent snapshot")
	}
	if start.Position.File == consistentSnapshotFile && (!cfg.ConsistentSnapshot || cfg.ResumeSnapshot == nil || cfg.Stream != nil) {
		return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("interrupted PostgreSQL exported snapshot cannot be restored; reset the target and checkpoint together before restarting"))
	}
	if cfg.SnapshotWorkers < 0 || cfg.SnapshotWorkers > 8 || cfg.SnapshotWorkers > 1 && (!cfg.ConsistentSnapshot || cfg.Stream != nil) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("PostgreSQL snapshot workers must be between 1 and 8 and parallel reads require a dedicated consistent snapshot")
	}
	if cfg.SnapshotSlices < 0 || cfg.SnapshotSlices > 128 || cfg.SnapshotSlices > 1 && cfg.SnapshotWorkers < 2 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("snapshot slices must be between 0 and 128; above 1 requires parallel consistent snapshot workers")
	}
	if err := cfg.validateDDL(); err != nil {
		return err
	}
	if cfg.DDLPrefix != "" {
		// Validate the source event producer before even a retained snapshot
		// prefix can become public. Streaming checks it again after the copy.
		if err := cfg.VerifyDDL(ctx); err != nil {
			return err
		}
	}
	if cfg.Stream != nil && start.Position.File == positionFile {
		return cfg.Stream(ctx, start, sink)
	}
	if cfg.StatusInterval <= 0 {
		cfg.StatusInterval = 10 * time.Second
	}
	if cfg.ReceiveTimeout <= 0 {
		cfg.ReceiveTimeout = 5 * time.Minute
	}
	if cfg.SnapshotBatchRows <= 0 {
		cfg.SnapshotBatchRows = 1000
	}
	if cfg.LOBMaxBytes <= 0 {
		cfg.LOBMaxBytes = DefaultLOBMaxBytes
	}
	if cfg.LOBTxnMaxBytes <= 0 {
		cfg.LOBTxnMaxBytes = DefaultLOBTxnMaxBytes
	}
	durable, ok := sink.(persisted)
	if !ok {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the logical replication sink cannot tell its durable checkpoint")
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg.Conn)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	baseTypes, err := DomainBaseTypes(ctx, conn)
	if err != nil {
		return err
	}

	if err := cfg.loadGates(ctx); err != nil {
		return err
	}
	var startLSN pglogrepl.LSN
	switch start.Position.File {
	case consistentSnapshotFile, snapshotPositionFile:
		startLSN = pglogrepl.LSN(start.Position.Offset)
		if cfg.ConsistentSnapshot {
			return runConsistentSnapshot(ctx, cfg, conn, baseTypes, start, sink, durable)
		}
		var err error
		if cfg.CommonRelations != nil {
			// Never publish even a full-copy prefix after the slot has lost its
			// required WAL or another consumer has advanced it.
			if err := checkSlot(ctx, conn, cfg.Slot, startLSN); err != nil {
				return err
			}
			err = replayCommonSnapshot(ctx, cfg, start, sink)
		} else {
			err = snapshot(ctx, conn, cfg, baseTypes, start.CommitSeq, startLSN, sink)
		}
		if err != nil {
			return err
		}
		// Every transaction that commits after the consistent point ends
		// after it; the snapshot rows sort below.
		if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: uint64(startLSN), Position: lsnPosition(startLSN)}); err != nil {
			return err
		}
	case positionFile:
		startLSN = pglogrepl.LSN(start.Position.Offset)
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("checkpoint position %s was not written by the PostgreSQL source", start.Position))
	}
	if cfg.Stream != nil {
		// The shared stream validates through its own short-lived connections.
		// Do not retain one idle snapshot session per consumer for its lifetime.
		conn.Close(context.WithoutCancel(ctx))
		return cfg.Stream(ctx, externalsource.Checkpoint{Position: lsnPosition(startLSN), CommitSeq: uint64(startLSN)}, sink)
	}
	return stream(ctx, cfg, conn, baseTypes, startLSN, sink, durable, nil)
}

// tableCheckInterval is how often streaming checks that the captured tables
// are still in the publication.
const tableCheckInterval = 30 * time.Second

// stream replicates from startLSN. catalog is a regular connection to the
// database.
func stream(ctx context.Context, cfg Config, catalog *pgconn.PgConn, baseTypes map[uint32]uint32, startLSN pglogrepl.LSN,
	sink externalsource.TxnSink, durable persisted, spool *snapshotWAL,
) error {
	replCfg := cfg.Conn.Copy()
	replCfg.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, replCfg)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := checkSlot(ctx, conn, cfg.Slot, startLSN); err != nil {
		return err
	}
	if cfg.DDLPrefix != "" {
		if err := cfg.VerifyDDL(ctx); err != nil {
			return err
		}
	}
	args := []string{"proto_version '1'", "publication_names '" + cfg.Publication + "'"}
	if cfg.DDLPrefix != "" {
		args = append(args, "messages 'true'")
	}
	// Slot and publication names are lower case letters, digits and
	// underscores (ValidName), which the commands take as they are.
	if err := pglogrepl.StartReplication(ctx, conn, cfg.Slot, startLSN, pglogrepl.StartReplicationOptions{
		PluginArgs: args,
	}); err != nil {
		return err
	}
	names := make([]string, len(cfg.Tables))
	for i, t := range cfg.Tables {
		names[i] = t.String()
	}
	log.Info("postgres logical replication started", zap.String("slot", cfg.Slot), zap.String("publication", cfg.Publication),
		zap.Stringer("startLSN", startLSN), zap.Strings("tables", names))

	receive := conn.ReceiveMessage
	if spool != nil {
		retained, err := spool.capture(ctx, conn, catalog, cfg, startLSN)
		if err != nil {
			return err
		}
		if retained {
			// The permanent slot still owns all WAL after the snapshot. Reopen
			// at its durable boundary if the bounded local spool filled up.
			conn.Close(context.WithoutCancel(ctx))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-spool.ready:
				return stream(ctx, cfg, catalog, baseTypes, startLSN, sink, durable, nil)
			}
		}
		log.Info("postgres snapshot checkpoint persisted, replaying buffered WAL before live replication",
			zap.String("slot", cfg.Slot), zap.Stringer("startLSN", startLSN), zap.Int64("spoolBytes", spool.remaining))
		receive = func(ctx context.Context) (pgproto3.BackendMessage, error) {
			if spool.remaining > 0 {
				return spool.next()
			}
			return conn.ReceiveMessage(ctx)
		}
	}

	asm := newAssembler(cfg.Database, cfg.Tables, baseTypes, startLSN)
	asm.expected, asm.maxRows, asm.maxBytes = cfg.CommonRelations, cfg.MaxTxnRows, cfg.MaxTxnBytes
	asm.ddlPrefix = cfg.DDLPrefix
	asm.completeBytes = cfg.CompleteTxnBytes
	asm.validateRelation = cfg.ValidateRelation
	var live *liveStream
	if cfg.LiveJoin != nil {
		asm.ignored = make(map[uint32]uint64)
		joinCtx, stop := context.WithCancel(ctx)
		live, err = newLiveStream(joinCtx, &cfg, asm)
		if err != nil {
			stop()
			return err
		}
		defer func() {
			stop()
			if live.done != nil {
				<-live.done
			}
		}()
		if live.config.Worker != "" {
			cfg.StatusInterval = min(cfg.StatusInterval, time.Second)
		} else {
			asm.firstChange = func(oid uint32) error { return live.firstChange(&cfg, asm, oid) }
		}
	}
	var (
		confirmed     pglogrepl.LSN
		nextStatus    time.Time
		nextCheck     = time.Now().Add(tableCheckInterval)
		lastReceive   = time.Now()
		lastHeartbeat time.Time
		transactions  int
		// heldSince is when the sink began to hold transactions it has
		// not applied, as a View sink holds a group of them
		heldSince time.Time
		heldSeq   uint64
	)
	// tick hands the sink a transaction without rows at the end of the last
	// one, so that it applies those it holds a flushDelay after it took the
	// first, however many more come.
	tick := func() error {
		if asm.txn != nil {
			return nil
		}
		if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: uint64(asm.lastEnd), Position: lsnPosition(asm.lastEnd)}); err != nil {
			return err
		}
		if sink.Watermark().CommitSeq >= heldSeq {
			heldSince = time.Time{}
		} else {
			// it holds them still, as the refreshes it paces: again later
			heldSince = time.Now()
		}
		return nil
	}
	defer func() {
		log.Info("postgres logical replication stopped", zap.Stringer("lastEnd", asm.lastEnd), zap.Int("transactions", transactions))
	}()
	// sendStatus confirms the durable position. The server sends nothing
	// while there is no change to send and the client keeps replying, so a
	// status sent after a silent interval asks for a keepalive back: it
	// proves the connection alive, and moves the checkpoint over idle WAL.
	sendStatus := func(replyRequested bool) error {
		// Only a durable streaming position is confirmed; a checkpoint still
		// inside the snapshot confirms nothing.
		if p := durable.Persisted().Position; p.File == positionFile && pglogrepl.LSN(p.Offset) > confirmed {
			confirmed = pglogrepl.LSN(p.Offset)
		}
		if confirmed == 0 {
			confirmed = startLSN
		}
		nextStatus = time.Now().Add(cfg.StatusInterval)
		return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: confirmed, WALFlushPosition: confirmed, WALApplyPosition: confirmed,
			ReplyRequested: replyRequested,
		})
	}
	if err := sendStatus(false); err != nil {
		return err
	}
	for {
		if !time.Now().Before(nextStatus) {
			if err := sendStatus(time.Since(lastReceive) >= cfg.StatusInterval); err != nil {
				return err
			}
		}
		if !time.Now().Before(nextCheck) {
			if err := verifyStreamingTables(ctx, catalog, cfg); err != nil {
				return err
			}
			nextCheck = time.Now().Add(tableCheckInterval)
		}
		deadline, ticking := nextStatus, false
		if live != nil && asm.txn == nil {
			if err := live.tick(&cfg, asm, durable); err != nil {
				return err
			}
			if live.next.Before(deadline) {
				deadline = live.next
			}
		}
		if !heldSince.IsZero() && asm.txn == nil {
			if due := heldSince.Add(flushDelay); due.Before(deadline) {
				deadline, ticking = due, true
			}
		}
		if ticking && !deadline.After(time.Now()) {
			// due already: the messages that keep coming do not put it off
			if err := tick(); err != nil {
				return err
			}
			continue
		}
		rctx, cancel := context.WithDeadline(ctx, deadline)
		raw, err := receive(rctx)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if pgconn.Timeout(err) {
				if time.Since(lastReceive) > cfg.ReceiveTimeout {
					return fmt.Errorf("no replication message from the server within %s", cfg.ReceiveTimeout)
				}
				if ticking {
					if err := tick(); err != nil {
						return err
					}
				}
				continue
			}
			return err
		}
		lastReceive = time.Now()
		var data []byte
		switch msg := raw.(type) {
		case *pgproto3.CopyData:
			data = msg.Data
		case *pgproto3.ErrorResponse:
			return pgconn.ErrorResponseToPgError(msg)
		default:
			continue
		}
		if len(data) == 0 {
			continue
		}
		switch data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
			if err != nil {
				return err
			}
			// The server has sent every transaction that ends at or
			// before its WAL end: with none open, the checkpoint can move
			// there over idle time, so a restart does not wait for WAL
			// that holds nothing for the publication.
			// An unchanged position still wakes the serialized sink owner:
			// time-driven Views cannot rely on new source commits. This is
			// an empty notification, not a new source transaction or receipt.
			// Keep the same throttle and never interleave an assembled txn.
			if cfg.CommonRelations == nil && asm.txn == nil && pkm.ServerWALEnd >= asm.lastEnd && time.Since(lastHeartbeat) >= time.Second {
				if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: uint64(pkm.ServerWALEnd), Position: lsnPosition(pkm.ServerWALEnd)}); err != nil {
					return err
				}
				asm.lastEnd = pkm.ServerWALEnd
				lastHeartbeat = time.Now()
			}
			if pkm.ReplyRequested {
				if err := sendStatus(false); err != nil {
					return err
				}
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(data[1:])
			if err != nil {
				return err
			}
			msg, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				return errUnsupported(fmt.Sprintf("decode a pgoutput message at LSN %s: %v", xld.WALStart, err))
			}
			txn, err := asm.add(msg)
			if err != nil {
				return err
			}
			if txn != nil {
				transactions++
				if len(asm.pendingDDL) != 0 {
					if err := asm.applyDDL(ctx, cfg, txn, durable); err != nil {
						return err
					}
					continue
				}
				if live != nil {
					if err := live.beforeApply(txn); err != nil {
						return err
					}
				}
				if err := readLargeObjects(ctx, catalog, cfg, txn); err != nil {
					return err
				}
				if err := cfg.gate(txn); err != nil {
					return err
				}
				if _, err := sink.Apply(ctx, txn); err != nil {
					return err
				}
				if live != nil && live.config.Worker != "" {
					if err := live.settle(ctx, &cfg, asm, durable); err != nil {
						return err
					}
				}
				if sink.Watermark().CommitSeq < txn.CommitSeq {
					if heldSince.IsZero() {
						heldSince = time.Now()
					}
					heldSeq = txn.CommitSeq
				}
			}
		}
	}
}

// flushDelay is how long the sink holds the transactions it has not applied,
// as a View sink holds a group of them, before a transaction without rows
// lets it apply them: counted from the first it holds, however many more
// come.
const flushDelay = 200 * time.Millisecond

func verifyStreamingTables(ctx context.Context, catalog *pgconn.PgConn, cfg Config) error {
	if cfg.DDLPrefix != "" {
		return cfg.VerifyDDL(ctx)
	}
	return checkTables(ctx, catalog, cfg)
}

// checkTables fails when a captured table left the publication: it was
// dropped, which logical replication does not send, or removed from the
// publication, and its changes are no longer sent. It also fails when a
// View was replaced or dropped, or a table got a new file (Files).
func checkTables(ctx context.Context, conn *pgconn.PgConn, cfg Config) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.ReceiveTimeout)
	defer cancel()
	members, err := publicationMembers(ctx, conn, cfg.Publication, false)
	if err != nil {
		return err
	}
	for _, t := range cfg.Tables {
		if _, ok := members[t.OID]; !ok {
			return errSchema(fmt.Sprintf("table %s left publication %s: it was dropped, or removed from the publication, "+
				"and its target rows are stale; delete the checkpoint and restart to take a new snapshot", t, cfg.Publication))
		}
	}
	// A renamed table keeps its OID and publication membership. Resolve the
	// current names as well, or a renamed-away source silently keeps streaming
	// under a mapping whose name no longer exists.
	oids := make([]string, len(cfg.Tables))
	for i, t := range cfg.Tables {
		oids[i] = strconv.FormatUint(uint64(t.OID), 10)
	}
	if len(oids) > 0 {
		rows, err := query(ctx, conn, `SELECT c.oid::text, n.nspname, c.relname
 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.oid = ANY($1::oid[])`, "{"+strings.Join(oids, ",")+"}")
		if err != nil {
			return err
		}
		current := make(map[string]string, len(rows))
		for _, row := range rows {
			current[row[0]] = row[1] + "." + row[2]
		}
		for _, t := range cfg.Tables {
			if name := current[strconv.FormatUint(uint64(t.OID), 10)]; name != t.String() {
				return errSchema(fmt.Sprintf("table %s was renamed to %s; its target rows follow the old name", t, name))
			}
		}
	}
	if cfg.Files != nil {
		files, err := tableFiles(ctx, conn, cfg.Tables)
		if err != nil {
			return err
		}
		if err := CheckFiles(cfg.Tables, cfg.Files, files); err != nil {
			return err
		}
	}
	for _, v := range cfg.Views {
		definition, err := ViewDefinition(ctx, conn, v.Table.OID)
		if err != nil {
			return err
		}
		if definition != v.Definition {
			return errViewReplaced(v.Table)
		}
	}
	return nil
}

// checkSlot fails when the slot is gone, lost the WAL after the checkpoint
// (max_slot_wal_keep_size), or has confirmed a position after startLSN: the
// server would start streaming there, and the transactions in between are
// lost.
func checkSlot(ctx context.Context, conn *pgconn.PgConn, slot string, startLSN pglogrepl.LSN) error {
	// wal_status exists since PostgreSQL 13.
	rows, err := conn.Exec(ctx, fmt.Sprintf(`SELECT COALESCE(confirmed_flush_lsn::text, ''), plugin, COALESCE(to_jsonb(s) ->> 'wal_status', '')
  FROM pg_replication_slots s WHERE slot_name = %s AND database = current_database()`, quoteLiteral(slot))).ReadAll()
	if err != nil {
		return err
	}
	if len(rows) == 0 || len(rows[0].Rows) == 0 {
		return errPositionLost(fmt.Sprintf("replication slot %s does not exist in this database; it was dropped, or the database "+
			"was restored: delete the checkpoint to take a new snapshot", slot))
	}
	row := rows[0].Rows[0]
	if plugin := string(row[1]); plugin != "pgoutput" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("replication slot %s uses plugin %s, not pgoutput", slot, plugin))
	}
	if string(row[2]) == "lost" {
		return errPositionLost(fmt.Sprintf("replication slot %s lost the WAL after the checkpoint %s, which the server removed "+
			"beyond max_slot_wal_keep_size: delete the checkpoint to take a new snapshot", slot, startLSN))
	}
	if confirmed := string(row[0]); confirmed != "" {
		lsn, err := pglogrepl.ParseLSN(confirmed)
		if err != nil {
			return err
		}
		if lsn > startLSN {
			return errPositionLost(fmt.Sprintf("replication slot %s has confirmed LSN %s, after the checkpoint %s: another client "+
				"moved it, or it was recreated; delete the checkpoint to take a new snapshot", slot, lsn, startLSN))
		}
	}
	return nil
}

// quoteIdent quotes a PostgreSQL identifier.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quoteLiteral quotes a PostgreSQL string literal.
func quoteLiteral(s string) string {
	return `'` + strings.ReplaceAll(s, `'`, `''`) + `'`
}

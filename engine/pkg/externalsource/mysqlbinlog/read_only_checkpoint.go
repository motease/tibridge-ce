// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ReadOnlyCheckpoint binds GTID coverage to an exact, content-sealed Binlog
// boundary. A durable owner must additionally bind task, source schema, mapping
// and target identity, and commit it with its data. It is not an MVCC handle.
// Resume requires the file containing this proof to remain available.
type ReadOnlyCheckpoint struct {
	Version     int
	GTIDs       string
	PurgedGTIDs string // Frozen before the initial physical cut; carried across resumes.
	Position    externalsource.Position
}

func (c ReadOnlyCheckpoint) validate(server string) (position, error) {
	p, err := decodePosition(c.Position)
	if err != nil {
		return p, err
	}
	if err := checkCheckpointServer(server, p.server); err != nil {
		return p, err
	}
	if c.Version != 1 || p.snapshot != nil || p.seal == "" || p.pos <= 4 {
		return p, errPositionLost("read-only checkpoint requires a versioned sealed streaming boundary")
	}
	set, err := parseWatermark(c.GTIDs)
	if err != nil {
		return p, err
	}
	purged, err := parseWatermark(c.PurgedGTIDs)
	if err != nil {
		return p, err
	}
	if purged.String() != c.PurgedGTIDs || !set.Contain(purged) {
		return p, errPositionLost("read-only checkpoint has invalid frozen purged GTIDs")
	}
	if set.String() != c.GTIDs {
		return p, errPositionLost("read-only checkpoint GTID coverage is not canonical")
	}
	return p, nil
}

// Derive coverage from PREVIOUS_GTIDS and COMPLETE transactions in the same
// bytes that are hashed. Never pair an independently sampled executed set with
// a file position. Historical rows have no target side effects or schema needs.
func readReadOnlyPrefix(ctx context.Context, stream BinlogEventReader, server, file string, end uint64) (*binlogPrefix, gomysql.GTIDSet, error) {
	prefix, err := newBinlogPrefix(server, file)
	if err != nil {
		return nil, nil, err
	}
	parser := replication.NewBinlogParser()
	parser.SetFlavor("mysql")
	parser.SetVerifyChecksum(true)
	parser.SetTimestampStringLocation(time.UTC)
	asm := newAssembler(&Config{ServerUUID: server, StreamLocation: time.UTC, CompleteTxnBytes: 1, completeGTIDs: true}, file, 4, 0)
	var coverage gomysql.GTIDSet
	for prefix.offset < end {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		ev, err := stream.GetEvent(ctx)
		if err != nil {
			return nil, nil, ClassifyError(errors.WrapError(errors.ErrMySQLQueryError, err))
		}
		if err := prefix.add(ev); err != nil {
			return nil, nil, err
		}
		if prefix.offset > end {
			return nil, nil, errPositionLost("read-only checkpoint is inside a Binlog event")
		}
		if syntheticRotate(ev.Header) {
			continue
		} // synthetic introduction only
		ev, err = parser.Parse(ev.RawData)
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode GTID checkpoint proof")
		}
		if previous, ok := ev.Event.(*replication.PreviousGTIDsEvent); ok {
			if coverage != nil || asm.group != nil || asm.seq != 0 {
				return nil, nil, errPositionLost("read-only checkpoint has misplaced previous GTIDs")
			}
			coverage, err = parseWatermark(previous.GTIDSets)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		if ev.Header.EventType == replication.ROTATE_EVENT {
			return nil, nil, errPositionLost("read-only checkpoint must precede file rotation")
		}
		txns, err := asm.eventAt(ev, prefix.offset)
		if err != nil {
			return nil, nil, err
		}
		for _, txn := range txns {
			if coverage == nil {
				return nil, nil, errPositionLost("read-only checkpoint is missing previous GTIDs")
			}
			one, err := singleGTID(txn.SourceCommitID)
			if err != nil {
				return nil, nil, err
			}
			if coverage.Contain(one) {
				return nil, nil, errPositionLost("read-only checkpoint repeats a committed GTID")
			}
			if err := coverage.Update(txn.SourceCommitID); err != nil {
				return nil, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "extend checkpoint GTID proof")
			}
		}
	}
	if !prefix.format || coverage == nil || asm.group != nil {
		return nil, nil, errPositionLost("read-only checkpoint lacks a complete GTID transaction boundary")
	}
	return prefix, coverage, nil
}

func sampleReadOnlyCheckpoint(ctx context.Context, cfg Config) (ReadOnlyCheckpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, proofTimeout(cfg.ProofTimeout))
	defer cancel()
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	var server, rawPurged string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid,@@GLOBAL.gtid_purged").Scan(&server, &rawPurged); err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := checkCheckpointServer(cfg.ServerUUID, server); err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	purged, err := parseWatermark(rawPurged)
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	file, offset, err := BinlogPosition(ctx, conn)
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	clone := cfg.Syncer
	clone.RawModeEnabled, clone.EventCacheCount, clone.ReadTimeout = true, 1, 0
	stream, close, err := openBinlogStream(ctx, clone, cfg.ServerUUID, file, 4)
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	defer close()
	prefix, coverage, err := readReadOnlyPrefix(ctx, stream, cfg.ServerUUID, file, offset)
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	if err := coverage.Update(purged.String()); err != nil {
		return ReadOnlyCheckpoint{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "bind frozen purged GTIDs")
	}
	if err := waitReadOnlyGTIDVisibility(ctx, conn, coverage); err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	point, err := (position{server: cfg.ServerUUID, file: file, pos: offset}).withSeal(prefix.sum())
	if err != nil {
		return ReadOnlyCheckpoint{}, err
	}
	return ReadOnlyCheckpoint{Version: 1, GTIDs: coverage.String(), PurgedGTIDs: purged.String(), Position: point}, nil
}

func runReadOnlyCheckpointStream(ctx context.Context, cfg Config, point ReadOnlyCheckpoint, sink externalsource.TxnSink) (err error) {
	defer func() { err = ClassifyError(err) }()
	if cfg.DB == nil || sink == nil || len(cfg.Tables) == 0 || cfg.CompleteTxnBytes <= 0 || cfg.ConsistentSnapshot || cfg.History != nil || cfg.Stream != nil || cfg.SealPosition != nil || cfg.startSeal != "" || cfg.gtidSeed != nil || cfg.readOnlyPoint != nil || cfg.PrepareClockSnapshot != nil || len(cfg.RowKeyTables) != 0 || cfg.Gates != nil || len(cfg.gates) != 0 || len(cfg.Snapshot) != 0 {
		return errUnsupported("sealed read-only capture requires complete base-table transactions without legacy snapshot/gate paths")
	}
	for _, table := range cfg.Tables {
		if table == nil {
			return errUnsupported("sealed read-only capture contains a nil table")
		}
	}
	p, err := point.validate(cfg.ServerUUID)
	if err != nil {
		return err
	}
	profile, err := inspectReadOnlySource(ctx, cfg.DB)
	if err != nil {
		return err
	}
	if err := checkCheckpointServer(cfg.ServerUUID, profile.server.UUID); err != nil {
		return err
	}
	if cfg.Location != nil && cfg.Location != time.UTC || cfg.StreamLocation != nil && cfg.StreamLocation != time.UTC {
		return errUnsupported("sealed read-only capture requires UTC")
	}
	if err := prepareReadOnlyViews(ctx, &cfg); err != nil {
		return err
	}
	cfg.Location, cfg.StreamLocation = time.UTC, time.UTC
	cfg.startSeal, cfg.readOnlyPoint, cfg.completeGTIDs = p.seal, &point, true
	return stream(ctx, &cfg, p.file, p.pos, 0, &flow{sink: sink, budget: flowBudget})
}

// Validate the previously frozen non-log coverage on the actual dump session.
// Never union today's purged set into an old receipt: that could skip lost work.
func verifyReadOnlyPurged(c *client.Conn, checkpoint ReadOnlyCheckpoint) error {
	result, err := c.Execute("SELECT @@GLOBAL.gtid_executed,@@GLOBAL.gtid_purged")
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	sets := make([]gomysql.GTIDSet, 2)
	for i := range sets {
		raw, err := result.GetString(0, i)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		sets[i], err = parseWatermark(raw)
		if err != nil {
			return err
		}
	}
	covered, err := parseWatermark(checkpoint.GTIDs)
	if err != nil {
		return err
	}
	frozen, err := parseWatermark(checkpoint.PurgedGTIDs)
	if err != nil {
		return err
	}
	if !sets[0].Contain(covered) || !sets[1].Contain(frozen) {
		return errPositionLost("read-only checkpoint execution or frozen purged GTIDs disappeared")
	}
	if !covered.Contain(sets[1]) {
		return errPositionLost("read-only checkpoint requires transactions already purged from the source")
	}
	return nil
}

// Binlog persistence can precede engine commit visibility. Wait for the fixed
// cut without replacing it by a later observed GTID set or blocking writers.
func waitReadOnlyGTIDVisibility(ctx context.Context, conn *sql.Conn, coverage gomysql.GTIDSet) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var raw string
		if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&raw); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		visible, err := parseWatermark(raw)
		if err != nil {
			return err
		}
		if visible.Contain(coverage) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

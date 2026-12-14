// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// openConsistentRead retains the single-reader boundary used by recovery.
func openConsistentRead(ctx context.Context, cfg *Config) (*sql.Conn, gate, func(), error) {
	readers, boundary, end, err := openConsistentReads(ctx, cfg, 1)
	if err != nil {
		return nil, gate{}, nil, err
	}
	return readers[0], boundary, end, nil
}

// Read windows honor the caller's deadline for both preparation and locking.
func openConsistentReads(ctx context.Context, cfg *Config, workers int) ([]*sql.Conn, gate, func(), error) {
	prepared, err := prepareSnapshotProof(ctx, cfg)
	if err != nil {
		return nil, gate{}, nil, err
	}
	if prepared != nil {
		defer prepared.Close()
	}
	return openSnapshotReaders(ctx, cfg, workers, prepared)
}

// Advance to the current source position without holding a lock or a read
// transaction. Sampling SQL and idle replication streams have finite waits;
// the snapshot establishment budget starts after this historical scan.
func prepareSnapshotProof(ctx context.Context, cfg *Config) (PreparedBinlogSeal, error) {
	if cfg.PrepareSnapshotSeal == nil {
		return nil, nil
	}
	if cfg.SealPosition == nil || cfg.DB == nil || len(cfg.Tables) == 0 {
		return nil, errUnsupported("snapshot pre-verification requires mapped tables, a source and binlog continuity")
	}
	budget := proofTimeout(cfg.ProofTimeout)
	sample, cancel := context.WithTimeout(ctx, budget)
	conn, err := cfg.DB.Conn(sample)
	if err != nil {
		cancel()
		return nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	file, pos, err := BinlogPosition(sample, conn)
	cancel()
	if err != nil {
		return nil, err
	}
	start := time.Now()
	point := StreamPosition(cfg.ServerUUID, file, pos)
	log.Info("verifying binlog prefix before locking snapshot tables", zap.String("file", file), zap.Uint32("position", pos))
	prepared, err := cfg.PrepareSnapshotSeal(ctx, point, cfg.ProofAnchor)
	if err != nil {
		return nil, errors.Annotatef(err, "verify binlog before snapshot lock at %s:%d", file, pos)
	}
	// A long first scan can itself leave a substantial unread suffix. Catch
	// up once on the same dump without preventing source writes. The locked
	// final sample is authoritative, regardless of new events or rotations.
	if time.Since(start) >= budget/2 {
		sample, cancel := context.WithTimeout(ctx, budget)
		file, pos, err = BinlogPosition(sample, conn)
		cancel()
		if err == nil {
			next := StreamPosition(cfg.ServerUUID, file, pos)
			if next != point {
				_, err = prepared.Seal(ctx, next)
			}
		}
		if err != nil {
			prepared.Close()
			return nil, errors.Annotate(err, "catch up binlog proof before snapshot lock")
		}
	}
	log.Info("verified binlog prefix before locking snapshot tables", zap.String("file", file), zap.Uint32("position", pos), zap.Duration("elapsed", time.Since(start)))
	return prepared, nil
}

// Every read view starts under one write barrier. All readers pin all mapped
// definitions before releasing it, so a pending DDL cannot deadlock a later
// reader behind another reader's metadata lock. The caller joins every query
// before end releases any reader or metadata lock.
func openSnapshotReaders(ctx context.Context, cfg *Config, workers int, prepared PreparedBinlogSeal) (_ []*sql.Conn, _ gate, _ func(), result error) {
	if len(cfg.Tables) == 0 {
		return nil, gate{}, nil, errUnsupported("consistent snapshot requires mapped tables")
	}
	if workers < 1 || workers > 8 {
		return nil, gate{}, nil, errUnsupported("consistent snapshot requires between 1 and 8 readers")
	}
	if max := cfg.DB.Stats().MaxOpenConnections; max > 0 && max < workers+1 {
		return nil, gate{}, nil, errUnsupported("consistent snapshot requires source connections for every reader plus one for locking")
	}
	var readers []*sql.Conn
	var rollbacks []func()
	var clockEnd func()
	var frozen *ReadClock
	end := sync.OnceFunc(func() {
		for _, rollback := range rollbacks {
			rollback()
		}
		if clockEnd != nil {
			clockEnd()
		}
		for _, conn := range readers {
			_ = conn.Close()
		}
	})
	defer func() {
		if result != nil {
			end()
		}
	}()
	for i := 0; i < workers; i++ {
		conn, err := cfg.DB.Conn(ctx)
		if err != nil {
			return nil, gate{}, nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
		}
		readers = append(readers, conn)
	}
	conn := readers[0]
	tables := append([]*Table(nil), cfg.Tables...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].String() < tables[j].String() })
	views := capturedViews(cfg)
	sort.Slice(views, func(i, j int) bool { return views[i].String() < views[j].String() })
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.quoted()
	}
	for _, v := range views {
		names = append(names, v.quoted())
	}
	var proof externalsource.Position
	var coverage string
	position, rollback, err := snapshotGate(ctx, cfg.DB, conn, strings.Join(names, " READ, "), cfg.LockWait, func(lock *sql.Conn) error {
		for _, reader := range readers[1:] {
			rollback, err := beginSnapshotRead(ctx, reader)
			if err != nil {
				return err
			}
			rollbacks = append(rollbacks, rollback)
		}
		for _, reader := range append(append([]*sql.Conn(nil), readers...), lock) {
			var uuid string
			if err := reader.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			if uuid != cfg.ServerUUID {
				return errPositionLost("MySQL server identity changed while establishing the snapshot")
			}
		}
		for _, t := range tables {
			var engine string
			if err := conn.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", t.Schema, t.Name).Scan(&engine); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			if !strings.EqualFold(engine, "InnoDB") {
				return errUnsupported("consistent snapshot requires InnoDB: " + t.String())
			}
			current, err := DescribeTable(ctx, conn, t.String())
			if err != nil {
				return err
			}
			if current == nil {
				return errSchema("snapshot table disappeared: " + t.String())
			}
			expected, actual := *t, *current
			expected.Rows, actual.Rows = 0, 0
			if !reflect.DeepEqual(expected, actual) {
				return errSchema("table definition changed before consistent snapshot: " + t.String())
			}
		}
		for _, reader := range readers {
			for _, name := range names {
				// LIMIT 0 still retains MDL for the referenced definition.
				rows, err := reader.QueryContext(ctx, "SELECT 1 FROM "+name+" LIMIT 0")
				if err != nil {
					return errors.WrapError(errors.ErrMySQLQueryError, err)
				}
				if err := rows.Close(); err != nil {
					return errors.WrapError(errors.ErrMySQLQueryError, err)
				}
			}
		}
		for _, v := range views {
			if err := CheckViewDefinition(ctx, conn, v.Schema, v.Name, cfg.Views[v.String()]); err != nil {
				return err
			}
		}
		if cfg.freezeClock {
			var err error
			frozen, clockEnd, err = freezeReadClock(ctx, readers, cfg.ServerUUID)
			if err != nil {
				return err
			}
		}
		return nil
	}, func(file string, offset uint32, executed string) error {
		if len(cfg.FailoverServers) > 0 {
			text, ok := strings.CutPrefix(executed, coveragePrefix)
			if !ok {
				return errPositionLost("MySQL snapshot status did not include executed GTIDs")
			}
			set, err := parseWatermark(text)
			if err != nil {
				return err
			}
			coverage = failoverCoverage(set)
		}
		if cfg.SealPosition == nil {
			return nil
		}
		point := StreamPosition(cfg.ServerUUID, file, offset)
		bound, cancel := context.WithTimeout(ctx, proofTimeout(cfg.ProofTimeout))
		defer cancel()
		var err error
		if prepared != nil {
			proof, err = prepared.Seal(bound, point)
		} else {
			proof, err = cfg.SealPosition(bound, point, cfg.ProofAnchor)
		}
		if err == nil {
			err = bound.Err()
		}
		return err
	})
	if err != nil {
		return nil, gate{}, nil, err
	}
	rollbacks = append(rollbacks, rollback)
	boundary, err := parseGate(position)
	if err != nil {
		return nil, gate{}, nil, err
	}
	if cfg.SealPosition != nil {
		p, err := decodePosition(proof)
		if err != nil {
			return nil, gate{}, nil, err
		}
		if p.server != cfg.ServerUUID || p.file != boundary.file || p.pos != boundary.pos || p.seal == "" || p.snapshot != nil {
			return nil, gate{}, nil, errPositionLost("Binlog verifier returned a different snapshot boundary")
		}
		boundary.seal = p.seal
	}
	boundary.clock = frozen
	boundary.coverage = coverage
	return readers, boundary, end, nil
}

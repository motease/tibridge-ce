// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"sort"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ReadOnlySnapshotLimits bounds retained baseline rows/payload and each source
// read transaction. Capture has its separate complete-transaction/spool budgets.
type ReadOnlySnapshotLimits struct {
	MaxRows, MaxBytes int64
	ReadTimeout       time.Duration
}

// ReadOnlySnapshot is an immutable in-memory baseline at one GTID frontier.
// It is not a durable checkpoint, a reopenable MVCC snapshot, or a View plan.
// A publication owner must bind/persist its identity and coverage separately.
type ReadOnlySnapshot struct {
	server, high, digest string
	checkpoint           ReadOnlyCheckpoint
	tables               []*Table
	rows                 map[string]map[string]externalsource.RowChange
	identities           map[string]*gtidChunk
	limits               ReadOnlySnapshotLimits
	count, bytes         int64
}

func (s *ReadOnlySnapshot) ServerUUID() string             { return s.server }
func (s *ReadOnlySnapshot) GTIDs() string                  { return s.high }
func (s *ReadOnlySnapshot) Digest() string                 { return s.digest }
func (s *ReadOnlySnapshot) Checkpoint() ReadOnlyCheckpoint { return s.checkpoint }
func (s *ReadOnlySnapshot) Tables() []*Table {
	out := make([]*Table, len(s.tables))
	for i, t := range s.tables {
		v := *t
		v.Columns = append([]Column(nil), t.Columns...)
		v.Key = append([]int(nil), t.Key...)
		out[i] = &v
	}
	return out
}

// VisitRows preserves native string bytes, including invalid UTF-8 binary data.
// The visitor owns its column slice; modifying it cannot mutate the baseline.
func (s *ReadOnlySnapshot) VisitRows(ctx context.Context, source string, visit func([]externalsource.Column) error) error {
	rows, ok := s.rows[source]
	if !ok || visit == nil {
		return errUnsupported("read-only snapshot has no requested table or visitor")
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(append([]externalsource.Column(nil), rows[k].After...)); err != nil {
			return err
		}
	}
	return nil
}

func baselineRowBytes(row externalsource.RowChange, key string) int64 {
	n := int64(256 + len(row.SourceTable) + len(key))
	for _, col := range row.After {
		n += int64(128 + len(col.Name) + len(col.Value))
	}
	return n
}

func (s *ReadOnlySnapshot) put(row externalsource.RowChange) error {
	identity, ok := s.identities[row.SourceTable]
	if !ok {
		return errSchema("read-only baseline received an unmapped table")
	}
	key, err := identity.keyWithinBudget(row.After, s.limits.MaxBytes)
	if err != nil {
		return err
	}
	var oldSize int64
	old, exists := s.rows[row.SourceTable][key]
	if exists {
		oldSize = baselineRowBytes(old, key)
	}
	size := baselineRowBytes(row, key)
	if !exists && s.count >= s.limits.MaxRows || size > s.limits.MaxBytes-(s.bytes-oldSize) {
		return errUnsupported("read-only snapshot baseline exceeds retained row/payload budget")
	}
	row.Op, row.Before = externalsource.OpInsert, nil
	row.After = append([]externalsource.Column(nil), row.After...)
	s.rows[row.SourceTable][key] = row
	s.bytes += size - oldSize
	if !exists {
		s.count++
	}
	return nil
}

func (s *ReadOnlySnapshot) apply(txn *externalsource.Txn) error {
	for _, row := range txn.Rows {
		identity, ok := s.identities[row.SourceTable]
		if !ok {
			return errSchema("read-only baseline received an unmapped table")
		}
		switch row.Op {
		case externalsource.OpDelete, externalsource.OpUpdate:
			key, err := identity.key(row.Before)
			if err != nil {
				return err
			}
			if old, ok := s.rows[row.SourceTable][key]; ok {
				s.bytes -= baselineRowBytes(old, key)
				s.count--
				delete(s.rows[row.SourceTable], key)
			}
		case externalsource.OpInsert:
		default:
			return errUnsupported("read-only baseline received an unsupported row operation")
		}
		if row.Op != externalsource.OpDelete {
			if err := s.put(row); err != nil {
				return err
			}
		}
	}
	return nil
}

// CollectReadOnlySnapshot keeps capture running while each bounded keyset read
// uses a fresh short transaction. It publishes nothing. All tables are brought
// to a final common GTID frontier before returning; cancellation/failure returns
// no baseline. The temporary spool is not a recovery journal.
func CollectReadOnlySnapshot(ctx context.Context, cfg Config, limits ReadOnlySnapshotLimits) (*ReadOnlySnapshot, error) {
	return collectReadOnlySnapshot(ctx, cfg, limits, nil, nil)
}

// WithReadOnlySnapshot retains concurrent capture while the owner publishes
// the fixed baseline. Publication errors propagate; the temporary queue is not
// a restart point. The owner must persist coverage with its target transaction.
func WithReadOnlySnapshot(ctx context.Context, cfg Config, limits ReadOnlySnapshotLimits, publish func(context.Context, *ReadOnlySnapshot) error) error {
	if publish == nil {
		return errUnsupported("read-only snapshot requires a publication owner")
	}
	_, err := collectReadOnlySnapshot(ctx, cfg, limits, publish, nil)
	return err
}

func collectReadOnlySnapshot(ctx context.Context, cfg Config, limits ReadOnlySnapshotLimits, publish func(context.Context, *ReadOnlySnapshot) error, apply ReadOnlyGTIDApply) (snapshot *ReadOnlySnapshot, result error) {
	if cfg.DB == nil || len(cfg.Tables) == 0 || len(cfg.Snapshot) != 0 || cfg.ConsistentSnapshot || limits.MaxRows <= 0 || limits.MaxBytes <= 0 || limits.ReadTimeout <= 0 || cfg.CompleteTxnBytes <= 0 {
		return nil, errUnsupported("read-only snapshot requires base tables and positive read/retained/transaction budgets")
	}
	for _, table := range cfg.Tables {
		if table == nil {
			return nil, errUnsupported("read-only snapshot contains a nil table")
		}
	}
	if cfg.Location != nil && cfg.Location != time.UTC || cfg.StreamLocation != nil && cfg.StreamLocation != time.UTC {
		return nil, errUnsupported("read-only snapshot requires UTC")
	}
	cfg.Location, cfg.StreamLocation = time.UTC, time.UTC
	if cfg.SnapshotChunkRows <= 0 {
		cfg.SnapshotChunkRows = 1000
	}
	profile, err := inspectReadOnlySource(ctx, cfg.DB)
	if err != nil {
		return nil, err
	}
	if err := checkCheckpointServer(cfg.ServerUUID, profile.server.UUID); err != nil {
		return nil, err
	}
	cfg.readOnlyRuntime = newReadOnlyRuntime(cfg)
	if err := prepareReadOnlyViews(ctx, &cfg); err != nil {
		return nil, err
	}
	boundary, err := sampleReadOnlyCheckpoint(ctx, cfg)
	if err != nil {
		return nil, err
	}
	seedSet, err := parseWatermark(boundary.GTIDs)
	if err != nil {
		return nil, err
	}
	s := &ReadOnlySnapshot{server: cfg.ServerUUID, tables: cfg.Tables, rows: make(map[string]map[string]externalsource.RowChange), identities: make(map[string]*gtidChunk), limits: limits}
	s.tables = s.Tables()
	sort.Slice(s.tables, func(i, j int) bool { return s.tables[i].String() < s.tables[j].String() })
	for _, table := range s.tables {
		table.Rows = 0
	}
	cfg.Tables = s.tables
	for _, table := range s.tables {
		if _, exists := s.rows[table.source()]; exists {
			return nil, errUnsupported("duplicate read-only snapshot table")
		}
		window, err := newGTIDReadWindow(seedSet.String(), seedSet.String(), seedSet.String())
		if err != nil {
			return nil, err
		}
		identity, err := newGTIDChunk(table, window, nil, 1)
		if err != nil {
			return nil, err
		}
		s.identities[table.source()] = identity
		s.rows[table.source()] = make(map[string]externalsource.RowChange)
	}
	file, err := os.CreateTemp("", "ticdc-mysql-readonly-*")
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create read-only snapshot spool")
	}
	defer os.Remove(file.Name())
	defer file.Close()
	// The spool is never recovery state. Unlink it while the descriptor is
	// open so abrupt process death releases its disk space as well. Refuse
	// filesystems without this guarantee before capture/publication starts.
	if err := os.Remove(file.Name()); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "unlink transient read-only snapshot spool")
	}
	queue := &snapshotQueue{file: file, ready: make(chan struct{}, 1), limit: mysqlSnapshotSpoolLimit}
	frontier, err := newReadOnlySnapshotFrontier(queue, boundary, cfg.ServerUUID)
	if err != nil {
		return nil, err
	}
	cfg.readOnlyFrontier = frontier.advance
	captureCtx, cancel := context.WithCancel(ctx)
	finished := make(chan error, 1)
	ready := make(chan struct{})
	cfg.gtidReady = func() { close(ready) }
	go func() {
		err := runReadOnlyCheckpointStream(captureCtx, cfg, boundary, frontier)
		finished <- err
		cancel()
	}()
	defer func() {
		cancel()
		captureErr := <-finished
		if captureErr != nil && (errors.Is(result, context.Canceled) || result == nil && !errors.Is(captureErr, context.Canceled)) {
			snapshot, result = nil, captureErr
		}
	}()
	select {
	case <-ready:
	case <-captureCtx.Done():
		return nil, captureCtx.Err()
	}
	seen := seedSet.Clone()
	drain := func(window *gtidReadWindow, chunk *gtidChunk) error {
		for !window.complete() {
			txn, err := queue.next()
			if err != nil {
				return err
			}
			if txn == nil {
				select {
				case <-captureCtx.Done():
					return captureCtx.Err()
				case <-queue.ready:
				}
				continue
			}
			if chunk != nil {
				if err := chunk.observe(txn); err != nil {
					return err
				}
			} else {
				if _, err := window.observe(txn); err != nil {
					return err
				}
			}
			if err := s.apply(txn); err != nil {
				return err
			}
		}
		seen = window.seen.Clone()
		return nil
	}
	for _, table := range s.tables {
		if _, err := cfg.readOnlyRuntime.check(captureCtx, true); err != nil {
			return nil, err
		}
		_, upper, _, err := readOnlySnapshotRows(captureCtx, &cfg, table, nil, nil, true, limits.ReadTimeout)
		if err != nil {
			return nil, err
		}
		if _, err := cfg.readOnlyRuntime.check(captureCtx, true); err != nil {
			return nil, err
		}
		if upper == nil {
			continue
		}
		var from []string
		for {
			if _, err := cfg.readOnlyRuntime.check(captureCtx, true); err != nil {
				return nil, err
			}
			low, err := readGTIDSeed(captureCtx, cfg.DB, cfg.ServerUUID)
			if err != nil {
				return nil, err
			}
			rows, last, more, err := readOnlySnapshotRows(captureCtx, &cfg, table, from, upper, false, limits.ReadTimeout)
			if err != nil {
				return nil, err
			}
			// The row reader has released its SQL connection before this shared
			// probe: never hold a pool connection while waiting for the guard.
			if _, err := cfg.readOnlyRuntime.check(captureCtx, true); err != nil {
				return nil, err
			}
			high, err := sampleReadOnlySnapshotHigh(captureCtx, cfg, frontier)
			if err != nil {
				return nil, err
			}
			window, err := newGTIDReadWindow(low.executed.String(), high.GTIDs, seen.String())
			if err != nil {
				return nil, err
			}
			chunk, err := newGTIDChunk(table, window, rows, int(min(limits.MaxBytes, int64(16<<20))))
			if err != nil {
				return nil, err
			}
			if err := drain(chunk.window, chunk); err != nil {
				return nil, err
			}
			remaining, err := chunk.take()
			if err != nil {
				return nil, err
			}
			for _, row := range remaining {
				if err := s.put(row); err != nil {
					return nil, err
				}
			}
			if len(rows) == 0 || !more {
				break
			}
			from = last
			if err := cfg.SnapshotPacer.AfterBatch(captureCtx); err != nil {
				return nil, err
			}
		}
	}
	high, err := sampleReadOnlySnapshotHigh(captureCtx, cfg, frontier)
	if err != nil {
		return nil, err
	}
	final, err := newGTIDReadWindow(seen.String(), high.GTIDs, seen.String())
	if err != nil {
		return nil, err
	}
	if err := drain(final, nil); err != nil {
		return nil, err
	}
	if err := captureCtx.Err(); err != nil {
		return nil, err
	}
	if err := checkViewDefinitions(captureCtx, &cfg); err != nil {
		return nil, err
	}
	s.high = high.GTIDs
	s.checkpoint = high
	s.digest, err = s.contentDigest(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := cfg.readOnlyRuntime.check(captureCtx, true); err != nil {
		return nil, err
	}
	if publish != nil {
		if err := publish(captureCtx, s); err != nil {
			return nil, err
		}
	}
	if apply != nil {
		point := s.checkpoint
		// The tail only needs its coverage; do not retain a whole baseline for
		// the lifetime of the stream. A publication owner may retain its copy.
		s = nil
		return nil, replayReadOnlyGTIDsWithIdle(captureCtx, queue, point,
			wrapReadOnlyApply(cfg.readOnlyRuntime, apply), cfg.readOnlyIdle, cfg.readOnlyRuntime)
	}
	return s, nil
}

func (s *ReadOnlySnapshot) contentDigest(ctx context.Context) (string, error) {
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	for _, part := range []any{3, s.server, s.high, s.checkpoint, s.tables} {
		if err := encoder.Encode(part); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "encode read-only snapshot identity")
		}
	}

	for _, table := range s.tables {
		// Bind each row stream to its table, including empty tables. Without
		// framing, moving rows between identical schemas can keep the digest.
		if err := encoder.Encode(table.source()); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "hash read-only snapshot table")
		}
		if err := encoder.Encode(len(s.rows[table.source()])); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "hash read-only snapshot row count")
		}
		if err := s.VisitRows(ctx, table.source(), func(cols []externalsource.Column) error {
			// Byte slices encode losslessly and deterministically, including
			// invalid UTF-8. gob's type IDs depend on process registration order.
			type digestColumn struct {
				Name, Value          []byte
				Null, Key, Raw, Bits bool
			}
			row := make([]digestColumn, len(cols))
			for i, col := range cols {
				row[i] = digestColumn{[]byte(col.Name), []byte(col.Value), col.Null, col.Key, col.Raw, col.Bits}
			}
			return encoder.Encode(row)
		}); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "hash read-only snapshot rows")
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

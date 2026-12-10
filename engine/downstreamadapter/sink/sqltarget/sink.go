// Copyright 2026 PingCAP, Inc.
// Modifications Copyright 2026 TenSafe, Inc.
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

// Package sqltarget is the sink for SQL databases that are not MySQL
// compatible, such as PostgreSQL. See pkg/sink/sqltarget.
package sqltarget

import (
	"context"
	"net/url"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mysql/causality"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget/dialects"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/writelease"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	defaultConflictDetectorSlots uint64 = 16 * 1024
	// batchBytes bounds the bytes the dispatcher batches for one writer.
	batchBytes = 64 * 1024 * 1024
)

// DialectOf returns the dialect of a SQL target scheme.
func DialectOf(scheme string) (sqltarget.Dialect, bool) {
	return dialects.Of(scheme)
}

// Sink writes to a SQL target.
type Sink struct {
	changefeedID     common.ChangeFeedID
	backend          *sqltarget.Backend
	writers          []*sqltarget.Writer
	conflictDetector *causality.ConflictDetector
	statistics       *metrics.Statistics
	isNormal         *atomic.Bool
	ctx              context.Context
}

// Verify checks that the target is reachable.
func nativeOptions(cfg *config.ChangefeedConfig) sqltarget.Options {
	opts := sqltarget.Options{ForceReplicate: cfg.ForceReplicate}
	if cfg.SinkConfig != nil {
		opts.IgnoreTargetColumns = cfg.SinkConfig.IgnoreTargetColumns
	}
	return opts
}

func Verify(ctx context.Context, uri *url.URL, cfg *config.ChangefeedConfig) error {
	d, ok := DialectOf(config.GetScheme(uri))
	if !ok {
		return errors.ErrSinkURIInvalid.GenWithStackByArgs(util.MaskSensitiveDataInURIForError(uri.String()))
	}
	b, err := sqltarget.NewBackend(ctx, d, cfg.ChangefeedID, uri, nativeOptions(cfg))
	if err != nil {
		return err
	}
	b.Close()
	return nil
}

// New creates a sink.
func New(ctx context.Context, changefeedID common.ChangeFeedID, cfg *config.ChangefeedConfig,
	uri *url.URL, keyspaceID uint32,
) (*Sink, error) {
	return NewWithOptions(ctx, changefeedID, uri, keyspaceID, nativeOptions(cfg))
}

// NewWithOptions creates a sink with options of its caller, such as an
// external source applier.
func NewWithOptions(ctx context.Context, changefeedID common.ChangeFeedID, uri *url.URL, keyspaceID uint32,
	opts sqltarget.Options,
) (*Sink, error) {
	d, ok := DialectOf(config.GetScheme(uri))
	if !ok {
		return nil, errors.ErrSinkURIInvalid.GenWithStackByArgs(util.MaskSensitiveDataInURIForError(uri.String()))
	}
	b, err := sqltarget.NewBackend(ctx, d, changefeedID, uri, opts)
	if err != nil {
		return nil, err
	}
	stats := metrics.NewStatistics(changefeedID, keyspaceID, "TxnSink")
	s := &Sink{
		changefeedID: changefeedID,
		backend:      b,
		writers:      make([]*sqltarget.Writer, b.Config.WorkerCount),
		conflictDetector: causality.New(defaultConflictDetectorSlots,
			causality.TxnCacheOption{
				Count:         b.Config.WorkerCount,
				Size:          1024,
				BlockStrategy: causality.BlockStrategyWaitEmpty,
			},
			changefeedID),
		statistics: stats,
		isNormal:   atomic.NewBool(true),
		ctx:        ctx,
	}
	for i := range s.writers {
		s.writers[i] = b.NewWriter(ctx, stats)
	}
	log.Info("SQL target sink created",
		zap.Stringer("changefeed", changefeedID),
		zap.String("database", d.Name()),
		zap.Int("workerCount", b.Config.WorkerCount),
		zap.Int("maxTxnRow", b.Config.MaxTxnRow),
		zap.String("timeZone", b.Config.TimeZone.String()))
	return s, nil
}

// Run implements sink.Sink.
func (s *Sink) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return s.conflictDetector.Run(ctx)
	})
	for idx := range s.writers {
		g.Go(func() error {
			defer s.conflictDetector.CloseNotifiedNodes()
			return s.runWriter(ctx, idx)
		})
	}
	err := g.Wait()
	s.isNormal.Store(false)
	return err
}

func (s *Sink) runWriter(ctx context.Context, idx int) error {
	inputCh := s.conflictDetector.GetOutChByCacheID(idx)
	writer := s.writers[idx]
	maxRows := int32(s.backend.Config.MaxTxnRow)
	buffer := make([]*commonEvent.DMLEvent, 0, s.backend.Config.MaxTxnRow)
	for {
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		default:
		}
		events, ok := inputCh.GetMultipleNoGroup(buffer)
		if !ok {
			return errors.Trace(ctx.Err())
		}
		begin, rows := 0, int32(0)
		for i, e := range events {
			if i > begin && rows+e.Len() > maxRows {
				if err := writer.Flush(events[begin:i]); err != nil {
					return err
				}
				begin, rows = i, 0
			}
			rows += e.Len()
		}
		if begin < len(events) {
			if err := writer.Flush(events[begin:]); err != nil {
				return err
			}
		}
		buffer = buffer[:0]
	}
}

// SinkType implements sink.Sink.
func (s *Sink) SinkType() common.SinkType {
	return common.SQLTargetSinkType
}

// IsNormal implements sink.Sink.
func (s *Sink) IsNormal() bool {
	return s.isNormal.Load()
}

// SetTableSchemaStore implements sink.Sink.
func (s *Sink) SetTableSchemaStore(store *commonEvent.TableSchemaStore) {
	s.backend.SetTableSchemaStore(store)
}

// SetWriteGate implements sink.Sink.
func (s *Sink) SetWriteGate(gate *writelease.Gate) {
	for _, w := range s.writers {
		w.SetWriteGate(gate)
	}
}

// AddDMLEvent implements sink.Sink.
func (s *Sink) AddDMLEvent(event *commonEvent.DMLEvent) {
	s.conflictDetector.Add(event)
}

// FlushDMLBeforeBlock implements sink.Sink.
func (s *Sink) FlushDMLBeforeBlock(_ commonEvent.BlockEvent) error {
	return nil
}

// WriteBlockEvent implements sink.Sink. A DDL waits until the target
// matches it; a syncpoint cannot reach this sink, the changefeed config
// rejects it.
func (s *Sink) WriteBlockEvent(event commonEvent.BlockEvent) error {
	var err error
	switch event.GetType() {
	case commonEvent.TypeDDLEvent:
		err = s.backend.WriteDDL(s.ctx, event.(*commonEvent.DDLEvent))
	default:
		err = errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
			"the SQL target sink does not support block event type " + commonEvent.TypeToString(event.GetType()))
	}
	if err != nil {
		s.isNormal.Store(false)
		return err
	}
	event.PostFlush()
	return nil
}

// AddCheckpointTs implements sink.Sink.
func (s *Sink) AddCheckpointTs(_ uint64) {}

// GetTableRecoveryInfo returns where each table restarts after a crash; see
// mysql.Sink.GetTableRecoveryInfo.
func (s *Sink) GetTableRecoveryInfo(tableIDs, startTsList []int64, removeDDLTs bool,
) ([]int64, []bool, []bool, error) {
	out, skipSyncpoint, skipDML, err := s.backend.TableRecoveryInfo(s.ctx, tableIDs, startTsList, removeDDLTs)
	if err != nil {
		s.isNormal.Store(false)
		return nil, nil, nil, err
	}
	return out, skipSyncpoint, skipDML, nil
}

// CleanupRemovedChangefeed deletes the bookkeeping rows of a removed
// changefeed, with a connection of its own since Close may have run.
func (s *Sink) CleanupRemovedChangefeed() error {
	return s.backend.RemoveDDLTsWithNewConn(context.Background())
}

// Close implements sink.Sink.
func (s *Sink) Close() {
	s.conflictDetector.CloseNotifiedNodes()
	s.backend.Close()
	s.statistics.Close()
}

// BatchCount implements sink.Sink.
func (s *Sink) BatchCount() int {
	return s.backend.Config.MaxTxnRow * len(s.writers)
}

// BatchBytes implements sink.Sink.
func (s *Sink) BatchBytes() int {
	return batchBytes
}

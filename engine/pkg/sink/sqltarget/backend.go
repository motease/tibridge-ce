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

// Modified by TenSafe for TiBridge Community Edition on 2026-11-22.
// Validates existing snapshot targets with the native write plan.

package sqltarget

import (
	"context"
	"database/sql"
	"net/url"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"go.uber.org/zap"
)

// Backend is one connection pool to a target with the state its writers
// share.
type Backend struct {
	ChangefeedID common.ChangeFeedID
	Config       *Config
	DB           *sql.DB
	Dialect      Dialect

	// driverURI reopens the target for cleanup after Close.
	driverURI *url.URL
	plans     *planCache
	store     *ddlTsStore
	verifier  *ddlVerifier
	// auto follows DDLs; nil with ddl-policy=manual.
	auto *autoDDL
}

// NewBackend connects to the target of sinkURI.
func NewBackend(
	ctx context.Context, d Dialect, changefeedID common.ChangeFeedID, sinkURI *url.URL, opts Options,
) (*Backend, error) {
	cfg, driverURI, err := NewConfig(sinkURI, changefeedID.String(), opts)
	if err != nil {
		return nil, err
	}
	db, err := d.Open(ctx, driverURI, cfg)
	if err != nil {
		return nil, err
	}
	b := &Backend{
		ChangefeedID: changefeedID,
		Config:       cfg,
		DB:           db,
		Dialect:      d,
		driverURI:    driverURI,
		plans:        newPlanCache(opts.CarrierIsTarget),
		store:        newDDLTsStore(db, d, cfg),
	}
	b.plans.ignoreTargetColumns = opts.IgnoreTargetColumns
	b.plans.incrementalOnly = cfg.IncrementalOnly
	b.plans.validate = opts.ValidateTarget
	b.verifier = &ddlVerifier{ignoreTargetColumns: opts.IgnoreTargetColumns, db: db, dialect: d,
		store: b.store, forceReplicate: opts.ForceReplicate, incrementalOnly: cfg.IncrementalOnly}
	if cfg.AutoDDL {
		b.auto = &autoDDL{db: db, dialect: d, forceReplicate: opts.ForceReplicate}
		b.plans.auto = b.auto
	}
	return b, nil
}

// AdmitSnapshotTable validates an existing table using the same native plan as
// writes. The returned catalog is owned by the backend and must not be changed.
// Manual DDL mode guarantees this check cannot create or alter the table.
func (b *Backend) AdmitSnapshotTable(ctx context.Context, info *common.TableInfo) (*TargetTable, error) {
	if b.Config.AutoDDL || b.plans.carrierIsTarget {
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs("snapshot admission requires manual DDL and source row types")
	}
	plan, err := b.plans.get(ctx, b.Dialect, b.DB, info)
	if err != nil {
		return nil, err
	}
	return plan.target, nil
}

// NewWriter creates a DML writer on the shared pool.
func (b *Backend) NewWriter(ctx context.Context, stats *metrics.Statistics) *Writer {
	return newWriter(ctx, b.ChangefeedID, b.DB, b.Dialect, b.Config, b.plans, stats)
}

// SetTableSchemaStore gives the ddl_ts store the tables of the changefeed.
func (b *Backend) SetTableSchemaStore(s *commonEvent.TableSchemaStore) {
	b.store.tableSchemaStore = s
}

// WriteDDL records the DDL and waits for the target to match it. The DDL
// itself never runs on the target.
func (b *Backend) WriteDDL(ctx context.Context, event *commonEvent.DDLEvent) error {
	if event.TiDBOnly {
		return nil
	}
	if err := b.store.write(ctx, event, false); err != nil {
		return err
	}
	if b.auto != nil {
		stmts, err := b.auto.follow(ctx, event)
		if err != nil {
			return err
		}
		if len(stmts) > 0 {
			log.Info("SQL target followed a DDL",
				zap.Stringer("changefeed", b.ChangefeedID),
				zap.Uint64("commitTs", event.GetCommitTs()),
				zap.String("query", event.GetDDLQuery()),
				zap.Strings("statements", stmts))
		}
	}
	if err := b.verifier.verify(ctx, event); err != nil {
		return err
	}
	// The target may have changed with the DDL; read it again.
	b.plans.clear()
	log.Info("SQL target DDL verified",
		zap.Stringer("changefeed", b.ChangefeedID),
		zap.Uint64("commitTs", event.GetCommitTs()),
		zap.String("query", event.GetDDLQuery()))
	return b.store.write(ctx, event, true)
}

// TableRecoveryInfo implements the dispatcher manager's crash recovery: see
// mysql.Sink.GetTableRecoveryInfo, without syncpoints.
func (b *Backend) TableRecoveryInfo(ctx context.Context, tableIDs, startTsList []int64, removeDDLTs bool,
) ([]int64, []bool, []bool, error) {
	skipSyncpoint := make([]bool, len(startTsList))
	if removeDDLTs {
		if err := b.store.remove(ctx); err != nil {
			return nil, nil, nil, err
		}
		return startTsList, skipSyncpoint, make([]bool, len(startTsList)), nil
	}
	ddlTs, skipDML, err := b.store.recoveryInfo(ctx, tableIDs)
	if err != nil {
		return nil, nil, nil, err
	}
	out := make([]int64, len(startTsList))
	for i, ts := range ddlTs {
		if startTsList[i] > ts {
			skipDML[i] = false
		}
		out[i] = max(ts, startTsList[i])
	}
	return out, skipSyncpoint, skipDML, nil
}

// RemoveDDLTs deletes the bookkeeping rows of the changefeed.
func (b *Backend) RemoveDDLTs(ctx context.Context) error {
	return b.store.remove(ctx)
}

// RemoveDDLTsWithNewConn deletes the bookkeeping rows of the changefeed
// through a connection of its own, for a removed changefeed whose pool may
// already be closed.
func (b *Backend) RemoveDDLTsWithNewConn(ctx context.Context) error {
	db, err := b.Dialect.Open(ctx, b.driverURI, b.Config)
	if err != nil {
		return err
	}
	defer func() {
		if err := db.Close(); err != nil {
			log.Warn("close SQL target cleanup db failed", zap.Stringer("changefeed", b.ChangefeedID), zap.Error(err))
		}
	}()
	return newDDLTsStore(db, b.Dialect, b.Config).remove(ctx)
}

// Close closes the pool.
func (b *Backend) Close() {
	if err := b.DB.Close(); err != nil {
		log.Warn("close SQL target db failed", zap.Stringer("changefeed", b.ChangefeedID), zap.Error(err))
	}
}

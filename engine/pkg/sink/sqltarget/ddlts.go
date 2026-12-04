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

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	"github.com/pingcap/log"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

// Column order of the bookkeeping tables, which Dialect.DDLTsTable and
// Dialect.AckTable describe.
const (
	ddlTsColClusterID = iota
	ddlTsColChangefeed
	ddlTsColTableID
	ddlTsColDDLTs
	ddlTsColFinished
	ddlTsColIsSyncpoint
)

// ddlTsStore keeps, per table, the commit ts of the last block event the
// target saw, as the MySQL sink does in tidb_cdc.ddl_ts_v1. After a restart
// the dispatcher of a table starts at that ts: rows older than a DDL are
// never written to a target table that already has the new shape.
type ddlTsStore struct {
	db      *sql.DB
	dialect Dialect
	cfg     *Config

	tableSchemaStore *commonEvent.TableSchemaStore

	initMu sync.Mutex
	inited bool
}

func newDDLTsStore(db *sql.DB, d Dialect, cfg *Config) *ddlTsStore {
	return &ddlTsStore{db: db, dialect: d, cfg: cfg}
}

func (s *ddlTsStore) init(ctx context.Context) error {
	s.initMu.Lock()
	defer s.initMu.Unlock()
	if s.inited {
		return nil
	}
	for _, stmt := range s.dialect.BootstrapSQL() {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "create bookkeeping table: "+stmt)
		}
	}
	s.inited = true
	return nil
}

// tableIDs returns the tables a block event updates and drops.
func (s *ddlTsStore) tableIDs(event commonEvent.BlockEvent, finished bool) (update, drop []int64) {
	if blocked := event.GetBlockedTables(); blocked != nil {
		switch blocked.InfluenceType {
		case commonEvent.InfluenceTypeNormal:
			update = append(update, blocked.TableIDs...)
		case commonEvent.InfluenceTypeDB:
			update = append(update, s.tableSchemaStore.GetTableIdsByDB(blocked.SchemaID)...)
		case commonEvent.InfluenceTypeAll:
			update = append(update, s.tableSchemaStore.GetAllTableIds()...)
		}
	}
	for _, t := range event.GetNeedAddedTables() {
		update = append(update, t.TableID)
	}
	if !finished {
		return update, nil
	}
	dropped := event.GetNeedDroppedTables()
	if ddl, ok := event.(*commonEvent.DDLEvent); ok {
		switch ddl.GetDDLType() {
		case model.ActionDropColumn, model.ActionDropPrimaryKey, model.ActionDropIndex,
			model.ActionModifyColumn, model.ActionMultiSchemaChange:
			// These keep the physical table; keep its ddl_ts so that a
			// restart skips rows of the old shape. See the MySQL sink.
			dropped = nil
		}
	}
	if dropped != nil {
		switch dropped.InfluenceType {
		case commonEvent.InfluenceTypeNormal:
			drop = append(drop, dropped.TableIDs...)
		case commonEvent.InfluenceTypeDB:
			drop = append(drop, s.tableSchemaStore.GetNormalTableIdsByDB(dropped.SchemaID)...)
		case commonEvent.InfluenceTypeAll:
			drop = append(drop, s.tableSchemaStore.GetAllNormalTableIds()...)
		}
	}
	return update, drop
}

// write records a block event as started (finished false) or done.
func (s *ddlTsStore) write(ctx context.Context, event commonEvent.BlockEvent, finished bool) error {
	if err := s.init(ctx); err != nil {
		return err
	}
	update, drop := s.tableIDs(event, finished)
	if len(update) == 0 && len(drop) == 0 {
		log.Warn("block event influences no table; ddl_ts not written", zap.Any("event", event))
		return nil
	}
	t := s.dialect.DDLTsTable()
	all := []int{ddlTsColClusterID, ddlTsColChangefeed, ddlTsColTableID, ddlTsColDDLTs, ddlTsColFinished, ddlTsColIsSyncpoint}
	key := []int{ddlTsColClusterID, ddlTsColChangefeed, ddlTsColTableID}
	var stmts []statement
	ts := int64(event.GetCommitTs())
	per := max(1, min(s.dialect.MaxParams()/len(all), s.dialect.MaxRows()))
	for start := 0; start < len(update); start += per {
		end := min(start+per, len(update))
		args := make([]any, 0, (end-start)*len(all))
		for _, id := range update[start:end] {
			args = append(args, s.cfg.ClusterID, s.cfg.ChangefeedID, id, ts, finished, false)
		}
		stmts = append(stmts, statement{sql: s.dialect.UpsertSQL(t, all, key, end-start), args: args})
	}
	per = max(1, min(s.dialect.MaxParams()/len(key), s.dialect.MaxRows()))
	for start := 0; start < len(drop); start += per {
		end := min(start+per, len(drop))
		args := make([]any, 0, (end-start)*len(key))
		for _, id := range drop[start:end] {
			args = append(args, s.cfg.ClusterID, s.cfg.ChangefeedID, id)
		}
		stmts = append(stmts, statement{sql: s.dialect.DeleteSQL(t, key, end-start), args: args})
	}
	return s.execTxn(ctx, stmts)
}

func (s *ddlTsStore) execTxn(ctx context.Context, stmts []statement) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "write ddl_ts: begin")
	}
	for _, st := range stmts {
		if _, err = tx.ExecContext(ctx, st.sql, st.args...); err != nil {
			_ = tx.Rollback()
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "write ddl_ts: "+st.sql)
		}
	}
	if err = tx.Commit(); err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "write ddl_ts: commit")
	}
	return nil
}

// recoveryInfo returns, for each table, the ts to start from and whether
// the DML at that ts is already written, following
// mysql.Writer.GetTableRecoveryInfo. A table without a row starts at 0.
func (s *ddlTsStore) recoveryInfo(ctx context.Context, tableIDs []int64) ([]int64, []bool, error) {
	startTs := make([]int64, len(tableIDs))
	skipDML := make([]bool, len(tableIDs))
	if err := s.init(ctx); err != nil {
		return nil, nil, err
	}
	t := s.dialect.DDLTsTable()
	d := s.dialect
	query := fmt.Sprintf("SELECT %s, %s, %s FROM %s.%s WHERE %s = %s AND %s = %s",
		d.QuoteIdent(t.Columns[ddlTsColTableID].Name), d.QuoteIdent(t.Columns[ddlTsColDDLTs].Name),
		d.QuoteIdent(t.Columns[ddlTsColFinished].Name),
		d.QuoteIdent(t.Schema), d.QuoteIdent(t.Name),
		d.QuoteIdent(t.Columns[ddlTsColClusterID].Name), d.Placeholder(1),
		d.QuoteIdent(t.Columns[ddlTsColChangefeed].Name), d.Placeholder(2))
	rows, err := s.db.QueryContext(ctx, query, s.cfg.ClusterID, s.cfg.ChangefeedID)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read ddl_ts")
	}
	defer rows.Close()
	type item struct {
		ts       int64
		finished bool
	}
	items := make(map[int64]item)
	for rows.Next() {
		var (
			id  int64
			row item
		)
		if err := rows.Scan(&id, &row.ts, &row.finished); err != nil {
			return nil, nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read ddl_ts")
		}
		items[id] = row
	}
	if err := rows.Err(); err != nil {
		return nil, nil, errors.WrapError(errors.ErrSQLTargetQuery, err, "read ddl_ts")
	}
	for i, id := range tableIDs {
		row, ok := items[id]
		if !ok {
			continue
		}
		if row.finished {
			startTs[i] = row.ts
		} else {
			// The DDL may not have been applied: replay it, but not the
			// rows at its ts, which were written before it.
			startTs[i] = row.ts - 1
			skipDML[i] = true
		}
	}
	return startTs, skipDML, nil
}

// remove deletes the rows of the changefeed, for a new or removed one.
func (s *ddlTsStore) remove(ctx context.Context) error {
	if err := s.init(ctx); err != nil {
		return err
	}
	d := s.dialect
	var stmts []statement
	for _, t := range []*TargetTable{d.DDLTsTable(), d.AckTable()} {
		stmts = append(stmts, statement{
			sql: fmt.Sprintf("DELETE FROM %s.%s WHERE %s = %s AND %s = %s",
				d.QuoteIdent(t.Schema), d.QuoteIdent(t.Name),
				d.QuoteIdent(t.Columns[ddlTsColClusterID].Name), d.Placeholder(1),
				d.QuoteIdent(t.Columns[ddlTsColChangefeed].Name), d.Placeholder(2)),
			args: []any{s.cfg.ClusterID, s.cfg.ChangefeedID},
		})
	}
	return s.execTxn(ctx, stmts)
}

// acked reports whether the operator acknowledged the DDL at ts.
func (s *ddlTsStore) acked(ctx context.Context, ts uint64) (bool, error) {
	if err := s.init(ctx); err != nil {
		return false, err
	}
	d := s.dialect
	t := d.AckTable()
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s.%s WHERE %s = %s AND %s = %s AND %s = %s",
		d.QuoteIdent(t.Schema), d.QuoteIdent(t.Name),
		d.QuoteIdent(t.Columns[0].Name), d.Placeholder(1),
		d.QuoteIdent(t.Columns[1].Name), d.Placeholder(2),
		d.QuoteIdent(t.Columns[2].Name), d.Placeholder(3))
	var n int
	if err := s.db.QueryRowContext(ctx, query, s.cfg.ClusterID, s.cfg.ChangefeedID, int64(ts)).Scan(&n); err != nil {
		return false, errors.WrapError(errors.ErrSQLTargetQuery, err, "read DDL acknowledgements")
	}
	return n > 0, nil
}

// ackSQL is the statement an operator runs to acknowledge the DDL at ts.
func (s *ddlTsStore) ackSQL(ts uint64) string {
	d := s.dialect
	t := d.AckTable()
	return fmt.Sprintf("INSERT INTO %s.%s (%s, %s, %s) VALUES ('%s', '%s', %d)",
		d.QuoteIdent(t.Schema), d.QuoteIdent(t.Name),
		d.QuoteIdent(t.Columns[0].Name), d.QuoteIdent(t.Columns[1].Name), d.QuoteIdent(t.Columns[2].Name),
		sqlString(s.cfg.ClusterID), sqlString(s.cfg.ChangefeedID), ts)
}

func sqlString(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			out = append(out, '\'')
		}
		out = append(out, s[i])
	}
	return string(out)
}

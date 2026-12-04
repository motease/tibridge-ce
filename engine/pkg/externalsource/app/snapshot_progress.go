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

package app

import (
	"context"
	"database/sql"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// targetSnapshotProgress keeps the progress records of the parallel
// snapshot of an applier in its checkpoint schema, created when a snapshot
// first clears them.
type targetSnapshotProgress struct {
	db      *sql.DB
	t       targetSQL
	schema  string
	applier string
	table   string
	created bool
}

var _ externalsource.SnapshotProgressStore = (*targetSnapshotProgress)(nil)

func newTargetSnapshotProgress(db *sql.DB, t targetSQL, schema, applier string) *targetSnapshotProgress {
	return &targetSnapshotProgress{
		db: db, t: t, schema: schema, applier: applier,
		table: t.quote(schema, "external_source_snapshot_progress"),
	}
}

func (p *targetSnapshotProgress) wrap(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, what+" the snapshot progress")
}

func (p *targetSnapshotProgress) create(ctx context.Context) error {
	if p.created {
		return nil
	}
	if _, err := p.db.ExecContext(ctx, p.t.createSchema(p.schema)); err != nil {
		return p.wrap(err, "create the schema of")
	}
	if _, err := p.db.ExecContext(ctx, p.t.createTableIfMissing(p.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  record_id `+p.t.uint64Type()+` NOT NULL,
  progress `+p.t.longTextType()+`,
  PRIMARY KEY (applier_name, record_id))`)); err != nil {
		return p.wrap(err, "create")
	}
	p.created = true
	return nil
}

func (p *targetSnapshotProgress) Next(ctx context.Context) (uint64, error) {
	if err := p.create(ctx); err != nil {
		return 0, err
	}
	var last sql.NullInt64
	if err := p.db.QueryRowContext(ctx, p.t.rebind("SELECT MAX(record_id) FROM "+p.table+" WHERE applier_name = ?"),
		p.applier).Scan(&last); err != nil {
		return 0, p.wrap(err, "read")
	}
	return uint64(last.Int64) + 1, nil
}

func (p *targetSnapshotProgress) Save(ctx context.Context, id uint64, data []byte) error {
	if err := p.create(ctx); err != nil {
		return err
	}
	_, err := p.db.ExecContext(ctx, p.t.rebind("INSERT INTO "+p.table+" (applier_name, record_id, progress) VALUES (?, ?, ?)"),
		p.applier, id, string(data))
	return p.wrap(err, "save")
}

func (p *targetSnapshotProgress) Load(ctx context.Context, id uint64) ([]byte, error) {
	if err := p.create(ctx); err != nil {
		return nil, err
	}
	var data sql.NullString
	err := p.db.QueryRowContext(ctx, p.t.rebind("SELECT progress FROM "+p.table+" WHERE applier_name = ? AND record_id = ?"),
		p.applier, id).Scan(&data)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, p.wrap(err, "load")
	}
	return []byte(data.String), nil
}

func (p *targetSnapshotProgress) Clear(ctx context.Context, keep uint64) error {
	if err := p.create(ctx); err != nil {
		return err
	}
	_, err := p.db.ExecContext(ctx, p.t.rebind("DELETE FROM "+p.table+" WHERE applier_name = ? AND record_id <> ?"),
		p.applier, keep)
	return p.wrap(err, "clear")
}

func (p *targetSnapshotProgress) PruneBefore(ctx context.Context, record uint64) error {
	if record == 0 {
		return nil
	}
	if err := p.create(ctx); err != nil {
		return err
	}
	_, err := p.db.ExecContext(ctx, p.t.rebind("DELETE FROM "+p.table+" WHERE applier_name = ? AND record_id < ?"), p.applier, record)
	return p.wrap(err, "prune")
}

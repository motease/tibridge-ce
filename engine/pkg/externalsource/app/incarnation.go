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
	"fmt"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
)

// incarnationStore records the incarnation (RESETLOGS_CHANGE#) of the Oracle
// database a LogMiner capture runs on. It lives beside the checkpoint in a
// side table of the checkpoint schema, so the checkpoint format stays
// untouched: a checkpoint written by a release without this table loads as
// before, and the capture adopts the incarnation it reads.
type incarnationStore struct {
	db      *sql.DB
	t       targetSQL
	table   string
	applier string
	source  string
}

func newIncarnationStore(ctx context.Context, o *Options, db *sql.DB) (*incarnationStore, error) {
	t := o.target()
	s := &incarnationStore{
		db: db, t: t, table: t.quote(o.CheckpointSchema, "external_source_incarnation"),
		applier: o.ApplierName, source: o.SourceID,
	}
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(s.table, ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  incarnation `+t.uint64Type()+` NOT NULL)`)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create incarnation table")
	}
	return s, nil
}

// load returns the incarnation the capture recorded, and whether it did.
func (s *incarnationStore) load(ctx context.Context) (uint64, bool, error) {
	var source string
	var incarnation uint64
	err := s.db.QueryRowContext(ctx, s.t.rebind("SELECT source_id, incarnation FROM "+s.table+
		" WHERE applier_name = ?"), s.applier).Scan(&source, &incarnation)
	if err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load incarnation")
	}
	if source != s.source {
		return 0, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("incarnation of applier %s belongs to source %q, not %q", s.applier, source, s.source))
	}
	return incarnation, true, nil
}

// save records the incarnation the capture runs on now. One process writes
// it, so delete and insert need no transaction: a crash in between leaves no
// record, and the next start adopts the incarnation it reads.
func (s *incarnationStore) save(ctx context.Context, incarnation uint64) error {
	t := s.t
	if _, err := s.db.ExecContext(ctx, t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ?"), s.applier); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "delete incarnation")
	}
	if _, err := s.db.ExecContext(ctx, t.rebind("INSERT INTO "+s.table+
		" (applier_name, source_id, incarnation) VALUES (?, ?, ?)"),
		s.applier, s.source, incarnation); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "record incarnation")
	}
	return nil
}

// checkIncarnation compares the incarnation the capture recorded with the one
// the database has now, and records the current one where none was recorded
// or the capture has no checkpoint to protect. A mismatch when a checkpoint
// exists is ErrExternalSourceIncarnation: the redo after the checkpoint is
// gone — a physical standby was recreated, or the database was opened with
// RESETLOGS — and only a new snapshot can get the capture past it. Schema
// recovery copies the targets again; without it, the operator deletes the
// checkpoint.
func checkIncarnation(ctx context.Context, oracleDB, target *sql.DB, o *Options, hasCheckpoint bool) error {
	current, err := oraclelogminer.DatabaseIncarnation(ctx, oracleDB)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read the incarnation of the Oracle database")
	}
	if current == 0 {
		// V$DATABASE gives none: nothing to compare, as before the change
		return nil
	}
	inc, err := newIncarnationStore(ctx, o, target)
	if err != nil {
		return err
	}
	stored, ok, err := inc.load(ctx)
	if err != nil {
		return err
	}
	if ok && hasCheckpoint && stored != current {
		return errors.ErrExternalSourceIncarnation.GenWithStackByArgs(fmt.Sprintf(
			"the Oracle database has incarnation %d, the capture recorded %d: the redo after the checkpoint is gone, "+
				"as when a physical standby is recreated or the database is opened with RESETLOGS; "+
				"run with --schema-recovery follow to copy the targets again, or delete the checkpoint", current, stored))
	}
	return inc.save(ctx, current)
}

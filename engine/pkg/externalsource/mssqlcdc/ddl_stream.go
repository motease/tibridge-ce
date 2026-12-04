// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"go.etcd.io/bbolt"
)

// Pin only the original bootstrap catalogs. Once confirmed catalogs exist,
// callers cannot rebind the reader to today's source metadata.
func (j *ddlCommitJournal) pinReaderCatalogs(schema txnfile.Schema, catalogs map[int64]ddlTableCatalog) error {
	return j.update(func(tx *bbolt.Tx) error {
		state, err := j.read(tx)
		if err != nil {
			return err
		}
		if state.Catalogs != nil {
			return nil
		}
		if state.Confirmed != state.Identity.Start || state.Pending != nil || schema.SourceID != state.Identity.SourceID {
			return errSchema("native DDL reader has no original bootstrap catalog")
		}
		if err := validateDDLCatalogs(schema, catalogs, state.Instances); err != nil {
			return err
		}
		state.Catalogs = catalogs
		return j.write(tx, state)
	})
}

// stageNextDDLCommit never publishes a partially read source transaction. A
// ready pending group is resumed from its own durable bytes before any reread.
func stageNextDDLCommit(ctx context.Context, db *sql.DB, j *ddlCommitJournal) (bool, error) {
	state, err := j.load()
	if err != nil {
		return false, err
	}
	if state.Pending != nil {
		return true, nil
	}
	group, err := readNextDDLCommit(ctx, db, state, j.maxEntries, j.maxBytes)
	if err != nil {
		return false, err
	}
	if group == nil {
		return false, nil
	}
	if err := j.stageGroup(group.Commit, group.Rows, group.Events, group.NoChanges); err != nil {
		return false, err
	}
	return true, nil
}
func stepOrderedDDL(ctx context.Context, db *sql.DB, j *ddlCommitJournal, p *txnfile.LocalPublisher, streamID string) (bool, error) {
	start, hasStart, err := p.CaptureStart(ctx)
	if err != nil {
		return false, err
	}
	if hasStart && start.SnapshotID != "" {
		tail, _, exists, err := p.Tail(ctx)
		if err != nil {
			return false, err
		}
		if !exists || tail.Txn.Snapshot {
			return false, errSchema("SQL Server ordered stream cannot read through an unfinished frozen snapshot")
		}
	}
	advanced, err := stageNextDDLCommit(ctx, db, j)
	if err != nil || !advanced {
		return false, err
	}
	if err := publishPendingDDL(ctx, j, p, streamID, nil); err != nil {
		return false, err
	}
	return true, nil
}
func streamOrderedDDL(ctx context.Context, db *sql.DB, j *ddlCommitJournal, p *txnfile.LocalPublisher, streamID string, poll time.Duration) error {
	if poll <= 0 {
		return errSchema("native DDL stream needs a positive polling interval")
	}
	for {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		advanced, err := stepOrderedDDL(ctx, db, j, p, streamID)
		if err != nil {
			return err
		}
		if !advanced {
			if err := externalsource.Wait(ctx, poll); err != nil {
				return err
			}
		}
	}
}

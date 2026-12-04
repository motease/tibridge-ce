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
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

const (
	schemaRecoveryOff             = "off"
	schemaRecoveryFollow          = "follow"
	schemaRecoveryTargetArchive   = "archive"
	schemaRecoveryTargetOverwrite = "overwrite"
	// schemaRecoveryTargetTruncate empties target tables someone else
	// keeps (no --create-target-tables) and copies the source into them
	// again, in their structure.
	schemaRecoveryTargetTruncate = "truncate"
)

// schemaRecovery records the intent before any target DDL. A retry can finish
// archiving after a crash without archiving a newly created snapshot table.
// The marker is removed only after the new snapshot checkpoint is durable.
type schemaRecovery struct {
	db      *sql.DB
	table   string
	options *Options
	mapping *externalsource.MappingConfig
	router  *externalsource.Router
	pending bool
	phase   string
	suffix  string
	// objectsTable holds the objects of a scoped recovery, which replaces
	// only the targets that a schema change affects (recoveryObject);
	// objects are those of the pending one, none for the whole mapping.
	objectsTable string
	objects      []recoveryObject
	// stalls is the table of the fallback (--schema-recovery-fallback):
	// since when the capture fails at one checkpoint position, and when
	// the fallback last rebuilt the targets. Empty without the fallback.
	stalls string
}

// fallbackInterval is the least time between two rebuilds of the fallback:
// a failure that a new snapshot does not get past would archive the targets
// again and again otherwise.
const fallbackInterval = 24 * time.Hour

// fallbackRepairs reports whether a new snapshot gets past err: a change the
// source cannot decode or that lacks its key, a lost redo log or an
// unreadable snapshot SCN (ErrExternalSourceFeed), or a target table the
// applier cannot use (ErrExternalSourceTargetTable). A row the target cannot
// hold, invalid configuration and a missing object meet the same failure
// after a new snapshot.
func fallbackRepairs(err error) bool {
	return errors.Is(err, errors.ErrExternalSourceFeed) || errors.Is(err, errors.ErrExternalSourceTargetTable)
}

func newSchemaRecovery(ctx context.Context, o *Options, mapping *externalsource.MappingConfig,
	router *externalsource.Router,
) (*schemaRecovery, error) {
	db, err := openTarget(ctx, o)
	if err != nil {
		return nil, err
	}
	t := o.target()
	r := &schemaRecovery{
		db: db, table: t.quote(o.CheckpointSchema, "external_source_schema_recovery"),
		options: o, mapping: mapping, router: router,
	}
	if _, err := db.ExecContext(ctx, t.createSchema(o.CheckpointSchema)); err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create schema recovery database")
	}
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(r.table, ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  phase VARCHAR(16) NOT NULL,
  archive_suffix VARCHAR(16) NOT NULL)`)); err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create schema recovery table")
	}
	r.objectsTable = t.quote(o.CheckpointSchema, "external_source_schema_recovery_objects")
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(r.objectsTable, ` (
  applier_name VARCHAR(128) NOT NULL,
  object_name VARCHAR(255) NOT NULL,
  kind VARCHAR(8) NOT NULL,
  phase VARCHAR(16) NOT NULL,
  scn VARCHAR(40) NOT NULL,
  PRIMARY KEY (applier_name, object_name))`)); err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create schema recovery objects table")
	}
	if o.SchemaRecoveryFallback > 0 {
		r.stalls = t.quote(o.CheckpointSchema, "external_source_schema_recovery_stall")
		if _, err := db.ExecContext(ctx, t.createTableIfMissing(r.stalls, ` (
  applier_name VARCHAR(128) NOT NULL PRIMARY KEY,
  source_id VARCHAR(255) NOT NULL,
  position VARCHAR(255) NOT NULL,
  failing_since `+t.uint64Type()+` NOT NULL,
  last_fallback `+t.uint64Type()+` NOT NULL)`)); err != nil {
			db.Close()
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create schema recovery stall table")
		}
	}
	if err := r.load(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return r, nil
}

func (r *schemaRecovery) load(ctx context.Context) error {
	var source string
	err := r.db.QueryRowContext(ctx, r.options.target().rebind("SELECT source_id, phase, archive_suffix FROM "+r.table+
		" WHERE applier_name = ?"), r.options.ApplierName).Scan(&source, &r.phase, &r.suffix)
	if err == sql.ErrNoRows {
		r.pending = false
		return nil
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load schema recovery")
	}
	if source != r.options.SourceID || r.phase != "archive" && r.phase != "snapshot" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid schema recovery state of applier %s", r.options.ApplierName))
	}
	r.pending = true
	return r.loadObjects(ctx)
}

func (r *schemaRecovery) hasCheckpoint(ctx context.Context) (bool, error) {
	store, err := newCheckpointStore(ctx, r.options, r.db)
	if err != nil {
		return false, err
	}
	_, found, err := store.Load(ctx)
	return found, err
}

// stalled records that the pipeline failed at the current checkpoint
// position, and reports whether it has been failing there, without
// progress, for --schema-recovery-fallback: the fallback then rebuilds the
// targets. refused names why it does not, when the fallback rebuilt them
// less than fallbackInterval ago. The record survives restarts of the
// process, which a platform makes after every exit.
func (r *schemaRecovery) stalled(ctx context.Context, now time.Time) (rebuild bool, refused string, err error) {
	store, err := newCheckpointStore(ctx, r.options, r.db)
	if err != nil {
		return false, "", err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil {
		return false, "", err
	}
	position := ""
	if found {
		position = fmt.Sprintf("%s@%d", ckpt.Position, ckpt.CommitSeq)
	}
	t := r.options.target()
	var (
		source, at  string
		since, last uint64
	)
	err = r.db.QueryRowContext(ctx, t.rebind("SELECT source_id, position, failing_since, last_fallback FROM "+r.stalls+
		" WHERE applier_name = ?"), r.options.ApplierName).Scan(&source, &at, &since, &last)
	exists := err == nil
	if err != nil && err != sql.ErrNoRows {
		return false, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load schema recovery stall")
	}
	if !exists || source != r.options.SourceID || at != position {
		// A new episode: the capture fails somewhere else than before.
		if source != r.options.SourceID {
			last = 0
		}
		if exists {
			if _, err := r.db.ExecContext(ctx, t.rebind("DELETE FROM "+r.stalls+" WHERE applier_name = ?"),
				r.options.ApplierName); err != nil {
				return false, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "record schema recovery stall")
			}
		}
		if _, err := r.db.ExecContext(ctx, t.rebind("INSERT INTO "+r.stalls+
			" (applier_name, source_id, position, failing_since, last_fallback) VALUES (?, ?, ?, ?, ?)"),
			r.options.ApplierName, r.options.SourceID, position, uint64(now.Unix()), last); err != nil {
			return false, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "record schema recovery stall")
		}
		return false, "", nil
	}
	if now.Sub(time.Unix(int64(since), 0)) < r.options.SchemaRecoveryFallback {
		return false, "", nil
	}
	if last != 0 && now.Sub(time.Unix(int64(last), 0)) < fallbackInterval {
		return false, fmt.Sprintf("the schema recovery fallback rebuilt the target tables at %s already and does not again within %s",
			time.Unix(int64(last), 0).UTC().Format(time.RFC3339), fallbackInterval), nil
	}
	if _, err := r.db.ExecContext(ctx, t.rebind("UPDATE "+r.stalls+
		" SET position = '', failing_since = 0, last_fallback = ? WHERE applier_name = ?"),
		uint64(now.Unix()), r.options.ApplierName); err != nil {
		return false, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "record schema recovery fallback")
	}
	return true, "", nil
}

// begin records a recovery of the targets that scope names, or of every
// target when scope is nil. A recovery pending already takes in the targets
// of scope, or becomes one of every target.
func (r *schemaRecovery) begin(ctx context.Context, scope *recoveryScope) error {
	if r.pending && len(r.objects) != 0 {
		done, err := r.finishedScope(ctx)
		if err != nil {
			return err
		}
		if done {
			if err := r.finish(ctx); err != nil {
				return err
			}
		}
	}
	if r.pending {
		if len(r.objects) == 0 {
			// one of every target holds them all
			return nil
		}
		if scope == nil {
			return r.widen(ctx)
		}
		if err := r.loadObjects(ctx); err != nil {
			return err
		}
		if r.stuckBehind(scope) {
			// the fallback of a scoped recovery: a new snapshot of every
			// target starts the capture after that redo
			log.Warn("external source schema recovery cannot get past the redo of the targets it copies again, "+
				"a new snapshot will replace every target",
				zap.String("applier", r.options.ApplierName), zap.Strings("copy", scope.Copy), zap.Uint64("changeSCN", scope.SCN))
			return r.widen(ctx)
		}
		return r.extend(ctx, scope)
	}
	if r.objectsTable != "" {
		// objects a crash left behind the end of an earlier recovery
		if err := r.exec(ctx, "record schema recovery", "DELETE FROM "+r.objectsTable+" WHERE applier_name = ?",
			r.options.ApplierName); err != nil {
			return err
		}
	}
	var nonce [6]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "generate schema recovery archive name")
	}
	suffix := hex.EncodeToString(nonce[:])
	t := r.options.target()
	if _, err := r.db.ExecContext(ctx, t.rebind(t.insertIgnore("INSERT INTO "+r.table+
		" (applier_name, source_id, phase, archive_suffix) VALUES (?, ?, 'archive', ?)")),
		r.options.ApplierName, r.options.SourceID, suffix); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "record schema recovery")
	}
	if scope != nil {
		if err := r.extend(ctx, scope); err != nil {
			return err
		}
	}
	if err := r.load(ctx); err != nil {
		return err
	}
	if scope != nil {
		log.Warn("external source schema changed, the targets it affects will be copied again inside the stream",
			zap.String("applier", r.options.ApplierName), zap.Strings("copy", scope.Copy), zap.Strings("covered", scope.Cover),
			zap.String("targetPolicy", r.options.SchemaRecoveryTarget), zap.String("archiveSuffix", r.suffix))
		return nil
	}
	log.Warn("external source schema changed, a new snapshot will replace the target tables",
		zap.String("applier", r.options.ApplierName), zap.String("targetPolicy", r.options.SchemaRecoveryTarget),
		zap.String("archiveSuffix", r.suffix))
	return nil
}

// prepare archives the target tables and removes the old checkpoint. Both
// operations can be repeated: a crash after either one leaves the marker.
// check, when set, tells whether a new snapshot can replace the targets at
// all, before any is archived: when it fails, the targets are kept, and the
// recovery stays pending, retried while a source object is missing
// (ErrExternalSourceObjectMissing), or stopped until a restart.
func (r *schemaRecovery) prepare(ctx context.Context, store externalsource.TargetCheckpointStore,
	check func(context.Context, *externalsource.MappingConfig) error,
) error {
	if r.options.rowKeyRecovery {
		// Stable recovery stages and reconciles in place; it must not enter
		// either the scoped archive path or checkpoint deletion below.
		return nil
	}
	if r.pending && len(r.objects) != 0 {
		return r.prepareScope(ctx, store, check)
	}
	if !r.pending || r.phase == "snapshot" {
		return nil
	}
	if err := checkRowKeyIdentityReset(r.mapping.Tables); err != nil {
		return err
	}
	if check != nil {
		if err := check(ctx, r.mapping); err != nil {
			return errors.Annotate(err, "schema recovery kept the target tables")
		}
	}
	type targetName struct{ schema, table string }
	seen := make(map[targetName]struct{})
	var targets []targetName
	for _, mapping := range r.mapping.Tables {
		rule, ok, err := r.router.Resolve(mapping.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot resolve " + mapping.Source)
		}
		name := targetName{rule.TargetSchema, rule.TargetTable}
		if _, ok := seen[name]; !ok {
			seen[name] = struct{}{}
			targets = append(targets, name)
		}
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].schema != targets[j].schema {
			return targets[i].schema < targets[j].schema
		}
		return targets[i].table < targets[j].table
	})
	for _, name := range targets {
		if err := r.archive(ctx, name.schema, name.table); err != nil {
			return err
		}
	}
	t := r.options.target()
	if err := store.Delete(ctx); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, t.rebind("UPDATE "+r.table+" SET phase = 'snapshot' WHERE applier_name = ? AND source_id = ?"),
		r.options.ApplierName, r.options.SourceID); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "advance schema recovery")
	}
	r.phase = "snapshot"
	return nil
}

func (r *schemaRecovery) complete(ctx context.Context, store externalsource.TargetCheckpointStore) error {
	if !r.pending || len(r.objects) != 0 {
		// a scoped recovery ends once the checkpoint passes its copies
		// (finishedScope)
		return nil
	}
	if _, found, err := store.Load(ctx); err != nil {
		return err
	} else if !found {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("schema recovery has no new snapshot checkpoint")
	}
	if _, err := r.db.ExecContext(ctx, r.options.target().rebind("DELETE FROM "+r.table+" WHERE applier_name = ? AND source_id = ?"),
		r.options.ApplierName, r.options.SourceID); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "finish schema recovery")
	}
	r.pending = false
	log.Info("external source schema recovery prepared a new snapshot", zap.String("applier", r.options.ApplierName))
	return nil
}

// archive moves the target schema.table aside, drops it under the overwrite
// policy, or empties it under the truncate policy; it does nothing when a
// crash left it done.
func (r *schemaRecovery) archive(ctx context.Context, targetSchema, targetTable string) error {
	t := r.options.target()
	// The names the table has in the target, where they may differ in
	// letter case from the mapping.
	schema, table, err := t.catalogName(ctx, r.db, targetSchema, targetTable)
	if err != nil {
		return err
	}
	oldExists, err := targetExists(ctx, t, r.db, &externalsource.ResolvedRule{TargetSchema: targetSchema, TargetTable: targetTable})
	if err != nil {
		return err
	}
	if r.options.SchemaRecoveryTarget == schemaRecoveryTargetTruncate {
		// the table stays, as its owner made it: the new snapshot fills it
		if !oldExists {
			return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(
				common.QuoteSchema(targetSchema, targetTable), "missing during schema recovery, which keeps the target tables")
		}
		if _, err := r.db.ExecContext(ctx, "TRUNCATE TABLE "+t.quote(schema, table)); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err, "empty target table for schema recovery")
		}
		log.Info("external source emptied a target table for schema recovery",
			zap.String("applier", r.options.ApplierName), zap.String("target", common.QuoteSchema(targetSchema, targetTable)))
		return nil
	}
	if r.options.SchemaRecoveryTarget == schemaRecoveryTargetOverwrite {
		if oldExists {
			if _, err := r.db.ExecContext(ctx, "DROP TABLE "+t.quote(schema, table)); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err, "drop target table for schema recovery")
			}
			log.Info("external source removed a target table for schema recovery",
				zap.String("applier", r.options.ApplierName), zap.String("target", common.QuoteSchema(targetSchema, targetTable)))
		}
		return nil
	}
	archive := archiveTableName(table, r.suffix, t.maxNameLen())
	archiveExists, err := targetExists(ctx, t, r.db, &externalsource.ResolvedRule{TargetSchema: schema, TargetTable: archive})
	if err != nil {
		return err
	}
	if archiveExists {
		if oldExists {
			return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(
				common.QuoteSchema(targetSchema, targetTable), "both current and archived tables exist during schema recovery")
		}
		return nil
	}
	if !oldExists {
		return errors.ErrExternalSourceTargetTable.GenWithStackByArgs(
			common.QuoteSchema(targetSchema, targetTable), "missing during schema recovery")
	}
	if _, err := r.db.ExecContext(ctx, t.renameTable(schema, table, archive)); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err, "archive target table for schema recovery")
	}
	log.Info("external source archived a target table for schema recovery",
		zap.String("applier", r.options.ApplierName), zap.String("target", common.QuoteSchema(targetSchema, targetTable)),
		zap.String("archive", common.QuoteSchema(targetSchema, archive)))
	return nil
}

func archiveTableName(table, suffix string, maxName int) string {
	postfix := "_old_" + suffix
	name := []rune(table)
	if len(name)+len(postfix) > maxName {
		// Long target names can share the same truncated prefix. Keep a
		// fingerprint of the full name so their archives remain distinct.
		hash := sha256.Sum256([]byte(table))
		postfix = "_" + hex.EncodeToString(hash[:4]) + postfix
		table = string(name[:maxName-len(postfix)])
	}
	return table + postfix
}

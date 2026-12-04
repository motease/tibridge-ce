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
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"go.uber.org/zap"
)

// A scoped schema recovery replaces only the targets that a schema change
// affects: the tables it changed, or the Views that read them or that it
// replaced. Their targets are archived, created again, and copied as of one
// SCN inside the stream (oraclelogminer.Resnapshot), while every other
// target stays in place and follows the stream from the checkpoint. The
// recovery ends once the checkpoint passes the copies.

const (
	// recoveryCopy marks a mapping source whose target is copied again.
	recoveryCopy = "copy"
	// recoveryCover marks a base table, OWNER.TABLE, whose changes the
	// copies of the Views that read it hold up to their SCN.
	recoveryCover = "cover"
	// resnapshotAsIs marks the SCN of copies taken without flashback.
	resnapshotAsIs = "/current"
)

// recoveryScope is what a schema change affects.
type recoveryScope struct {
	// Copy are the mapping sources whose targets are copied again.
	Copy []string
	// Cover are base tables, OWNER.TABLE, whose changes the copies hold.
	Cover []string
	// SCN is the SCN of the change that stopped the capture, 0 when unknown.
	SCN uint64
}

// ScopedRecovery is implemented by an Extension that tells which of its
// objects a schema change affects.
type ScopedRecovery interface {
	// RecoveryScope returns, as OWNER.NAME, the mapped objects whose targets
	// a schema change of changed, OWNER.NAME, affects, and the base tables
	// whose changes their copies hold; ok is false when it cannot tell, and
	// every target is replaced.
	RecoveryScope(changed []string) (copies, covered []string, ok bool)
}

// recoveryObject is an object of a scoped recovery.
type recoveryObject struct {
	name string
	kind string
	// phase is "archive" while the target of a copied object is still to
	// be archived, "snapshot" after.
	phase string
	// scn is the SCN of the copies, 0 until it is picked; asIs marks copies
	// taken without flashback.
	scn  uint64
	asIs bool
}

// recoveryScopeFor returns the scope of a schema change of changed, the
// objects named by a SchemaChangeError, or nil to replace every target: for
// the sources that cannot copy objects inside the stream, or when ext cannot
// tell what the change affects.
func recoveryScopeFor(o *Options, mapping *externalsource.MappingConfig, ext Extension, changed []string) *recoveryScope {
	if o.Source != SourceLogMiner || len(changed) == 0 {
		return nil
	}
	copies, covered := changed, []string(nil)
	if sr, ok := ext.(ScopedRecovery); ok {
		if copies, covered, ok = sr.RecoveryScope(changed); !ok {
			return nil
		}
	}
	want := make(map[string]bool, len(copies))
	for _, c := range copies {
		want[strings.ToUpper(c)] = true
	}
	scope := &recoveryScope{Cover: covered}
	for _, r := range mapping.Tables {
		owner, name, err := oraclelogminer.SplitTable(r.Source)
		if err == nil && want[owner+"."+name] {
			scope.Copy = append(scope.Copy, r.Source)
		}
	}
	if len(scope.Copy) == 0 {
		return nil
	}
	return scope
}

func (r *schemaRecovery) loadObjects(ctx context.Context) error {
	r.objects = nil
	if r.objectsTable == "" {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, r.options.target().rebind("SELECT object_name, kind, phase, scn FROM "+r.objectsTable+
		" WHERE applier_name = ? ORDER BY object_name"), r.options.ApplierName)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load schema recovery objects")
	}
	defer rows.Close()
	for rows.Next() {
		var o recoveryObject
		var scn string
		if err := rows.Scan(&o.name, &o.kind, &o.phase, &scn); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load schema recovery objects")
		}
		scn, o.asIs = strings.CutSuffix(scn, resnapshotAsIs)
		if o.scn, err = strconv.ParseUint(scn, 10, 64); err != nil ||
			o.kind != recoveryCopy && o.kind != recoveryCover || o.phase != "archive" && o.phase != "snapshot" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("invalid schema recovery object %s of applier %s", o.name, r.options.ApplierName))
		}
		r.objects = append(r.objects, o)
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load schema recovery objects")
	}
	return nil
}

func (r *schemaRecovery) exec(ctx context.Context, what, query string, args ...any) error {
	if _, err := r.db.ExecContext(ctx, r.options.target().rebind(query), args...); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, what)
	}
	return nil
}

// extend adds the objects of scope to the recovery. The copies already taken
// are taken again with the new ones, at a new SCN.
// stuckBehind reports whether a scoped recovery cannot get past the redo it
// copies again: the capture stopped once more at a change of objects that
// the recovery copies or covers, at or below the SCN of its copies, which
// hold that change. Its copies would be planned again and again.
func (r *schemaRecovery) stuckBehind(scope *recoveryScope) bool {
	scn, _ := r.scopeSCN()
	if scn == 0 || scope.SCN == 0 || scope.SCN > scn {
		return false
	}
	has := make(map[string]bool, len(r.objects))
	for _, o := range r.objects {
		has[strings.ToUpper(o.name)] = true
	}
	for _, name := range append(append([]string(nil), scope.Copy...), scope.Cover...) {
		if !has[strings.ToUpper(name)] {
			return false
		}
	}
	return true
}

func (r *schemaRecovery) extend(ctx context.Context, scope *recoveryScope) error {
	if err := r.loadObjects(ctx); err != nil {
		return err
	}
	has := make(map[string]bool, len(r.objects))
	for _, o := range r.objects {
		has[o.name] = true
	}
	t := r.options.target()
	add := func(name, kind string) error {
		if has[name] {
			return nil
		}
		has[name] = true
		return r.exec(ctx, "record schema recovery object", t.insertIgnore("INSERT INTO "+r.objectsTable+
			" (applier_name, object_name, kind, phase, scn) VALUES (?, ?, ?, ?, '0')"),
			r.options.ApplierName, name, kind, map[string]string{recoveryCopy: "archive", recoveryCover: "snapshot"}[kind])
	}
	added := false
	for _, name := range scope.Copy {
		added = added || !has[name]
		if err := add(name, recoveryCopy); err != nil {
			return err
		}
	}
	for _, name := range scope.Cover {
		if err := add(strings.ToUpper(name), recoveryCover); err != nil {
			return err
		}
	}
	if err := r.exec(ctx, "record schema recovery object", "UPDATE "+r.objectsTable+" SET scn = '0' WHERE applier_name = ?",
		r.options.ApplierName); err != nil {
		return err
	}
	if added && r.pending {
		if err := r.exec(ctx, "record schema recovery", "UPDATE "+r.table+" SET phase = 'archive' WHERE applier_name = ? AND source_id = ?",
			r.options.ApplierName, r.options.SourceID); err != nil {
			return err
		}
		r.phase = "archive"
	}
	if r.pending {
		log.Warn("external source schema changed again, the targets it affects are copied again with the others",
			zap.String("applier", r.options.ApplierName), zap.Strings("copy", scope.Copy), zap.Strings("covered", scope.Cover))
	}
	return r.loadObjects(ctx)
}

// widen turns a scoped recovery into one of every target, as for a schema
// change whose scope is unknown: the targets it created again are dropped,
// their archives stay.
func (r *schemaRecovery) widen(ctx context.Context) error {
	if err := r.dropCopies(ctx); err != nil {
		return err
	}
	if err := r.exec(ctx, "record schema recovery", "UPDATE "+r.table+" SET phase = 'archive' WHERE applier_name = ? AND source_id = ?",
		r.options.ApplierName, r.options.SourceID); err != nil {
		return err
	}
	if err := r.exec(ctx, "record schema recovery", "DELETE FROM "+r.objectsTable+" WHERE applier_name = ?", r.options.ApplierName); err != nil {
		return err
	}
	r.objects, r.phase = nil, "archive"
	log.Warn("external source schema changed where the applier cannot tell what it affects, a new snapshot will replace every target",
		zap.String("applier", r.options.ApplierName))
	return nil
}

// dropCopies drops the targets that a scoped recovery created again; the
// archives of the targets they replace stay.
func (r *schemaRecovery) dropCopies(ctx context.Context) error {
	if r.options.SchemaRecoveryTarget == schemaRecoveryTargetTruncate {
		// These tables belong to their owner, not the recovery. A widened
		// recovery empties them in prepare, without removing their structure.
		return nil
	}
	if err := checkRowKeyIdentityReset(r.copies().Tables); err != nil {
		return err
	}
	t := r.options.target()
	for _, o := range r.objects {
		if o.kind != recoveryCopy || o.phase != "snapshot" {
			continue
		}
		rule, ok, err := r.router.Resolve(o.name)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot resolve " + o.name)
		}
		exists, err := targetExists(ctx, t, r.db, rule)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		schema, table, err := t.catalogName(ctx, r.db, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		if _, err := r.db.ExecContext(ctx, "DROP TABLE "+t.quote(schema, table)); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err, "drop a target copied again for schema recovery")
		}
	}
	return nil
}

// scopeSCN returns the SCN of the copies of a scoped recovery, 0 when it is
// not picked yet.
func (r *schemaRecovery) scopeSCN() (uint64, bool) {
	for _, o := range r.objects {
		if o.scn == 0 {
			return 0, false
		}
	}
	if len(r.objects) == 0 {
		return 0, false
	}
	return r.objects[0].scn, r.objects[0].asIs
}

// finishedScope reports whether the durable checkpoint is past the copies of
// a scoped recovery.
func (r *schemaRecovery) finishedScope(ctx context.Context) (bool, error) {
	scn, _ := r.scopeSCN()
	if scn == 0 {
		return false, nil
	}
	store, err := newCheckpointStore(ctx, r.options, r.db)
	if err != nil {
		return false, err
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil || !found {
		return false, err
	}
	return oraclelogminer.ResnapshotDone(ckpt.CommitSeq, scn), nil
}

// finish ends a scoped recovery whose copies the checkpoint passed.
func (r *schemaRecovery) finish(ctx context.Context) error {
	if err := r.exec(ctx, "finish schema recovery", "DELETE FROM "+r.objectsTable+" WHERE applier_name = ?", r.options.ApplierName); err != nil {
		return err
	}
	if err := r.exec(ctx, "finish schema recovery", "DELETE FROM "+r.table+" WHERE applier_name = ? AND source_id = ?",
		r.options.ApplierName, r.options.SourceID); err != nil {
		return err
	}
	var copies []string
	for _, o := range r.objects {
		if o.kind == recoveryCopy {
			copies = append(copies, o.name)
		}
	}
	r.pending, r.objects = false, nil
	log.Info("external source schema recovery copied the affected targets again", zap.String("applier", r.options.ApplierName),
		zap.Strings("copied", copies))
	return nil
}

// copies returns the mapping of the copied objects.
func (r *schemaRecovery) copies() *externalsource.MappingConfig {
	sub := *r.mapping
	sub.Tables = nil
	for _, t := range r.mapping.Tables {
		for _, o := range r.objects {
			if o.kind == recoveryCopy && o.name == t.Source {
				sub.Tables = append(sub.Tables, t)
				break
			}
		}
	}
	return &sub
}

// prepareScope archives the targets of the objects a scoped recovery copies
// again; the others, and the checkpoint, stay. Without a checkpoint, a new
// snapshot replaces every target anyway.
func (r *schemaRecovery) prepareScope(ctx context.Context, store externalsource.TargetCheckpointStore,
	check func(context.Context, *externalsource.MappingConfig) error,
) error {
	ckpt, found, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if !found {
		if err := r.widen(ctx); err != nil {
			return err
		}
		return r.prepare(ctx, store, check)
	}
	if scn, _ := r.scopeSCN(); scn != 0 && oraclelogminer.ResnapshotDone(ckpt.CommitSeq, scn) {
		return r.finish(ctx)
	}
	archive := false
	for _, o := range r.objects {
		archive = archive || o.phase == "archive"
	}
	if !archive {
		return nil
	}
	copies := r.copies()
	if err := checkRowKeyIdentityReset(copies.Tables); err != nil {
		return err
	}
	if check != nil {
		if err := check(ctx, copies); err != nil {
			return errors.Annotate(err, "schema recovery kept the target tables")
		}
	}
	for _, o := range r.objects {
		if o.phase != "archive" {
			continue
		}
		rule, ok, err := r.router.Resolve(o.name)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot resolve " + o.name)
		}
		if err := r.archive(ctx, rule.TargetSchema, rule.TargetTable); err != nil {
			return err
		}
		if err := r.exec(ctx, "advance schema recovery", "UPDATE "+r.objectsTable+" SET phase = 'snapshot' WHERE applier_name = ? AND object_name = ?",
			r.options.ApplierName, o.name); err != nil {
			return err
		}
	}
	if err := r.exec(ctx, "advance schema recovery", "UPDATE "+r.table+" SET phase = 'snapshot' WHERE applier_name = ? AND source_id = ?",
		r.options.ApplierName, r.options.SourceID); err != nil {
		return err
	}
	r.phase = "snapshot"
	return r.loadObjects(ctx)
}

// resnapshot plans the copies of a scoped recovery: it creates the targets
// archived, when the applier creates targets, and picks the SCN of the
// copies, above the checkpoint, into emptied targets; copies taken without
// flashback cannot resume, and are taken again after a restart inside them.
// It returns nil when no scoped recovery is pending. The objects of the
// result have no order yet.
func (r *schemaRecovery) resnapshot(ctx context.Context, store externalsource.TargetCheckpointStore, oracleDB *sql.DB,
	create func(*externalsource.MappingConfig) error,
) (*oraclelogminer.Resnapshot, error) {
	if r == nil || !r.pending || len(r.objects) == 0 || r.options.rowKeyRecovery {
		return nil, nil
	}
	ckpt, found, err := store.Load(ctx)
	if err != nil || !found {
		return nil, err
	}
	scn, asIs := r.scopeSCN()
	if scn != 0 && oraclelogminer.ResnapshotDone(ckpt.CommitSeq, scn) {
		return nil, r.finish(ctx)
	}
	copies := r.copies()
	replan := scn == 0 || asIs && !oraclelogminer.ResnapshotCovers(ckpt.CommitSeq, scn)
	if replan && r.options.CreateTargetTables {
		// The targets are created again, as the objects are now: they may
		// have changed again since.
		if err := r.dropCopies(ctx); err != nil {
			return nil, err
		}
	}
	if r.options.CreateTargetTables {
		if err := create(copies); err != nil {
			return nil, err
		}
	}
	var names []string
	for _, t := range copies.Tables {
		owner, name, err := oraclelogminer.SplitTable(t.Source)
		if err != nil {
			return nil, err
		}
		names = append(names, owner+"."+name)
	}
	if replan {
		if err := emptySnapshotTargets(ctx, SnapshotTruncate, r.options.target(), r.db, copies, "schema recovery"); err != nil {
			return nil, err
		}
		if scn, asIs, err = oraclelogminer.PickResnapshotSCN(ctx, oracleDB, r.options.Oracle.PDB, names,
			oraclelogminer.CommitSCN(ckpt.CommitSeq), oraclelogminer.Flashback(r.options.Oracle.Flashback)); err != nil {
			return nil, err
		}
		text := strconv.FormatUint(scn, 10)
		if asIs {
			text += resnapshotAsIs
		}
		if err := r.exec(ctx, "plan schema recovery", "UPDATE "+r.objectsTable+" SET scn = ? WHERE applier_name = ?",
			text, r.options.ApplierName); err != nil {
			return nil, err
		}
		if err := r.loadObjects(ctx); err != nil {
			return nil, err
		}
		log.Info("external source schema recovery copies the affected targets again at an SCN inside the stream",
			zap.String("applier", r.options.ApplierName), zap.Uint64("scn", scn), zap.Bool("asIs", asIs), zap.Strings("objects", names),
			zap.Uint64("checkpointSCN", oraclelogminer.CommitSCN(ckpt.CommitSeq)))
	}
	resnap := &oraclelogminer.Resnapshot{SCN: scn, AsIs: asIs, Covered: names}
	for _, n := range names {
		resnap.Objects = append(resnap.Objects, oraclelogminer.SnapshotTable{Name: n})
	}
	for _, o := range r.objects {
		if o.kind == recoveryCover {
			resnap.Covered = append(resnap.Covered, o.name)
		}
	}
	return resnap, nil
}

// orderResnapshot gives the copied objects the order of the snapshot of
// capture.
func orderResnapshot(resnap *oraclelogminer.Resnapshot, capture *Capture) {
	for i, o := range resnap.Objects {
		for _, s := range capture.Snapshot {
			if strings.EqualFold(s.Name, o.Name) {
				resnap.Objects[i] = s
				break
			}
		}
	}
}

// watchScope ends the scoped recovery once the durable checkpoint passes
// the copies at scn.
func (r *schemaRecovery) watchScope(ctx context.Context, store externalsource.TargetCheckpointStore, scn uint64) error {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		ckpt, found, err := store.Load(ctx)
		if err != nil || !found || !oraclelogminer.ResnapshotDone(ckpt.CommitSeq, scn) {
			continue
		}
		if err := r.finish(ctx); err != nil {
			log.Warn("external source cannot record the end of the schema recovery yet", zap.Error(err))
			continue
		}
		return nil
	}
}

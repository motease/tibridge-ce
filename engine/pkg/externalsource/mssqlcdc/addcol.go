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

package mssqlcdc

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// A capture instance keeps the columns its table had when it was enabled, so
// it omits the values of the columns ALTER TABLE ... ADD added. With
// Config.AddColumns the source follows such an ADD instead of stopping:
//
//   - followAdd binds the table to a capture instance that captures every
//     column, enabling one when none does. sys.sp_cdc_enable_table waits for
//     the open transactions that changed the table, so a transaction that
//     commits after the start LSN of the new instance has all its changes of
//     the table in the new change table.
//   - The changes up to that start LSN are read from the old instance,
//     without the added columns, and the window of changes ends there.
//   - switchTables applies a heartbeat at the switch position of the start
//     LSN and waits until the checkpoint holds it: a restart no longer reads
//     the old instance, whose rows lack the added columns, but completes the
//     switch. Then AddColumns adds the columns to the target table. Rows that
//     the table had before the ADD hold the value SQL Server filled them with,
//     which becomes the default of the target column.
//   - The rows whose values of the added columns differ from that value were
//     written after the ADD: they are read again from the table and written
//     at the switch position, so that a restart repeats the switch. The old
//     change table cannot tell them: an update of added columns alone leaves
//     no change there. When the filled value is not known, as for an identity
//     or a default of GETDATE(), every row is read again.
//   - A heartbeat at the start LSN ends the switch; the changes after it are
//     read from the new instance.
//
// The rows read again are as new as the table, and every change after the
// start LSN is applied again, with full row images, in safe mode: the target
// converges as after a snapshot.

// captureSwitch is a pending move of a table to a capture instance that
// captures the columns ADD added.
type captureSwitch struct {
	// instance holds the changes after its start LSN, at.
	instance string
	at       LSN
}

// Fill tells what the rows that a table had before ALTER TABLE ... ADD hold
// in an added column.
type Fill int

const (
	// FillNull rows hold NULL.
	FillNull Fill = iota
	// FillValue rows hold the default of the column, AddedColumn.Default.
	FillValue
	// FillUnknown rows hold values the source does not know, such as those
	// of an identity: every row is read again.
	FillUnknown
)

// AddedColumn is a column that ALTER TABLE ... ADD added to a captured table.
type AddedColumn struct {
	Column
	Fill Fill
	// Default is the value that the rows the table had before the ADD hold,
	// as a TiDB literal, with FillValue.
	Default string
	// definition is the SQL Server default of that value, with FillValue.
	definition string
}

// retireDelay is how long an old capture instance is kept after the sink
// flushed the switch away from it, which the checkpoint persists within its
// interval.
const retireDelay = 10 * time.Second

// retirement is an old capture instance of a finished switch, disabled once
// the checkpoint passed the switch.
type retirement struct {
	table    *Table
	instance string
	// start is the start of the instance, after the start of its successor
	start LSN
	after LSN
	// flushed is when the sink first flushed a position after the switch.
	flushed time.Time
}

// followAdd starts moving t, whose capture instance lacks columns ADD added,
// to a capture instance that captures every column: one that does, or one
// it enables, named for Config.CaptureOwner. The changes up to the start of
// the new instance are read from the old one.
func followAdd(ctx context.Context, cfg *Config, t *Table) error {
	nt, err := describeAgain(ctx, cfg.DB, t)
	if err != nil {
		return err
	}
	instances, err := captureInstances(ctx, cfg.DB, t.ObjectID)
	if err != nil {
		return err
	}
	name := matchInstance(nt, instances)
	if name == t.CaptureInstance && name != "" {
		// The table changed back to the columns its instance captures.
		t.Columns, t.Key, t.captured = nt.Columns, nt.Key, nil
		return nil
	}
	if name == "" {
		var taken string
		if instances, taken, err = freeInstance(ctx, cfg, t, instances); err != nil {
			return err
		}
		if taken != "" {
			// The table goes on without the added columns, until a slot is
			// free: their values come with the switch.
			if t.waiting != taken {
				t.waiting = taken
				log.Warn("mssql cdc cannot follow columns ADD added to a captured table: both capture instance slots are "+
					"taken; it reads the table without them and tries again until one is free. Drop the instance no "+
					"reader uses with sys.sp_cdc_disable_table, or set --mssql-retire-owned-cdc to let the applier "+
					"disable the older one it enabled",
					zap.Stringer("table", t), zap.String("instances", taken), zap.String("reads", t.CaptureInstance))
				return publishCaptures(ctx, cfg)
			}
			return nil
		}
		name = namedCaptureInstance(cfg.CaptureOwner, t.ObjectID, instances)
		log.Info("mssql cdc enables a capture instance that captures the columns ADD added; "+
			"it waits for the open transactions that changed the table",
			zap.Stringer("table", t), zap.String("captureInstance", name))
		if _, err := cfg.DB.ExecContext(ctx, `EXEC sys.sp_cdc_enable_table @source_schema = @p1, @source_name = @p2,
 @role_name = NULL, @supports_net_changes = 0, @capture_instance = @p3`, t.Schema, t.Name, name); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err,
				fmt.Sprintf("cannot enable a capture instance on %s that captures the columns ADD added, which needs db_owner", t))
		}
		if instances, err = captureInstances(ctx, cfg.DB, t.ObjectID); err != nil {
			return err
		}
		if matchInstance(nt, instances) != name {
			return errSchema(fmt.Sprintf("the capture instance %s enabled on %s does not capture its columns: "+
				"the table changed again; restart the applier to follow it", name, t))
		}
	}
	in := instanceNamed(instances, name)
	if in == nil {
		return errSchema(fmt.Sprintf("capture instance %s of table %s was dropped; restart the applier to follow the table", name, t))
	}
	t.switching, t.waiting = &captureSwitch{instance: name, at: in.startLSN}, ""
	log.Info("mssql cdc follows columns ADD added to a captured table: they are read from a new capture instance after its start",
		zap.Stringer("table", t), zap.String("from", t.CaptureInstance), zap.String("to", name),
		zap.Stringer("at", in.startLSN))
	return publishCaptures(ctx, cfg)
}

// freeInstance makes room for a new capture instance of t when it has two,
// the most SQL Server allows: with Config.RetireOwned it disables one named
// for this applier that t does not read, once a restart cannot read it.
// Without room it returns the names of the instances that take the slots.
func freeInstance(ctx context.Context, cfg *Config, t *Table, instances []captureInstance) ([]captureInstance, string, error) {
	if len(instances) < 2 {
		return instances, "", nil
	}
	names := make([]string, 0, len(instances))
	for _, in := range instances {
		names = append(names, in.name)
		if !cfg.RetireOwned || in.name == t.CaptureInstance || !ownedInstance(cfg.CaptureOwner, t.ObjectID, in.name) {
			continue
		}
		if err := waitRetirable(ctx, cfg, in.name); err != nil {
			return nil, "", err
		}
		if err := retireInstance(ctx, cfg.DB, t, in.name); err != nil {
			return nil, "", err
		}
		instances, err := captureInstances(ctx, cfg.DB, t.ObjectID)
		return instances, "", err
	}
	return nil, strings.Join(names, ","), nil
}

// ownedInstance reports whether the capture instance is one of the two names
// namedCaptureInstance gives the instances of owner.
func ownedInstance(owner string, objectID int64, name string) bool {
	if owner == "" {
		return false
	}
	first := namedCaptureInstance(owner, objectID, nil)
	second := namedCaptureInstance(owner, objectID, []captureInstance{{name: first}})
	return strings.EqualFold(name, first) || strings.EqualFold(name, second)
}

// retireInstance disables a capture instance of t, which deletes its change
// table; one already gone is left alone.
func retireInstance(ctx context.Context, db *sql.DB, t *Table, name string) error {
	var exists int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance = @p1", name).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`EXEC sys.sp_cdc_disable_table @source_schema = @p1, @source_name = @p2, @capture_instance = @p3`,
		t.Schema, t.Name, name); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err,
			fmt.Sprintf("cannot retire this applier's old capture instance %s of %s", name, t))
	}
	log.Warn("mssql applier retired its old CDC capture instance to follow a schema change",
		zap.Stringer("table", t), zap.String("captureInstance", name))
	return nil
}

// describeAgain describes the current columns and key of t.
func describeAgain(ctx context.Context, db *sql.DB, t *Table) (*Table, error) {
	nt := &Table{Schema: t.Schema, Name: t.Name, ObjectID: t.ObjectID, Rows: t.Rows}
	if err := nt.describe(ctx, db); err != nil {
		return nil, ClassifyError(err)
	}
	return nt, nil
}

func instanceNamed(instances []captureInstance, name string) *captureInstance {
	for i := range instances {
		if instances[i].name == name {
			return &instances[i]
		}
	}
	return nil
}

// capturedBy returns the indexes in t.Columns of the replicated columns that
// in captures, nil when it captures all of them, and whether in can serve t:
// it captures no column t lacks, and every key column.
func capturedBy(t *Table, in *captureInstance) ([]int, bool) {
	names := make(map[string]bool, len(t.Columns))
	for _, c := range t.Columns {
		names[strings.ToLower(c.Name)] = true
	}
	for name := range in.columns {
		if !names[name] {
			return nil, false
		}
	}
	var captured []int
	all := true
	for i, c := range t.Columns {
		if c.Computed {
			continue
		}
		if in.columns[strings.ToLower(c.Name)] {
			captured = append(captured, i)
			continue
		}
		if c.PrimaryKey {
			return nil, false
		}
		all = false
	}
	for _, k := range t.Key {
		if !in.columns[strings.ToLower(t.Columns[k].Name)] {
			return nil, false
		}
	}
	if all {
		return nil, true
	}
	return captured, true
}

// resumeSwitches binds every table to the capture instance that holds its
// changes after the checkpoint p, the one that started by then with the most
// columns, preferably named for this applier. A table whose instance lacks columns ADD added reads it until a
// newer instance that captures them starts, which followAdd enables when
// there is none; without AddColumns it keeps reading it. At a switch position
// (switching), a table whose instance starts at p moves to it from the older
// one now. With RetireOwned, instances named for this applier that a newer one
// replaced before p are disabled.
func resumeSwitches(ctx context.Context, cfg *Config, p LSN, switching bool) error {
	var readiness captureReadiness
	for _, t := range cfg.Tables {
		instances, err := readCaptureInstances(ctx, cfg.DB, t.ObjectID, true)
		if err != nil {
			return err
		}
		for i := range instances {
			in := &instances[i]
			if !in.startLSN.IsZero() {
				continue
			}
			pending := *t
			pending.CaptureInstance = in.name
			in.startLSN, err = readiness.minimum(ctx, cfg.DB, &pending)
			if err != nil {
				return err
			}
		}
		if switching {
			if moved, err := resumeSwitchAt(t, instances, p); err != nil || moved {
				if err != nil {
					return err
				}
				continue
			}
		}
		var (
			cur      *captureInstance
			captured []int
		)
		// More columns first, then an instance of this applier, which no
		// other reader disables, then the newest.
		better := func(n int, in *captureInstance, m int, cur *captureInstance) bool {
			if n != m {
				return n > m
			}
			owned, curOwned := ownedInstance(cfg.CaptureOwner, t.ObjectID, in.name), ownedInstance(cfg.CaptureOwner, t.ObjectID, cur.name)
			if owned != curOwned {
				return owned
			}
			return in.startLSN.Compare(cur.startLSN) > 0
		}
		count := func(idx []int) int {
			if idx == nil {
				return len(replicatedIndexes(t))
			}
			return len(idx)
		}
		for i := range instances {
			in := &instances[i]
			if in.startLSN.Compare(p.Next()) > 0 {
				continue
			}
			idx, ok := capturedBy(t, in)
			if !ok {
				continue
			}
			if cur == nil || better(count(idx), in, count(captured), cur) {
				cur, captured = in, idx
			}
		}
		if cur == nil {
			// checkValidity reports the instance bound before
			continue
		}
		t.CaptureInstance, t.captured, t.switching = cur.name, captured, nil
		// The instances of this applier that cur replaced, and those that
		// capture a column the table no longer has, which no reader of its
		// columns reads, are not read again.
		for i := range instances {
			in := &instances[i]
			if in.name == cur.name || !ownedInstance(cfg.CaptureOwner, t.ObjectID, in.name) ||
				!capturesDropped(t, in) && (captured != nil || in.startLSN.Compare(cur.startLSN) >= 0) {
				continue
			}
			if !cfg.RetireOwned {
				cfg.release(t, in.name, in.startLSN)
				continue
			}
			if err := retireInstance(ctx, cfg.DB, t, in.name); err != nil {
				return err
			}
		}
		if captured == nil {
			continue
		}
		if full := instanceNamed(instances, matchInstance(t, instances)); full != nil && full.startLSN.Compare(p.Next()) > 0 {
			t.switching = &captureSwitch{instance: full.name, at: full.startLSN}
			log.Info("mssql cdc resumes following columns ADD added to a captured table",
				zap.Stringer("table", t), zap.String("from", cur.name), zap.String("to", full.name),
				zap.Stringer("at", full.startLSN))
			continue
		}
		if cfg.AddColumns == nil {
			// it reads cur without the added columns until another reader
			// enables an instance that captures them
			t.lacking = true
			continue
		}
		if err := followAdd(ctx, cfg, t); err != nil {
			return err
		}
	}
	readiness.ready()
	return nil
}

// followPassively moves t, whose source reads it without columns ADD added
// (no AddColumns), to an instance that captures every column once another
// reader, such as the table applier, enabled one: at its start, or at once
// when it started before from. The columns read stay the same, so nothing
// is read again; the old instance is released once the checkpoint passed the
// switch, and a scheduler can disable it.
func followPassively(ctx context.Context, cfg *Config, t *Table, from LSN) error {
	nt, err := describeAgain(ctx, cfg.DB, t)
	if err != nil {
		return err
	}
	instances, err := captureInstances(ctx, cfg.DB, t.ObjectID)
	if err != nil {
		return err
	}
	name := matchInstance(nt, instances)
	if name == "" || name == t.CaptureInstance {
		return nil
	}
	in := instanceNamed(instances, name)
	t.lacking = false
	if in.startLSN.Compare(from) > 0 {
		t.switching = &captureSwitch{instance: name, at: in.startLSN}
		log.Info("mssql cdc moves a captured table to an instance another reader enabled for columns ADD added, at its start",
			zap.Stringer("table", t), zap.String("from", t.CaptureInstance), zap.String("to", name),
			zap.Stringer("at", in.startLSN))
		return publishCaptures(ctx, cfg)
	}
	// It holds every change after from: the changes it holds were committed by
	// transactions that changed the table after it was enabled.
	old := t.CaptureInstance
	var oldStart LSN
	if o := instanceNamed(instances, old); o != nil {
		oldStart = o.startLSN
	}
	t.CaptureInstance = name
	cfg.retiring = append(cfg.retiring, retirement{table: t, instance: old, start: oldStart, after: from})
	log.Info("mssql cdc moved a captured table to an instance another reader enabled for columns ADD added",
		zap.Stringer("table", t), zap.String("from", old), zap.String("to", name), zap.Stringer("at", from))
	return publishCaptures(ctx, cfg)
}

// capturesDropped reports whether the instance captures a column t no
// longer has.
func capturesDropped(t *Table, in *captureInstance) bool {
	names := make(map[string]bool, len(t.Columns))
	for _, c := range t.Columns {
		names[strings.ToLower(c.Name)] = true
	}
	for name := range in.columns {
		if !names[name] {
			return true
		}
	}
	return false
}

// resumeSwitchAt finds the switch of t at its switch position p: an instance
// that starts at p and captures every column, and an older one that captures
// fewer, which the changes up to p were read from.
func resumeSwitchAt(t *Table, instances []captureInstance, p LSN) (bool, error) {
	full := instanceNamed(instances, matchInstance(t, instances))
	if full == nil || full.startLSN != p {
		return false, nil
	}
	var (
		old      *captureInstance
		captured []int
	)
	for i := range instances {
		in := &instances[i]
		if in.startLSN.Compare(p) >= 0 {
			continue
		}
		if idx, ok := capturedBy(t, in); ok && idx != nil && (old == nil || len(idx) > len(captured)) {
			old, captured = in, idx
		}
	}
	if old == nil {
		return false, errSchema(fmt.Sprintf("table %s was moving to capture instance %s at LSN %s, but the instance "+
			"it moved from was dropped; delete the checkpoint to take a new snapshot", t, full.name, p))
	}
	t.CaptureInstance, t.captured = old.name, captured
	t.switching = &captureSwitch{instance: full.name, at: p}
	log.Info("mssql cdc resumes moving a captured table to the capture instance that captures the columns ADD added",
		zap.Stringer("table", t), zap.String("from", old.name), zap.String("to", full.name), zap.Stringer("at", p))
	return true, nil
}

// switchBound is the first switch point after from up to to, or to.
func switchBound(cfg *Config, from, to LSN) LSN {
	for _, t := range cfg.Tables {
		if s := t.switching; s != nil && s.at.Compare(from) > 0 && s.at.Compare(to) < 0 {
			to = s.at
		}
	}
	return to
}

// checkSwitches fails when a table would move to a capture instance that
// started at or before from: the changes since were read without the added
// columns, and no switch can read them again.
func checkSwitches(cfg *Config, from LSN) error {
	for _, t := range cfg.Tables {
		if sw := t.switching; sw != nil && sw.at.Compare(from) <= 0 {
			return errSchema(fmt.Sprintf("capture instance %s of table %s, which captures the columns ADD added, started at "+
				"LSN %s, before the position %s, so the changes since were read without them; delete the checkpoint "+
				"to take a new snapshot", sw.instance, t, sw.at, from))
		}
	}
	return nil
}

// switchesAt reports whether a table moves to its new capture instance at lsn.
func switchesAt(cfg *Config, lsn LSN) bool {
	for _, t := range cfg.Tables {
		if t.switching != nil && t.switching.at == lsn {
			return true
		}
	}
	return false
}

// switchTables moves the tables whose new capture instances start at at to
// them, once the changes up to at were read from their old instances. It
// applies a heartbeat at the switch position of at and waits until the
// checkpoint holds it, unless resumed there: a restart then completes the
// switch instead of applying the rows of the old instances, which lack the
// added columns, to the target tables that have them. The rows read again
// are at the switch position too, until the final heartbeat at at.
func switchTables(ctx context.Context, cfg *Config, at LSN, seq uint64, f *flow, resumed bool) (uint64, error) {
	pos := switchPosition(cfg.DatabaseID, at)
	if !resumed {
		seq++
		if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: pos}, 0); err != nil {
			return seq, err
		}
		if err := f.persisted(ctx, seq); err != nil {
			return seq, err
		}
	}
	for _, t := range cfg.Tables {
		if t.switching == nil || t.switching.at != at {
			continue
		}
		var err error
		if seq, err = switchTable(ctx, cfg, t, pos, seq, f); err != nil {
			return seq, err
		}
	}
	seq++
	if err := f.apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: StreamPosition(cfg.DatabaseID, at)}, 0); err != nil {
		return seq, err
	}
	return seq, publishCaptures(ctx, cfg)
}

// switchTable moves t to its new capture instance: AddColumns adds the
// columns the new instance captures and the old one does not to the target,
// and the rows whose values of them the old instance omitted are read again
// and applied at pos.
func switchTable(ctx context.Context, cfg *Config, t *Table, pos externalsource.Position, seq uint64, f *flow) (uint64, error) {
	sw := t.switching
	nt, err := describeAgain(ctx, cfg.DB, t)
	if err != nil {
		return seq, err
	}
	instances, err := captureInstances(ctx, cfg.DB, t.ObjectID)
	if err != nil {
		return seq, err
	}
	in := instanceNamed(instances, sw.instance)
	if in == nil {
		return seq, errSchema(fmt.Sprintf("capture instance %s of table %s, which captures the columns ADD added, was dropped; "+
			"delete the checkpoint to take a new snapshot", sw.instance, t))
	}
	if cfg.AddColumns == nil {
		// The same columns are read from the new instance: the added ones stay
		// out, and nothing is read again.
		old := t.CaptureInstance
		var oldStart LSN
		if o := instanceNamed(instances, old); o != nil {
			oldStart = o.startLSN
		}
		t.CaptureInstance, t.switching = sw.instance, nil
		cfg.retiring = append(cfg.retiring, retirement{table: t, instance: old, start: oldStart, after: sw.at})
		log.Info("mssql cdc moved a captured table to the capture instance another reader enabled for columns ADD added",
			zap.Stringer("table", t), zap.String("from", old), zap.String("to", sw.instance), zap.Stringer("at", sw.at))
		return seq, nil
	}
	captured, ok := capturedBy(nt, in)
	if !ok {
		return seq, errSchema(fmt.Sprintf("capture instance %s does not capture the key of table %s, or captures a dropped column; "+
			"delete the checkpoint to take a new snapshot", sw.instance, t))
	}
	old := t.CaptureInstance
	read := make(map[string]bool, len(t.Columns))
	for _, i := range t.capturedIndexes() {
		read[strings.ToLower(t.Columns[i].Name)] = true
	}
	idx := captured
	if idx == nil {
		idx = replicatedIndexes(nt)
	}
	var added []AddedColumn
	for _, i := range idx {
		if !read[strings.ToLower(nt.Columns[i].Name)] {
			added = append(added, AddedColumn{Column: nt.Columns[i]})
		}
	}
	var replicated []string
	if len(added) > 0 {
		if err := classifyAdded(ctx, cfg.DB, nt, old, added); err != nil {
			return seq, err
		}
		if replicated, err = cfg.AddColumns(ctx, nt, added); err != nil {
			return seq, err
		}
	}
	t.Columns, t.Key, t.captured, t.CaptureInstance, t.switching = nt.Columns, nt.Key, captured, sw.instance, nil
	if len(replicated) > 0 {
		var (
			changed []AddedColumn
			all     bool
		)
		for _, name := range replicated {
			for _, c := range added {
				if c.Name == name {
					changed = append(changed, c)
					all = all || c.Fill == FillUnknown
				}
			}
		}
		start := time.Now()
		var rows int64
		if seq, rows, err = refill(ctx, cfg, t, changed, all, pos, seq, f); err != nil {
			return seq, err
		}
		log.Info("mssql cdc read the rows again whose values of the added columns differ from what the rows before the ADD hold",
			zap.Stringer("table", t), zap.Strings("columns", replicated), zap.Bool("everyRow", all),
			zap.Int64("rows", rows), zap.Duration("duration", time.Since(start).Round(time.Millisecond)))
	}
	// a restart from a checkpoint before the switch reads the old instance
	var oldStart LSN
	if in := instanceNamed(instances, old); in != nil {
		oldStart = in.startLSN
	}
	cfg.retiring = append(cfg.retiring, retirement{table: t, instance: old, start: oldStart, after: sw.at})
	log.Info("mssql cdc moved a captured table to the capture instance that captures the columns ADD added",
		zap.Stringer("table", t), zap.String("from", old), zap.String("to", sw.instance), zap.Stringer("at", sw.at))
	return seq, nil
}

// retireDue disables, with RetireOwned, or else releases the old capture
// instances of finished switches once the sink has flushed a position after
// the switch for retireDelay: a restart reads them no more.
func retireDue(ctx context.Context, cfg *Config, f *flow) error {
	if len(cfg.retiring) == 0 {
		return nil
	}
	wm, err := decodePosition(f.sink.Watermark().Position)
	if err != nil || wm.snapshot != nil {
		return nil
	}
	keep, changed := cfg.retiring[:0], false
	for _, r := range cfg.retiring {
		switch {
		case wm.lsn.Compare(r.after) < 0:
		case r.flushed.IsZero():
			r.flushed = time.Now()
		case time.Since(r.flushed) >= retireDelay:
			if cfg.RetireOwned && ownedInstance(cfg.CaptureOwner, r.table.ObjectID, r.instance) {
				if err := retireInstance(ctx, cfg.DB, r.table, r.instance); err != nil {
					return err
				}
			} else {
				cfg.release(r.table, r.instance, r.start)
			}
			changed = true
			continue
		}
		keep = append(keep, r)
	}
	cfg.retiring = keep
	if changed {
		return publishCaptures(ctx, cfg)
	}
	return nil
}

// waitRetirable waits until retireDue would disable the old capture instance
// of a finished switch; an instance of no pending switch is not needed by the
// checkpoint.
func waitRetirable(ctx context.Context, cfg *Config, name string) error {
	for {
		pending := false
		for _, r := range cfg.retiring {
			pending = pending || r.instance == name
		}
		if !pending || cfg.flow == nil {
			return nil
		}
		if err := retireDue(ctx, cfg, cfg.flow); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// classifyAdded sets how the rows the table had before the ADD were filled
// in each added column, from its default and the DDL recorded for the old
// capture instance.
func classifyAdded(ctx context.Context, db *sql.DB, t *Table, old string, added []AddedColumn) error {
	type info struct {
		identity bool
		def      string
	}
	infos := make(map[string]info, len(t.Columns))
	rows, err := db.QueryContext(ctx, `SELECT c.name, c.is_identity, ISNULL(dc.definition, N'')
 FROM sys.columns c LEFT JOIN sys.default_constraints dc ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
 WHERE c.object_id = @p1`, t.ObjectID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			name string
			in   info
		)
		if err := rows.Scan(&name, &in.identity, &in.def); err != nil {
			rows.Close()
			return err
		}
		infos[strings.ToLower(name)] = in
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	names := make([]string, len(added))
	for i, c := range added {
		names[i] = c.Name
	}
	defs, err := addedBy(ctx, db, old, names)
	if err != nil {
		return err
	}
	for i := range added {
		c := &added[i]
		in := infos[strings.ToLower(c.Name)]
		d, defined := defs[strings.ToLower(c.Name)]
		c.Fill, c.Default = fillOf(&c.Column, in.identity, in.def, d, defined)
		if c.Fill == FillValue {
			c.definition = in.def
		}
	}
	return nil
}

// fillOf tells what the rows a table had before ADD hold in the added column
// c with default constraint def, given its definition d in the ADD when
// defined.
func fillOf(c *Column, identity bool, def string, d addDefinition, defined bool) (Fill, string) {
	switch {
	case identity || c.DataType == "timestamp":
		// values generated for every row
		return FillUnknown, ""
	case def == "":
		if defined && d.hasDefault {
			// the default of the ADD was dropped since
			return FillUnknown, ""
		}
		// NULL, or a NOT NULL column added to an empty table
		return FillNull, ""
	case c.Nullable && !defined:
		// WITH VALUES decides, and the ADD is not known
		return FillUnknown, ""
	case c.Nullable && !d.withValues:
		return FillNull, ""
	}
	if lit, ok := defaultLiteral(c, def); ok {
		return FillValue, lit
	}
	return FillUnknown, ""
}

// addedBy reads the DDL recorded for capture instance old and returns the
// definitions of the columns in the first ALTER TABLE ... ADD that added
// them.
func addedBy(ctx context.Context, db *sql.DB, old string, columns []string) (map[string]addDefinition, error) {
	want := make(map[string]bool, len(columns))
	for _, c := range columns {
		want[strings.ToLower(c)] = true
	}
	rows, err := db.QueryContext(ctx, `SELECT h.ddl_command
 FROM cdc.ddl_history h JOIN cdc.change_tables ct ON ct.object_id = h.object_id
 WHERE ct.capture_instance = @p1 ORDER BY h.ddl_lsn`, old)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	defs := make(map[string]addDefinition)
	for rows.Next() {
		var command string
		if err := rows.Scan(&command); err != nil {
			return nil, err
		}
		if !additiveDDL.MatchString(command) {
			continue
		}
		cols, _ := parseAddColumns(command)
		for name, d := range cols {
			if _, seen := defs[name]; want[name] && !seen {
				defs[name] = d
			}
		}
	}
	return defs, rows.Err()
}

// refill reads the rows of t again whose values of the added columns differ
// from what the rows the table had before the ADD hold, which SQL Server
// compares exactly, or every row when all, and applies them at pos in
// transactions of SnapshotChunkRows rows. It returns the last CommitSeq and
// the rows it read.
func refill(ctx context.Context, cfg *Config, t *Table, added []AddedColumn, all bool,
	pos externalsource.Position, seq uint64, f *flow,
) (uint64, int64, error) {
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return seq, 0, err
	}
	defer conn.Close()
	c := &copier{cfg: cfg, conn: conn, seq: seq, flow: f, fixed: &pos, table: t, start: time.Now()}
	if all {
		err := c.copy(ctx, nil)
		return c.seq, c.read, err
	}
	repl := t.capturedIndexes()
	columns := make([]string, len(repl))
	for i, r := range repl {
		columns[i] = "s." + quoteIdent(t.Columns[r].Name)
	}
	query := "SELECT " + strings.Join(columns, ", ") + " FROM " + t.quoted() + " AS s WHERE " + filledDiffers(added)
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return c.seq, 0, err
	}
	defer rows.Close()
	for {
		batch, _, size, more, err := c.readRows(rows, repl, cfg.SnapshotChunkRows)
		if err != nil {
			return c.seq, c.read, err
		}
		if len(batch) > 0 {
			if err := c.apply(ctx, batch, size, ""); err != nil {
				return c.seq, c.read, err
			}
		}
		if !more {
			return c.seq, c.read, nil
		}
	}
}

// filledDiffers is the condition of the rows whose values of the added
// columns differ from what the rows the table had before the ADD hold: NULL,
// or the default of the column converted to its type. Texts compare by their
// bytes, letter case and trailing blanks included.
func filledDiffers(added []AddedColumn) string {
	terms := make([]string, len(added))
	for i, c := range added {
		col := "s." + quoteIdent(c.Name)
		if c.Fill != FillValue {
			terms[i] = col + " IS NOT NULL"
			continue
		}
		value := "CONVERT(" + TypeText(c.Column) + ", " + c.definition + ")"
		switch c.DataType {
		case "char", "varchar", "nchar", "nvarchar":
			terms[i] = fmt.Sprintf("%s IS NULL OR %s COLLATE Latin1_General_BIN2 <> %s COLLATE Latin1_General_BIN2 OR DATALENGTH(%s) <> DATALENGTH(%s)",
				col, col, value, col, value)
		default:
			terms[i] = fmt.Sprintf("%s IS NULL OR %s <> %s", col, col, value)
		}
	}
	return "(" + strings.Join(terms, ") OR (") + ")"
}

// addDefinition is what ALTER TABLE ... ADD says of an added column.
type addDefinition struct {
	hasDefault bool
	// withValues fills the rows the table had with the default, which
	// otherwise fills only a NOT NULL column.
	withValues bool
}

// parseAddColumns reads the columns an ALTER TABLE ... ADD statement adds,
// by lower case name, and what their definitions say; ok is false for a
// statement it cannot read. Constraints it adds are skipped.
func parseAddColumns(stmt string) (map[string]addDefinition, bool) {
	toks, ok := sqlTokens(stmt)
	if !ok {
		return nil, false
	}
	i := 0
	word := func(w string) bool {
		if i < len(toks) && toks[i].kind == tokWord && strings.EqualFold(toks[i].text, w) {
			i++
			return true
		}
		return false
	}
	if !word("ALTER") || !word("TABLE") {
		return nil, false
	}
	// the table name, of up to four parts
	for {
		if i >= len(toks) || (toks[i].kind != tokWord && toks[i].kind != tokIdent) {
			return nil, false
		}
		i++
		if i < len(toks) && toks[i].is(".") {
			i++
			continue
		}
		break
	}
	if word("WITH") && !word("CHECK") && !word("NOCHECK") {
		return nil, false
	}
	if !word("ADD") {
		return nil, false
	}
	cols := make(map[string]addDefinition)
	for i < len(toks) && !toks[i].is(";") {
		// one item, up to a comma outside parentheses
		start, depth := i, 0
		for ; i < len(toks) && !toks[i].is(";"); i++ {
			if toks[i].is("(") {
				depth++
			} else if toks[i].is(")") {
				depth--
			} else if toks[i].is(",") && depth == 0 {
				break
			}
		}
		item := toks[start:i]
		if i < len(toks) && toks[i].is(",") {
			i++
		}
		if len(item) == 0 {
			return nil, false
		}
		first := item[0]
		if first.kind == tokWord {
			switch strings.ToUpper(first.text) {
			case "CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "DEFAULT", "INDEX", "PERIOD", "CONNECTION":
				continue
			}
		}
		if first.kind != tokWord && first.kind != tokIdent {
			return nil, false
		}
		var d addDefinition
		depth = 0
		for j := 1; j < len(item); j++ {
			switch {
			case item[j].is("("):
				depth++
			case item[j].is(")"):
				depth--
			case depth == 0 && item[j].kind == tokWord && strings.EqualFold(item[j].text, "DEFAULT"):
				d.hasDefault = true
			case depth == 0 && item[j].kind == tokWord && strings.EqualFold(item[j].text, "WITH") &&
				j+1 < len(item) && item[j+1].kind == tokWord && strings.EqualFold(item[j+1].text, "VALUES"):
				d.withValues = true
			}
		}
		cols[strings.ToLower(first.text)] = d
	}
	return cols, true
}

type tokKind int

const (
	tokWord tokKind = iota
	tokIdent
	tokString
	tokOther
)

type sqlToken struct {
	kind tokKind
	// text is the word, the name of a quoted identifier, the value of a
	// string or the character
	text string
}

// is reports whether the token is the punctuation character ch.
func (t sqlToken) is(ch string) bool { return t.kind == tokOther && t.text == ch }

// sqlTokens splits T-SQL into words, quoted identifiers, strings and other
// characters, skipping comments; ok is false for an unterminated string,
// identifier or comment.
func sqlTokens(s string) ([]sqlToken, bool) {
	var toks []sqlToken
	r := []rune(s)
	for i := 0; i < len(r); {
		c := r[i]
		switch {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '-' && i+1 < len(r) && r[i+1] == '-':
			for i < len(r) && r[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < len(r) && r[i+1] == '*':
			depth := 0
			for {
				if i+1 >= len(r) {
					return nil, false
				}
				if r[i] == '/' && r[i+1] == '*' {
					depth++
					i += 2
				} else if r[i] == '*' && r[i+1] == '/' {
					depth--
					i += 2
					if depth == 0 {
						break
					}
				} else {
					i++
				}
			}
		case c == '[' || c == '"':
			end := ']'
			if c == '"' {
				end = '"'
			}
			var b strings.Builder
			i++
			for {
				if i >= len(r) {
					return nil, false
				}
				if r[i] == end {
					if i+1 < len(r) && r[i+1] == end {
						b.WriteRune(end)
						i += 2
						continue
					}
					i++
					break
				}
				b.WriteRune(r[i])
				i++
			}
			toks = append(toks, sqlToken{kind: tokIdent, text: b.String()})
		case c == '\'' || (c == 'N' || c == 'n') && i+1 < len(r) && r[i+1] == '\'':
			if c != '\'' {
				i++
			}
			var b strings.Builder
			i++
			for {
				if i >= len(r) {
					return nil, false
				}
				if r[i] == '\'' {
					if i+1 < len(r) && r[i+1] == '\'' {
						b.WriteRune('\'')
						i += 2
						continue
					}
					i++
					break
				}
				b.WriteRune(r[i])
				i++
			}
			toks = append(toks, sqlToken{kind: tokString, text: b.String()})
		case c == '_' || c == '@' || c == '#' || c == '$' || isLetter(c) || isDigit(c):
			j := i
			for j < len(r) && (r[j] == '_' || r[j] == '@' || r[j] == '#' || r[j] == '$' || r[j] == '.' && isDigit(c) ||
				isLetter(r[j]) || isDigit(r[j])) {
				j++
			}
			toks = append(toks, sqlToken{kind: tokWord, text: string(r[i:j])})
			i = j
		default:
			toks = append(toks, sqlToken{kind: tokOther, text: string(c)})
			i++
		}
	}
	return toks, true
}

func isLetter(c rune) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c > 127 }

func isDigit(c rune) bool { return c >= '0' && c <= '9' }

var (
	numberLiteral  = regexp.MustCompile(`^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$`)
	integerLiteral = regexp.MustCompile(`^[+-]?\d+$`)
)

// defaultLiteral renders the default constraint definition of column c,
// such as ((7)) or (N'x'), as the TiDB literal of the value SQL Server
// stores for it: numbers in number columns, and strings or integers in text
// columns, padded like char columns. Expressions, such as GETDATE(), and
// values of other types are not rendered.
func defaultLiteral(c *Column, def string) (string, bool) {
	s := strings.TrimSpace(def)
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' && balanced(s[1:len(s)-1]) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	text := false
	switch c.DataType {
	case "char", "varchar", "nchar", "nvarchar":
		text = !c.max()
	}
	if numberLiteral.MatchString(s) {
		s = strings.TrimPrefix(s, "+")
		switch c.DataType {
		case "tinyint", "smallint", "int", "bigint":
			// SQL Server truncates a fraction, TiDB rounds it
			if !integerLiteral.MatchString(s) {
				return "", false
			}
			return s, true
		case "bit":
			f, err := strconv.ParseFloat(s, 64)
			if err != nil {
				return "", false
			}
			if f != 0 {
				return "1", true
			}
			return "0", true
		case "decimal", "numeric", "money", "smallmoney":
			// a fraction longer than the scale would be rounded on both sides,
			// perhaps not alike
			if strings.ContainsAny(s, "eE") {
				return "", false
			}
			if _, frac, ok := strings.Cut(s, "."); ok && int64(len(frac)) > c.Scale {
				return "", false
			}
			return s, true
		case "float", "real":
			return s, true
		}
		if text && integerLiteral.MatchString(s) {
			return textLiteral(c, s)
		}
		return "", false
	}
	if !text {
		return "", false
	}
	toks, ok := sqlTokens(s)
	if !ok || len(toks) != 1 || toks[0].kind != tokString {
		return "", false
	}
	return textLiteral(c, toks[0].text)
}

// textLiteral renders the value v of text column c as a TiDB string, padded
// with blanks to the length of a char column, as SQL Server stores it.
func textLiteral(c *Column, v string) (string, bool) {
	chars := c.MaxLength
	if c.DataType == "nchar" || c.DataType == "nvarchar" {
		chars /= 2
	}
	n := int64(len([]rune(v)))
	if n > chars {
		return "", false
	}
	if c.DataType == "char" || c.DataType == "nchar" {
		v += strings.Repeat(" ", int(chars-n))
	}
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(v) + "'", true
}

// balanced reports whether the parentheses of s pair up, so that wrapping
// parentheses around s can be stripped.
func balanced(s string) bool {
	depth := 0
	inString := false
	for _, c := range s {
		switch {
		case c == '\'':
			inString = !inString
		case inString:
		case c == '(':
			depth++
		case c == ')':
			depth--
			if depth < 0 {
				return false
			}
		}
	}
	return depth == 0 && !inString
}

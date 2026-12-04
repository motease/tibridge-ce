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
	"bytes"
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

// commit is an entry of cdc.lsn_time_mapping.
type commit struct {
	lsn  LSN
	time string
}

// windowCommits lists the commits in (from, to], at most limit: a capped
// window ends at the last one.
func windowCommits(ctx context.Context, db *sql.DB, from, to LSN, limit int) ([]commit, bool, error) {
	rows, err := db.QueryContext(ctx, "SELECT TOP ("+strconv.Itoa(limit)+") start_lsn, tran_end_time "+
		"FROM cdc.lsn_time_mapping WHERE start_lsn > @p1 AND start_lsn <= @p2 ORDER BY start_lsn",
		from.Bytes(), to.Bytes())
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var commits []commit
	for rows.Next() {
		var b []byte
		var end time.Time
		if err := rows.Scan(&b, &end); err != nil {
			return nil, false, err
		}
		lsn, err := LSNFromBytes(b)
		if err != nil {
			return nil, false, err
		}
		commits = append(commits, commit{lsn: lsn, time: end.Format("2006-01-02 15:04:05.999")})
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return commits, len(commits) == limit, nil
}

// additiveDDL matches ALTER TABLE statements that only add to the table:
// the capture instance keeps its columns, so nothing already replicated
// changes.
var additiveDDL = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s.*\bADD\b`)

func ddlChangesColumns(command string) bool {
	upper := strings.ToUpper(command)
	return !additiveDDL.MatchString(command) ||
		strings.Contains(upper, "DROP") || strings.Contains(upper, "ALTER COLUMN")
}

// checkDDL stops before applying a window that contains DDL of a captured
// table: CDC keeps capturing the columns of the enable time, so rows after
// other DDL than ADD would silently lose changes. So would the values of a
// column ADD added, which the capture instance omits: the source follows the
// ADD with a new capture instance (AddColumns), or else stops too, unless the
// schema drift policy drops added columns (IgnoreAddedColumns). An ADD of a
// constraint changes nothing that is replicated.
func checkDDL(ctx context.Context, cfg *Config, from, to LSN) error {
	captured := make(map[int64]*Table, len(cfg.Tables))
	for _, t := range cfg.Tables {
		captured[t.ObjectID] = t
	}
	type ddl struct {
		table   *Table
		command string
	}
	var additive []ddl
	err := func() error {
		rows, err := cfg.DB.QueryContext(ctx,
			"SELECT source_object_id, ddl_command, ddl_lsn FROM cdc.ddl_history WHERE ddl_lsn > @p1 AND ddl_lsn <= @p2",
			from.Bytes(), to.Bytes())
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var command string
			var b []byte
			if err := rows.Scan(&id, &command, &b); err != nil {
				return err
			}
			t, ok := captured[id]
			if !ok {
				continue
			}
			lsn, err := LSNFromBytes(b)
			if err != nil {
				return err
			}
			command = strings.TrimSpace(command)
			if sw := t.switching; sw != nil && lsn.Compare(sw.at) <= 0 && !ddlChangesColumns(command) {
				// the new capture instance, enabled later, captures what it added
				continue
			}
			if ddlChangesColumns(command) {
				if cfg.RecoverAdditiveDDL {
					return errSchema(fmt.Sprintf("DDL changed captured table %s: %q; a new snapshot must capture its current columns",
						t, command))
				}
				return errSchema(fmt.Sprintf("DDL changed captured table %s: %q; its capture instance still captures "+
					"the old columns, so changes would be lost. Make the target match and delete the checkpoint to "+
					"take a new snapshot, which enables a new capture instance", t, command))
			}
			additive = append(additive, ddl{table: t, command: command})
		}
		return rows.Err()
	}()
	if err != nil {
		return err
	}
	for _, d := range additive {
		added, err := addedColumns(ctx, cfg.DB, d.table)
		if err != nil {
			return err
		}
		switch {
		case len(added) == 0:
		case d.table.switching != nil:
			// followed already
		case cfg.AddColumns != nil:
			if err := followAdd(ctx, cfg, d.table); err != nil {
				return err
			}
		case cfg.RecoverAdditiveDDL:
			return errSchema(fmt.Sprintf("DDL changed captured table %s: %q; a new snapshot must capture its current columns",
				d.table, d.command))
		case !cfg.IgnoreAddedColumns:
			return errSchema(fmt.Sprintf("DDL added columns %s to captured table %s: %q; its capture instance does not "+
				"capture them, so their values would be lost. Set schema_drift to ignore-additive to replicate the "+
				"table without them, or make the target match and delete the checkpoint to take a new snapshot, "+
				"which enables a new capture instance", strings.Join(added, ", "), d.table, d.command))
		default:
			// It reads on without them, and moves to an instance that captures
			// them once another reader enabled one.
			if !d.table.lacking {
				log.Warn("mssql cdc DDL added columns to a captured table, which are not read: schema_drift is ignore-additive, "+
					"or the applier materializes Views, which read only the columns they name",
					zap.Stringer("table", d.table), zap.Strings("columns", added), zap.String("ddl", d.command))
			}
			d.table.lacking = true
		}
	}
	return nil
}

// addedColumns returns the columns of a captured table that its capture
// instance does not capture, which it gained after the instance was enabled;
// computed columns are not replicated.
func addedColumns(ctx context.Context, db *sql.DB, t *Table) ([]string, error) {
	known := make(map[string]bool, len(t.Columns))
	for _, i := range t.capturedIndexes() {
		known[strings.ToLower(t.Columns[i].Name)] = true
	}
	rows, err := db.QueryContext(ctx,
		"SELECT name FROM sys.columns WHERE object_id = @p1 AND is_computed = 0 ORDER BY column_id", t.ObjectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var added []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if !known[strings.ToLower(name)] {
			added = append(added, name)
		}
	}
	return added, rows.Err()
}

// checkTables fails when a captured table was dropped or renamed, its
// capture instance was dropped, or a captured View no longer has the
// definition it must keep.
// CheckObjects preserves the ordinary CDC stream's periodic table, capture
// instance and View-definition checks when delivery uses an external log.
func CheckObjects(ctx context.Context, cfg *Config) error {
	return checkTables(ctx, cfg)
}

func checkTables(ctx context.Context, cfg *Config) (err error) {
	defer func() { err = ClassifyError(err) }()
	if len(cfg.Tables) > 0 {
		byID := make(map[int64]*Table, len(cfg.Tables))
		ids := make([]string, 0, len(cfg.Tables))
		for _, t := range cfg.Tables {
			byID[t.ObjectID] = t
			ids = append(ids, strconv.FormatInt(t.ObjectID, 10))
		}
		in := "(" + strings.Join(ids, ", ") + ")"
		rows, err := cfg.DB.QueryContext(ctx, `SELECT o.object_id, s.name, o.name
 FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id WHERE o.object_id IN `+in)
		if err != nil {
			return err
		}
		found := make(map[int64]bool, len(cfg.Tables))
		for rows.Next() {
			var id int64
			var schema, name string
			if err := rows.Scan(&id, &schema, &name); err != nil {
				rows.Close()
				return err
			}
			t := byID[id]
			found[id] = true
			if t != nil && (t.Schema != schema || t.Name != name) {
				rows.Close()
				return errSchema(fmt.Sprintf("captured table %s was renamed to %s.%s; rename it back, or delete "+
					"the checkpoint and map the new name to take a new snapshot", t, schema, name))
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for id, t := range byID {
			if !found[id] {
				return errSchema(fmt.Sprintf("captured table %s was dropped; delete the checkpoint to take a new snapshot", t))
			}
		}
		instances, err := cfg.DB.QueryContext(ctx, "SELECT source_object_id, capture_instance FROM cdc.change_tables WHERE source_object_id IN "+in)
		if err != nil {
			return err
		}
		defer instances.Close()
		live := make(map[int64]map[string]bool, len(cfg.Tables))
		for instances.Next() {
			var id int64
			var name string
			if err := instances.Scan(&id, &name); err != nil {
				return err
			}
			if live[id] == nil {
				live[id] = map[string]bool{}
			}
			live[id][name] = true
		}
		if err := instances.Err(); err != nil {
			return err
		}
		for id, t := range byID {
			if !live[id][t.CaptureInstance] {
				return errSchema(fmt.Sprintf("capture instance %s of table %s was dropped; "+
					"delete the checkpoint to take a new snapshot", t.CaptureInstance, t))
			}
		}
	}
	for _, v := range cfg.Snapshot {
		definition, ok := cfg.Views[v.String()]
		if !ok {
			continue
		}
		if err := CheckViewDefinition(ctx, cfg.DB, v.Schema, v.Name, definition); err != nil {
			return err
		}
	}
	return nil
}

// change is one row of a change table.
type change struct {
	lsn    LSN
	seqval [10]byte
	op     int
	cols   []externalsource.Column
	size   int
}

// changeReader streams the changes of one table over a window.
type changeReader struct {
	cfg  *Config
	t    *Table
	repl []int
	rows *sql.Rows
	cur  *change
}

// newChangeReader reads the changes of t in (from, to]. Updates carry their
// before images ('all update old').
func newChangeReader(ctx context.Context, cfg *Config, t *Table, from, to LSN) (*changeReader, error) {
	repl := t.capturedIndexes()
	names := make([]string, len(repl))
	for i, r := range repl {
		names[i] = quoteIdent(t.Columns[r].Name)
		if cfg.WholeTxnRows > 0 && t.Columns[r].DataType == "nvarchar" {
			names[i] = "CONVERT(varbinary(max), " + names[i] + ")"
		}
	}
	query := "SELECT [__$start_lsn], [__$seqval], [__$operation], " + strings.Join(names, ", ") +
		" FROM cdc." + quoteIdent("fn_cdc_get_all_changes_"+t.CaptureInstance) + "(@p1, @p2, N'all update old')" +
		" ORDER BY [__$start_lsn], [__$seqval], [__$operation]"
	rows, err := cfg.DB.QueryContext(ctx, query, from.Next().Bytes(), to.Bytes())
	if err != nil {
		return nil, err
	}
	r := &changeReader{cfg: cfg, t: t, repl: repl, rows: rows}
	if err := r.advance(); err != nil {
		rows.Close()
		return nil, err
	}
	return r, nil
}

func (r *changeReader) close() {
	if r.rows != nil {
		r.rows.Close()
	}
}

// advance reads the next change into cur; nil at the end.
func (r *changeReader) advance() error {
	if !r.rows.Next() {
		r.cur = nil
		return r.rows.Err()
	}
	var (
		lsnB, seqB []byte
		op         int
		c          = &change{}
	)
	vals := make([]any, len(r.repl))
	ptrs := make([]any, 0, len(vals)+3)
	ptrs = append(ptrs, &lsnB, &seqB, &op)
	for i := range vals {
		ptrs = append(ptrs, &vals[i])
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		return err
	}
	lsn, err := LSNFromBytes(lsnB)
	if err != nil {
		return err
	}
	if len(seqB) != len(c.seqval) {
		return errors.ErrExternalSourceFeed.GenWithStackByArgs(
			fmt.Sprintf("the server sent a sequence value of %d bytes, not 10", len(seqB)))
	}
	c.lsn, c.op = lsn, op
	copy(c.seqval[:], seqB)
	c.cols = make([]externalsource.Column, 0, len(vals))
	before := op == opDelete || op == opUpdateBefore
	for i, v := range vals {
		col := &r.t.Columns[r.repl[i]]
		if v == nil && before && !col.Nullable {
			// A NOT NULL column that ADD added with a default, without
			// rewriting the rows, is NULL in the before images of rows not
			// written since: its value is not known, and not written.
			continue
		}
		c.cols = append(c.cols, externalsource.Column{Name: col.Name, Key: col.PrimaryKey, Null: v == nil})
		if v == nil {
			continue
		}
		text, err := r.t.value(col, v, r.cfg.Location)
		if r.cfg.WholeTxnRows > 0 && col.DataType == "nvarchar" {
			text, err = CommonNVarChar(v)
		}
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", r.t, col.Name))
		}
		c.cols[len(c.cols)-1].Value = text
		c.size += len(text)
	}
	r.cur = c
	return nil
}

// less orders changes by commit, log sequence and operation, the order
// within and across transactions.
func less(a, b *change) bool {
	if c := a.lsn.Compare(b.lsn); c != 0 {
		return c < 0
	}
	if c := bytes.Compare(a.seqval[:], b.seqval[:]); c != 0 {
		return c < 0
	}
	return a.op < b.op
}

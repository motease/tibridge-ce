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
	"encoding/xml"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"go.uber.org/zap"
)

// maxSliceExplains bounds the candidate columns of a View whose sliced plans
// are explained.
const maxSliceExplains = 16

// slicePlan slices a table or View by the values of one of its columns:
// slice i of the len(bounds)+1 ranges holds the values from bounds[i-1] up
// to bounds[i], the first those below bounds[0], the last those from the
// last bound on; a nullable column adds a slice of its NULLs.
type slicePlan struct {
	column int // index in Table.Columns
	bounds []string
	null   bool
	// driver is the table whose values bound the slices, rows its rows.
	driver string
	rows   int64
}

func (p *slicePlan) slices() int {
	if p == nil {
		return 1
	}
	n := len(p.bounds) + 1
	if p.null {
		n++
	}
	return n
}

// where is the predicate of slice i with its arguments, typed as the column
// so that it compares on its index.
func (p *slicePlan) where(t *Table, i int) (string, []any, error) {
	if p == nil {
		return "", nil, nil
	}
	col := &t.Columns[p.column]
	name := quoteIdent(col.Name)
	arg := func(v string) (any, error) {
		a, err := keyArg(col, v)
		if err != nil {
			return nil, fmt.Errorf("slice bound %q of %s.%s: %w", v, t, col.Name, err)
		}
		return a, nil
	}
	switch {
	case p.null && i == len(p.bounds)+1:
		return name + " IS NULL", nil, nil
	case len(p.bounds) == 0:
		return name + " IS NOT NULL", nil, nil
	case i == 0:
		hi, err := arg(p.bounds[0])
		return name + " < @slo_hi", []any{sql.Named("slo_hi", hi)}, err
	case i == len(p.bounds):
		lo, err := arg(p.bounds[i-1])
		return name + " >= @slo_lo", []any{sql.Named("slo_lo", lo)}, err
	}
	lo, err := arg(p.bounds[i-1])
	if err != nil {
		return "", nil, err
	}
	hi, err := arg(p.bounds[i])
	return name + " >= @slo_lo AND " + name + " < @slo_hi", []any{sql.Named("slo_lo", lo), sql.Named("slo_hi", hi)}, err
}

func (p *slicePlan) key(t *Table) string {
	if p == nil {
		return "whole"
	}
	return t.Columns[p.column].Name + "\x00" + strconv.FormatBool(p.null) + "\x00" + strings.Join(p.bounds, "\x00")
}

// sliceKind reports whether a range of the column bounds slices: numbers,
// text and times, compared as SQL Server orders them.
func sliceKind(c *Column) bool {
	switch c.DataType {
	case "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "date", "datetime", "datetime2", "smalldatetime":
		return true
	case "char", "varchar", "nchar", "nvarchar":
		return !c.max()
	}
	return false
}

// sqlType is the type of a variable that holds a value of the column.
func sqlType(c *Column) string {
	switch c.DataType {
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", c.DataType, c.Precision, c.Scale)
	case "datetime2":
		return fmt.Sprintf("datetime2(%d)", c.Scale)
	case "char", "varchar", "binary", "varbinary":
		return fmt.Sprintf("%s(%d)", c.DataType, c.MaxLength)
	case "nchar", "nvarchar":
		return fmt.Sprintf("%s(%d)", c.DataType, c.MaxLength/2)
	}
	return c.DataType
}

// planSlices returns how to slice t into up to n slices, nil and why to read
// it whole. A table is sliced by the first column of its chunk key. A View
// is sliced by a column whose range its plan reads by an index seek of a
// base table, and that does not scan a large table for each slice: the
// candidates come first, then the columns that cannot be NULL.
func planSlices(ctx context.Context, conn *sql.Conn, t *Table, candidates []string, n int, minRows int64) (*slicePlan, string, error) {
	if n < 2 {
		return nil, "one slice", nil
	}
	if !t.View {
		if len(t.Key) == 0 {
			return nil, "no chunk key", nil
		}
		col := t.Key[0]
		if !sliceKind(&t.Columns[col]) {
			return nil, "the first key column " + t.Columns[col].Name + " is of type " + t.Columns[col].DataType, nil
		}
		if t.Rows < minRows {
			return nil, fmt.Sprintf("%d rows, fewer than %d", t.Rows, minRows), nil
		}
		return sliceBy(ctx, conn, t, col, t.quoted(), t.Columns[col].Name, t.Rows, n)
	}
	var reasons []string
	for _, col := range viewCandidates(t, candidates) {
		steps, err := explainSlice(ctx, conn, t, &t.Columns[col])
		if err != nil {
			return nil, "SHOWPLAN_XML failed: " + err.Error(), nil
		}
		d, reason, err := judgeSlice(ctx, conn, steps, n)
		if err != nil {
			return nil, "", err
		}
		if d == nil {
			reasons = append(reasons, t.Columns[col].Name+": "+reason)
			continue
		}
		if d.rows < minRows {
			return nil, fmt.Sprintf("%s reads %s by %s, which holds %d rows, fewer than %d",
				t.Columns[col].Name, d.table, d.column, d.rows, minRows), nil
		}
		return sliceBy(ctx, conn, t, col, d.table, d.column, d.rows, n)
	}
	if len(reasons) == 0 {
		return nil, "no column of a type a range bounds", nil
	}
	return nil, strings.Join(reasons, "; "), nil
}

// viewCandidates are the columns of a View to try, in order.
func viewCandidates(t *Table, candidates []string) []int {
	var out []int
	seen := map[int]bool{}
	add := func(i int) {
		if !seen[i] && sliceKind(&t.Columns[i]) {
			seen[i] = true
			out = append(out, i)
		}
	}
	for _, name := range candidates {
		for i := range t.Columns {
			if strings.EqualFold(t.Columns[i].Name, name) {
				add(i)
				break
			}
		}
	}
	for _, nullable := range []bool{false, true} {
		for i := range t.Columns {
			if t.Columns[i].Nullable == nullable && !t.Columns[i].Computed {
				add(i)
			}
		}
	}
	if len(out) > maxSliceExplains {
		out = out[:maxSliceExplains]
	}
	return out
}

// sliceBy reads the values of column of the driver table that start each of
// n equal shares of its rows, after the first.
func sliceBy(ctx context.Context, conn *sql.Conn, t *Table, col int, driver, column string, rows int64, n int) (*slicePlan, string, error) {
	c := quoteIdent(column)
	q := fmt.Sprintf(`SELECT MIN(c) FROM (SELECT %s c, NTILE(@p1) OVER (ORDER BY %s) g FROM %s WHERE %s IS NOT NULL) x GROUP BY g ORDER BY g`,
		c, c, driver, c)
	rs, err := conn.QueryContext(ctx, q, n)
	if err != nil {
		return nil, "", err
	}
	defer rs.Close()
	p := &slicePlan{column: col, null: t.Columns[col].Nullable, driver: driver, rows: rows}
	first := true
	for rs.Next() {
		var v any
		if err := rs.Scan(&v); err != nil {
			return nil, "", err
		}
		if first || v == nil {
			first = false
			continue
		}
		text, err := rawText(&t.Columns[col], v, time.UTC)
		if err != nil {
			return nil, "", err
		}
		if len(p.bounds) == 0 || p.bounds[len(p.bounds)-1] != text {
			p.bounds = append(p.bounds, text)
		}
	}
	return p, "", rs.Err()
}

// planStep is a scan or seek of an explained plan: the table it reads, and
// for a seek the column whose range starts at the low bound.
type planStep struct {
	op     string // PhysicalOp
	table  string // [schema].[table], as the plan names it
	column string // a seek's column started by @slo_lo
	outer  bool
}

// explainSlice explains the sliced query of the View by col.
func explainSlice(ctx context.Context, conn *sql.Conn, t *Table, col *Column) ([]planStep, error) {
	if _, err := conn.ExecContext(ctx, "SET SHOWPLAN_XML ON"); err != nil {
		return nil, err
	}
	defer func() { _, _ = conn.ExecContext(context.WithoutCancel(ctx), "SET SHOWPLAN_XML OFF") }()
	typ := sqlType(col)
	name := quoteIdent(col.Name)
	q := fmt.Sprintf("DECLARE @slo_lo %s, @slo_hi %s; SELECT * FROM %s WHERE %s >= @slo_lo AND %s < @slo_hi",
		typ, typ, t.quoted(), name, name)
	var plan string
	rs, err := conn.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	for {
		for rs.Next() {
			var p string
			if err := rs.Scan(&p); err != nil {
				return nil, err
			}
			if strings.Contains(p, "<RelOp") {
				plan = p
			}
		}
		if !rs.NextResultSet() {
			break
		}
	}
	if err := rs.Err(); err != nil {
		return nil, err
	}
	return parsePlan(plan)
}

// parsePlan reads the scans and seeks of a SHOWPLAN_XML plan.
func parsePlan(plan string) ([]planStep, error) {
	dec := xml.NewDecoder(strings.NewReader(plan))
	var (
		steps      []planStep
		ops        []string // PhysicalOp of the open RelOps
		current    = -1     // the step of the innermost open RelOp
		stack      []int
		inSeek     bool
		inRangeCol bool
		inRangeExp bool
		rangeCol   string
	)
	attr := func(e xml.StartElement, name string) string {
		for _, a := range e.Attr {
			if a.Name.Local == name {
				return a.Value
			}
		}
		return ""
	}
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		switch e := tok.(type) {
		case xml.StartElement:
			switch e.Name.Local {
			case "RelOp":
				ops = append(ops, attr(e, "PhysicalOp"))
				stack = append(stack, current)
				current = -1
			case "IndexScan", "TableScan":
				if len(ops) > 0 && current < 0 {
					steps = append(steps, planStep{op: ops[len(ops)-1]})
					current = len(steps) - 1
				}
			case "Object":
				if current >= 0 && steps[current].table == "" {
					steps[current].table = attr(e, "Schema") + "." + attr(e, "Table")
				}
			case "SeekKeys", "SeekPredicates":
				inSeek = true
			case "RangeColumns":
				inRangeCol = inSeek
			case "RangeExpressions":
				inRangeExp = inSeek
			case "ColumnReference":
				switch {
				case inRangeCol:
					rangeCol = attr(e, "Column")
				case inRangeExp && attr(e, "Column") == "@slo_lo" && current >= 0 && steps[current].column == "":
					steps[current].column = rangeCol
				}
			}
		case xml.EndElement:
			switch e.Name.Local {
			case "RelOp":
				ops = ops[:len(ops)-1]
				current, stack = stack[len(stack)-1], stack[:len(stack)-1]
			case "SeekPredicates":
				inSeek = false
			case "RangeColumns":
				inRangeCol = false
			case "RangeExpressions":
				inRangeExp = false
			}
		}
	}
	return steps, nil
}

type sliceDriver struct {
	table, column string
	rows          int64
}

// judgeSlice returns the table whose index seek the low bound starts, the
// largest of them, or nil and why: no seek by the bound, or a table scanned
// in full whose rows, once for each slice, outnumber the driver's.
func judgeSlice(ctx context.Context, conn *sql.Conn, steps []planStep, slices int) (*sliceDriver, string, error) {
	rows := map[string]int64{}
	count := func(table string) (int64, error) {
		if n, ok := rows[table]; ok {
			return n, nil
		}
		var n sql.NullInt64
		err := conn.QueryRowContext(ctx, `SELECT SUM(p.rows) FROM sys.partitions p
 WHERE p.object_id = OBJECT_ID(@p1) AND p.index_id IN (0, 1)`, table).Scan(&n)
		if err != nil {
			return 0, err
		}
		rows[table] = n.Int64
		return n.Int64, nil
	}
	var best *sliceDriver
	for _, s := range steps {
		if s.column == "" || !strings.Contains(s.op, "Seek") || s.table == "" {
			continue
		}
		n, err := count(s.table)
		if err != nil {
			return nil, "", err
		}
		if best == nil || n > best.rows {
			best = &sliceDriver{table: s.table, column: strings.Trim(s.column, "[]"), rows: n}
		}
	}
	if best == nil {
		return nil, "no index seek of a base table starts at the bound", nil
	}
	for _, s := range steps {
		if strings.Contains(s.op, "Seek") || s.table == "" {
			continue
		}
		n, err := count(s.table)
		if err != nil {
			return nil, "", err
		}
		if n*int64(slices) > best.rows {
			return nil, fmt.Sprintf("the plan reads %s (%d rows) in full for each slice", s.table, n), nil
		}
	}
	return best, "", nil
}

// parallelObject is a table or View of a parallel snapshot with its slices,
// jobs first to first+jobs-1.
type parallelObject struct {
	index       int
	table       *Table
	plan        *slicePlan
	first, jobs int
	done        int
	rows        int64
}

// parallelSnapshot copies the tables in slices that SnapshotParallel.Workers
// sessions read at once (snapshot otherwise). Each chunk is checkpointed with
// the tables whose slices all came before it, which a restart does not copy
// again; the others it copies from their start, in slices it bounds anew, as
// the rows it reads are those of now.
func parallelSnapshot(ctx context.Context, cfg *Config, pos position, seq uint64, f *flow) (uint64, error) {
	tables := append([]*Table(nil), cfg.snapshotTables()...)
	sort.Slice(tables, func(i, j int) bool { return tables[i].String() < tables[j].String() })
	par := cfg.SnapshotParallel
	workers := max(1, par.Workers)
	perObject := par.Slices
	if perObject <= 0 {
		perObject = 2 * workers
	}
	SizePool(cfg.DB, len(cfg.Tables)+workers)
	copied := make([]bool, len(tables))
	if p := pos.snapshot; p.slices != "" && p.key != "" {
		var err error
		if copied, err = parallelsnapshot.Decode(p.key, len(tables)); err != nil {
			return seq, err
		}
	} else {
		for i := 0; i < p.table && i < len(tables); i++ {
			copied[i] = true
		}
	}
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return seq, err
	}
	var (
		objs  []*parallelObject
		owner []*parallelObject
	)
	for i, t := range tables {
		if copied[i] {
			continue
		}
		plan, reason, err := planSlices(ctx, conn, t, cfg.SliceColumns[strings.ToUpper(t.String())], perObject, par.MinRows)
		if cfg.RowKeyTables[t.source()] {
			// one snapshot at its gate
			plan, reason = nil, "keyed by row hash"
		}
		if err != nil {
			conn.Close()
			return seq, err
		}
		o := &parallelObject{index: i, table: t, plan: plan, first: len(owner), jobs: plan.slices()}
		if plan != nil {
			log.Info("mssql snapshot reads an object in slices", zap.Stringer("object", t),
				zap.String("column", t.Columns[plan.column].Name), zap.Int("slices", o.jobs),
				zap.String("boundsFrom", plan.driver), zap.Int64("boundsTableRows", plan.rows))
		} else {
			log.Info("mssql snapshot reads an object whole", zap.Stringer("object", t), zap.String("reason", reason))
		}
		for j := 0; j < o.jobs; j++ {
			owner = append(owner, o)
		}
		objs = append(objs, o)
	}
	conn.Close()
	jobs := make([]parallelsnapshot.Job, len(owner))
	for j := range jobs {
		o := owner[j]
		slice := j - o.first
		jobs[j] = func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
			return copySlice(ctx, cfg, o, slice, emit)
		}
	}
	tablesKey := pos.snapshot.tables
	s := &parallelSink{
		ctx: ctx, cfg: cfg, pos: pos, seq: seq, flow: f, copied: copied, owner: owner,
		digest: parallelsnapshot.Digest(tablesKey), start: time.Now(), lastLogged: time.Now(),
	}
	log.Info("mssql parallel snapshot starts", zap.Int("workers", workers), zap.Int("objects", len(objs)),
		zap.Int("slices", len(jobs)), zap.Int("objectsCopied", len(tables)-len(objs)))
	if err := parallelsnapshot.Run(ctx, workers, jobs, make([]bool, len(jobs)), s); err != nil {
		return s.seq, err
	}
	log.Info("mssql snapshot finished", zap.Int("tables", len(tables)), zap.Int64("rows", s.rows),
		zap.Duration("duration", time.Since(s.start).Round(time.Second)), zap.String("streamFrom", pos.lsn.String()),
		zap.Int("workers", workers), zap.Int("slices", len(jobs)))
	return s.seq, nil
}

// copySlice reads slice of o and hands its rows over in chunks: a keyed
// table in chunk queries by its key, as the serial snapshot does, others in
// one query.
func copySlice(ctx context.Context, cfg *Config, o *parallelObject, slice int, emit func([]externalsource.RowChange) error) (err error) {
	t := o.table
	conn, err := cfg.DB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := &copier{cfg: cfg, conn: conn, table: t}
	where, args, err := o.plan.where(t, slice)
	if err != nil {
		return err
	}
	repl := t.capturedIndexes()
	names := make([]string, len(repl))
	for i, r := range repl {
		names[i] = quoteIdent(t.Columns[r].Name)
	}
	columns := strings.Join(names, ", ")
	if definition, ok := cfg.Views[t.String()]; ok {
		if err := CheckViewDefinition(ctx, conn, t.Schema, t.Name, definition); err != nil {
			return err
		}
		defer func() {
			if err == nil {
				err = CheckViewDefinition(ctx, conn, t.Schema, t.Name, definition)
			}
		}()
	}
	if len(t.Key) == 0 || t.View {
		q := "SELECT " + columns + " FROM " + t.quoted()
		if where != "" {
			q += " WHERE " + where
		}
		if cfg.RowKeyTables[t.source()] && where == "" {
			end, err := beginGated(ctx, cfg, conn, t)
			defer end()
			if err != nil {
				return err
			}
		}
		rows, err := conn.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for {
			batch, _, _, more, err := c.readRows(rows, repl, cfg.SnapshotChunkRows)
			if err != nil {
				return err
			}
			if len(batch) > 0 {
				if err := emit(batch); err != nil {
					return err
				}
			}
			if !more {
				return nil
			}
		}
	}
	keys := make([]string, len(t.Key))
	for i, k := range t.Key {
		keys[i] = quoteIdent(t.Columns[k].Name)
	}
	order := " ORDER BY " + strings.Join(keys, ", ")
	after, argOrder := keysetAfter(keys)
	top := "SELECT TOP (" + strconv.Itoa(cfg.SnapshotChunkRows) + ") " + columns + " FROM " + t.quoted()
	var from []string
	for {
		q := top
		var qargs []any
		switch {
		case from == nil && where != "":
			q += " WHERE " + where
		case from != nil:
			vals, err := keyArgs(t, from)
			if err != nil {
				return err
			}
			// keysetAfter binds @p1.. by their ordinals, which count the
			// named slice bounds too: those come last
			for _, k := range argOrder {
				qargs = append(qargs, vals[k])
			}
			q += after
			if where != "" {
				q += " AND " + where
			}
		}
		qargs = append(qargs, args...)
		rows, err := conn.QueryContext(ctx, q+order, qargs...)
		if err != nil {
			return err
		}
		batch, last, _, more, err := c.readRows(rows, repl, cfg.SnapshotChunkRows)
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		if err := emit(batch); err != nil {
			return err
		}
		if !more {
			return nil
		}
		from = last
	}
}

// parallelSink applies the chunks of a parallel snapshot in the order they
// come, each checkpointed with the tables copied before it.
type parallelSink struct {
	ctx    context.Context
	cfg    *Config
	pos    position
	seq    uint64
	flow   *flow
	copied []bool
	owner  []*parallelObject
	digest string

	rows       int64
	loggedRows int64
	start      time.Time
	lastLogged time.Time
}

func (s *parallelSink) Batch(job int, rows []externalsource.RowChange) error {
	s.seq++
	p := s.pos
	p.snapshot = &snapshotProgress{tables: s.pos.snapshot.tables, slices: s.digest, key: parallelsnapshot.Encode(s.copied)}
	txn := &externalsource.Txn{CommitSeq: s.seq, Position: p.encode(), Rows: rows, Snapshot: true}
	if err := s.flow.apply(s.ctx, txn, txnSize(txn)); err != nil {
		return err
	}
	s.owner[job].rows += int64(len(rows))
	s.rows += int64(len(rows))
	if s.cfg.Progress > 0 && time.Since(s.lastLogged) >= s.cfg.Progress {
		window := time.Since(s.lastLogged)
		log.Info("mssql snapshot progress", zap.Int64("rowsRead", s.rows),
			zap.Int64("rowsPerSecond", int64(float64(s.rows)/time.Since(s.start).Seconds())),
			zap.Int64("windowRowsPerSecond", int64(float64(s.rows-s.loggedRows)/window.Seconds())))
		s.lastLogged, s.loggedRows = time.Now(), s.rows
	}
	return s.cfg.SnapshotPacer.AfterBatch(s.ctx)
}

func (s *parallelSink) Done(job int) error {
	o := s.owner[job]
	o.done++
	if o.done == o.jobs {
		s.copied[o.index] = true
		log.Info("mssql snapshot copied a table", zap.Stringer("table", o.table), zap.Int64("rows", o.rows),
			zap.Int("slices", o.jobs))
	}
	return nil
}

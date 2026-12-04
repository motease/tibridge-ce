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

// TenSafe modified this file for TiBridge Community Edition.

package oraclediff

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleexport"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// Datafile compares the target with the datafile copies of an export
// directory (oradul_export.sql) instead of Oracle, as datafile-load wrote
// them: the rows come from the copies, the structure of the tables from
// dict.json, and no Oracle connection is made. The copies hold the tables as
// of the SCN of the export, so the comparison tells whether the target holds
// what the export holds, not what Oracle holds now. The whole of every
// table is compared, in one pass over the copies, without rechecks; the
// differences are written to fix files and not repaired.
type Datafile struct {
	Dir string
	// AssumeCommitted takes the rows held by transactions during the copy as
	// committed, as --uncommitted committed of datafile-load: otherwise such
	// rows fail their table. It is automatic for the copies of read-only
	// tablespaces.
	AssumeCommitted bool
	// Workers parse the blocks of the copies; 0 is GOMAXPROCS.
	Workers int
	// SortMemory bounds the rows sorted in memory; beyond it they are sorted
	// in runs in OutputDir.
	SortMemory int64
}

// DefaultSortMemory is Datafile.SortMemory when it is not set.
const DefaultSortMemory = 512 << 20

// copyTable is a table compared with the copies.
type copyTable struct {
	job    *job
	layout *oracledatafile.Table
	// fields are the offsets in the rows of the copies of the values of
	// table.cols.
	fields []int
	// sorter sorts the rows of a table with a key, rowKey tallies those of
	// a table keyed by row hash.
	sorter *copySorter
	rowKey *rowKeyCompare
	failed bool
}

func (ct *copyTable) fail(err error) {
	ct.failed = true
	ct.job.fail(err)
}

// runDatafile compares the tables of jobs with the copies of Datafile.Dir.
func (r *runner) runDatafile(ctx context.Context, jobs []*job) {
	o, d := r.o, r.o.Datafile
	failAll := func(err error) {
		for _, j := range jobs {
			j.fail(err)
		}
	}
	if err := oracleexport.RefuseViewExport(d.Dir); err != nil {
		failAll(err)
		return
	}
	dict, err := oracleexport.ReadDict(d.Dir)
	if err != nil {
		failAll(err)
		return
	}
	handoff, err := oracleexport.ReadHandoff(d.Dir)
	if err != nil {
		failAll(err)
		return
	}
	files, readOnly, err := oracleexport.Copies(d.Dir)
	if err != nil {
		failAll(err)
		return
	}
	set, err := oracledatafile.Open(files)
	if err != nil {
		failAll(errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open the datafile copies"))
		return
	}
	defer set.Close()
	assume := d.AssumeCommitted || readOnly
	log.Info("oracle diff compares with the datafile copies of an export, not with Oracle",
		zap.String("dir", d.Dir), zap.String("database", handoff.Database), zap.Uint64("dbid", handoff.DBID),
		zap.Uint64("handoffSCN", handoff.SCN), zap.String("exportedAt", handoff.Time), zap.Int("files", len(files)),
		zap.Bool("rowsHeldTakenCommitted", assume))

	tables := make([]*copyTable, len(jobs))
	r.parallel(ctx, len(jobs), func(ctx context.Context, _ *session, i int) {
		tables[i] = r.planCopy(ctx, jobs[i], dict, set.BlockSize)
	})
	sortDir, err := os.MkdirTemp(o.OutputDir, "datafile-sort-")
	if err != nil {
		failAll(errors.WrapError(errors.ErrExternalSourceDiff, err, "create a sort directory in "+o.OutputDir))
		return
	}
	defer os.RemoveAll(sortDir)
	budget := &sortBudget{limit: d.SortMemory}
	if budget.limit <= 0 {
		budget.limit = DefaultSortMemory
	}
	byLayout := make(map[*oracledatafile.Table]*copyTable, len(tables))
	var (
		layouts []*oracledatafile.Table
		keyed   int64
	)
	for i, ct := range tables {
		if ct == nil {
			continue
		}
		if ct.rowKey == nil {
			ct.sorter = budget.newSorter(ct.job.table, filepath.Join(sortDir, strconv.Itoa(i)))
			keyed++
		}
		byLayout[ct.layout] = ct
		layouts = append(layouts, ct.layout)
	}
	if len(layouts) > 0 {
		r.chunks.Store(keyed)
		r.phase.Store(1)
		r.emitProgress()
		r.scanCopies(ctx, set, dict, layouts, byLayout, budget, assume)
	}

	var compared []*copyTable
	for _, ct := range tables {
		if ct == nil || ct.failed {
			continue
		}
		if ct.rowKey != nil {
			r.rowKeyFinish(ctx, ct.job, ct.rowKey)
			continue
		}
		compared = append(compared, ct)
	}
	r.parallel(ctx, len(compared), func(ctx context.Context, _ *session, i int) {
		r.compareCopy(ctx, compared[i])
		r.chunksDone.Add(1)
	})
	r.phase.Store(2)
	r.emitProgress()
	r.parallel(ctx, len(jobs), func(ctx context.Context, s *session, i int) {
		r.finish(ctx, s, jobs[i])
		r.tablesDone.Add(1)
	})
}

// planCopy resolves a table from the dictionary of the export.
func (r *runner) planCopy(ctx context.Context, j *job, dict *oracleexport.Dict, blockSize int) *copyTable {
	source := j.result.Source
	rule, _, err := r.router.Resolve(source)
	if err != nil {
		j.fail(err)
		return nil
	}
	owner, name, err := oraclelogminer.SplitTable(source)
	if err != nil {
		j.fail(err)
		return nil
	}
	dt, err := dict.Table(owner, name)
	if err != nil {
		j.fail(err)
		return nil
	}
	if why := dt.Unreadable(blockSize); why != "" {
		j.fail(errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"%s cannot be read from the copies (%s): compare it with the database", source, why)))
		return nil
	}
	layout, visible, err := dt.Layout()
	if err != nil {
		j.fail(err)
		return nil
	}
	var target *externalsource.TargetTable
	err = retry(ctx, "load "+rule.TargetSchema+"."+rule.TargetTable, nil, func() error {
		var err error
		target, err = r.loader.Get(ctx, rule.TargetSchema, rule.TargetTable)
		return err
	})
	if err != nil {
		j.fail(err)
		return nil
	}
	described := make([]oracleColumn, 0, len(dt.Columns))
	offsets := make(map[string]int, len(dt.Columns))
	for i, c := range dt.Columns {
		described = append(described, oracleColumn{name: c.Name, dataType: c.Type})
		offsets[c.Name] = visible[i]
	}
	if err := rule.ValidateTargetContext(ctx, target); err != nil {
		j.fail(err)
		return nil
	}
	t, err := newTable(source, owner, name, rule, target, described, r.o.LOBMaxBytes, r.o.LOBValues)
	if err != nil {
		j.fail(err)
		return nil
	}
	if err := uncompared(source, rule, t.Uncompared, r.o.Mapping.SchemaDrift); err != nil {
		j.fail(err)
		return nil
	}
	uniques := make([]externalsource.SourceUnique, 0, len(dt.Keys))
	for _, k := range dt.Keys {
		uniques = append(uniques, externalsource.SourceUnique{Name: k.Name, Primary: k.Primary, Columns: k.Columns})
	}
	t.structure = externalsource.StructureNotes(uniques, nil, func(c string) (string, bool) {
		name, ignored := rule.TargetColumn(c)
		return name, !ignored
	}, externalsource.TargetUniqueKeys(target))
	// as the applier writes the numbers of a table
	t.oracleConv.ExactNumbers = r.o.Mapping.ExactNumbersOr(true)
	t.copies = r.o.Datafile.Dir
	j.result.Copies = true
	ct := &copyTable{job: j, layout: layout, fields: make([]int, len(t.cols))}
	for i, c := range t.cols {
		ct.fields[i] = offsets[c.source]
	}
	j.table, j.scan = t, t
	j.result.Target = t.schema + "." + t.targetTable
	j.result.Structure = t.structure
	if t.targetCols != nil {
		if ct.rowKey, err = r.rowKeyTarget(ctx, j, nil); err != nil {
			j.fail(err)
			return nil
		}
	}
	return ct
}

// scanCopies reads every block of the copies once, and hands each row to the
// table it belongs to: sorted for a table with a key, tallied for a table
// keyed by row hash.
func (r *runner) scanCopies(ctx context.Context, set *oracledatafile.Set, dict *oracleexport.Dict,
	layouts []*oracledatafile.Table, byLayout map[*oracledatafile.Table]*copyTable, budget *sortBudget, assume bool,
) {
	failAll := func(err error) {
		for _, ct := range byLayout {
			if !ct.failed {
				ct.fail(err)
			}
		}
	}
	maxLOB := r.o.LOBMaxBytes
	if maxLOB <= 0 {
		maxLOB = oraclelogminer.DefaultLOBMaxBytes
	}
	started := time.Now()
	res, err := set.Scan(ctx, layouts, oracledatafile.Options{
		Charset: dict.Charset, NCharset: dict.NCharset, Workers: r.o.Datafile.Workers, MaxLOBBytes: maxLOB,
		AssumeCommitted: assume, ProgressEvery: r.o.ProgressInterval,
		Progress: func(p oracledatafile.Progress) {
			log.Info("oracle diff reads the datafile copies", zap.Int64("blocksRead", p.Blocks), zap.Int64("blocks", p.TotalBlocks),
				zap.Int64("rowsRead", p.Rows), zap.Duration("took", time.Since(started)))
		},
	}, func(row *oracledatafile.Row) error {
		ct := byLayout[row.Table]
		if ct.failed {
			return nil
		}
		t := ct.job.table
		cols := make([]externalsource.Column, len(ct.fields))
		for i, f := range ct.fields {
			v := row.Values[f]
			cols[i] = externalsource.Column{Name: t.cols[i].source, Value: v.Text, Null: v.Null, Raw: v.Raw}
		}
		r.oracleRows.Add(1)
		if ct.rowKey != nil {
			datums, err := t.oracleRow(cols)
			if err == nil {
				err = ct.rowKey.source(datums)
			}
			if err != nil {
				ct.fail(err)
			}
			return nil
		}
		key, err := ct.sorter.key(cols)
		if err != nil {
			budget.drop(ct.sorter)
			ct.fail(err)
			return nil
		}
		// a failure to write a sorted run fails the scan
		return budget.add(ct.sorter, key, cols)
	})
	if err != nil {
		var (
			se  *oracledatafile.ScanError
			big *oracledatafile.LOBTooLargeError
		)
		if errors.As(err, &big) && errors.As(err, &se) {
			err = errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
				"%s column %s holds a LOB of %s bytes, over the limit of %d bytes (--lob-max-bytes)", se.Table, se.Column, big.Size(), maxLOB))
		} else {
			err = errors.WrapError(errors.ErrExternalSourceFeed, err, "read the datafile copies")
		}
		failAll(err)
		return
	}
	if err := oracleexport.CheckBlockSCN(set, res.MaxBlockSCN); err != nil {
		failAll(err)
		return
	}
	pending := map[*oracledatafile.Table][]oracledatafile.Pending{}
	for _, p := range res.Pending {
		pending[p.Table] = append(pending[p.Table], p)
	}
	for layout, rows := range pending {
		ct := byLayout[layout]
		if ct == nil || ct.failed {
			continue
		}
		advice := "the copy was taken while transactions wrote to the table; if none did (or they all committed), " +
			"compare with --datafile-uncommitted committed, else compare with the database"
		if assume {
			advice = "pieces of migrated or chained rows were copied at different times: compare with the database"
		}
		if ct.sorter != nil {
			budget.drop(ct.sorter)
		}
		ct.fail(errors.ErrExternalSourceDiff.GenWithStackByArgs(fmt.Sprintf(
			"%d rows of the copies cannot be read without the database (%s): %s",
			len(rows), oracleexport.PendingCounts(rows), advice)))
	}
	log.Info("oracle diff read the datafile copies", zap.Int64("blocks", res.Blocks), zap.Int64("rows", res.Rows),
		zap.Int64("lobs", res.LOBs), zap.Duration("took", time.Since(started)))
}

// compareCopy merges the sorted rows of the copies of a table with its
// target rows.
func (r *runner) compareCopy(ctx context.Context, ct *copyTable) {
	j, t := ct.job, ct.job.table
	next, closeRuns, err := ct.sorter.sorted()
	if err != nil {
		j.fail(err)
		return
	}
	defer closeRuns()
	if runs := len(ct.sorter.runs); runs > 0 {
		log.Info("oracle diff merges the rows of the copies sorted on disk", zap.String("table", t.source), zap.Int("runs", runs))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	buffer := 1024
	if t.hasLOB {
		buffer = 16
	}
	var (
		wg       sync.WaitGroup
		tidbErr  error
		tidbRows = make(chan []types.Datum, buffer)
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(tidbRows)
		tidbErr = t.readTiDBChunk(ctx, r.o.TiDB, chunk{}, func(row []types.Datum) error {
			select {
			case tidbRows <- row:
				r.tidbRows.Add(1)
				return nil
			case <-ctx.Done():
				return errors.WrapError(errors.ErrExternalSourceDiff, ctx.Err(), "compare "+t.source)
			}
		})
	}()
	source := func() ([]types.Datum, error) {
		cols, err := next()
		if err != nil || cols == nil {
			return nil, err
		}
		return t.oracleRow(cols)
	}
	target := func() ([]types.Datum, error) {
		if row, ok := <-tidbRows; ok {
			return row, nil
		}
		return nil, tidbErr
	}
	room := j.room(r.o.MaxDiffs)
	var diffs []*difference
	stats, err := t.merge(source, target, func(d *difference) bool {
		if len(diffs) >= room {
			return false
		}
		diffs = append(diffs, d)
		return true
	})
	cancel()
	wg.Wait()
	if err != nil {
		j.fail(err)
		return
	}
	j.add(diffs, stats, r.o.MaxDiffs)
}

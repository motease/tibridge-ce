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

package postgreslogical

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// SourceName is the source table name of a row, DB.SCHEMA.TABLE, the way
// the mapping resolves it.
func SourceName(database string, t Table) string {
	return strings.ToUpper(database + "." + t.Schema + "." + t.Name)
}

// A snapshot reads chunks of about snapshotChunkBytes, of firstChunkRows
// rows at first and then of minChunkRows to maxChunkRows rows; a table with
// large objects from one row on. It applies transactions of at most
// snapshotBatchBytes of values.
const (
	snapshotChunkBytes = 8 << 20
	firstChunkRows     = 1000
	minChunkRows       = 100
	maxChunkRows       = 50000
	snapshotBatchBytes = 64 << 20
)

// snapshot copies the captured tables and applies their rows as
// transactions of SnapshotBatchRows rows, numbered after seq. Streaming
// starts afterwards at the consistent point of the slot, which is before
// the copy, so the transactions that committed in between are applied
// again: their rows carry every value and converge, however late a row was
// copied. So a table is read in chunks in the order of its key, each by a
// statement of its own, which holds its lock and snapshot only while it
// reads the chunk; the rows go to the sink afterwards, as fast as the
// target takes them. A View, or a table without a key, is read through a
// cursor held past its transaction: the query holds its locks and snapshot
// until the server has its rows, in temporary files, and the sink takes
// them in chunks. A snapshot that fails starts over, and its transactions
// get numbers after those applied already.
func snapshot(ctx context.Context, conn *pgconn.PgConn, cfg Config, baseTypes map[uint32]uint32,
	seq uint64, consistent pglogrepl.LSN, sink externalsource.TxnSink,
) error {
	objects := cfg.Snapshot
	if len(objects) == 0 {
		objects = cfg.Tables
	}
	views := make(map[uint32]View, len(cfg.Views))
	for _, v := range cfg.Views {
		views[v.Table.OID] = v
	}
	c := &snapshotCopy{ctx: ctx, conn: conn, cfg: cfg, baseTypes: baseTypes, seq: seq, consistent: consistent, sink: sink}
	for _, t := range objects {
		rows, err := query(ctx, conn, "SELECT GREATEST(reltuples, 0)::bigint FROM pg_class WHERE oid = $1::regclass", t.quoted())
		if err != nil {
			return err
		}
		n, _ := strconv.ParseInt(rows[0][0], 10, 64)
		c.total += n
	}
	c.start = time.Now()
	c.lastLogged = c.start
	for i, t := range objects {
		// pgoutput leaves generated columns out, and so does the copy.
		cols, key, err := Describe(ctx, conn, t)
		if err != nil {
			return err
		}
		c.tableRead = 0
		c.lobs = c.cfg.LargeObjects[SourceName(c.cfg.Database, t)]
		if c.cfg.consistentRead {
			err = c.copyConsistent(t, cols)
		} else if _, ok := views[t.OID]; ok {
			// Dependency Views are guarded too; only mapped objects are
			// copied. The outer definition alone cannot detect inner DDL.
			err = c.copyHeld(t, cols, cfg.Views)
		} else if c.cfg.RowKeyTables[SourceName(c.cfg.Database, t)] {
			err = c.copyExported(t, cols)
		} else if len(key) == 0 {
			err = c.copyHeld(t, cols, nil)
		} else {
			err = c.copyByKey(t, cols, key)
		}
		if err != nil {
			return err
		}
		if cfg.snapshotRange == nil && cfg.viewSnapshotRange == nil {
			log.Info("postgres snapshot copied a table", zap.Stringer("table", t), zap.Int64("rows", c.tableRead))
		}
		if i+1 < len(objects) {
			if err := cfg.SnapshotPacer.BetweenObjects(ctx); err != nil {
				return err
			}
		}
	}
	if cfg.snapshotRange == nil && cfg.viewSnapshotRange == nil {
		log.Info("postgres snapshot finished", zap.Int("tables", len(objects)), zap.Int64("rows", c.read),
			zap.Duration("duration", time.Since(c.start).Round(time.Second)), zap.Stringer("streamFrom", consistent))
	}
	return nil
}

// snapshotCopy is the state of a snapshot across its tables.
type snapshotCopy struct {
	ctx        context.Context
	conn       *pgconn.PgConn
	cfg        Config
	baseTypes  map[uint32]uint32
	seq        uint64
	consistent pglogrepl.LSN
	sink       externalsource.TxnSink

	batch                  []externalsource.RowChange
	batchBytes             int64
	start, lastLogged      time.Time
	loggedRows             int64
	total, read, tableRead int64
	// lobs are the large object columns of the table being copied.
	lobs map[string]bool
}

// selectList reads the columns of a table, and the contents of its large
// objects instead of their OIDs.
func (c *snapshotCopy) selectList(cols []Column) string {
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = quoteIdent(col.Name)
		if c.lobs[col.Name] {
			names[i] = LargeObjectExpr(col.Name, c.cfg.LOBMaxBytes) + " AS " + quoteIdent(col.Name)
		}
	}
	return strings.Join(names, ", ")
}

// firstChunk is the rows of the first chunk of a table.
func (c *snapshotCopy) firstChunk() int {
	if len(c.lobs) > 0 {
		return 1
	}
	return firstChunkRows
}

// nextChunk is the rows of the next chunk: about snapshotChunkBytes, as wide
// as the rows of the last chunk were.
func (c *snapshotCopy) nextChunk(rows int, size int64) int {
	n := nextChunkRows(rows, size)
	if len(c.lobs) > 0 && size > 0 {
		n = int(min(max(int64(rows)*snapshotChunkBytes/size, 1), maxChunkRows))
	}
	return n
}

// copyByKey reads a table in chunks in the order of key, each by a statement
// of its own.
func (c *snapshotCopy) copyByKey(t Table, cols []Column, key []string) error {
	keyAt := make([]int, len(key))
	keyNames := make([]string, len(key))
	keyOIDs := make([]uint32, len(key))
	params := make([]string, len(key))
	for i, k := range key {
		keyAt[i] = -1
		for j, col := range cols {
			if col.Name == k {
				keyAt[i], keyOIDs[i] = j, col.OID
			}
		}
		if keyAt[i] < 0 || c.lobs[k] {
			return c.copyHeld(t, cols, nil)
		}
		keyNames[i] = quoteIdent(k)
		params[i] = "$" + strconv.Itoa(i+1)
	}
	order := strings.Join(keyNames, ", ")
	selectAll := "SELECT " + c.selectList(cols) + " FROM " + t.quoted()
	// The key values of the last row read, as the server printed them.
	var after [][]byte
	n := c.firstChunk()
	for {
		stmt, args, oids := selectAll, [][]byte(nil), []uint32(nil)
		if after != nil {
			stmt += " WHERE (" + order + ") > (" + strings.Join(params, ", ") + ")"
			args, oids = after, keyOIDs
		}
		stmt += " ORDER BY " + order + " LIMIT " + strconv.Itoa(n)
		fields, rows, size, err := readRows(c.conn.ExecParams(c.ctx, stmt, args, oids, nil, []int16{0}))
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			last := rows[len(rows)-1]
			after = make([][]byte, len(key))
			for i, j := range keyAt {
				after[i] = last[j]
			}
		}
		if err := c.emit(t, fields, rows); err != nil {
			return err
		}
		if len(rows) < n {
			return c.flush()
		}
		n = c.nextChunk(len(rows), size)
	}
}

// copyHeld reads a View, or a table without a key, through a cursor held
// past its transaction. Views are locked, and their definitions checked,
// in that transaction: the rows follow the definitions the capture
// compiled.
func (c *snapshotCopy) copyHeld(t Table, cols []Column, views []View) (err error) {
	return c.copyHeldIn(t, cols, views, "BEGIN READ ONLY", nil)
}

// copyExported copies a table keyed by row hash as copyHeld does, in an
// exported snapshot (exportSnapshot).
func (c *snapshotCopy) copyExported(t Table, cols []Column) error {
	snapshot, done, err := c.exportSnapshot(t)
	if err != nil {
		return err
	}
	return c.copyHeldIn(t, cols, nil, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '"+snapshot+"'", done)
}

// copyHeldIn is copyHeld in a transaction begun by begin; declared reads the
// rows of the cursor when its transaction has ended.
func (c *snapshotCopy) copyHeldIn(t Table, cols []Column, views []View, begin string, declared func()) (err error) {
	if _, err := c.conn.Exec(c.ctx, begin).ReadAll(); err != nil {
		if declared != nil {
			declared()
		}
		return err
	}
	if err := LockViews(c.ctx, c.conn, views); err != nil {
		return err
	}
	// The commit keeps the rows of the cursor on the server.
	_, err = c.conn.Exec(c.ctx, "DECLARE ticdc_snapshot NO SCROLL CURSOR WITH HOLD FOR SELECT "+
		c.selectList(cols)+" FROM "+t.quoted()+"; COMMIT").ReadAll()
	if declared != nil {
		declared()
	}
	if err != nil {
		return err
	}
	defer func() {
		if _, closeErr := c.conn.Exec(c.ctx, "CLOSE ticdc_snapshot").ReadAll(); err == nil {
			err = closeErr
		}
	}()
	n := c.firstChunk()
	for {
		fields, rows, size, err := readRows(c.conn.ExecParams(c.ctx, "FETCH FORWARD "+strconv.Itoa(n)+" FROM ticdc_snapshot",
			nil, nil, nil, []int16{0}))
		if err != nil {
			return err
		}
		if err := c.emit(t, fields, rows); err != nil {
			return err
		}
		if len(rows) < n {
			return c.flush()
		}
		n = c.nextChunk(len(rows), size)
	}
}

// nextChunkRows returns the rows of the next chunk: about
// snapshotChunkBytes, as wide as the rows of the last chunk were.
func nextChunkRows(rows int, size int64) int {
	if size <= 0 {
		return maxChunkRows
	}
	return int(min(max(int64(rows)*snapshotChunkBytes/size, minChunkRows), maxChunkRows))
}

// readRows reads a result as text, copied out of the buffer of the
// connection, with the bytes of its values.
func readRows(rr *pgconn.ResultReader) ([]pgconn.FieldDescription, [][][]byte, int64, error) {
	fields := append([]pgconn.FieldDescription(nil), rr.FieldDescriptions()...)
	var (
		rows [][][]byte
		size int64
	)
	for rr.NextRow() {
		values := rr.Values()
		row := make([][]byte, len(values))
		for i, v := range values {
			if v != nil {
				row[i] = append([]byte{}, v...)
				size += int64(len(v))
			}
		}
		rows = append(rows, row)
	}
	_, err := rr.Close()
	return fields, rows, size, err
}

// emit converts rows read from t and applies them in transactions of
// SnapshotBatchRows rows.
func (c *snapshotCopy) emit(t Table, fields []pgconn.FieldDescription, rows [][][]byte) error {
	source := SourceName(c.cfg.Database, t)
	for _, values := range rows {
		cols := make([]externalsource.Column, len(values))
		for i, v := range values {
			cols[i].Name = fields[i].Name
			if v == nil {
				cols[i].Null = true
				continue
			}
			oid := fields[i].DataTypeOID
			if base, ok := c.baseTypes[oid]; ok {
				oid = base
			}
			value, err := Normalize(oid, string(v))
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", source, fields[i].Name))
			}
			if c.lobs[fields[i].Name] {
				if err := CheckLargeObject(source, fields[i].Name, value, c.cfg.LOBMaxBytes); err != nil {
					return err
				}
			}
			cols[i].Value = value
			c.batchBytes += int64(len(v))
		}
		c.batch = append(c.batch, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: cols})
		c.tableRead++
		c.read++
		if len(c.batch) == c.cfg.SnapshotBatchRows || c.batchBytes >= snapshotBatchBytes {
			if err := c.flush(); err != nil {
				return err
			}
		}
		if c.cfg.Progress > 0 && time.Since(c.lastLogged) >= c.cfg.Progress {
			window := time.Since(c.lastLogged)
			log.Info("postgres snapshot progress", zap.Stringer("table", t), zap.Int64("tableRowsRead", c.tableRead),
				zap.Int64("rowsRead", c.read), zap.Int64("estimatedRows", c.total),
				zap.Int64("rowsPerSecond", int64(float64(c.read)/time.Since(c.start).Seconds())),
				zap.Int64("windowRowsPerSecond", int64(float64(c.read-c.loggedRows)/window.Seconds())))
			c.lastLogged, c.loggedRows = time.Now(), c.read
		}
	}
	return nil
}

// flush applies the batch as one transaction.
func (c *snapshotCopy) flush() error {
	if len(c.batch) == 0 {
		return nil
	}
	c.seq++
	if c.seq >= uint64(c.consistent) {
		return errUnsupported(fmt.Sprintf("the snapshot needs more transactions than the consistent point %s allows", c.consistent))
	}
	position := SnapshotPosition(c.consistent)
	if c.cfg.consistentRead {
		position.File = consistentSnapshotFile
	}
	if _, err := c.sink.Apply(c.ctx, &externalsource.Txn{CommitSeq: c.seq, Position: position, Rows: c.batch, Snapshot: true}); err != nil {
		return err
	}
	c.batch = make([]externalsource.RowChange, 0, c.cfg.SnapshotBatchRows)
	c.batchBytes = 0
	return c.cfg.SnapshotPacer.AfterBatch(c.ctx)
}

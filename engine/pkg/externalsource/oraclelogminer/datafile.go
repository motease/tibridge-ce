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

package oraclelogminer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"go.uber.org/zap"
)

// A datafile snapshot (--snapshot=datafile) reads the initial copy of the
// tables from copies of their datafiles (RMAN BACKUP AS COPY), not with
// queries: the source only serves a sequential read of its files, without
// undo or flashback for the length of the copy.
//
// The handoff is the one of a snapshot: the snapshot SCN and the restart SCN
// are taken before the copy starts (pickSnapshot), mining restarts before
// every transaction open at the snapshot SCN, and the commits after it are
// streamed in safe mode. The copies hold every commit at or below their
// checkpoint SCN, which is not below the snapshot SCN, and blocks of later
// SCNs (an online copy is fuzzy): those later changes are streamed again,
// so the target converges as after a snapshot that copies rows as they are.
// Rows that a transaction open during the copy holds, and the migrated or
// chained rows whose pieces the copy took at different times, are read again
// by ROWID as of the snapshot SCN.
//
// The checkpoint position is "snapshot:<restart SCN>/datafile" until the
// copies are known, then "snapshot:<restart SCN>/datafile:<digest of the
// copies>": a snapshot resumes only from the same copies.
const snapshotDatafile = "/datafile"

// DatafileSnapshot configures a datafile snapshot.
type DatafileSnapshot struct {
	// Dir holds the copies: the directory a DBA filled with
	// oradul_export.sh, or where a SYSDBA copy is read back to.
	Dir string
	// RMAN, when set, makes the copies: RMAN through an external job of SYS,
	// read back over BFILE.
	RMAN *RMANCopy
	// Agent, when set, reads the live datafiles through an agent on the
	// database host, only the extents of the tables; Dir then only holds
	// snapshot.json, and may be empty.
	Agent *AgentRead
	// Workers parse the blocks; 0 is GOMAXPROCS.
	Workers int
}

// snapshotRecord is snapshot.json in Dir: what the snapshot read, and the
// SCNs it hands over at.
type snapshotRecord struct {
	SnapshotSCN uint64           `json:"snapshot_scn"`
	RestartSCN  uint64           `json:"restart_scn"`
	Digest      string           `json:"digest"`
	Files       []recordFile     `json:"files"`
	MaxBlockSCN uint64           `json:"max_block_scn"`
	Tables      map[string]int64 `json:"tables"`
	Fallback    []string         `json:"tables_read_by_query,omitempty"`
	Pending     map[string]int   `json:"rows_read_by_rowid,omitempty"`
	ReadAsOf    bool             `json:"rows_read_by_rowid_as_of_snapshot_scn"`
	Started     string           `json:"started"`
	Finished    string           `json:"finished"`
}

type recordFile struct {
	Name           string `json:"name"`
	Rfile          uint32 `json:"relative_file"`
	Blocks         int    `json:"blocks"`
	CheckpointSCN  uint64 `json:"checkpoint_scn"`
	CheckpointTime string `json:"checkpoint_time"`
	FuzzySCN       uint64 `json:"absolute_fuzzy_scn"`
}

// PrepareDatafileSnapshot picks the snapshot and restart SCNs of a datafile
// snapshot whose copies are made afterwards (RMANCopy).
func PrepareDatafileSnapshot(ctx context.Context, db *sql.DB, lookback time.Duration) (externalsource.Checkpoint, error) {
	ckpt, err := pickSnapshot(ctx, db, lookback, false)
	if err != nil {
		return externalsource.Checkpoint{}, ClassifyError(err)
	}
	ckpt.Position.File += snapshotDatafile
	return ckpt, nil
}

// DatafileCheckpoint is the checkpoint of a datafile snapshot at scn whose
// mining restarts at restart, the handoff that oradul_export.sh took before
// its copies (handoff.json).
func DatafileCheckpoint(scn, restart uint64) (externalsource.Checkpoint, error) {
	if restart > scn+1 || scn == 0 {
		return externalsource.Checkpoint{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("handoff restart SCN %d is after its snapshot SCN %d", restart, scn))
	}
	seq, err := CommitSeq(scn, 0)
	if err != nil {
		return externalsource.Checkpoint{}, errUnsupported(err.Error())
	}
	return externalsource.Checkpoint{
		Position:  externalsource.Position{File: snapshotPrefix + strconv.FormatUint(restart, 10) + snapshotDatafile, Offset: scn},
		CommitSeq: seq,
	}, nil
}

// ReadHandoff reads handoff.json of a directory oradul_export.sh filled: the
// snapshot and restart SCNs taken before the copies.
func ReadHandoff(dir string) (scn, restart uint64, err error) {
	raw, err := os.ReadFile(filepath.Join(dir, "handoff.json"))
	if err != nil {
		return 0, 0, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read the handoff of the datafile copies")
	}
	var h struct {
		SCN     uint64 `json:"scn"`
		Restart uint64 `json:"restart"`
	}
	if err := json.Unmarshal(raw, &h); err != nil || h.SCN == 0 || h.Restart == 0 {
		return 0, 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("%s/handoff.json holds no scn and restart: %v", dir, err))
	}
	return h.SCN, h.Restart, nil
}

// DatafileSnapshotPosition reports whether a checkpoint is inside a datafile
// snapshot.
func DatafileSnapshotPosition(p externalsource.Position) bool {
	return strings.HasPrefix(p.File, snapshotPrefix) && strings.Contains(p.File, snapshotDatafile)
}

// datafileTable is a table of a datafile snapshot.
type datafileTable struct {
	*snapshotTable
	layout  *oracledatafile.Table // the columns as the rows store them
	visible []int                 // Table.Columns index of each column the reader reads
	read    int64
}

// snapshotDatafile copies every table from the datafile copies, the tables it
// cannot read with queries, and the rows the copies do not give by ROWID; all
// as of scn, in batches ordered after the commits at scn.
func (m *miner) snapshotDatafile(ctx context.Context, db *sql.DB, scn, restart uint64, sink externalsource.TxnSink) error {
	df := m.cfg.Datafile
	started := time.Now()
	var (
		set     *oracledatafile.Set
		extents map[uint32][]oracledatafile.Extent
		err     error
	)
	if df.Agent != nil {
		if set, extents, err = df.Agent.open(ctx, m, db, scn); err != nil {
			return err
		}
	} else {
		files, err := df.copies(ctx, scn)
		if err != nil {
			return err
		}
		if set, err = oracledatafile.Open(files); err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open the datafile copies")
		}
	}
	defer set.Close()
	if low := set.MinCheckpointSCN(); low < scn {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"a datafile copy checkpoints at SCN %d, before the snapshot SCN %d: it may miss commits below the snapshot; "+
				"copy the files after the handoff was taken", low, scn))
	}
	digest := set.Digest()
	if df.Agent != nil && df.Agent.Stream {
		// Live files differ from one read to the next: such a snapshot
		// cannot resume, it is taken again (CurrentSnapshot).
		digest = "live" + snapshotCurrent
	}
	if _, done, ok := strings.Cut(m.snapshotFile, snapshotDatafile+":"); ok && done != digest {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"the datafile snapshot started from other copies (%s, now %s) and cannot resume from these: "+
				"take it again with --snapshot=truncate after removing the checkpoint, or give it the same copies", done, digest))
	}
	rec := snapshotRecord{SnapshotSCN: scn, RestartSCN: restart, Digest: digest, Tables: map[string]int64{},
		Pending: map[string]int{}, Started: started.Format(time.RFC3339)}
	for _, f := range set.Files {
		rec.Files = append(rec.Files, recordFile{Name: filepath.Base(f.Path), Rfile: f.Rfile, Blocks: f.Blocks,
			CheckpointSCN: f.CheckpointSCN, CheckpointTime: f.CheckpointTime, FuzzySCN: f.FuzzySCN})
		log.Info("oracle logminer datafile snapshot reads a copy", zap.String("file", f.Path), zap.Uint32("relativeFile", f.Rfile),
			zap.Int("blocks", f.Blocks), zap.Uint64("checkpointSCN", f.CheckpointSCN), zap.String("checkpointTime", f.CheckpointTime),
			zap.Uint64("absoluteFuzzySCN", f.FuzzySCN))
	}
	log.Info("oracle logminer datafile snapshot starts", zap.Uint64("snapshotSCN", scn), zap.Uint64("restartSCN", restart),
		zap.Int("files", len(set.Files)), zap.String("digest", digest))
	pos := externalsource.Position{File: snapshotPrefix + strconv.FormatUint(restart, 10) + snapshotDatafile + ":" + digest, Offset: scn}

	conn, err := m.snapshotConn(ctx, db)
	if err != nil {
		return err
	}
	defer conn.Close()
	objects := m.cfg.Snapshot
	if len(objects) == 0 {
		for _, t := range m.cfg.Tables {
			objects = append(objects, SnapshotTable{Name: t})
		}
	}
	var tables []*datafileTable
	var fallback []SnapshotTable
	for _, o := range objects {
		dt, why, err := m.describeDatafile(ctx, conn, o, set.BlockSize)
		if err != nil {
			return err
		}
		if why != "" {
			log.Warn("oracle logminer datafile snapshot reads a table with queries", zap.String("table", o.Name), zap.String("reason", why))
			fallback = append(fallback, o)
			rec.Fallback = append(rec.Fallback, o.Name)
			continue
		}
		tables = append(tables, dt)
	}
	charset, ncharset, err := databaseCharsets(ctx, conn)
	if err != nil {
		return err
	}

	catalog := ""
	if m.cfg.PDB != "" {
		catalog = strings.ToUpper(m.cfg.PDB) + "."
	}
	// Batches end at batchRows or snapshotBatchBytes. The copies alone fix
	// batchRows, so that a resumed snapshot cuts the same batches: no block
	// holds more than one row per 11 bytes, and half of the batches are for
	// the rows, half for the bytes.
	var blocks int64
	for _, f := range set.Files {
		blocks += int64(f.Blocks)
	}
	batchRows := max(int64(1000), blocks*int64(set.BlockSize/11)/(maxSnapshotBatches/2)+1)
	var (
		batch      uint64
		rows       []externalsource.RowChange
		batchBytes int64
	)
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		batch++
		seq, err := CommitSeq(scn, batch)
		if err != nil || batch >= heartbeatOrder {
			return errSnapshotBatches(scn)
		}
		if _, err := sink.Apply(ctx, &externalsource.Txn{CommitSeq: seq, Position: pos, Rows: rows, Snapshot: true}); err != nil {
			return err
		}
		rows, batchBytes = nil, 0
		return m.cfg.SnapshotPacer.AfterBatch(ctx)
	}
	add := func(source string, cols []externalsource.Column) error {
		rows = append(rows, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: cols})
		batchBytes += valueBytes(cols)
		if int64(len(rows)) >= batchRows || batchBytes >= snapshotBatchBytes {
			return flush()
		}
		return nil
	}

	byTable := map[*oracledatafile.Table]*datafileTable{}
	var parsed []*oracledatafile.Table
	for _, dt := range tables {
		byTable[dt.layout] = dt
		parsed = append(parsed, dt.layout)
	}
	maxLOB := m.cfg.LOBMaxBytes
	if maxLOB <= 0 {
		maxLOB = DefaultLOBMaxBytes
	}
	if len(parsed) > 0 {
		scanStart := time.Now()
		res, err := set.Scan(ctx, parsed, oracledatafile.Options{
			Charset: charset, NCharset: ncharset, Workers: m.cfg.Datafile.Workers, MaxLOBBytes: maxLOB, Extents: extents,
			IOWorkers:     ioWorkers(df),
			ProgressEvery: m.cfg.Progress,
			Progress: func(p oracledatafile.Progress) {
				if m.cfg.Progress <= 0 {
					return
				}
				secs := time.Since(scanStart).Seconds()
				log.Info("oracle logminer datafile snapshot progress", zap.Uint64("scn", scn),
					zap.Int64("blocksRead", p.Blocks), zap.Int64("blocks", p.TotalBlocks), zap.Int64("rowsRead", p.Rows),
					zap.Int64("rowsPerSecond", int64(float64(p.Rows)/secs)),
					zap.Int64("mibPerSecond", int64(float64(p.Blocks)*float64(set.BlockSize)/(1<<20)/secs)))
			},
		}, func(r *oracledatafile.Row) error {
			dt := byTable[r.Table]
			dt.read++
			cols := make([]externalsource.Column, len(dt.visible))
			for i, ci := range dt.visible {
				v := r.Values[ci]
				cols[i] = externalsource.Column{Name: r.Table.Columns[ci].Name, Value: v.Text, Null: v.Null, Raw: v.Raw}
			}
			return add(catalog+dt.owner+"."+dt.table, cols)
		})
		if err != nil {
			var se *oracledatafile.ScanError
			var big *oracledatafile.LOBTooLargeError
			if errors.As(err, &big) && errors.As(err, &se) {
				return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
					"%s column %s holds a LOB of %d bytes, over the limit of %d bytes (--lob-max-bytes); "+
						"raise the limit, with the txn-entry-size-limit of TiDB, or ignore the column", se.Table, se.Column, big.Bytes, maxLOB))
			}
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "datafile snapshot")
		}
		if err := flush(); err != nil {
			return err
		}
		rec.MaxBlockSCN = res.MaxBlockSCN
		limit := uint64(0)
		for _, f := range set.Files {
			limit = max(limit, f.CheckpointSCN, f.FuzzySCN)
		}
		if df.Agent != nil {
			// live files: no block may be newer than the database
			if err := conn.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&limit); err != nil {
				return ClassifyError(err)
			}
		}
		if res.MaxBlockSCN > limit {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"a block of the copies has SCN %d, after the highest SCN the file headers allow (%d): "+
					"the files changed after they were copied, or are not RMAN copies", res.MaxBlockSCN, limit))
		}
		secs := time.Since(scanStart).Seconds()
		log.Info("oracle logminer datafile snapshot read the copies", zap.Uint64("snapshotSCN", scn),
			zap.Int64("blocks", res.Blocks), zap.Int64("tableBlocks", res.TableBlocks), zap.Int64("rows", res.Rows),
			zap.Int64("deferredRows", res.Deferred), zap.Int64("lobs", res.LOBs), zap.Int64("lobBytes", res.LOBBytes),
			zap.Int("pendingRows", len(res.Pending)), zap.Uint64("maxBlockSCN", res.MaxBlockSCN),
			zap.Duration("took", time.Since(scanStart)),
			zap.Int64("mibPerSecond", int64(float64(res.Blocks)*float64(set.BlockSize)/(1<<20)/secs)))

		// rows the copies do not give: by ROWID, as of the snapshot SCN
		asOf := m.cfg.Flashback != FlashbackOff
		for _, p := range res.Pending {
			rec.Pending[p.Kind.String()]++
		}
		groups := map[*oracledatafile.Table][]oracledatafile.Pending{}
		var order []*oracledatafile.Table
		for _, p := range res.Pending {
			if groups[p.Table] == nil {
				order = append(order, p.Table)
			}
			groups[p.Table] = append(groups[p.Table], p)
		}
		for _, t := range order {
			dt := byTable[t]
			n, readAsOf, err := m.readByRowID(ctx, conn, dt, groups[t], scn, asOf, catalog, add)
			if err != nil {
				return err
			}
			asOf = readAsOf
			dt.read += n
			log.Info("oracle logminer datafile snapshot read rows by ROWID", zap.String("table", dt.owner+"."+dt.table),
				zap.Int("rowids", len(groups[t])), zap.Int64("rows", n), zap.Bool("asOfSnapshotSCN", readAsOf))
		}
		rec.ReadAsOf = asOf
		if err := flush(); err != nil {
			return err
		}
	}
	for _, dt := range tables {
		rec.Tables[dt.owner+"."+dt.table] = dt.read
		log.Info("oracle logminer datafile snapshot copied a table", zap.String("table", dt.owner+"."+dt.table),
			zap.Uint64("scn", scn), zap.Int64("rows", dt.read))
	}
	if len(fallback) > 0 {
		if err := m.copyObjects(ctx, db, fallback, scn, m.cfg.Flashback == FlashbackOff, true, batch, pos, sink); err != nil {
			return err
		}
	}
	rec.Finished = time.Now().Format(time.RFC3339)
	if raw, err := json.MarshalIndent(rec, "", "  "); err == nil && df.Dir != "" {
		if err := os.WriteFile(filepath.Join(df.Dir, "snapshot.json"), append(raw, '\n'), 0o644); err != nil {
			log.Warn("oracle logminer datafile snapshot cannot write its record", zap.Error(err))
		}
	}
	log.Info("oracle logminer datafile snapshot done; mining restarts below the snapshot SCN",
		zap.Uint64("snapshotSCN", scn), zap.Uint64("restartSCN", restart), zap.Uint64("maxBlockSCN", rec.MaxBlockSCN),
		zap.Int("tablesFromCopies", len(tables)), zap.Int("tablesByQuery", len(fallback)),
		zap.Duration("took", time.Since(started)), zap.String("record", filepath.Join(df.Dir, "snapshot.json")))
	return nil
}

// ioWorkers is how many deferred rows are read at once: many when every
// random read is a request to an agent.
func ioWorkers(df *DatafileSnapshot) int {
	if df.Agent != nil && df.Agent.Stream {
		return 32
	}
	return 0
}

// describeDatafile reads the dictionary of a table for the parser, or tells
// why the table is read with queries instead.
func (m *miner) describeDatafile(ctx context.Context, conn *sql.Conn, o SnapshotTable, blockSize int) (*datafileTable, string, error) {
	owner, table, err := SplitTable(o.Name)
	if err != nil {
		return nil, "", err
	}
	st := &snapshotTable{owner: owner, table: table, orderBy: o.OrderBy}
	// The datafile reader needs the physical column layout, including ignored columns.
	if err := st.describe(ctx, conn, m.cfg.LOBMaxBytes, false, nil); err != nil {
		return nil, "", err
	}
	for _, typ := range st.types {
	if oracleschema.PreserveZonedTimestamp(typ) || oracleschema.UTCZonedTimestamp(typ) {
			return nil, "zoned timestamps require the SQL snapshot projection", nil
		}
	}
	var iot, cluster, temporary, compression sql.NullString
	err = conn.QueryRowContext(ctx, `SELECT IOT_TYPE, CLUSTER_NAME, TEMPORARY,
 (SELECT MAX(COMPRESSION) FROM (SELECT COMPRESSION FROM ALL_TABLES WHERE OWNER = :1 AND TABLE_NAME = :2
   UNION ALL SELECT COMPRESSION FROM ALL_TAB_PARTITIONS WHERE TABLE_OWNER = :3 AND TABLE_NAME = :4
   UNION ALL SELECT COMPRESSION FROM ALL_TAB_SUBPARTITIONS WHERE TABLE_OWNER = :5 AND TABLE_NAME = :6) WHERE COMPRESSION = 'ENABLED')
 FROM ALL_TABLES WHERE OWNER = :7 AND TABLE_NAME = :8`, owner, table, owner, table, owner, table, owner, table).Scan(&iot, &cluster, &temporary, &compression)
	switch {
	case err == sql.ErrNoRows:
		return nil, "not a table (a View, or not visible in ALL_TABLES)", nil
	case err != nil:
		return nil, "", ClassifyError(err)
	case iot.Valid:
		return nil, "index-organized table", nil
	case cluster.Valid:
		return nil, "clustered table", nil
	case temporary.String == "Y":
		return nil, "temporary table", nil
	case compression.Valid:
		return nil, "compressed table", nil
	}
	if why, err := lobLayout(ctx, conn, owner, table, blockSize); err != nil || why != "" {
		return nil, why, err
	}
	// The blocks of a bigfile tablespace have no relative file number, those
	// of an encrypted one are ciphertext.
	var bigfile, encrypted sql.NullString
	err = conn.QueryRowContext(ctx, `SELECT MAX(t.BIGFILE), MAX(t.ENCRYPTED) FROM DBA_SEGMENTS s
 JOIN DBA_TABLESPACES t ON t.TABLESPACE_NAME = s.TABLESPACE_NAME
 WHERE s.OWNER = :1 AND (s.SEGMENT_NAME = :2 OR s.SEGMENT_NAME IN (SELECT SEGMENT_NAME FROM DBA_LOBS WHERE OWNER = :3 AND TABLE_NAME = :4))`,
		owner, table, owner, table).Scan(&bigfile, &encrypted)
	switch {
	case err != nil && strings.Contains(err.Error(), "ORA-00904"):
		// 10g has no ENCRYPTED
		err = conn.QueryRowContext(ctx, `SELECT MAX(t.BIGFILE), 'NO' FROM DBA_SEGMENTS s
 JOIN DBA_TABLESPACES t ON t.TABLESPACE_NAME = s.TABLESPACE_NAME WHERE s.OWNER = :1 AND s.SEGMENT_NAME = :2`,
			owner, table).Scan(&bigfile, &encrypted)
	}
	switch {
	case err != nil:
		return nil, "", ClassifyError(err)
	case bigfile.String == "YES":
		return nil, "the table is in a bigfile tablespace", nil
	case encrypted.String == "YES":
		return nil, "the table is in an encrypted tablespace", nil
	}
	dt := &datafileTable{snapshotTable: st, layout: &oracledatafile.Table{Owner: owner, Name: table}}
	rows, err := conn.QueryContext(ctx, `SELECT DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OWNER = :1 AND OBJECT_NAME = :2
 AND OBJECT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION') AND DATA_OBJECT_ID IS NOT NULL ORDER BY 1`, owner, table)
	if err != nil {
		return nil, "", ClassifyError(err)
	}
	for rows.Next() {
		var objd uint32
		if err := rows.Scan(&objd); err != nil {
			rows.Close()
			return nil, "", err
		}
		dt.layout.Objds = append(dt.layout.Objds, objd)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, "", ClassifyError(err)
	}
	if len(dt.layout.Objds) == 0 {
		return nil, "no segment", nil
	}
	// Every stored column, hidden ones too, in its place in the rows.
	rows, err = conn.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND TABLE_NAME = :2 AND SEGMENT_COLUMN_ID IS NOT NULL ORDER BY SEGMENT_COLUMN_ID`, owner, table)
	if err != nil {
		return nil, "", ClassifyError(err)
	}
	type col struct {
		name, typ string
		def       *string
	}
	var cols []col
	for rows.Next() {
		var c col
		var nullable string
		var def sql.NullString
		if err := rows.Scan(&c.name, &c.typ, &nullable, &def); err != nil {
			rows.Close()
			return nil, "", err
		}
		if nullable == "N" && def.Valid && strings.TrimSpace(def.String) != "" && !strings.EqualFold(strings.TrimSpace(def.String), "NULL") {
			d := strings.TrimSpace(def.String)
			c.def = &d
		}
		cols = append(cols, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, "", ClassifyError(err)
	}
	index := map[string]int{}
	for i, c := range cols {
		if !oracledatafile.Supported(c.typ) {
			return nil, fmt.Sprintf("column %s has type %s", c.name, c.typ), nil
		}
		oc := oracledatafile.Column{Name: c.name, Type: c.typ}
		if c.def != nil {
			// The value of a NOT NULL column that older rows do not store.
			expr, err := selectExpr("C", c.typ, false)
			if err != nil {
				return nil, "", err
			}
			var v sql.NullString
			if err := conn.QueryRowContext(ctx, "SELECT "+expr+" FROM (SELECT "+*c.def+` "C" FROM DUAL)`).Scan(&v); err != nil {
				return nil, fmt.Sprintf("default of column %s (%s) cannot be evaluated: %v", c.name, *c.def, err), nil
			}
			if v.Valid {
				oc.Default = &v.String
			}
		}
		index[c.name] = i
		dt.layout.Columns = append(dt.layout.Columns, oc)
	}
	for _, name := range st.reader.Names() {
		i, ok := index[name]
		if !ok {
			return nil, fmt.Sprintf("column %s is not stored in the rows", name), nil
		}
		dt.visible = append(dt.visible, i)
	}
	return dt, "", nil
}

// lobLayout tells why the parser cannot read the LOBs of a table: SecureFile
// LOBs, or chunks of more than one block. ALL_LOBS of 10g has no SECUREFILE.
func lobLayout(ctx context.Context, conn *sql.Conn, owner, table string, blockSize int) (string, error) {
	q := `SELECT COLUMN_NAME, CHUNK, SECUREFILE FROM ALL_LOBS WHERE OWNER = :1 AND TABLE_NAME = :2`
	rows, err := conn.QueryContext(ctx, q, owner, table)
	if err != nil && strings.Contains(err.Error(), "ORA-00904") {
		rows, err = conn.QueryContext(ctx, strings.Replace(q, "SECUREFILE", "'NO'", 1), owner, table)
	}
	if err != nil {
		return "", ClassifyError(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, secure string
		var chunk int
		if err := rows.Scan(&name, &chunk, &secure); err != nil {
			return "", err
		}
		switch {
		case secure == "YES":
			return fmt.Sprintf("LOB column %s is a SecureFile", name), nil
		case chunk != blockSize:
			return fmt.Sprintf("LOB column %s has chunks of %d bytes, the blocks %d", name, chunk, blockSize), nil
		}
	}
	return "", rows.Err()
}

func databaseCharsets(ctx context.Context, conn *sql.Conn) (string, string, error) {
	var cs, ncs string
	err := conn.QueryRowContext(ctx, `SELECT
 MAX(CASE WHEN PARAMETER = 'NLS_CHARACTERSET' THEN VALUE END),
 MAX(CASE WHEN PARAMETER = 'NLS_NCHAR_CHARACTERSET' THEN VALUE END)
 FROM NLS_DATABASE_PARAMETERS`).Scan(&cs, &ncs)
	return cs, ncs, ClassifyError(err)
}

// rowidBatch bounds the ROWIDs of a query.
const rowidBatch = 200

// readByRowID reads rows by ROWID as of scn, or as they are when flashback is
// off or refused (asOf false then), in ROWID order. A ROWID without a row at
// scn, the insert of a transaction that rolled back, gives none.
func (m *miner) readByRowID(ctx context.Context, conn *sql.Conn, dt *datafileTable, ps []oracledatafile.Pending, scn uint64,
	asOf bool, catalog string, add func(string, []externalsource.Column) error,
) (int64, bool, error) {
	var n int64
	source := catalog + dt.owner + "." + dt.table
	name := quoteOracle(dt.owner) + "." + quoteOracle(dt.table)
	for lo := 0; lo < len(ps); lo += rowidBatch {
		part := ps[lo:min(lo+rowidBatch, len(ps))]
		for {
			from, args := name, []any{}
			if asOf {
				from += " AS OF SCN :1"
				args = append(args, scn)
			}
			marks := make([]string, len(part))
			for i, p := range part {
				args = append(args, p.ROWID())
				marks[i] = fmt.Sprintf("CHARTOROWID(:%d)", len(args))
			}
			q := fmt.Sprintf("SELECT %s FROM %s WHERE ROWID IN (%s) ORDER BY ROWID", dt.reader.SelectList(), from, strings.Join(marks, ", "))
			read, err := func() (int64, error) {
				rows, err := conn.QueryContext(ctx, q, args...)
				if err != nil {
					return 0, err
				}
				defer rows.Close()
				var k int64
				for rows.Next() {
					cols, err := dt.reader.Scan(rows)
					if err != nil {
						return k, err
					}
					if err := add(source, cols); err != nil {
						return k, err
					}
					k++
				}
				return k, rows.Err()
			}()
			if err != nil && asOf && read == 0 && m.cfg.Flashback != FlashbackOn && flashbackRefused(err) {
				log.Warn("oracle logminer datafile snapshot reads rows by ROWID as they are, the capture user has no FLASHBACK "+
					"privilege; the changes after the snapshot SCN are streamed again, so the target converges",
					zap.String("table", source), zap.Error(err))
				asOf = false
				continue
			}
			if err != nil {
				return n, asOf, ClassifyError(err)
			}
			n += read
			break
		}
	}
	return n, asOf, nil
}

// copies returns the datafile copies: made by RMAN first when configured.
func (df *DatafileSnapshot) copies(ctx context.Context, scn uint64) ([]string, error) {
	if df.RMAN != nil {
		return df.RMAN.Run(ctx, df.Dir, scn)
	}
	return listCopies(df.Dir)
}

// listCopies lists the copies in dir: those manifest.json names, else every
// *.dbf.
func listCopies(dir string) ([]string, error) {
	if raw, err := os.ReadFile(filepath.Join(dir, "manifest.json")); err == nil {
		var m struct {
			Files []struct {
				Name string `json:"name"`
			} `json:"files"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+filepath.Join(dir, "manifest.json"))
		}
		var files []string
		for _, f := range m.Files {
			files = append(files, filepath.Join(dir, filepath.Base(f.Name)))
		}
		if len(files) > 0 {
			return files, nil
		}
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.dbf"))
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("no datafile copies (*.dbf) in %s", dir))
	}
	sort.Strings(files)
	return files, nil
}

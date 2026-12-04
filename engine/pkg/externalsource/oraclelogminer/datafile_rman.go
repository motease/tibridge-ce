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
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	go_ora "github.com/sijms/go-ora/v2"
	"go.uber.org/zap"
)

// RMANCopy makes the datafile copies of a datafile snapshot with nothing but
// a SYSDBA session: an external job of SYS runs "rman target /" on the
// database host as the Oracle software owner (jobs of SYS need no
// credential), and the copies are read back over BFILE. Checked on 11g XE and
// 12.2 EE. The host must run /bin/sh; RAC copies on any node.
type RMANCopy struct {
	// DB is a pool of SYSDBA sessions on the service of the CDB root, or of a
	// non-CDB database.
	DB *sql.DB
	// Open opens another such pool: every reader of the copies needs its own
	// (go-ora fails reading BFILEs of one pool from several goroutines).
	Open func() (*sql.DB, error)
	// PDB is the container of the tables; empty for a non-CDB database.
	PDB string
	// Tables are OWNER.TABLE: the files holding their segments, partitions
	// and LOBs are copied.
	Tables []string
	// ServerDir is the directory on the database host the copies are made
	// in; it is created when missing.
	ServerDir string
	// RateMB bounds the read rate of each RMAN channel, in MB/s; Channels
	// copy files in parallel.
	RateMB, Channels int
	// Readers read the copies back in parallel.
	Readers int
	// Keep keeps the copies on the database host.
	Keep bool
	// Poll is how often the job is watched.
	Poll time.Duration
}

var serverPath = regexp.MustCompile(`^/[A-Za-z0-9_./-]+$`)

const rmanDirectory = "TICDC_DATAFILE_COPIES"

// rmanManifest is manifest.json of the local directory: the copies of a
// snapshot SCN, complete once read back.
type rmanManifest struct {
	SnapshotSCN uint64 `json:"snapshot_scn"`
	Tag         string `json:"tag"`
	Complete    bool   `json:"complete"`
	Files       []struct {
		File          int    `json:"file"`
		Name          string `json:"name"`
		CheckpointSCN uint64 `json:"checkpoint_scn"`
		FuzzySCN      uint64 `json:"absolute_fuzzy_scn"`
		Bytes         int64  `json:"bytes"`
	} `json:"files"`
}

// Run copies the files into localDir, unless it holds the complete copies
// of this snapshot already (a resumed snapshot), and returns their paths.
func (r *RMANCopy) Run(ctx context.Context, localDir string, scn uint64) ([]string, error) {
	if files, ok := r.done(localDir, scn); ok {
		log.Info("oracle logminer datafile snapshot reuses the copies read back before", zap.String("dir", localDir),
			zap.Int("files", len(files)))
		return files, nil
	}
	if !serverPath.MatchString(r.ServerDir) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("datafile server directory %q must be an absolute path of letters, digits and _./-", r.ServerDir))
	}
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		return nil, err
	}
	conn, err := r.DB.Conn(ctx)
	if err != nil {
		return nil, ClassifyError(err)
	}
	defer conn.Close()
	var home, sid string
	if _, err := conn.ExecContext(ctx, `BEGIN DBMS_SYSTEM.GET_ENV('ORACLE_HOME', :1); END;`,
		go_ora.Out{Dest: &home, Size: 512}); err != nil {
		return nil, ClassifyError(err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT INSTANCE_NAME FROM V$INSTANCE").Scan(&sid); err != nil {
		return nil, ClassifyError(err)
	}
	if !serverPath.MatchString(home) {
		return nil, errUnsupported(fmt.Sprintf("ORACLE_HOME %q of the database host is no plain path", home))
	}
	files, err := r.fileNumbers(ctx)
	if err != nil {
		return nil, err
	}
	tag := "TICDC_" + strings.ToUpper(strconv.FormatUint(scn, 36))
	job := "TICDC_DF_" + strings.ToUpper(strconv.FormatUint(scn, 36))
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("CREATE OR REPLACE DIRECTORY %s AS '%s'", rmanDirectory, r.ServerDir)); err != nil {
		return nil, ClassifyError(err)
	}
	var b strings.Builder
	b.WriteString("RUN {")
	for c := 1; c <= max(1, r.Channels); c++ {
		fmt.Fprintf(&b, " ALLOCATE CHANNEL c%d DEVICE TYPE DISK", c)
		if r.RateMB > 0 {
			fmt.Fprintf(&b, " RATE %dM", r.RateMB)
		}
		b.WriteString(";")
	}
	fmt.Fprintf(&b, " BACKUP AS COPY TAG '%s' DATAFILE %s FORMAT '%s/%s_%%f.dbf'; }", tag, joinInts(files), r.ServerDir, tag)
	log.Info("oracle logminer datafile snapshot copies datafiles with RMAN", zap.Uint64("snapshotSCN", scn),
		zap.String("files", joinInts(files)), zap.String("serverDir", r.ServerDir), zap.Int("rateMBPerChannel", r.RateMB),
		zap.Int("channels", max(1, r.Channels)), zap.String("tag", tag))
	start := time.Now()
	if err := r.runJob(ctx, conn, job, sid, home, tag, b.String()); err != nil {
		return nil, err
	}
	m := rmanManifest{SnapshotSCN: scn, Tag: tag}
	rows, err := conn.QueryContext(ctx, `SELECT FILE#, NAME, CHECKPOINT_CHANGE#, NVL(ABSOLUTE_FUZZY_CHANGE#, 0), BLOCKS * BLOCK_SIZE
 FROM V$DATAFILE_COPY WHERE TAG = :1 AND STATUS = 'A' ORDER BY FILE#`, tag)
	if err != nil {
		return nil, ClassifyError(err)
	}
	for rows.Next() {
		var f struct {
			File          int    `json:"file"`
			Name          string `json:"name"`
			CheckpointSCN uint64 `json:"checkpoint_scn"`
			FuzzySCN      uint64 `json:"absolute_fuzzy_scn"`
			Bytes         int64  `json:"bytes"`
		}
		if err := rows.Scan(&f.File, &f.Name, &f.CheckpointSCN, &f.FuzzySCN, &f.Bytes); err != nil {
			rows.Close()
			return nil, err
		}
		log.Info("oracle logminer datafile snapshot made a copy", zap.Int("file", f.File), zap.String("copy", f.Name),
			zap.Uint64("checkpointSCN", f.CheckpointSCN), zap.Uint64("absoluteFuzzySCN", f.FuzzySCN), zap.Int64("bytes", f.Bytes))
		f.Name = f.Name[strings.LastIndex(f.Name, "/")+1:]
		m.Files = append(m.Files, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, ClassifyError(err)
	}
	if len(m.Files) != len(files) {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(
			fmt.Sprintf("RMAN made %d copies of %d datafiles (tag %s)", len(m.Files), len(files), tag))
	}
	log.Info("oracle logminer datafile snapshot copied the datafiles", zap.Duration("took", time.Since(start)))
	if err := r.readBack(ctx, localDir, &m); err != nil {
		return nil, err
	}
	m.Complete = true
	if err := writeJSON(filepath.Join(localDir, "manifest.json"), &m); err != nil {
		return nil, err
	}
	if !r.Keep {
		r.remove(ctx, conn, job+"_RM", sid, home, tag)
	}
	var paths []string
	for _, f := range m.Files {
		paths = append(paths, filepath.Join(localDir, f.Name))
	}
	return paths, nil
}

// done returns the copies of scn in localDir when they were read back
// completely.
func (r *RMANCopy) done(localDir string, scn uint64) ([]string, bool) {
	raw, err := os.ReadFile(filepath.Join(localDir, "manifest.json"))
	if err != nil {
		return nil, false
	}
	var m rmanManifest
	if json.Unmarshal(raw, &m) != nil || !m.Complete || m.SnapshotSCN != scn {
		return nil, false
	}
	var paths []string
	for _, f := range m.Files {
		p := filepath.Join(localDir, f.Name)
		if st, err := os.Stat(p); err != nil || st.Size() < f.Bytes {
			return nil, false
		}
		paths = append(paths, p)
	}
	return paths, len(paths) > 0
}

// fileNumbers returns the datafiles that hold extents of the tables, their
// partitions, LOB segments and LOB indexes.
func (r *RMANCopy) fileNumbers(ctx context.Context) ([]int, error) {
	conn, err := r.DB.Conn(ctx)
	if err != nil {
		return nil, ClassifyError(err)
	}
	defer conn.Close()
	if r.PDB != "" {
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+quoteOracle(strings.ToUpper(r.PDB))); err != nil {
			return nil, ClassifyError(err)
		}
	}
	seen := map[int]bool{}
	var files []int
	for _, t := range r.Tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return nil, err
		}
		rows, err := conn.QueryContext(ctx, `SELECT DISTINCT FILE_ID FROM DBA_EXTENTS WHERE OWNER = :1 AND SEGMENT_NAME IN (
 SELECT :2 FROM DUAL
 UNION ALL SELECT SEGMENT_NAME FROM DBA_LOBS WHERE OWNER = :3 AND TABLE_NAME = :4
 UNION ALL SELECT INDEX_NAME FROM DBA_LOBS WHERE OWNER = :5 AND TABLE_NAME = :6)`, owner, table, owner, table, owner, table)
		if err != nil {
			return nil, ClassifyError(err)
		}
		for rows.Next() {
			var f int
			if err := rows.Scan(&f); err != nil {
				rows.Close()
				return nil, err
			}
			if !seen[f] {
				seen[f] = true
				files = append(files, f)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, ClassifyError(err)
		}
	}
	if len(files) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the tables have no extents to copy")
	}
	return files, nil
}

// runJob runs an RMAN script through an external job of SYS and waits for
// it, logging the progress RMAN reports.
func (r *RMANCopy) runJob(ctx context.Context, conn *sql.Conn, job, sid, home, tag, script string) error {
	shell := fmt.Sprintf(`mkdir -p %[1]s && echo "%[2]s" > %[1]s/%[3]s.rman && ORACLE_HOME=%[4]s ORACLE_SID=%[5]s %[4]s/bin/rman target / cmdfile=%[1]s/%[3]s.rman log=%[1]s/%[3]s.log`,
		r.ServerDir, script, tag, home, sid)
	_, _ = conn.ExecContext(ctx, `BEGIN DBMS_SCHEDULER.DROP_JOB(:1, TRUE); EXCEPTION WHEN OTHERS THEN NULL; END;`, job)
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`BEGIN DBMS_SCHEDULER.CREATE_JOB(job_name => :1, job_type => 'EXECUTABLE', job_action => '/bin/sh',
  number_of_arguments => 2, enabled => FALSE, auto_drop => FALSE); END;`, []any{job}},
		{`BEGIN DBMS_SCHEDULER.SET_JOB_ARGUMENT_VALUE(:1, 1, '-c'); END;`, []any{job}},
		{`BEGIN DBMS_SCHEDULER.SET_JOB_ARGUMENT_VALUE(:1, 2, :2); END;`, []any{job, shell}},
		{`BEGIN DBMS_SCHEDULER.ENABLE(:1); END;`, []any{job}},
	} {
		if _, err := conn.ExecContext(ctx, stmt.sql, stmt.args...); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, ClassifyError(err), "create the RMAN job (an external job of SYS)")
		}
	}
	poll := r.Poll
	if poll <= 0 {
		poll = 10 * time.Second
	}
	for {
		var status, info sql.NullString
		err := conn.QueryRowContext(ctx, `SELECT STATUS, ADDITIONAL_INFO FROM (SELECT STATUS, ADDITIONAL_INFO
 FROM DBA_SCHEDULER_JOB_RUN_DETAILS WHERE OWNER = 'SYS' AND JOB_NAME = :1 ORDER BY LOG_ID DESC) WHERE ROWNUM = 1`, job).Scan(&status, &info)
		switch {
		case err == sql.ErrNoRows:
		case err != nil:
			return ClassifyError(err)
		case status.String == "SUCCEEDED":
			_, _ = conn.ExecContext(ctx, `BEGIN DBMS_SCHEDULER.DROP_JOB(:1, TRUE); END;`, job)
			return nil
		default:
			_, _ = conn.ExecContext(ctx, `BEGIN DBMS_SCHEDULER.DROP_JOB(:1, TRUE); END;`, job)
			return errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf("the RMAN job %s ended %s: %s; RMAN log: %s",
				job, status.String, strings.TrimSpace(info.String), r.tail(ctx, tag+".log")))
		}
		var done, total sql.NullFloat64
		if err := conn.QueryRowContext(ctx, `SELECT SUM(SOFAR), SUM(TOTALWORK) FROM V$SESSION_LONGOPS
 WHERE OPNAME LIKE 'RMAN%' AND OPNAME NOT LIKE '%aggregate%' AND TOTALWORK > 0 AND SOFAR < TOTALWORK`).Scan(&done, &total); err == nil && total.Float64 > 0 {
			log.Info("oracle logminer datafile snapshot RMAN copy progress", zap.String("job", job),
				zap.Float64("percent", float64(int(1000*done.Float64/total.Float64))/10))
		}
		select {
		case <-ctx.Done():
			_, _ = conn.ExecContext(context.Background(), `BEGIN DBMS_SCHEDULER.STOP_JOB(:1, TRUE); END;`, job)
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// tail returns the end of a file in the server directory, for errors.
func (r *RMANCopy) tail(ctx context.Context, name string) string {
	b, err := go_ora.CreateBFile(r.DB, rmanDirectory, name)
	if err != nil || b.Open() != nil {
		return "(unreadable)"
	}
	defer b.Close()
	data, err := b.Read()
	if err != nil {
		return "(unreadable)"
	}
	s := strings.TrimSpace(string(data))
	if len(s) > 2000 {
		s = s[len(s)-2000:]
	}
	return s
}

// readBack reads the copies over BFILE into localDir, Readers at a time.
func (r *RMANCopy) readBack(ctx context.Context, localDir string, m *rmanManifest) error {
	start := time.Now()
	var total int64
	for _, f := range m.Files {
		total += f.Bytes
	}
	jobs := make(chan int)
	errs := make(chan error, len(m.Files))
	var wg sync.WaitGroup
	for w := 0; w < max(1, r.Readers); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db, err := r.Open()
			if err != nil {
				errs <- err
				for range jobs {
				}
				return
			}
			defer db.Close()
			// One session per reader, kept: a BFILE holds its session, which a
			// pool without idle sessions would close under it.
			db.SetMaxOpenConns(1)
			db.SetMaxIdleConns(1)
			for i := range jobs {
				f := m.Files[i]
				var err error
				for try := 1; try <= 3; try++ {
					if err = readBFile(ctx, db, f.Name, f.Bytes, filepath.Join(localDir, f.Name)); err == nil || ctx.Err() != nil {
						break
					}
					log.Warn("oracle logminer datafile snapshot reads a copy back again", zap.String("copy", f.Name),
						zap.Int("try", try), zap.Error(err))
				}
				if err != nil {
					errs <- fmt.Errorf("read back %s: %w", f.Name, err)
					continue
				}
				log.Info("oracle logminer datafile snapshot read back a copy", zap.String("copy", f.Name), zap.Int64("bytes", f.Bytes))
			}
		}()
	}
	for i := range m.Files {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(errs)
	for err := range errs {
		return errors.WrapError(errors.ErrExternalSourceFeed, ClassifyError(err), "datafile snapshot")
	}
	secs := time.Since(start).Seconds()
	log.Info("oracle logminer datafile snapshot read back the copies", zap.Int64("bytes", total),
		zap.Duration("took", time.Since(start)), zap.Int64("mibPerSecond", int64(float64(total)/(1<<20)/secs)))
	return nil
}

func readBFile(ctx context.Context, db *sql.DB, name string, size int64, path string) error {
	b, err := go_ora.CreateBFile(db, rmanDirectory, name)
	if err != nil {
		return err
	}
	if err := b.OpenContext(ctx); err != nil {
		return err
	}
	defer b.Close()
	f, err := os.Create(path + ".part")
	if err != nil {
		return err
	}
	const chunk = 8 << 20
	for pos := int64(0); pos < size; {
		data, err := b.ReadBytesFromPosContext(ctx, pos, min(chunk, size-pos))
		if err == nil && len(data) == 0 {
			err = fmt.Errorf("no bytes at %d of %d", pos, size)
		}
		if err == nil {
			_, err = f.WriteAt(data, pos)
		}
		if err != nil {
			f.Close()
			return err
		}
		pos += int64(len(data))
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(path+".part", path)
}

// remove deletes the copies on the database host, through RMAN so that its
// catalog forgets them, and the job's script and log.
func (r *RMANCopy) remove(ctx context.Context, conn *sql.Conn, job, sid, home, tag string) {
	script := fmt.Sprintf("DELETE NOPROMPT DATAFILECOPY TAG '%s';", tag)
	err := r.runJob(ctx, conn, job, sid, home, tag+"_RM", script)
	if err == nil {
		err = r.runShell(ctx, conn, job+"X", fmt.Sprintf("rm -f %[1]s/%[2]s.rman %[1]s/%[2]s.log %[1]s/%[2]s_RM.rman %[1]s/%[2]s_RM.log", r.ServerDir, tag))
	}
	_, _ = conn.ExecContext(ctx, "DROP DIRECTORY "+rmanDirectory)
	if err != nil {
		log.Warn("oracle logminer datafile snapshot could not remove its copies on the database host", zap.String("tag", tag),
			zap.String("serverDir", r.ServerDir), zap.Error(err))
		return
	}
	log.Info("oracle logminer datafile snapshot removed its copies on the database host", zap.String("tag", tag))
}

// runShell runs a shell command through an external job of SYS, waiting.
func (r *RMANCopy) runShell(ctx context.Context, conn *sql.Conn, job, cmd string) error {
	_, err := conn.ExecContext(ctx, `BEGIN
  DBMS_SCHEDULER.CREATE_JOB(job_name => :1, job_type => 'EXECUTABLE', job_action => '/bin/sh', number_of_arguments => 2, enabled => FALSE);
  DBMS_SCHEDULER.SET_JOB_ARGUMENT_VALUE(:2, 1, '-c');
  DBMS_SCHEDULER.SET_JOB_ARGUMENT_VALUE(:3, 2, :4);
  DBMS_SCHEDULER.RUN_JOB(:5, use_current_session => TRUE);
  DBMS_SCHEDULER.DROP_JOB(:6, TRUE);
END;`, job, job, job, cmd, job, job)
	return ClassifyError(err)
}

func joinInts(v []int) string {
	s := make([]string, len(v))
	for i, n := range v {
		s[i] = strconv.Itoa(n)
	}
	return strings.Join(s, ",")
}

func writeJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

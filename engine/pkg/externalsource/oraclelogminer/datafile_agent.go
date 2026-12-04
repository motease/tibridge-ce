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
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile/agent"
	"go.uber.org/zap"
)

// AgentRead reads the live datafiles through oracle-datafile-agent on the
// database host: no RMAN, no SYSDBA, only the capture user's dictionary
// reads and an OS user on the host that may read the datafiles. Only the
// extents of the tables, their LOB segments and LOB indexes are read.
//
// A live file holds every change below the checkpoint SCN in its header, so
// the read starts once each header is at or past the snapshot SCN (taken
// before, as for a copy); the agent re-reads a block DBWR is writing, as RMAN
// does. The rest is the handoff of a fuzzy copy.
type AgentRead struct {
	Client *agent.Client
	// Checkpoint asks the database for a checkpoint instead of waiting for
	// one (the checkpoint of a log switch updates the headers only once DBWR
	// has written every buffer it covers, minutes later or more): "force"
	// runs ALTER SYSTEM CHECKPOINT, which the capture user then needs, a
	// procedure name calls it (scripts/oracle-datafile/checkpoint.sql: a
	// definer-rights procedure that only checkpoints); empty waits.
	Checkpoint string
	// Wait bounds the wait for the headers to reach the snapshot SCN.
	Wait time.Duration
	// Stream reads the live datafiles block by block over the network
	// instead of packs: no space on the database host, but every random read
	// is a round trip, and the snapshot cannot resume.
	Stream bool
	// Dir receives the packs (DatafileSnapshot.Dir); Readers download them
	// in parallel.
	Dir     string
	Readers int
}

// packManifest is manifest.json of Dir: the packs of a snapshot SCN,
// complete once downloaded.
type packManifest struct {
	Mode        string   `json:"mode"`
	SnapshotSCN uint64   `json:"snapshot_scn"`
	Complete    bool     `json:"complete"`
	Packs       []string `json:"packs"`
}

// open lists the extents of the tables, waits for the files to checkpoint
// at or past scn, and opens them through the agent.
func (a *AgentRead) open(ctx context.Context, m *miner, db *sql.DB, scn uint64) (*oracledatafile.Set, map[uint32][]oracledatafile.Extent, error) {
	if !a.Stream {
		if set, ok := a.downloaded(scn); ok {
			log.Info("oracle logminer datafile snapshot reuses the packs downloaded before", zap.String("dir", a.Dir))
			return set, oracledatafile.PackExtents(set), nil
		}
	}
	conn, err := m.snapshotConn(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Close()
	if err := a.Client.Ping(ctx); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "reach the datafile agent")
	}
	objects := m.cfg.Snapshot
	if len(objects) == 0 {
		for _, t := range m.cfg.Tables {
			objects = append(objects, SnapshotTable{Name: t})
		}
	}
	extents := map[uint32][]oracledatafile.Extent{}
	fileIDs := map[int]bool{}
	var blocks int64
	for _, o := range objects {
		owner, table, err := SplitTable(o.Name)
		if err != nil {
			return nil, nil, err
		}
		rows, err := conn.QueryContext(ctx, `SELECT FILE_ID, RELATIVE_FNO, BLOCK_ID, BLOCKS FROM DBA_EXTENTS WHERE OWNER = :1 AND SEGMENT_NAME IN (
 SELECT :2 FROM DUAL
 UNION ALL SELECT SEGMENT_NAME FROM DBA_LOBS WHERE OWNER = :3 AND TABLE_NAME = :4
 UNION ALL SELECT INDEX_NAME FROM DBA_LOBS WHERE OWNER = :5 AND TABLE_NAME = :6)`, owner, table, owner, table, owner, table)
		if err != nil {
			return nil, nil, ClassifyError(err)
		}
		for rows.Next() {
			var file int
			var rfile uint32
			var e oracledatafile.Extent
			if err := rows.Scan(&file, &rfile, &e.Block, &e.Blocks); err != nil {
				rows.Close()
				return nil, nil, err
			}
			fileIDs[file] = true
			extents[rfile] = append(extents[rfile], e)
			blocks += int64(e.Blocks)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, nil, ClassifyError(err)
		}
	}
	if len(fileIDs) == 0 {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the tables have no extents to read")
	}
	ids := make([]int, 0, len(fileIDs))
	for f := range fileIDs {
		ids = append(ids, f)
	}
	sort.Ints(ids)
	var names []string
	for _, f := range ids {
		var name string
		if err := conn.QueryRowContext(ctx, "SELECT NAME FROM V$DATAFILE WHERE FILE# = :1", f).Scan(&name); err != nil {
			return nil, nil, ClassifyError(err)
		}
		if strings.HasPrefix(name, "+") {
			return nil, nil, errUnsupported(fmt.Sprintf("datafile %s is in ASM: the agent reads files of a file system; use RMAN copies", name))
		}
		names = append(names, name)
	}
	log.Info("oracle logminer datafile snapshot reads live datafiles through the agent", zap.String("agent", a.Client.URL),
		zap.Strings("files", names), zap.Int64("extentBlocks", blocks), zap.Uint64("snapshotSCN", scn))

	deadline := time.Now().Add(a.Wait)
	forced := false
	for {
		set, err := a.openSet(ctx, names)
		if err != nil {
			return nil, nil, err
		}
		behind := ""
		for _, f := range set.Files {
			if f.CheckpointSCN < scn {
				behind = fmt.Sprintf("%s checkpoints at %d", f.Path, f.CheckpointSCN)
				break
			}
		}
		if behind == "" && a.Stream {
			return set, extents, nil
		}
		if behind == "" {
			req := agent.PackRequest{ID: "ticdc-" + strconv.FormatUint(scn, 36)}
			for _, f := range set.Files {
				req.Files = append(req.Files, agent.PackFile{Path: f.Path, Extents: extents[f.Rfile]})
			}
			set.Close()
			packed, err := a.pack(ctx, req, scn)
			if err != nil {
				return nil, nil, err
			}
			return packed, oracledatafile.PackExtents(packed), nil
		}
		set.Close()
		if a.Checkpoint != "" && !forced {
			forced = true
			stmt := "ALTER SYSTEM CHECKPOINT"
			if a.Checkpoint != "force" {
				stmt = "BEGIN " + a.Checkpoint + "; END;"
			}
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				log.Warn("oracle logminer datafile snapshot cannot ask for a checkpoint, waits for one", zap.String("statement", stmt), zap.Error(err))
			} else {
				log.Info("oracle logminer datafile snapshot asked for a checkpoint", zap.String("statement", stmt))
			}
			continue
		}
		if time.Now().After(deadline) {
			return nil, nil, errors.ErrExternalSourceFeed.GenWithStackByArgs(fmt.Sprintf(
				"%s, below the snapshot SCN %d, after %v: the database has not checkpointed the file since; "+
					"switch the log file or use --datafile-agent-checkpoint=force", behind, scn, a.Wait))
		}
		log.Info("oracle logminer datafile snapshot waits for the datafiles to checkpoint past the snapshot SCN",
			zap.String("file", behind), zap.Uint64("snapshotSCN", scn))
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// downloaded opens the packs of scn in Dir when they were downloaded
// completely.
func (a *AgentRead) downloaded(scn uint64) (*oracledatafile.Set, bool) {
	raw, err := os.ReadFile(filepath.Join(a.Dir, "manifest.json"))
	if err != nil {
		return nil, false
	}
	var m packManifest
	if json.Unmarshal(raw, &m) != nil || m.Mode != "agent-pack" || !m.Complete || m.SnapshotSCN != scn || len(m.Packs) == 0 {
		return nil, false
	}
	paths := make([]string, len(m.Packs))
	for i, p := range m.Packs {
		paths[i] = filepath.Join(a.Dir, p)
	}
	set, err := oracledatafile.OpenPacks(paths)
	if err != nil {
		log.Warn("oracle logminer datafile snapshot cannot reuse the packs downloaded before", zap.Error(err))
		return nil, false
	}
	return set, true
}

// pack has the agent pack the extents on the database host, downloads the
// packs into Dir and removes them on the host.
func (a *AgentRead) pack(ctx context.Context, req agent.PackRequest, scn uint64) (*oracledatafile.Set, error) {
	start := time.Now()
	if err := os.MkdirAll(a.Dir, 0o755); err != nil {
		return nil, err
	}
	if err := a.Client.StartPack(ctx, req); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "ask the datafile agent for packs")
	}
	var job *agent.PackJob
	for {
		var err error
		if job, err = a.Client.PackStatus(ctx, req.ID); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "datafile agent")
		}
		if job.State == "failed" {
			return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("the datafile agent could not pack: " + job.Error)
		}
		if job.State == "done" {
			break
		}
		log.Info("oracle logminer datafile snapshot waits for the agent's packs", zap.String("id", req.ID),
			zap.Int("packs", len(job.Packs)), zap.Int("files", len(req.Files)), zap.Int64("bytes", job.Bytes))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	var rereads int
	var bytes int64
	for _, p := range job.Packs {
		rereads += p.Rereads
		bytes += p.Bytes
	}
	log.Info("oracle logminer datafile snapshot: the agent packed the extents", zap.String("id", req.ID), zap.Int("packs", len(job.Packs)),
		zap.Int64("bytes", bytes), zap.Int("blocksReadAgain", rereads), zap.Duration("took", job.Finish.Sub(job.Start)))
	dl := time.Now()
	local := make([]string, len(job.Packs))
	errs := make(chan error, len(job.Packs))
	sem := make(chan struct{}, max(1, a.Readers))
	var wg sync.WaitGroup
	for i, p := range job.Packs {
		local[i] = filepath.Base(p.Pack)
		wg.Add(1)
		go func(remote, path string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if _, err := a.Client.Download(ctx, remote, path); err != nil {
				errs <- fmt.Errorf("download %s: %w", remote, err)
			}
		}(p.Pack, filepath.Join(a.Dir, local[i]))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "datafile agent")
	}
	secs := time.Since(dl).Seconds()
	log.Info("oracle logminer datafile snapshot downloaded the packs", zap.Int64("bytes", bytes), zap.Duration("took", time.Since(dl)),
		zap.Int64("mibPerSecond", int64(float64(bytes)/(1<<20)/secs)))
	if err := writeJSON(filepath.Join(a.Dir, "manifest.json"), &packManifest{Mode: "agent-pack", SnapshotSCN: scn, Complete: true, Packs: local}); err != nil {
		return nil, err
	}
	if err := a.Client.RemovePacks(ctx, req.ID); err != nil {
		log.Warn("oracle logminer datafile snapshot could not remove the packs on the database host", zap.String("id", req.ID), zap.Error(err))
	}
	paths := make([]string, len(local))
	for i, p := range local {
		paths[i] = filepath.Join(a.Dir, p)
	}
	set, err := oracledatafile.OpenPacks(paths)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open the packs")
	}
	log.Info("oracle logminer datafile snapshot has the packs", zap.Duration("took", time.Since(start)))
	return set, nil
}

func (a *AgentRead) openSet(ctx context.Context, names []string) (*oracledatafile.Set, error) {
	srcs := make([]oracledatafile.Source, len(names))
	for i, n := range names {
		src, err := a.Client.Source(ctx, n)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open "+n+" through the datafile agent")
		}
		srcs[i] = src
	}
	set, err := oracledatafile.OpenSources(names, srcs)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "datafile agent")
	}
	return set, nil
}

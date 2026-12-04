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

package app

import (
	"context"
	"database/sql"
	"flag"
	"net"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile/agent"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleexport"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	go_ora "github.com/sijms/go-ora/v2"
)

// SnapshotDatafile reads the initial snapshot from datafile copies.
const SnapshotDatafile = "datafile"

// DatafileOptions configure --snapshot=datafile: the copies are in Dir, put
// there by a DBA (oradul_export.sh, with handoff.json), or made by the
// applier through a SYSDBA session (SysPasswordFile set).
type DatafileOptions struct {
	Dir             string
	SysUser         string
	SysPasswordFile string
	ServerDir       string
	RateMB          int
	Channels        int
	Readers         int
	Workers         int
	KeepServer      bool
	Agent           string
	AgentTokenFile  string
	AgentCheckpoint string
	AgentWait       time.Duration
	AgentMode       string
	TruncateTargets bool
}

func (d *DatafileOptions) registerFlags(fs *flag.FlagSet) {
	fs.StringVar(&d.Dir, "datafile-dir", "",
		"logminer with --snapshot=datafile: directory of the datafile copies; one a DBA filled with oradul_export.sh "+
			"(copies, handoff.json, manifest.json), or where the copies made with --datafile-sysdba-password-file are read back to")
	fs.StringVar(&d.SysUser, "datafile-sysdba-user", "SYS", "logminer with --snapshot=datafile: SYSDBA user that makes the copies")
	fs.StringVar(&d.SysPasswordFile, "datafile-sysdba-password-file", "",
		"logminer with --snapshot=datafile: file containing the SYSDBA user's password; the applier then copies the datafiles itself "+
			"with RMAN through an external job of SYS and reads them back over BFILE; without it the copies come from --datafile-dir")
	fs.StringVar(&d.ServerDir, "datafile-server-dir", "/tmp/ticdc-datafile",
		"logminer with --datafile-sysdba-password-file: directory on the database host for the RMAN copies")
	fs.IntVar(&d.RateMB, "datafile-rman-rate", 50, "logminer with --datafile-sysdba-password-file: MB/s each RMAN channel reads at most; 0 is no limit")
	fs.IntVar(&d.Channels, "datafile-rman-channels", 1, "logminer with --datafile-sysdba-password-file: RMAN channels copying files in parallel")
	fs.IntVar(&d.Readers, "datafile-readers", 4, "logminer with --datafile-sysdba-password-file: sessions reading the copies back in parallel")
	fs.BoolVar(&d.TruncateTargets, "datafile-truncate-targets", false,
		"logminer with --snapshot=datafile: empty the target tables before the snapshot, as --snapshot=truncate does; "+
			"without it they must be empty")
	fs.IntVar(&d.Workers, "datafile-workers", 0, "logminer with --snapshot=datafile: goroutines parsing blocks; 0 is GOMAXPROCS")
	fs.BoolVar(&d.KeepServer, "datafile-keep-server-copies", false,
		"logminer with --datafile-sysdba-password-file: keep the copies on the database host after they are read back")
	fs.StringVar(&d.Agent, "datafile-agent", "",
		"logminer with --snapshot=datafile: URL of oracle-datafile-agent on the database host (http://host:7071); the snapshot "+
			"then reads the live datafiles through it, only the extents of the tables, without RMAN or SYSDBA")
	fs.StringVar(&d.AgentTokenFile, "datafile-agent-token-file", "", "logminer with --datafile-agent: file containing the agent's token")
	fs.StringVar(&d.AgentCheckpoint, "datafile-agent-checkpoint", "wait",
		"logminer with --datafile-agent: how the datafiles get to checkpoint past the snapshot SCN: wait (for the checkpoint of a log "+
			"switch to complete, which can take long), force (ALTER SYSTEM CHECKPOINT, which the capture user then needs), or "+
			"call:OWNER.PROCEDURE (a procedure that only checkpoints, scripts/oracle-datafile/checkpoint.sql: EXECUTE on it is enough)")
	fs.StringVar(&d.AgentMode, "datafile-agent-mode", "pack",
		"logminer with --datafile-agent: pack (the agent writes the extents to packs in its --work-dir, which are downloaded "+
			"into --datafile-dir and parsed here; resumable) or stream (blocks read over the network as needed; no space on "+
			"the database host, slower on random reads, a restart takes the snapshot again)")
	fs.DurationVar(&d.AgentWait, "datafile-agent-wait", 30*time.Minute,
		"logminer with --datafile-agent: longest wait for the datafiles to checkpoint past the snapshot SCN")
}

func (d *DatafileOptions) validate(mode string) error {
	if mode != SnapshotDatafile {
		return nil
	}
	if d.Dir != "" {
		if err := oracleexport.RefuseViewExport(d.Dir); err != nil {
			return err
		}
	}
	switch {
	case d.Agent != "":
		proc, isCall := strings.CutPrefix(d.AgentCheckpoint, "call:")
		if d.AgentMode != "pack" && d.AgentMode != "stream" || d.AgentMode == "pack" && d.Dir == "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--datafile-agent-mode must be pack, with --datafile-dir, or stream")
		}
		if d.AgentTokenFile == "" || d.SysPasswordFile != "" ||
			(d.AgentCheckpoint != "wait" && d.AgentCheckpoint != "force" && !(isCall && procedureName.MatchString(proc))) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--datafile-agent needs --datafile-agent-token-file, " +
				"--datafile-agent-checkpoint wait, force or call:OWNER.PROCEDURE, and no --datafile-sysdba-password-file")
		}
	case d.Dir == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--snapshot=datafile needs --datafile-dir")
	case d.SysPasswordFile == "":
		if _, _, err := oraclelogminer.ReadHandoff(d.Dir); err != nil {
			return err
		}
	case d.Channels < 1 || d.Readers < 1 || d.RateMB < 0:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"--datafile-rman-channels and --datafile-readers must be at least 1, --datafile-rman-rate at least 0")
	}
	return nil
}

var procedureName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_$#]*(\.[A-Za-z][A-Za-z0-9_$#]*)?$`)

// datafileCheckpointCall is AgentRead.Checkpoint of --datafile-agent-checkpoint.
func datafileCheckpointCall(mode string) string {
	if proc, ok := strings.CutPrefix(mode, "call:"); ok {
		return proc
	}
	if mode == "force" {
		return "force"
	}
	return ""
}

// sysdba reports whether the applier makes the copies.
func (d *DatafileOptions) sysdba() bool { return d.SysPasswordFile != "" }

// live reports whether the applier takes the handoff itself: it makes the
// copies, or reads the live datafiles.
func (d *DatafileOptions) live() bool { return d.sysdba() || d.Agent != "" }

// openSysDBA opens a pool of SYSDBA sessions on the service of the capture.
func (o *Options) openSysDBA() (*sql.DB, error) {
	secret, err := os.ReadFile(o.Datafile.SysPasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --datafile-sysdba-password-file")
	}
	host, port, err := net.SplitHostPort(o.Oracle.Address)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	url := go_ora.BuildUrl(host, portNum, o.Oracle.Service, o.Datafile.SysUser, strings.TrimRight(string(secret), "\r\n"),
		map[string]string{
			"DBA PRIVILEGE":      "SYSDBA",
			"CONNECTION TIMEOUT": "10",
			"TIMEOUT":            strconv.Itoa(max(1, int(o.Oracle.SnapshotReadTimeout.Seconds()))),
		})
	db, err := sql.Open("oracle", url)
	if err != nil {
		return nil, err
	}
	db.SetMaxIdleConns(0)
	return db, nil
}

// datafileSnapshot is the datafile snapshot of the LogMiner source, nil
// unless --snapshot=datafile; close releases its SYSDBA pool.
func (o *Options) datafileSnapshot(capture *Capture) (_ *oraclelogminer.DatafileSnapshot, close func(), _ error) {
	if o.SnapshotMode != SnapshotDatafile {
		return nil, func() {}, nil
	}
	d := &oraclelogminer.DatafileSnapshot{Dir: o.Datafile.Dir, Workers: o.Datafile.Workers}
	if o.Datafile.Agent != "" {
		token, err := os.ReadFile(o.Datafile.AgentTokenFile)
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --datafile-agent-token-file")
		}
		workers := o.Datafile.Workers
		if workers <= 0 {
			workers = runtime.GOMAXPROCS(0)
		}
		d.Agent = &oraclelogminer.AgentRead{
			Client: &agent.Client{URL: o.Datafile.Agent, Token: strings.TrimSpace(string(token)), HTTP: &http.Client{
				Timeout:   10 * time.Minute,
				Transport: &http.Transport{MaxIdleConnsPerHost: workers + 2, ResponseHeaderTimeout: 5 * time.Minute},
			}},
			Checkpoint: datafileCheckpointCall(o.Datafile.AgentCheckpoint),
			Wait:       o.Datafile.AgentWait,
			Stream:     o.Datafile.AgentMode == "stream",
			Dir:        o.Datafile.Dir,
			Readers:    o.Datafile.Readers,
		}
		return d, func() {}, nil
	}
	if !o.Datafile.sysdba() {
		return d, func() {}, nil
	}
	db, err := o.openSysDBA()
	if err != nil {
		return nil, nil, err
	}
	tables := capture.Tables
	if len(capture.Snapshot) != 0 {
		tables = nil
		for _, s := range capture.Snapshot {
			tables = append(tables, s.Name)
		}
	}
	d.RMAN = &oraclelogminer.RMANCopy{
		DB: db, Open: o.openSysDBA, PDB: o.Oracle.PDB, Tables: tables,
		ServerDir: o.Datafile.ServerDir, RateMB: o.Datafile.RateMB, Channels: o.Datafile.Channels,
		Readers: o.Datafile.Readers, Keep: o.Datafile.KeepServer,
	}
	return d, func() { db.Close() }, nil
}

// datafileCheckpoint is the checkpoint of a new datafile snapshot: taken now
// when the applier makes the copies, else the handoff the DBA took before
// them.
func datafileCheckpoint(ctx context.Context, d *DatafileOptions, oracleDB *sql.DB, lookback time.Duration) (externalsource.Checkpoint, error) {
	if d.live() {
		return oraclelogminer.PrepareDatafileSnapshot(ctx, oracleDB, lookback)
	}
	scn, restart, err := oraclelogminer.ReadHandoff(d.Dir)
	if err != nil {
		return externalsource.Checkpoint{}, err
	}
	return oraclelogminer.DatafileCheckpoint(scn, restart)
}

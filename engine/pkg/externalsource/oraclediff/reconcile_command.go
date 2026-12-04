// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelinks"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	go_ora "github.com/sijms/go-ora/v2"
)

const scnReconcileHealKey = "__oracle_fingerprint_heal_v1__"

// Wire format of the existing engine recovery journal (beta.1.69).
type scnReconcileIntent struct {
	Generation  string
	Directory   string
	Phase       string
	Mapping     string
	Checkpoint  externalsource.Checkpoint
	CompletedAt time.Time
}

type scnReconcileResult struct {
	ID          string `json:"id"`
	SCN         string `json:"scn,omitempty"`
	Generation  string `json:"generation,omitempty"`
	Lower       string `json:"lower,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`
}

// ReconcileCommand exposes the existing stopped-writer repair and durable
// native-repair journal through cdc-source. The controller owns admission and
// must stop every competing writer before invoking this command.
type ReconcileCommand struct {
	Compare                                                      Command
	Mode, ID, Applier, SourceID, StateDir, ResultFile, ProofFile string
	WritersStopped                                               bool
	TaskScope                                                    string
}

func (r *ReconcileCommand) RegisterFlags(fs *flag.FlagSet) {
	r.Compare.RegisterFlags(fs)
	fs.StringVar(&r.Mode, "mode", "full", "full result repair or request-native journal")
	fs.StringVar(&r.ID, "request-id", "", "unique operation identity")
	fs.StringVar(&r.Applier, "applier-name", "", "checkpoint owner")
	fs.StringVar(&r.SourceID, "source-id", "", "checkpoint source identity")
	fs.StringVar(&r.StateDir, "state-dir", "", "persistent private task directory")
	fs.StringVar(&r.TaskScope, "task-scope", "", "controller task configuration and reset identity")
	fs.StringVar(&r.ResultFile, "result-file", "", "atomic success receipt")
	fs.StringVar(&r.ProofFile, "completion-proof", "", "controller's completed-baseline proof bound to this request and mapping")
	fs.BoolVar(&r.WritersStopped, "writers-stopped", false, "controller confirms exclusive target writer ownership")
	fs.BoolVar(&r.Compare.ViewStreamOuterFilter, "view-stream-outer-filter", false,
		"apply bounded content-key shard stream predicates outside a View; use when pushed predicates cause expensive remote joins; may evaluate the whole View")
}

func (r *ReconcileCommand) Execute(ctx context.Context) error {
	c := &r.Compare
	mode, id, applier, sourceID, stateDir, resultFile, proofFile := &r.Mode, &r.ID, &r.Applier, &r.SourceID, &r.StateDir, &r.ResultFile, &r.ProofFile
	if !r.WritersStopped || *id == "" || *applier == "" || *sourceID == "" || *resultFile == "" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"SCN reconciliation requires operation identity and exclusive writer ownership")
	}
	if c.TargetURI != "" && c.TiDBTLSCA != "" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--tidb-tls-ca cannot be combined with --target-uri")
	}
	if err := oraclelinks.CheckOriginalResultReplay(*stateDir, *applier); err != nil {
		return err
	}
	target, err := openSCNReconcileTarget(c)
	if err != nil {
		return err
	}
	defer target.Close()
	mapping, err := externalsource.LoadMappingConfig(c.Mapping)
	if err != nil {
		return err
	}
	if len(mapping.Tables) == 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("empty mapping")
	}
	out := scnReconcileResult{ID: *id}
	switch *mode {
	case "request-native":
		if err := CheckSCNResultReplay(*stateDir, *applier); err != nil {
			return err
		}
		store, err := externalsource.BindSQLCheckpointStore(target, "tidb_cdc", "external_source_checkpoint", *applier, *sourceID)
		if err != nil {
			return err
		}
		cp, found, err := store.Load(ctx)
		if err != nil {
			return err
		}
		if !found || cp.CommitSeq == 0 || cp.Position.File != "scn" && cp.Position.File != "wm" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("initial full copy has no durable completion checkpoint")
		}

		if cp.Position.File != "scn" || !filepath.IsAbs(*stateDir) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				"native repair requires a completed SCN checkpoint and absolute state directory")
		}
		out.Generation, err = requestSCNReconcileNative(ctx, target, mapping, cp, *applier, *id, *stateDir)
		if err != nil {
			return err
		}
	case "full":
		if err := validateCompletionProof(*proofFile, c.Mapping, *id, *applier, *sourceID); err != nil {
			return err
		}
		baseline, baselinePath, err := r.resultBaseline()
		if err != nil {
			return err
		}
		source, err := openSCNReconcileSource(c)
		if err != nil {
			return err
		}
		defer source.Close()
		var objects []string
		for _, rule := range mapping.Tables {
			objects = append(objects, rule.Source)
		}
		resumeSCN, err := pendingSCN(baseline)
		if err != nil {
			return err
		}
		if resumeSCN == 0 {
			boundary, err := oraclelogminer.PrepareSnapshot(ctx, source, c.OraclePDB, objects, 0, oraclelogminer.FlashbackOn)
			if err != nil {
				return err
			}
			resumeSCN = boundary.Position.Offset
		}
		c.HandoffSCN, c.Fix, c.Scope = resumeSCN, true, "full"
		c.AsOfSCN, c.RowKeySCN, c.Rolling, c.Recheck = 0, 0, 0, 0
		c.Fingerprint, c.Threads, c.SkipRepairVerification = "off", 1, false
		// Claim the result owner durably before the first target mutation. A
		// crash during a partial repair must not reopen the stale CDC cursor.
		if err := beginSCNResult(&baseline, baselinePath, *id, c.HandoffSCN); err != nil {
			return err
		}
		progress := &ShardProgress{Tables: baseline.Shards}
		progress.Save = func() error { baseline.Shards = progress.Tables; return saveSCNReconcileJSON(baselinePath, &baseline) }
		c.Shards = progress
		if code := c.Execute(ctx, os.Stdout, os.Stderr); code != ExitEqual {
			return errors.ErrExternalSourceDiff.GenWithStackByArgs(
				fmt.Sprintf("fixed SCN repair or verification did not complete (exit %d)", code))
		}
		if err := completeSCNResult(&baseline, baselinePath, c.HandoffSCN); err != nil {
			return err
		}
		out.SCN, out.Lower, out.CompletedAt = baseline.SCN, baseline.Lower, baseline.CompletedAt
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unsupported SCN reconciliation mode")
	}
	return saveSCNReconcileResult(*resultFile, out)
}

func requestSCNReconcileNative(
	ctx context.Context, db *sql.DB, mapping *externalsource.MappingConfig,
	cp externalsource.Checkpoint, applier, id, root string,
) (string, error) {
	if b, err := hex.DecodeString(id); err != nil || len(b) != 16 {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid generation")
	}
	raw, err := json.Marshal(mapping)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	digest := sha256.Sum256(raw)
	intent := scnReconcileIntent{
		Generation: id, Directory: filepath.Join(root, "fingerprint-heal", "web-"+applier),
		Phase: "pending", Mapping: hex.EncodeToString(digest[:]), Checkpoint: cp,
	}
	if _, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS tidb_cdc.external_source_watermarks (
 applier_name VARCHAR(128) NOT NULL, source_table VARCHAR(255) NOT NULL,
 watermark LONGTEXT, PRIMARY KEY (applier_name,source_table))`); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	defer tx.Rollback()
	var previous string
	err = tx.QueryRowContext(ctx, `SELECT watermark FROM tidb_cdc.external_source_watermarks
 WHERE applier_name=? AND source_table=? FOR UPDATE`, applier, scnReconcileHealKey).Scan(&previous)
	if err != nil && err != sql.ErrNoRows {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	if previous != "" {
		var old scnReconcileIntent
		if err := json.Unmarshal([]byte(previous), &old); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
		}
		if old.Phase == "pending" {
			if old.Mapping != intent.Mapping || old.Checkpoint != cp || old.Generation == "" {
				return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					"unfinished engine repair does not match the current task")
			}
			return old.Generation, nil // The existing journal must finish first.
		}
		if old.Phase != "done" {
			return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unknown engine repair state")
		}
	}
	raw, err = json.Marshal(intent)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO tidb_cdc.external_source_watermarks
 (applier_name,source_table,watermark) VALUES (?,?,?) ON DUPLICATE KEY UPDATE watermark=VALUES(watermark)`,
		applier, scnReconcileHealKey, string(raw)); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation journal")
	}
	if err := tx.Commit(); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "commit SCN reconciliation journal")
	}
	return id, nil
}

func openSCNReconcileTarget(c *Command) (*sql.DB, error) {
	password, err := os.ReadFile(c.TiDBPasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd = "tcp", c.TiDBAddress, c.TiDBUser, strings.TrimSpace(string(password))
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 10*time.Second, 30*time.Second, 30*time.Second
	db, err := tablediff.OpenMySQLTarget(cfg, c.TiDBTLSCA)
	if err == nil {
		db.SetMaxOpenConns(1)
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	return db, nil
}

func openSCNReconcileSource(c *Command) (*sql.DB, error) {
	password, err := os.ReadFile(c.OraclePasswordFile)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	host, port, err := net.SplitHostPort(c.OracleAddress)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	db, err := sql.Open("oracle", go_ora.BuildUrl(host, n, c.OracleService, c.OracleUser,
		strings.TrimSpace(string(password)), map[string]string{"CONNECTION TIMEOUT": "10", "TIMEOUT": "60"}))
	if err == nil {
		db.SetMaxOpenConns(2)
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceDiff, err, "open SCN reconciliation connection")
	}
	return db, nil
}

func saveSCNReconcileResult(path string, value scnReconcileResult) error {
	return saveSCNReconcileJSON(path, value)
}

func saveSCNReconcileJSON(path string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".scn-result-*")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	if closeErr != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, closeErr, "close SCN reconciliation receipt")
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "publish SCN reconciliation receipt")
	}
	return syncSCNDirectory(filepath.Dir(path))
}

func syncSCNDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open SCN state directory")
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist SCN state directory")
	}
	return nil
}

func validateCompletionProof(path, mapping, id, applier, sourceID string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	var proof struct {
		ID, Applier, SourceID, Mapping string
		Complete                       bool
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	raw, err = os.ReadFile(mapping)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "SCN reconciliation proof or receipt")
	}
	sum := sha256.Sum256(raw)
	if !proof.Complete || proof.ID != id || proof.Applier != applier || proof.SourceID != sourceID ||
		proof.Mapping != hex.EncodeToString(sum[:]) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("initial full completion proof does not match this operation")
	}
	return nil
}

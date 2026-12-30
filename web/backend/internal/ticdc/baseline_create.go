// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Matches the engine's portable checkpoint JSON without converting SCNs to
// floating point numbers. Runtime transaction buffers are deliberately absent.
type baselineCheckpoint struct {
	Position struct {
		File   string
		Offset uint64
	}
	CommitSeq                  uint64
	SourceCommitID, CommitTime string
}

type baselineImportManifest struct {
	Version         int                  `json:"version"`
	OriginApplier   string               `json:"origin_applier"`
	OriginSource    string               `json:"origin_source"`
	Applier         string               `json:"applier"`
	Source          string               `json:"source"`
	CacheDir        string               `json:"cache_dir"`
	Checkpoint      baselineCheckpoint   `json:"checkpoint"`
	Certificate     *baselineCertificate `json:"certificate,omitempty"`
	OriginSinkURI   string               `json:"origin_sink_uri,omitempty"`
	IdentityApplier string               `json:"identity_applier,omitempty"`
	IdentitySource  string               `json:"identity_source,omitempty"`
	IdentitySinkURI string               `json:"identity_sink_uri,omitempty"`
}

func (c *Controller) CreateBaselineTask(ctx context.Context, request BaselineCreateRequest) (Task, error) {
	if request.Task.Incremental != nil || request.Task.ReverseOf != "" {
		return Task{}, errors.New("仅增量任务不能导入其他任务的检查点")
	}
	proposed, err := c.resolveBaselineTask(request.Task)
	if err != nil {
		return Task{}, err
	}
	if targetEngine(proposed) != "tidb" {
		return Task{}, errBaselineTarget
	}
	if request.Action != "continue" && request.Action != "reset" {
		return Task{}, errors.New("请选择继续基线或重新开始")
	}
	if proposed.ID == request.OriginTaskID {
		return Task{}, errors.New("新任务必须使用独立的任务 ID")
	}
	r := c.runner
	r.mu.Lock()
	defer r.mu.Unlock()
	origin, ok := c.store.get(request.OriginTaskID)
	if !ok || origin.parentID != "" {
		return Task{}, os.ErrNotExist
	}
	if !overlappingTargets(proposed, origin) || !baselineCompatible(proposed, origin) {
		return Task{}, errors.New("源连接、对象映射或恢复语义不一致，请重新检查基线")
	}
	if err := r.requireTargetAvailable(proposed); err != nil {
		return Task{}, err
	}
	if len(r.processes[origin.ID]) > 0 || r.preflight[origin.ID] || r.resyncing[origin.ID] || r.restarting[origin.ID] || r.comparing[origin.ID] {
		return Task{}, errors.New("基线任务仍有后台操作，请先停止并等待完成")
	}
	if err := r.requireNoResidualProcesses(origin); err != nil {
		return Task{}, err
	}
	if request.Action == "reset" {
		// Creation itself never clears data. The new stopped task must pass
		// the existing scoped, single-use full-resync confirmation next.
		return c.store.createWithBaseline(proposed, origin.ID, true)
	}
	if origin.ResyncPending || origin.BaselinePending {
		return Task{}, errors.New("原基线尚未准备完成，不能接续")
	}
	evidence, err := c.inspectBaseline(ctx, origin)
	if err != nil {
		return Task{}, err
	}
	if request.Fingerprint == "" || request.Fingerprint != baselineFingerprint(origin, evidence) {
		return Task{}, errors.New("基线或目标表已变化，请重新检查")
	}
	if err := baselineTransition(proposed, origin, evidence); err != nil {
		return Task{}, err
	}
	created, exists := c.store.get(proposed.ID)
	if exists {
		if !created.BaselinePending || created.BaselineSourceTaskID != origin.ID || baselineMapping(created) != baselineMapping(proposed) {
			return Task{}, errors.New("任务 ID 已存在")
		}
	} else {
		created, err = c.store.createWithBaseline(proposed, origin.ID, false)
		if err != nil {
			return Task{}, err
		}
	}
	// A durable pending barrier survives a crash at every boundary between
	// the file copy, SQL commit and task publication. Retrying is idempotent.
	if err := c.importTaskBaseline(ctx, origin, created, evidence.Certificates); err != nil {
		_ = c.store.update(created.ID, func(t *Task) error {
			t.Error = "基线导入未完成，请重新提交导入"
			return nil
		})
		return Task{}, err
	}
	if err := c.store.update(created.ID, func(t *Task) error { t.BaselinePending = false; t.Error = ""; return nil }); err != nil {
		return Task{}, err
	}
	created, _ = c.store.get(created.ID)
	return created, nil
}

func copyBaselineFiles(from, to string) error {
	if _, err := os.Stat(from); os.IsNotExist(err) {
		return os.MkdirAll(to, 0700)
	} else if err != nil {
		return err
	}
	return filepath.WalkDir(from, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("基线目录不能包含符号链接")
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		dest := filepath.Join(to, rel)
		if entry.IsDir() {
			return os.MkdirAll(dest, 0700)
		}
		if !entry.Type().IsRegular() || filepath.Ext(path) != ".db" {
			return nil
		}
		source, err := os.Open(path)
		if err != nil {
			return err
		}
		defer source.Close()
		output, err := os.OpenFile(dest+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(output, source)
		if copyErr == nil {
			copyErr = output.Sync()
		}
		closeErr := output.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		return os.Rename(dest+".tmp", dest)
	})
}

func (c *Controller) importTaskBaseline(ctx context.Context, origin, target Task, certificates map[string]baselineCertificate) error {
	if err := c.store.checkSCNBaselineImport(origin); err != nil {
		return err
	}
	root := c.store.path(target.ID, "baseline-import")
	cacheDir := filepath.Join(root, "target-baselines")
	if err := copyBaselineFiles(c.store.path(origin.ID, "source-state/views/target-baselines"), cacheDir); err != nil {
		return err
	}
	password, err := os.ReadFile(c.store.path(target.ID, "target.pwd"))
	if err != nil {
		return err
	}
	endpoint := target.Target
	endpoint.Password = string(password)
	db, err := openDB(ctx, "tidb", endpoint)
	if err != nil {
		return err
	}
	defer db.Close()
	if len(certificates) > 0 {
		if err := ensureMySQLCheckpointTable(ctx, db, true); err != nil {
			return err
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := refuseManagedOracleBaseline(ctx, tx, origin); err != nil {
		return err
	}
	if err := refuseManagedOracleBaseline(ctx, tx, target); err != nil {
		return err
	}
	var points map[string]baselineCheckpoint
	if len(certificates) > 0 {
		points, err = seedCertifiedBaseline(ctx, tx, target, certificates)
	} else {
		points, err = cloneBaselineProtocol(ctx, tx, origin, target)
	}
	if err != nil {
		return err
	}
	for kind, checkpoint := range points {
		certificate, certified := certificates[kind]
		originKind := kind
		if !certified && datafileSnapshotOnly(origin) {
			certificate, certified = certificates["table"]
			originKind = "table"
		}
		manifest := baselineImportManifest{Version: 1, OriginApplier: origin.ID + "_" + kind, OriginSource: origin.Engine + ":" + origin.ID + ":" + kind,
			Applier: target.ID + "_" + kind, Source: target.Engine + ":" + target.ID + ":" + kind, CacheDir: cacheDir, Checkpoint: checkpoint}
		manifest.OriginApplier, manifest.OriginSource = origin.ID+"_"+originKind, origin.Engine+":"+origin.ID+":"+originKind
		originPassword, err := os.ReadFile(c.store.path(origin.ID, "target.pwd"))
		if err != nil {
			return err
		}
		manifest.OriginSinkURI = sinkURI(origin, string(originPassword))
		manifest.IdentityApplier, manifest.IdentitySource, manifest.IdentitySinkURI = manifest.OriginApplier, manifest.OriginSource, manifest.OriginSinkURI
		if origin.BaselineSourceTaskID != "" {
			raw, err := os.ReadFile(c.store.path(origin.ID, "baseline-import/"+originKind+".json"))
			if err != nil {
				return err
			}
			var prior baselineImportManifest
			if err := json.Unmarshal(raw, &prior); err != nil {
				return err
			}
			manifest.IdentityApplier, manifest.IdentitySource, manifest.IdentitySinkURI = prior.IdentityApplier, prior.IdentitySource, prior.IdentitySinkURI
			if manifest.IdentityApplier == "" {
				manifest.IdentityApplier, manifest.IdentitySource, manifest.IdentitySinkURI = prior.OriginApplier, prior.OriginSource, prior.OriginSinkURI
			}
		}
		if certified {
			manifest.Certificate = &certificate
		}
		data, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return err
		}
		path := filepath.Join(root, kind+".json")
		file, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, err = file.Write(data)
		if err == nil {
			err = file.Sync()
		}
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func seedCertifiedBaseline(ctx context.Context, tx *sql.Tx, target Task, certificates map[string]baselineCertificate) (map[string]baselineCheckpoint, error) {
	points := map[string]baselineCheckpoint{}
	for _, kind := range kinds(target) {
		certificate, ok := certificates[kind]
		if !ok {
			certificate, ok = certificates["table"]
		}
		if !ok {
			return nil, fmt.Errorf("%s 没有一致性基线凭据", kind)
		}
		point := certificate.Checkpoint
		name := target.ID + "_" + kind
		if _, err := tx.ExecContext(ctx, "DELETE FROM tidb_cdc.external_source_checkpoint WHERE applier_name=?", name); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO tidb_cdc.external_source_checkpoint (applier_name,source_id,position_file,position_offset,commit_seq,source_commit_id,source_commit_time) VALUES (?,?,?,?,?,?,?)`, name, target.Engine+":"+target.ID+":"+kind, point.Position.File, point.Position.Offset, point.CommitSeq, point.SourceCommitID, point.CommitTime); err != nil {
			return nil, err
		}
		points[kind] = point
	}
	return points, nil
}

func cloneBaselineProtocol(ctx context.Context, tx *sql.Tx, origin, target Task) (map[string]baselineCheckpoint, error) {
	if scnResultPolling(origin) {
		return nil, errSCNResultBaselineImport
	}
	points := map[string]baselineCheckpoint{}
	for _, kind := range kinds(target) {
		oldName, newName := origin.ID+"_"+kind, target.ID+"_"+kind
		oldSource, newSource := origin.Engine+":"+origin.ID+":"+kind, target.Engine+":"+target.ID+":"+kind
		for _, table := range []string{"external_source_checkpoint", "external_source_snapshot_progress", "external_source_watermarks", "external_source_row_key_deletes", "external_source_row_key_gates", "external_source_incarnation"} {
			where, args := "(applier_name=? OR SUBSTR(applier_name,1,?)=?)", []any{oldName, len(oldName) + 1, oldName + "."}
			if table == "external_source_checkpoint" || table == "external_source_incarnation" {
				where += " AND source_id=?"
				args = append(args, oldSource)
			}
			rows, err := tx.QueryContext(ctx, "SELECT * FROM tidb_cdc."+table+" WHERE "+where, args...)
			if err != nil {
				if missingStateTable(err) && table != "external_source_checkpoint" {
					continue
				}
				return nil, err
			}
			columns, err := rows.Columns()
			if err != nil {
				rows.Close()
				return nil, err
			}
			var records [][]any
			for rows.Next() {
				values := make([]sql.NullString, len(columns))
				scan := make([]any, len(columns))
				for i := range values {
					scan[i] = &values[i]
				}
				if err := rows.Scan(scan...); err != nil {
					rows.Close()
					return nil, err
				}
				row, fields := make([]any, len(columns)), map[string]string{}
				for i, column := range columns {
					if values[i].Valid {
						row[i] = values[i].String
					}
					fields[column] = values[i].String
				}
				if table == "external_source_watermarks" {
					if err := validateBaselineWatermark(fields["source_table"], fields["watermark"]); err != nil {
						rows.Close()
						return nil, err
					}
				}
				if table == "external_source_checkpoint" && fields["position_file"] == "view-catchup-cost" {
					continue
				}
				if table == "external_source_checkpoint" && fields["applier_name"] == oldName {
					var point baselineCheckpoint
					point.Position.File = fields["position_file"]
					point.Position.Offset, err = strconv.ParseUint(fields["position_offset"], 10, 64)
					if err != nil {
						rows.Close()
						return nil, err
					}
					point.CommitSeq, err = strconv.ParseUint(fields["commit_seq"], 10, 64)
					if err != nil {
						rows.Close()
						return nil, err
					}
					point.SourceCommitID, point.CommitTime = fields["source_commit_id"], fields["source_commit_time"]
					points[kind] = point
				}
				for i, column := range columns {
					switch column {
					case "applier_name":
						name, nameErr := baselineCheckpointName(oldName, newName, values[i].String)
						if nameErr != nil {
							rows.Close()
							return nil, nameErr
						}
						row[i] = name
					case "source_id":
						row[i] = newSource
					case "updated_at":
						row[i] = time.Now().UTC()
					case "watermark":
						if fields["source_table"] == "#handoff" {
							var handoff map[string]json.RawMessage
							if err := json.Unmarshal([]byte(values[i].String), &handoff); err != nil {
								rows.Close()
								return nil, err
							}
							var source string
							if raw := handoff["fusion_source"]; len(raw) > 0 {
								if err := json.Unmarshal(raw, &source); err != nil {
									rows.Close()
									return nil, err
								}
								if !strings.HasPrefix(source, oldSource+"\x00") {
									rows.Close()
									return nil, errors.New("融合基线源身份不匹配")
								}
								handoff["fusion_source"], _ = json.Marshal(newSource + strings.TrimPrefix(source, oldSource))
							}
							data, err := json.Marshal(handoff)
							if err != nil {
								rows.Close()
								return nil, err
							}
							row[i] = string(data)
						}
					}
				}
				records = append(records, row)
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return nil, err
			}
			// Only the new, not-yet-started task's namespace is replaced on retry.
			if _, err := tx.ExecContext(ctx, "DELETE FROM tidb_cdc."+table+" WHERE applier_name=? OR SUBSTR(applier_name,1,?)=?", newName, len(newName)+1, newName+"."); err != nil {
				return nil, err
			}
			quoted, marks := make([]string, len(columns)), make([]string, len(columns))
			for i, column := range columns {
				if !safeName.MatchString(column) {
					return nil, errors.New("无法识别基线列")
				}
				quoted[i], marks[i] = "`"+column+"`", "?"
			}
			for _, row := range records {
				if _, err := tx.ExecContext(ctx, "INSERT INTO tidb_cdc."+table+" ("+strings.Join(quoted, ",")+") VALUES ("+strings.Join(marks, ",")+")", row...); err != nil {
					return nil, err
				}
			}
		}
		if _, ok := points[kind]; !ok {
			return nil, fmt.Errorf("%s 缺少主恢复点，不能建立独立任务", kind)
		}
	}
	return points, nil
}

// The engine hashes long View policy keys. A shorter new task name can change
// that decision; without the original key a hash cannot be expanded safely.
func baselineCheckpointName(oldName, newName, stored string) (string, error) {
	suffix := strings.TrimPrefix(stored, oldName)
	if len(newName) < len(oldName) && strings.HasPrefix(suffix, ".catchup.") {
		key := strings.TrimPrefix(suffix, ".catchup.")
		if _, err := hex.DecodeString(key); err == nil && len(key) == 16 {
			return "", errors.New("原基线使用了长名称策略键，请使用不短于原任务的 ID，或先导出完整一致性基线")
		}
	}
	name := newName + suffix
	if len(name) > 128 {
		return "", errors.New("新任务 ID 过长，无法保持基线元数据名称，请缩短任务 ID")
	}
	return name, nil
}

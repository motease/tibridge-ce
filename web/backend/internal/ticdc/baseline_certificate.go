// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Versioned interchange format shared by SQL full copies, RMAN loads and CDC
// consumers. SCNs are strings for lossless browser/API transport.
type baselineCertificate struct {
	Version     int                `json:"version"`
	Complete    bool               `json:"complete"`
	Consistent  bool               `json:"consistent"`
	DBID        string             `json:"dbid"`
	Resetlogs   string             `json:"resetlogs"`
	SnapshotSCN string             `json:"snapshot_scn"`
	ClockPolicy string             `json:"clock_policy"`
	Plans       map[string]string  `json:"plans,omitempty"`
	Checkpoint  baselineCheckpoint `json:"checkpoint"`
	Mapping     json.RawMessage    `json:"mapping"`
	Targets     []struct {
		Source  string `json:"source"`
		Schema  string `json:"schema"`
		Table   string `json:"table"`
		TableID string `json:"table_id"`
	} `json:"targets"`
}

func (c *Controller) readBaselineCertificates(ctx context.Context, db *sql.DB, task Task) (map[string]baselineCertificate, error) {
	certificates := map[string]baselineCertificate{}
	for _, kind := range kinds(task) {
		raw, err := os.ReadFile(c.store.path(task.ID, "baseline-"+kind+".json"))
		if os.IsNotExist(err) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var certificate baselineCertificate
		if err := json.Unmarshal(raw, &certificate); err != nil {
			return nil, err
		}
		scn, err := strconv.ParseUint(certificate.SnapshotSCN, 10, 48)
		if err != nil || scn == 0 || certificate.Version != 1 || !certificate.Complete || !certificate.Consistent ||
			certificate.DBID == "" || certificate.DBID == "0" || certificate.Resetlogs == "" || certificate.Resetlogs == "0" ||
			certificate.Checkpoint.Position.File != "scn" || certificate.Checkpoint.Position.Offset == 0 || certificate.Checkpoint.Position.Offset > scn ||
			certificate.Checkpoint.CommitSeq != scn<<16|65535 {
			return nil, errors.New("基线凭据不完整或不属于一致性快照，不能据此跳过全量")
		}
		want, err := mapping(task, kind)
		if err != nil {
			return nil, err
		}
		var original, current any
		if json.Unmarshal(certificate.Mapping, &original) != nil || json.Unmarshal(want, &current) != nil {
			return nil, errors.New("基线映射凭据无效")
		}
		a, _ := json.Marshal(original)
		b, _ := json.Marshal(current)
		if string(a) != string(b) {
			return nil, errors.New("基线映射已变化，不能接续")
		}
		expected := map[string]Object{}
		for _, object := range task.Objects {
			if object.Kind == kind || datafileSnapshotOnly(task) {
				expected[object.Source] = object
			}
		}
		if len(certificate.Targets) == 0 || len(certificate.Targets) != len(expected) {
			return nil, errors.New("基线没有目标表身份")
		}
		for _, table := range certificate.Targets {
			object, ok := expected[table.Source]
			if !ok || object.TargetSchema != table.Schema || object.TargetTable != table.Table || table.TableID == "" {
				return nil, errors.New("基线目标表身份与映射不对应")
			}
			delete(expected, table.Source)
			var id string
			if err := db.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.Schema, table.Table).Scan(&id); err != nil {
				return nil, err
			}
			if id != table.TableID {
				return nil, fmt.Errorf("目标表 %s.%s 已被清空重建，原基线不能复用", table.Schema, table.Table)
			}
		}
		certificates[kind] = certificate
	}
	return certificates, nil
}

func baselineCompatible(proposed, origin Task) bool {
	// Only the snapshot descriptor may replace an absent offline connection;
	// the consumer checks DBID/incarnation against its own source connection.
	if datafileSnapshotOnly(origin) {
		origin.Source = proposed.Source
	}
	return baselineMapping(proposed) == baselineMapping(origin)
}

func baselineTransition(proposed, origin Task, evidence baselineEvidence) error {
	if proposed.PGOrderedCommit || origin.PGOrderedCommit {
		return errors.New("有序提交位点绑定原任务，请恢复原任务或为新任务重新全量")
	}
	if scnResultPolling(origin) {
		return errSCNResultBaselineImport
	}
	for _, name := range evidence.CheckpointNames {
		for _, kind := range kinds(proposed) {
			old := origin.ID + "_" + kind
			if name == old || strings.HasPrefix(name, old+".") {
				if _, err := baselineCheckpointName(old, proposed.ID+"_"+kind, name); err != nil {
					return err
				}
			}
		}
	}
	if proposed.ObjectFailurePolicy == "isolate" || proposed.Engine == "tidb" ||
		origin.SharedCapture != nil && origin.SharedCapture.Mode == sharedModeShared ||
		proposed.Engine == "postgres" && baselineMode(proposed) == CaptureModeLog {
		return errors.New("此任务使用专属捕获协议，当前没有可独立导入的基线凭据")
	}
	if len(evidence.Certificates) > 0 {
		if proposed.Engine != "oracle" {
			return errors.New("此 SCN 基线只能用于对应 Oracle 源")
		}
		if taskSnapshotOnly(proposed) && !proposed.SnapshotConsistent && !datafileSnapshotOnly(proposed) {
			return errors.New("复用 SCN 基线的全量任务请选择一致性 SCN 全量")
		}
	}
	if len(evidence.Certificates) == 0 && (datafileSnapshotOnly(proposed) != datafileSnapshotOnly(origin) || proposed.SnapshotConsistent != origin.SnapshotConsistent) {
		return errors.New("未完成的全量必须使用原有复制协议继续，完成后才能跨模式接续")
	}
	if baselineMode(proposed) == baselineMode(origin) {
		return nil
	}
	if proposed.Engine == "oracle" && (baselineMode(proposed) == "log" || baselineMode(proposed) == "hybrid" || proposed.SnapshotConsistent) && len(evidence.Certificates) > 0 {
		return nil
	}
	return errors.New("跨模式接续需要已完成的一致性 SCN 基线；普通水位或全量完成标签不能代替")
}

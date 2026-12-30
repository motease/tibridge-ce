// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const (
	oracleDictionaryPending = "pending"
	oracleDictionaryManaged = "managed"
	oracleDictionaryStandby = "standby"
	oracleDictionaryFlag    = "oracle-managed-dictionary"
	oracleDictionaryTable   = "external_source_oracle_dictionary"
)

var errOracleDictionaryRecovery = errors.New("此任务的持久位点已绑定 Oracle 字典，不能切换采集或自愈方式；请恢复原配置或重新全量同步")

func managedOracleDictionaryCandidate(t Task) bool {
	// EE enables the shared preference by default, even for table-only tasks
	// that have no shared capture route. Check their actual generation instead.
	return t.Incremental == nil && t.Engine == "oracle" && targetEngine(t) == "tidb" && t.Source.PDB != "" && taskHasTable(t) &&
		!taskWatermark(t) && !taskSnapshotOnly(t) && !t.SnapshotConsistent && t.Datafile == nil &&
		t.ObjectFailurePolicy != "isolate" && t.sharedStream == nil && targetTableMode(t) != TargetTableModeManaged &&
		(t.SharedCapture == nil || t.SharedCapture.Mode != sharedModeShared) &&
		t.SchemaRecovery != "follow" && (t.SelfHealMode == "" || t.SelfHealMode == "off") &&
		t.BaselineSourceTaskID == "" && t.SCNSync == nil && !intelligentConfig(t).Enabled && oracleDictionaryUsesStaticPolicy(t)
}

func oracleDictionaryUsesStaticPolicy(t Task) bool {
	if t.RuntimePolicy == nil {
		return true
	}
	saved := t.RuntimePolicy.Policy
	t.RuntimePolicy = nil
	return saved == runtimePolicyFor(t).Policy
}

func newOracleDictionaryGeneration(t Task) string {
	if managedOracleDictionaryCandidate(t) {
		return oracleDictionaryPending
	}
	return ""
}

func oracleDictionaryNeedsStandbyProof(t Task) bool {
	return !CommunityEdition && managedOracleDictionaryCandidate(t) &&
		(t.oracleDictionaryGeneration == oracleDictionaryPending || t.oracleDictionaryGeneration == oracleDictionaryStandby)
}

// The disk state only selects the protocol. The Engine identifies the source
// role and owns the dictionary mode beside the actual target checkpoint.
func (r *runner) prepareOracleDictionary(ctx context.Context, t *Task, provedStandby bool) error {
	state := t.oracleDictionaryGeneration
	switch state {
	case "":
		return nil
	case oracleDictionaryPending:
		if !managedOracleDictionaryCandidate(*t) {
			t.oracleDictionaryGeneration = ""
			return nil
		}
		if !CommunityEdition && provedStandby {
			t.oracleDictionaryGeneration = oracleDictionaryStandby
			return nil
		}
	case oracleDictionaryStandby:
		if !oracleDictionaryNeedsStandbyProof(*t) || !provedStandby {
			return errors.New("此任务使用只读 Oracle 物理备库的原采集方式，无法确认源仍为只读物理备库；请恢复原备库或重新全量同步")
		}
		return nil
	case oracleDictionaryManaged:
		if !managedOracleDictionaryCandidate(*t) {
			return errOracleDictionaryRecovery
		}
	default:
		return errors.New("Oracle 字典接续状态无法识别，请核对任务的管理服务版本")
	}

	help, err := sourceCommandHelpOutput(ctx, r.cdc, "oracle", "sync")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(help), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && strings.HasPrefix(fields[0], "-") && strings.TrimLeft(fields[0], "-") == oracleDictionaryFlag {
			t.oracleDictionaryGeneration = oracleDictionaryManaged
			return nil
		}
	}
	if state == oracleDictionaryManaged {
		return errors.New("当前 TiCDC 不支持此任务的持久 Oracle 字典，请使用支持该接续协议的引擎")
	}
	// Persist the legacy choice before spawning an old worker. A future binary
	// upgrade must not treat the checkpoint of that worker as a new generation.
	t.oracleDictionaryGeneration = ""
	return nil
}

type oracleDictionaryQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func refuseManagedOracleBaseline(ctx context.Context, db oracleDictionaryQueryer, task Task) error {
	if task.Engine != "oracle" || !taskHasTable(task) {
		return nil
	}
	var exists int
	err := db.QueryRowContext(ctx, "SELECT 1 FROM tidb_cdc."+oracleDictionaryTable+" WHERE applier_name=?", task.ID+"_table").Scan(&exists)
	if err == sql.ErrNoRows || err != nil && missingStateTable(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("检查 Oracle 字典接续状态: %w", err)
	}
	return errors.New("原任务的恢复点已绑定 Oracle 字典，不能复制到另一个任务；请继续原任务或重新全量同步")
}

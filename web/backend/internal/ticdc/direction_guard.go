// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

func mirroredEndpoint(src, dst Endpoint, sourceRef, targetRef string) bool {
	return targetEndpointKey(src) == targetEndpointKey(dst) || sourceRef != "" && sourceRef == targetRef
}

func mirroredPair(a, b Task) bool {
	return a.Engine == targetEngine(b) && b.Engine == targetEngine(a) &&
		mirroredEndpoint(a.Source, b.Target, a.SourceDataSourceID, b.TargetDataSourceID) &&
		mirroredEndpoint(b.Source, a.Target, b.SourceDataSourceID, a.TargetDataSourceID)
}
func relationName(name string) string {
	parts := strings.Split(name, ".")
	if len(parts) > 2 {
		parts = parts[len(parts)-2:]
	}
	return strings.ToLower(strings.Join(parts, "."))
}
func oppositeMappings(a, b Task) bool {
	if !mirroredPair(a, b) {
		return false
	}
	destinations := map[string]bool{}
	for _, o := range a.Objects {
		destinations[relationName(o.TargetSchema+"."+o.TargetTable)] = true
	}
	for _, o := range b.Objects {
		if destinations[relationName(o.Source)] {
			return true
		}
	}
	return false
}

func reverseGeneration(t Task) string { return t.CreatedAt + "/" + t.LastStartedAt }

func reversibleMapping(o Object) bool {
	return o.Kind == "table" && o.ExchangeType == nil && len(o.Key)+len(o.Columns)+len(o.ColumnTypes)+len(o.IgnoreColumns)+len(o.IgnoreTargetColumns) == 0
}

// Match only the original source name. A business table renamed at the
// destination must not become optional during reversal.
func internalSyncTable(source string) bool {
	switch strings.ToLower(source[strings.LastIndexByte(source, '.')+1:]) {
	case "external_source_checkpoint", "external_source_incarnation", "external_source_mssql_capture",
		"external_source_row_key_deletes", "external_source_watermarks", "external_source_row_key_gates",
		"external_source_snapshot_progress", "external_source_oracle_dictionary",
		"external_source_write_counters", "es_snapshot_progress":
		return true
	}
	return false
}

func validateReverse(t, peer Task) error {
	if peer.ID != t.ReverseOf || peer.ID == t.ID || peer.ReverseOf != "" || !mirroredPair(t, peer) || peer.LastStartedAt == "" || t.ReverseGeneration != reverseGeneration(peer) {
		return errors.New("正向任务尚未启动、已重新启动或连接不匹配，需重新核对切换位点")
	}
	if targetEndpointKey(t.Source) != targetEndpointKey(peer.Target) || targetEndpointKey(t.Target) != targetEndpointKey(peer.Source) {
		return errors.New("反向连接地址与正向任务不匹配")
	}
	if peer.State != "paused" && peer.State != "stopped" && peer.State != "completed" {
		return errors.New("正向任务尚未停稳")
	}
	if len(t.Objects) == 0 || len(peer.Objects) < len(t.Objects) {
		return errors.New("反向表清单与正向任务不一致")
	}
	if (t.TargetEngine == "postgres" || t.TargetEngine == "mssql") && !strings.EqualFold(peer.Source.Database, t.Target.Database) {
		return errors.New("反向目标数据库不匹配")
	}
	if t.TargetEngine == "oracle" {
		service := peer.Source.Service
		if peer.Source.PDBService != "" {
			service = peer.Source.PDBService
		}
		if !strings.EqualFold(service, t.Target.Service) {
			return errors.New("反向 Oracle 目标服务与正向源库不一致")
		}
	}
	pairs := map[string]string{}
	for _, o := range peer.Objects {
		if !reversibleMapping(o) {
			return errors.New("正向表含列转换、行键覆盖或软删除，不能自动反转")
		}
		key := o.TargetSchema + "." + o.TargetTable
		if _, duplicate := pairs[key]; duplicate {
			return errors.New("正向目标映射重复，不能自动反转")
		}
		pairs[key] = relationName(o.Source)
	}
	for _, o := range t.Objects {
		if !reversibleMapping(o) || pairs[o.Source] != relationName(o.TargetSchema+"."+o.TargetTable) {
			return errors.New("反向任务必须完整反转原普通表映射")
		}
		delete(pairs, o.Source)
	}
	for _, source := range pairs {
		if !internalSyncTable(source) {
			return errors.New("反向映射不完整，不能遗漏业务表")
		}
	}
	return nil
}

// Caller holds runner.mu until start, resync or repair has been reserved.
// A paused local worker cannot prove a remote TiCDC writer has stopped.
func (r *runner) requireDirectionAvailable(task Task) error {
	found := task.ReverseOf == ""
	for _, other := range r.store.list() {
		// Unmerged workers are absent from the parent mapping. A linked
		// reverse task must never silently omit their tables.
		if task.ReverseOf != "" && other.parentID == task.ReverseOf {
			return errors.New("正向任务仍有未完成交接的新增表，请先完成交接并重新核对反向映射")
		}
		if other.ID == task.ID {
			continue
		}
		linked := other.ReverseOf == task.ID || task.ReverseOf == other.ID
		if !linked && !oppositeMappings(task, other) && !oppositeMappings(other, task) {
			continue
		}
		if task.ReverseOf == other.ID {
			found = true
			if err := validateReverse(task, other); err != nil {
				return err
			}
		}
		blocked := func(reason string) error {
			return fmt.Errorf("正反向任务不能同时运行，任务 %s 未停稳（%s）", other.ID, reason)
		}
		if other.StopResult != nil && other.StopResult.CheckpointStatus != "confirmed" {
			return blocked("断点待确认")
		}
		if r.preflight[other.ID] || r.restarting[other.ID] || r.resyncing[other.ID] || len(r.processes[other.ID]) != 0 || other.AutoResume || other.NextRestartAt != "" || other.Compare == "repairing" || other.SCNSync != nil && (other.SCNSync.State == "requested" || other.SCNSync.State == "running") {
			return blocked("存在后台操作或待恢复写入")
		}
		switch other.State {
		case "paused", "stopped", "completed", "failed":
		default:
			return blocked(other.State)
		}
		if err := r.requireNoResidualProcesses(other); err != nil {
			return blocked(err.Error())
		}
		if nativeTiDBTask(other) && other.LastStartedAt != "" {
			state, err := readNativeState(r.store.path(other.ID, "tidb-native.json"))
			if err != nil {
				return blocked("缺少原生任务状态")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			f, err := newNativeHTTP(other.TiDBCDCAddress).feed(ctx, other.TiDBChangefeedID)
			cancel()
			if err != nil || f.State != "stopped" || !nativeFeedMatches(f, state, other) {
				return blocked("无法确认原生 changefeed 已暂停")
			}
		}
	}
	if !found {
		return errors.New("关联正向任务已不存在")
	}
	return nil
}

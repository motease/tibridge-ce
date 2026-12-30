// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"net"
	"slices"
	"strings"
)

// The data directory already has a single management owner. Hold runner.mu
// across this check and the operation's reservation, including target preparation.
// This guards tasks managed here; unrelated installations must use separate targets.
func (r *runner) requireTargetAvailable(task Task) error {
	if targets, ok := r.resyncClaims[task.ID]; ok {
		return r.requireTargetRelationsAvailable(task, targets, nil)
	}
	return r.requireTargetRelationsAvailable(task, resyncTargets(task), nil)
}

func (r *runner) requireTargetRelationsAvailable(task Task, targets []resyncRelation, resolvePostgresAlias func(Task) (bool, error)) error {
	if err := r.requireDirectionAvailable(task); err != nil {
		return err
	}
	for _, other := range r.store.list() {
		if other.ID == task.ID {
			continue
		}
		otherTargets, claimed := r.resyncClaims[other.ID]
		sameEndpoint := sameTargetEndpoint(other, task)
		possibleAlias := targetEngine(task) == "postgres" && targetEngine(other) == "postgres" &&
			task.Target.Database == other.Target.Database && (resolvePostgresAlias != nil || claimed)
		if !sameEndpoint && !possibleAlias {
			continue
		}
		var overlap string
		if !claimed {
			if r.comparing[other.ID] && other.Compare == "repairing" {
				other = withTableWorkers(other, r.store.tableWorkers(other.ID))
			}
			otherTargets = resyncTargets(other)
		}
		for _, a := range targets {
			for _, b := range otherTargets {
				if strings.EqualFold(a.schema, b.schema) && strings.EqualFold(a.table, b.table) {
					overlap = a.name()
				}
			}
		}
		if overlap == "" {
			continue
		}
		busy := claimed || other.SCNSync != nil && other.SCNSync.Mode == "native" && (other.SCNSync.State == "requested" || other.SCNSync.State == "running") || len(r.processes[other.ID]) > 0 || r.preflight[other.ID] || r.resyncing[other.ID] ||
			(r.comparing[other.ID] && other.Compare == "repairing")
		switch other.State {
		case "running", "starting", "stopping", "pausing", "resetting":
			busy = true
		}
		if !busy {
			// A failed/stopped task may still have a surviving writer.
			busy = r.requireNoResidualProcesses(other) != nil
		}
		if busy && !sameEndpoint && resolvePostgresAlias != nil {
			same, err := resolvePostgresAlias(other)
			if err != nil {
				return fmt.Errorf("无法确认任务 %s（%s）是否占用目标表 %s: %w", other.Name, other.ID, overlap, err)
			}
			busy = same
		}
		if busy {
			return fmt.Errorf("目标表 %s 正被任务 %s（%s）占用；请先停止该任务及其后台写入，再操作当前任务", overlap, other.Name, other.ID)
		}
	}
	return nil
}

func sameTargetEndpoint(a, b Task) bool {
	// A schema is scoped to the connected database on PostgreSQL and SQL
	// Server. Oracle service names can alias the same PDB, so keep the
	// conservative address check for Oracle targets.
	if engine := targetEngine(a); engine == targetEngine(b) && a.Target.Database != "" && b.Target.Database != "" {
		switch engine {
		case "postgres":
			if a.Target.Database != b.Target.Database {
				return false
			}
		case "mssql":
			if !strings.EqualFold(a.Target.Database, b.Target.Database) {
				return false
			}
		}
	}
	if targetEndpointKey(a.Target) == targetEndpointKey(b.Target) {
		return true
	}
	return a.TargetDataSourceID != "" && a.TargetDataSourceID == b.TargetDataSourceID &&
		!slices.Contains(a.TargetOverrideFields, "address") && !slices.Contains(b.TargetOverrideFields, "address")
}

func targetEndpointKey(e Endpoint) string {
	address := strings.ToLower(strings.TrimSpace(e.Address))
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		host, port = strings.Trim(address, "[]"), "4000"
	}
	host = strings.TrimSuffix(host, ".")
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		host = "loopback"
	} else if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	return net.JoinHostPort(host, port)
}

// A table may be repaired alongside its own live capture. Check competing
// writers under each member's identity so its worker is not a false conflict.
func (r *runner) checkRepairWriters(parent Task, workers []Task, objects []Object) error {
	selected := make(map[CompareObjectRef]bool, len(objects))
	for _, ref := range compareObjectRefs(objects) {
		selected[ref] = true
	}
	for _, member := range append(workers, parent) {
		var mapped []Object
		for _, o := range member.Objects {
			if selected[CompareObjectRef{Source: o.Source, Kind: o.Kind}] {
				mapped = append(mapped, o)
			}
		}
		if len(mapped) == 0 {
			continue
		}
		if member.State != "running" {
			if err := r.requireNoResidualProcesses(member); err != nil {
				return fmt.Errorf("差异修复尚未开始: %w", err)
			}
		}
		member.Objects = mapped
		if err := r.requireTargetAvailable(member); err != nil {
			return err
		}
	}
	return nil
}

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// This is a point-in-time observation of the connected source database. A
// stopped client, or absence of local sessions, cannot prove a DBLINK remote
// session has gone away.
type OracleStopCheck struct {
	State    string `json:"state"`
	Detail   string `json:"detail"`
	Sessions int    `json:"sessions"`
	Active   int    `json:"active"`
	Parallel int    `json:"parallel"`
}

func oracleSessionKillSQL(s OracleSession) string {
	return fmt.Sprintf("ALTER SYSTEM KILL SESSION '%d,%d,@%d' IMMEDIATE;", s.SID, s.Serial, s.Instance)
}

func oracleModuleMatches(value, id string) bool {
	for _, module := range oracleTaskModules(id) {
		if value == oracleModuleName(module) || strings.HasPrefix(value, oracleModuleName(module+".oi.")) {
			return true
		}
	}
	return false
}

// PID ownership is authoritative while live. After exit, only an unambiguous
// task module on this host can attribute the session. Truncated module names
// must never silently assign another task's query to the current task.
func attributeOracleTaskSessions(sessions []OracleSession, host string, tasks []Task, names map[string]string) {
	for i := range sessions {
		s := &sessions[i]
		if s.TaskID != "" || !sameSessionHost(s.Machine, host) {
			continue
		}
		var ids []string
		for _, t := range tasks {
			if t.Engine == "oracle" && (oracleModuleMatches(s.Module, t.ID) || oracleModuleMatches(s.Program, t.ID)) {
				ids = append(ids, t.ID)
			}
		}
		if len(ids) == 1 {
			s.TaskID, s.OwnerTask = ids[0], names[ids[0]]
			if s.Owner == sessionOwnerResidual {
				s.KillSQL = oracleSessionKillSQL(*s)
			}
		}
	}
}

type oraclePX struct{ worker, coordinator [3]int }

func readOraclePX(ctx context.Context, db *sql.DB, user string, global bool) ([]oraclePX, error) {
	query := `SELECT p.inst_id,p.sid,p.serial#,p.qcinst_id,p.qcsid,p.qcserial# FROM gv$px_session p
JOIN gv$session s ON s.inst_id=p.inst_id AND s.sid=p.sid AND s.serial#=p.serial#
WHERE s.username=:1 AND p.qcsid IS NOT NULL AND p.qcinst_id IS NOT NULL AND p.qcserial# IS NOT NULL`
	if !global {
		query = `SELECT TO_NUMBER(SYS_CONTEXT('USERENV','INSTANCE')),p.sid,p.serial#,p.qcinst_id,p.qcsid,p.qcserial# FROM v$px_session p
JOIN v$session s ON s.sid=p.sid AND s.serial#=p.serial# WHERE s.username=:1 AND p.qcsid IS NOT NULL AND p.qcinst_id IS NOT NULL AND p.qcserial# IS NOT NULL`
	}
	rows, err := db.QueryContext(ctx, query, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []oraclePX
	for rows.Next() {
		var p oraclePX
		if err := rows.Scan(&p.worker[0], &p.worker[1], &p.worker[2], &p.coordinator[0], &p.coordinator[1], &p.coordinator[2]); err != nil {
			return nil, err
		}
		if p.worker != p.coordinator {
			out = append(out, p)
		}
	}
	return out, rows.Err()
}

func applyOraclePX(sessions []OracleSession, px []oraclePX) {
	byID := map[[3]int]*OracleSession{}
	for i := range sessions {
		s := &sessions[i]
		byID[[3]int{s.Instance, s.SID, s.Serial}] = s
	}
	for _, p := range px {
		worker, coordinator := byID[p.worker], byID[p.coordinator]
		if worker == nil {
			continue
		}
		worker.Coordinator = fmt.Sprintf("%d,%d,@%d", p.coordinator[1], p.coordinator[2], p.coordinator[0])
		// Server PIDs and hostnames describe Oracle itself, not the client.
		worker.KillSQL, worker.TaskID = "", ""
		if coordinator != nil {
			worker.Owner, worker.OwnerTask, worker.TaskID = coordinator.Owner, coordinator.OwnerTask, coordinator.TaskID
		}
	}
}

func oracleStopCheck(task Task, report OracleSessionReport) *OracleStopCheck {
	if task.StopRequestedAt == "" {
		return nil
	}
	if task.State != "stopped" && task.State != "paused" && task.State != "stopping" && task.State != "pausing" && task.State != "failed" {
		return nil
	}
	check := &OracleStopCheck{}
	unknown := false
	for _, s := range report.Sessions {
		if s.TaskID == task.ID {
			check.Sessions++
			if s.Status == "ACTIVE" {
				check.Active++
			}
			if s.Coordinator != "" {
				check.Parallel++
			}
		} else if s.TaskID == "" && (s.Owner == sessionOwnerResidual || oracleModuleMatches(s.Module, task.ID) || oracleModuleMatches(s.Program, task.ID)) {
			unknown = true
		}
	}
	switch {
	case check.Sessions > 0:
		check.State, check.Detail = "remaining", "同步进程停止不代表源端查询已结束；仍观察到本任务的 Oracle 会话，请结合活动状态和等待事件确认。"
	case task.State == "stopping" || task.State == "pausing":
		check.State, check.Detail = "stopping", "正在停止同步进程，源端会话确认尚未完成。"
	case !report.AllNodes || report.PXError != "" || unknown:
		check.State, check.Detail = "unconfirmed", "尚不能确认清理完成：实例/PX 可见性不足或存在归属不明的会话。"
	default:
		check.State, check.Detail = "local_clear", "本次检查未发现本任务在当前源库的会话。DBLINK 远端会话需在远端另行确认；这不是跨库清理完成证明。"
	}
	return check
}

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// OracleSession is one session of the source user of an Oracle task. While a
// snapshot or a whole View read is silent, the session shows what Oracle works
// on (wait event, elapsed call time, long operation progress), and a session
// whose client process on this host has exited is left over and named so.
type OracleSession struct {
	Instance         int    `json:"instance"`
	SID              int    `json:"sid"`
	Serial           int    `json:"serial"`
	Status           string `json:"status"`
	Owner            string `json:"owner"`
	TaskID           string `json:"task_id,omitempty"`
	Coordinator      string `json:"coordinator,omitempty"`
	OwnerTask        string `json:"owner_task,omitempty"`
	Machine          string `json:"machine"`
	Program          string `json:"program"`
	Process          string `json:"process"`
	Module           string `json:"module,omitempty"`
	LogonTime        string `json:"logon_time"`
	CallSeconds      int64  `json:"call_seconds"`
	Event            string `json:"event,omitempty"`
	WaitClass        string `json:"wait_class,omitempty"`
	SQLID            string `json:"sql_id,omitempty"`
	SQLText          string `json:"sql_text,omitempty"`
	Operation        string `json:"operation,omitempty"`
	Target           string `json:"target,omitempty"`
	Done             int64  `json:"done"`
	Total            int64  `json:"total,omitempty"`
	Units            string `json:"units,omitempty"`
	RemainingSeconds int64  `json:"remaining_seconds,omitempty"`
	KillSQL          string `json:"kill_sql,omitempty"`
}

// Owners of a session, as the page groups them.
const (
	sessionOwnerTask      = "task"       // a live process of this task
	sessionOwnerOtherTask = "other_task" // a live process of another task
	sessionOwnerResidual  = "residual"   // its client process on this host exited
	sessionOwnerLocal     = "local"      // another live process on this host
	sessionOwnerExternal  = "external"   // a client on another host
)

type OracleSessionReport struct {
	User        string           `json:"user"`
	Host        string           `json:"host"`
	AllNodes    bool             `json:"all_nodes"`
	Sessions    []OracleSession  `json:"sessions"`
	CollectedAt string           `json:"collected_at"`
	StopCheck   *OracleStopCheck `json:"stop_check,omitempty"`
	PXError     string           `json:"px_error,omitempty"`
}

// Recursive package SQL can replace or clear SESSION.SQL_ID while the outer
// call continues scanning. Accept a long operation from the same execution or
// one started during the current active call; never reuse a previous call's
// unfinished operation just because the session and SQL ID were reused.
const oracleSessionLongOpMatch = `s.status = 'ACTIVE' AND l.totalwork > 0 AND l.sofar < l.totalwork
  AND ((l.sql_id = s.sql_id AND l.sql_exec_start = s.sql_exec_start)
   OR l.start_time >= SYSDATE - (NVL(s.last_call_et, 0) + 1) / 86400)`

// Oracle 10g has no SQL_EXEC_START. Its fallback can prove only operations
// started in the current call, rather than joining old work by SQL ID alone.
const oracleSessionLegacyLongOpMatch = `s.status = 'ACTIVE' AND l.totalwork > 0 AND l.sofar < l.totalwork
  AND l.start_time >= SYSDATE - (NVL(s.last_call_et, 0) + 1) / 86400`

const oracleSessionQuery = `SELECT s.inst_id, s.sid, s.serial#, s.status, NVL(s.machine, ' '), NVL(s.program, ' '),
 NVL(s.process, ' '), NVL(s.module, ' '), TO_CHAR(s.logon_time, 'YYYY-MM-DD HH24:MI:SS'), NVL(s.last_call_et, 0),
 NVL(s.event, ' '), NVL(s.wait_class, ' '), NVL(s.sql_id, ' '), NVL(SUBSTR(q.sql_text, 1, 400), ' '),
 NVL(l.opname, ' '), NVL(l.target, ' '), NVL(l.sofar, 0), NVL(l.totalwork, 0), NVL(l.units, ' '), NVL(l.time_remaining, 0)
 FROM gv$session s
 LEFT JOIN gv$sql q ON q.inst_id = s.inst_id AND q.sql_id = s.sql_id AND q.child_number = s.sql_child_number
 LEFT JOIN gv$session_longops l ON l.inst_id = s.inst_id AND l.sid = s.sid AND l.serial# = s.serial#
  AND ` + oracleSessionLongOpMatch + `
 WHERE s.username = :1 AND s.type = 'USER'
  AND NOT (s.inst_id = TO_NUMBER(SYS_CONTEXT('USERENV', 'INSTANCE')) AND s.sid = TO_NUMBER(SYS_CONTEXT('USERENV', 'SID')))
 ORDER BY s.logon_time, s.inst_id, s.sid, l.last_update_time DESC`

// oracleSessionLocalQuery reads the instance the page is connected to when
// the GV$ views are not granted.
const oracleSessionLocalQuery = `SELECT TO_NUMBER(SYS_CONTEXT('USERENV', 'INSTANCE')), s.sid, s.serial#, s.status,
 NVL(s.machine, ' '), NVL(s.program, ' '),
 NVL(s.process, ' '), NVL(s.module, ' '), TO_CHAR(s.logon_time, 'YYYY-MM-DD HH24:MI:SS'), NVL(s.last_call_et, 0),
 NVL(s.event, ' '), NVL(s.wait_class, ' '), NVL(s.sql_id, ' '), NVL(SUBSTR(q.sql_text, 1, 400), ' '),
 NVL(l.opname, ' '), NVL(l.target, ' '), NVL(l.sofar, 0), NVL(l.totalwork, 0), NVL(l.units, ' '), NVL(l.time_remaining, 0)
 FROM v$session s
 LEFT JOIN v$sql q ON q.sql_id = s.sql_id AND q.child_number = s.sql_child_number
 LEFT JOIN v$session_longops l ON l.sid = s.sid AND l.serial# = s.serial#
  AND ` + oracleSessionLongOpMatch + `
 WHERE s.username = :1 AND s.type = 'USER' AND s.sid <> SYS_CONTEXT('USERENV', 'SID')
 ORDER BY s.logon_time, s.sid, l.last_update_time DESC`

// OracleSessions reads the sessions of the source user of an Oracle task.
func (c *Controller) OracleSessions(ctx context.Context, id string) (OracleSessionReport, error) {
	task, ok := c.store.get(id)
	if !ok || task.Engine != "oracle" {
		return OracleSessionReport{}, os.ErrNotExist
	}
	password, err := os.ReadFile(c.store.path(id, "source.pwd"))
	if err != nil {
		return OracleSessionReport{}, err
	}
	source := task.Source
	source.Password = string(password)
	db, err := openDB(ctx, "oracle", source)
	if err != nil {
		return OracleSessionReport{}, redactDBError(err, source.Password)
	}
	defer db.Close()
	user := strings.ToUpper(strings.TrimSpace(source.User))
	sessions, allNodes, err := readOracleSessions(ctx, db, user)
	if err != nil {
		return OracleSessionReport{}, redactDBError(oracleSessionGrantError(err, user), source.Password)
	}
	host, _ := os.Hostname()
	owners, names := c.sessionProcessOwners(task)
	classifyOracleSessions(sessions, host, task.ID, owners, names, processAlive)
	attributeOracleTaskSessions(sessions, host, c.store.list(), names)
	px, pxErr := readOraclePX(ctx, db, user, allNodes)
	applyOraclePX(sessions, px)
	report := OracleSessionReport{User: user, Host: host, AllNodes: allNodes, Sessions: sessions,
		CollectedAt: time.Now().UTC().Format(time.RFC3339)}
	if pxErr != nil {
		report.PXError = "无法读取 PX 归属；需可读 GV_$PX_SESSION（单实例回退为 V_$PX_SESSION）"
	}
	report.StopCheck = oracleStopCheck(task, report)
	return report, nil
}

func readOracleSessions(ctx context.Context, db *sql.DB, user string) ([]OracleSession, bool, error) {
	rows, err := queryOracleSessions(ctx, db, oracleSessionQuery, user)
	allNodes := true
	if err != nil {
		rows, err = queryOracleSessions(ctx, db, oracleSessionLocalQuery, user)
		allNodes = false
	}
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []OracleSession
	seen := make(map[[3]int]bool)
	for rows.Next() {
		var s OracleSession
		var sofar, total, remaining float64
		if err := rows.Scan(&s.Instance, &s.SID, &s.Serial, &s.Status, &s.Machine, &s.Program, &s.Process, &s.Module,
			&s.LogonTime, &s.CallSeconds, &s.Event, &s.WaitClass, &s.SQLID, &s.SQLText,
			&s.Operation, &s.Target, &sofar, &total, &s.Units, &remaining); err != nil {
			return nil, false, err
		}
		// A session can have several long operations; the newest comes first.
		key := [3]int{s.Instance, s.SID, s.Serial}
		if seen[key] {
			continue
		}
		seen[key] = true
		s.Done, s.Total, s.RemainingSeconds = int64(sofar), int64(total), int64(remaining)
		for _, field := range []*string{&s.Machine, &s.Program, &s.Process, &s.Module, &s.Event, &s.WaitClass,
			&s.SQLID, &s.SQLText, &s.Operation, &s.Target, &s.Units} {
			*field = strings.TrimSpace(*field)
		}
		out = append(out, s)
	}
	return out, allNodes, rows.Err()
}

func queryOracleSessions(ctx context.Context, db *sql.DB, query, user string) (*sql.Rows, error) {
	rows, err := db.QueryContext(ctx, query, user)
	if err != nil {
		message := strings.ToUpper(err.Error())
		if strings.Contains(message, "ORA-00904") && strings.Contains(message, "SQL_EXEC_START") {
			query = strings.Replace(query, oracleSessionLongOpMatch, oracleSessionLegacyLongOpMatch, 1)
			return db.QueryContext(ctx, query, user)
		}
	}
	return rows, err
}

func oracleSessionGrantError(err error, user string) error {
	text := err.Error()
	if strings.Contains(text, "ORA-00942") || strings.Contains(text, "ORA-01031") {
		return fmt.Errorf("源库用户 %s 无权读取会话视图，请 DBA 执行：GRANT SELECT ON SYS.GV_$SESSION TO %s; "+
			"GRANT SELECT ON SYS.GV_$SQL TO %s; GRANT SELECT ON SYS.GV_$SESSION_LONGOPS TO %s;（或授予 SELECT ANY DICTIONARY）",
			user, user, user, user)
	}
	return err
}

// sessionProcessOwners maps the live processes of every task to its task ID,
// and names the tasks.
func (c *Controller) sessionProcessOwners(current Task) (map[int]string, map[string]string) {
	owners := make(map[int]string)
	names := make(map[string]string)
	inventory, err := sourceProcessInventory()
	for _, t := range c.store.list() {
		names[t.ID] = t.Name
		if t.PID > 0 {
			owners[t.PID] = t.ID
		}
		for _, pid := range t.PIDs {
			owners[pid] = t.ID
		}
		if err == nil {
			for _, p := range taskProcessesInInventory(c.runner.cdc, c.store.dir, t, inventory) {
				owners[p.pid] = t.ID
			}
		}
	}
	// The worker PIDs of isolated objects come from the task's object state.
	for _, obj := range objectRuntimeReport(c.store, current).Objects {
		if obj.WorkerPID > 0 {
			owners[obj.WorkerPID] = current.ID
		}
	}
	return owners, names
}

// classifyOracleSessions names the owner of each session. Only a client of
// this host can be checked: its PROCESS is the PID the driver reported.
func classifyOracleSessions(sessions []OracleSession, host, current string, owners map[int]string,
	names map[string]string, alive func(int) bool,
) {
	for i := range sessions {
		s := &sessions[i]
		s.Owner = sessionOwnerExternal
		if !sameSessionHost(s.Machine, host) {
			continue
		}
		pid := sessionPID(s.Process)
		owner, known := owners[pid]
		switch {
		case pid > 0 && !alive(pid):
			s.Owner = sessionOwnerResidual
		case known && owner == current:
			s.Owner, s.TaskID = sessionOwnerTask, current
		case known:
			s.Owner, s.OwnerTask, s.TaskID = sessionOwnerOtherTask, names[owner], owner
		case pid == os.Getpid():
			s.Owner, s.OwnerTask = sessionOwnerLocal, "网页服务"
		default:
			s.Owner = sessionOwnerLocal
		}
	}
}

func sameSessionHost(machine, host string) bool {
	if host == "" || machine == "" {
		return false
	}
	// Windows clients report DOMAIN\host; some hosts report a full domain name.
	if i := strings.LastIndex(machine, `\`); i >= 0 {
		machine = machine[i+1:]
	}
	short := func(name string) string { return strings.ToLower(strings.SplitN(name, ".", 2)[0]) }
	return strings.EqualFold(machine, host) || short(machine) == short(host)
}

// sessionPID reads the client PID of a session: "1234" or "1234:5678".
func sessionPID(process string) int {
	end := 0
	for end < len(process) && process[end] >= '0' && process[end] <= '9' {
		end++
	}
	pid, err := strconv.Atoi(process[:end])
	if err != nil {
		return 0
	}
	return pid
}

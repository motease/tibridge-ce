// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"
)

// OracleSlowSQL is one statement an Oracle task ran on its source, summed over
// the child cursors of one plan on one instance. Bind values are never read.
type OracleSlowSQL struct {
	Instance          int     `json:"instance"`
	SQLID             string  `json:"sql_id"`
	PlanHashValue     int64   `json:"plan_hash_value"`
	Module            string  `json:"module"`
	Executions        int64   `json:"executions"`
	ElapsedSeconds    float64 `json:"elapsed_seconds"`
	ElapsedPerExec    float64 `json:"elapsed_per_exec"`
	CPUSeconds        float64 `json:"cpu_seconds"`
	BufferGetsPerExec float64 `json:"buffer_gets_per_exec"`
	DiskReadsPerExec  float64 `json:"disk_reads_per_exec"`
	RowsPerExec       float64 `json:"rows_per_exec"`
	FirstLoadTime     string  `json:"first_load_time,omitempty"`
	LastActiveTime    string  `json:"last_active_time,omitempty"`
	SQLText           string  `json:"sql_text"`
	Running           int     `json:"running"`
}

type OracleSlowSQLReport struct {
	User        string          `json:"user"`
	Modules     []string        `json:"modules"`
	AllNodes    bool            `json:"all_nodes"`
	MinSeconds  float64         `json:"min_seconds"`
	Limit       int             `json:"limit"`
	Statements  []OracleSlowSQL `json:"statements"`
	CollectedAt string          `json:"collected_at"`
}

// OracleSQLText is the full text of one statement of the task. Truncated is
// retained for API compatibility; successful reads now include every page.
type OracleSQLText struct {
	SQLID     string `json:"sql_id"`
	Text      string `json:"text"`
	Length    int64  `json:"length"`
	Truncated bool   `json:"truncated"`
}

const (
	DefaultOracleSlowSQLLimit      = 20
	MaxOracleSlowSQLLimit          = 100
	DefaultOracleSlowSQLMinSeconds = 1.0
	// An applier names itself in the PROGRAM of its sessions, which holds 48
	// bytes; Oracle copies it into MODULE at logon, and V$SQL keeps it.
	oracleProgramBytes = 48
	// DBMS_LOB.SUBSTR returns VARCHAR2 in SQL (4000 bytes), so the full text
	// is read in pieces that fit even 4-byte characters.
	oracleSQLTextChunkChars = 1000
	oracleSQLTextChunks     = 32 // chunks per request, not a limit on the full text
)

// oracleTaskModules names the MODULE values of the sessions of a task: each
// applier, and the isolated object workers "<applier>.oi.<cohort>". Both
// kinds are listed, like the process inventory, so a kind an old
// configuration dropped is still seen.
func oracleTaskModules(taskID string) []string {
	return []string{taskID + "_table", taskID + "_view"}
}

func oracleModuleName(name string) string {
	return name[:min(len(name), oracleProgramBytes)]
}

func escapeOracleLike(value string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(value)
}

// oracleModuleFilter matches the columns against the applier names, binding
// each name from :next on. "_" is a LIKE wildcard, so the worker prefix is
// escaped.
func oracleModuleFilter(columns, appliers []string, next int) (string, []any) {
	var clauses []string
	var args []any
	for _, column := range columns {
		for _, applier := range appliers {
			clauses = append(clauses, fmt.Sprintf(`%s = :%d OR %s LIKE :%d ESCAPE '\'`, column, next, column, next+1))
			args = append(args, oracleModuleName(applier), escapeOracleLike(oracleModuleName(applier+".oi."))+"%")
			next += 2
		}
	}
	return "(" + strings.Join(clauses, " OR ") + ")", args
}

// oracleSlowSQLQuery sums GV$SQL (or V$SQL of the connected instance) per
// plan for the task's modules, keeps statements at or above minSeconds per
// execution, and returns the slowest first.
func oracleSlowSQLQuery(global bool, appliers []string, minSeconds float64, limit int) (string, []any) {
	view, instance, group := "v$sql", "TO_NUMBER(SYS_CONTEXT('USERENV', 'INSTANCE'))", "q.sql_id, q.plan_hash_value"
	if global {
		view, instance, group = "gv$sql", "q.inst_id", "q.inst_id, q.sql_id, q.plan_hash_value"
	}
	filter, args := oracleModuleFilter([]string{"q.module"}, appliers, 1)
	next := len(args) + 1
	query := fmt.Sprintf(`SELECT * FROM (
 SELECT %s, q.sql_id, q.plan_hash_value, NVL(MAX(q.module), ' '), SUM(q.executions), SUM(q.elapsed_time),
  SUM(q.cpu_time), SUM(q.buffer_gets), SUM(q.disk_reads), SUM(q.rows_processed),
  NVL(MIN(q.first_load_time), ' '), NVL(TO_CHAR(MAX(q.last_active_time), 'YYYY-MM-DD HH24:MI:SS'), ' '),
  NVL(MAX(q.sql_text), ' ')
 FROM %s q
 WHERE %s
 GROUP BY %s
 HAVING SUM(q.elapsed_time) >= :%d * GREATEST(SUM(q.executions), 1)
 ORDER BY SUM(q.elapsed_time) DESC
) WHERE ROWNUM <= :%d`, instance, view, filter, group, next, next+1)
	// Oracle measures elapsed time in microseconds.
	return query, append(args, int64(minSeconds*1e6), limit)
}

// oracleRunningSQLQuery counts the active sessions of the task per statement.
func oracleRunningSQLQuery(global bool, appliers []string) (string, []any) {
	view, instance := "v$session", "TO_NUMBER(SYS_CONTEXT('USERENV', 'INSTANCE'))"
	if global {
		view, instance = "gv$session", "s.inst_id"
	}
	filter, args := oracleModuleFilter([]string{"s.module", "s.program"}, appliers, 1)
	query := fmt.Sprintf(`SELECT %s, s.sql_id, COUNT(*) FROM %s s
 WHERE s.status = 'ACTIVE' AND s.sql_id IS NOT NULL AND %s
 GROUP BY %s, s.sql_id`, instance, view, filter, instance)
	return query, args
}

// oracleSQLTextQuery reads a statement of the task: one its appliers ran,
// or one a session of the source user runs now, as the sessions card lists
// them (left-over sessions and parallel slaves may carry another MODULE).
func oracleSQLTextQuery(global bool, appliers []string, user, sqlID string, offset int64) (string, []any) {
	view, sessions := "v$sql", "v$session"
	if global {
		view, sessions = "gv$sql", "gv$session"
	}
	pieces := make([]string, oracleSQLTextChunks)
	for i := range pieces {
		pieces[i] = fmt.Sprintf("DBMS_LOB.SUBSTR(q.sql_fulltext, %d, %d)", oracleSQLTextChunkChars, offset+int64(i*oracleSQLTextChunkChars)+1)
	}
	filter, args := oracleModuleFilter([]string{"q.module"}, appliers, 2)
	query := fmt.Sprintf(`SELECT NVL(DBMS_LOB.GETLENGTH(q.sql_fulltext), 0), %s FROM %s q
 WHERE q.sql_id = :1 AND (%s
  OR EXISTS (SELECT 1 FROM %s s WHERE s.sql_id = q.sql_id AND s.username = :%d AND s.type = 'USER'))
 AND ROWNUM = 1`, strings.Join(pieces, ", "), view, filter, sessions, len(args)+2)
	return query, append(append([]any{sqlID}, args...), user)
}

// openOracleTaskSource connects to the source of an Oracle task with the
// task's credentials.
func (c *Controller) openOracleTaskSource(ctx context.Context, id string) (*sql.DB, Task, string, error) {
	task, ok := c.store.get(id)
	if !ok || task.Engine != "oracle" {
		return nil, Task{}, "", os.ErrNotExist
	}
	password, err := os.ReadFile(c.store.path(id, "source.pwd"))
	if err != nil {
		return nil, Task{}, "", err
	}
	source := task.Source
	source.Password = string(password)
	db, err := openDB(ctx, "oracle", source)
	if err != nil {
		return nil, Task{}, "", redactDBError(err, source.Password)
	}
	return db, task, source.Password, nil
}

// OracleSlowSQL reads the slowest statements the appliers of an Oracle task
// ran on the source, with the number of its sessions running each now.
func (c *Controller) OracleSlowSQL(ctx context.Context, id string, minSeconds float64, limit int) (OracleSlowSQLReport, error) {
	if minSeconds < 0 {
		minSeconds = 0
	}
	if limit <= 0 {
		limit = DefaultOracleSlowSQLLimit
	}
	limit = min(limit, MaxOracleSlowSQLLimit)
	db, task, password, err := c.openOracleTaskSource(ctx, id)
	if err != nil {
		return OracleSlowSQLReport{}, err
	}
	defer db.Close()
	user := strings.ToUpper(strings.TrimSpace(task.Source.User))
	appliers := oracleTaskModules(task.ID)
	statements, allNodes, err := readOracleSlowSQL(ctx, db, appliers, minSeconds, limit)
	if err != nil {
		return OracleSlowSQLReport{}, redactDBError(oracleSlowSQLGrantError(err, user), password)
	}
	if statements == nil {
		statements = []OracleSlowSQL{}
	}
	return OracleSlowSQLReport{User: user, Modules: appliers, AllNodes: allNodes, MinSeconds: minSeconds, Limit: limit,
		Statements: statements, CollectedAt: time.Now().UTC().Format(time.RFC3339)}, nil
}

// readOracleSlowSQL reads GV$SQL and GV$SESSION, or the V$ views of the
// connected instance when the GV$ views are not granted.
func readOracleSlowSQL(ctx context.Context, db *sql.DB, appliers []string, minSeconds float64, limit int) ([]OracleSlowSQL, bool, error) {
	statements, err := readOracleSlowSQLFrom(ctx, db, true, appliers, minSeconds, limit)
	if err == nil {
		return statements, true, nil
	}
	if ctx.Err() != nil {
		return nil, false, err
	}
	statements, err = readOracleSlowSQLFrom(ctx, db, false, appliers, minSeconds, limit)
	return statements, false, err
}

func readOracleSlowSQLFrom(ctx context.Context, db *sql.DB, global bool, appliers []string, minSeconds float64, limit int) ([]OracleSlowSQL, error) {
	query, args := oracleSlowSQLQuery(global, appliers, minSeconds, limit)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var out []OracleSlowSQL
	for rows.Next() {
		var s OracleSlowSQL
		var plan, executions, elapsed, cpu, gets, reads, processed float64
		if err := rows.Scan(&s.Instance, &s.SQLID, &plan, &s.Module, &executions, &elapsed, &cpu, &gets, &reads, &processed,
			&s.FirstLoadTime, &s.LastActiveTime, &s.SQLText); err != nil {
			rows.Close()
			return nil, err
		}
		per := max(executions, 1)
		s.PlanHashValue, s.Executions = int64(plan), int64(executions)
		s.ElapsedSeconds, s.CPUSeconds = elapsed/1e6, cpu/1e6
		s.ElapsedPerExec = s.ElapsedSeconds / per
		s.BufferGetsPerExec, s.DiskReadsPerExec, s.RowsPerExec = gets/per, reads/per, processed/per
		s.Module, s.SQLText = strings.TrimSpace(s.Module), strings.TrimSpace(s.SQLText)
		// V$SQL.FIRST_LOAD_TIME is text: YYYY-MM-DD/HH24:MI:SS.
		s.FirstLoadTime = strings.Replace(strings.TrimSpace(s.FirstLoadTime), "/", " ", 1)
		s.LastActiveTime = strings.TrimSpace(s.LastActiveTime)
		out = append(out, s)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(out) == 0 {
		return out, err
	}
	query, args = oracleRunningSQLQuery(global, appliers)
	rows, err = db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	running := make(map[string]int)
	for rows.Next() {
		var instance, count int
		var sqlID string
		if err := rows.Scan(&instance, &sqlID, &count); err != nil {
			return nil, err
		}
		running[fmt.Sprintf("%d/%s", instance, strings.TrimSpace(sqlID))] = count
	}
	for i := range out {
		out[i].Running = running[fmt.Sprintf("%d/%s", out[i].Instance, out[i].SQLID)]
	}
	return out, rows.Err()
}

// OracleSQLText reads the full text of one statement of the task, on demand:
// a statement of its appliers, or of a session of its source user.
func (c *Controller) OracleSQLText(ctx context.Context, id, sqlID string) (OracleSQLText, error) {
	db, task, password, err := c.openOracleTaskSource(ctx, id)
	if err != nil {
		return OracleSQLText{}, err
	}
	defer db.Close()
	user := strings.ToUpper(strings.TrimSpace(task.Source.User))
	appliers := oracleTaskModules(task.ID)
	text, err := readOracleSQLText(ctx, db, true, appliers, user, sqlID)
	if err != nil && ctx.Err() == nil && err != sql.ErrNoRows {
		text, err = readOracleSQLText(ctx, db, false, appliers, user, sqlID)
	}
	if err == sql.ErrNoRows {
		return OracleSQLText{}, fmt.Errorf("SQL %s 已不在源库共享池中，或既不属于本任务也不在源库用户 %s 的当前会话中", sqlID, user)
	}
	if err != nil {
		return OracleSQLText{}, redactDBError(oracleSlowSQLGrantError(err, user), password)
	}
	return text, nil
}

func readOracleSQLText(ctx context.Context, db *sql.DB, global bool, appliers []string, user, sqlID string) (OracleSQLText, error) {
	var text strings.Builder
	var length int64
	for offset := int64(0); ; offset += oracleSQLTextChunks * oracleSQLTextChunkChars {
		query, args := oracleSQLTextQuery(global, appliers, user, sqlID, offset)
		var pageLength int64
		pieces := make([]sql.NullString, oracleSQLTextChunks)
		dest := []any{&pageLength}
		for i := range pieces {
			dest = append(dest, &pieces[i])
		}
		if err := db.QueryRowContext(ctx, query, args...).Scan(dest...); err != nil {
			return OracleSQLText{}, err
		}
		if offset == 0 {
			length = pageLength
		} else if pageLength != length {
			return OracleSQLText{}, fmt.Errorf("SQL %s 全文长度发生变化，请重新展开读取", sqlID)
		}
		for i, piece := range pieces {
			if offset+int64(i*oracleSQLTextChunkChars) >= length {
				break
			}
			if !piece.Valid || piece.String == "" {
				return OracleSQLText{}, fmt.Errorf("SQL %s 全文读取不完整，请重新展开读取", sqlID)
			}
			text.WriteString(piece.String)
		}
		if offset+oracleSQLTextChunks*oracleSQLTextChunkChars >= length {
			return OracleSQLText{SQLID: sqlID, Text: text.String(), Length: length}, nil
		}
	}
}

func oracleSlowSQLGrantError(err error, user string) error {
	text := err.Error()
	if strings.Contains(text, "ORA-00942") || strings.Contains(text, "ORA-01031") {
		return fmt.Errorf("源库用户 %s 无权读取 SQL 统计视图，请 DBA 执行：GRANT SELECT ON SYS.GV_$SQL TO %s; "+
			"GRANT SELECT ON SYS.GV_$SESSION TO %s;（或授予 SELECT ANY DICTIONARY）", user, user, user)
	}
	return err
}

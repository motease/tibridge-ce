// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Opt in only on dedicated test instances. Creates a random TiDB schema and
// Oracle owner, a private Web instance and one changefeed, all removed on exit.
func TestIncrementalRollbackLive(t *testing.T) {
	raw := os.Getenv("TIBRIDGE_ROLLBACK_LIVE")
	if raw == "" {
		t.Skip("requires a TiDB + PD + TiCDC and an Oracle fixture")
	}
	var cfg struct {
		TiDB, Oracle         Endpoint
		CDC, PD, Web, Binary string
		Forward              bool
	}
	if json.Unmarshal([]byte(raw), &cfg) != nil || cfg.Web == "" || cfg.Binary == "" || cfg.CDC == "" || cfg.PD == "" {
		t.Fatal("invalid live fixture config")
	}
	secure := func(s string) string { return RedactPublicText(s, cfg.Oracle.Password, cfg.TiDB.Password) }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(secure(err.Error()))
		}
	}
	token := make([]byte, 6)
	_, err := rand.Read(token)
	must(err)
	name := "ib" + hex.EncodeToString(token)
	schema := strings.ToUpper(name)
	ora := schema + ".ORDERS"
	src := name + ".orders"
	ctx := context.Background()
	in, err := openNativeTaskDB(ctx, cfg.TiDB, "UTC", 30*time.Second)
	must(err)
	defer in.Close()
	out, err := openDB(ctx, "oracle", cfg.Oracle)
	must(err)
	defer out.Close()
	sqlRun := func(db *sql.DB, q string) { t.Helper(); _, err := db.Exec(q); must(err) }
	clean := func(db *sql.DB, q string) {
		if _, err := db.Exec(q); err != nil {
			t.Errorf("fixture cleanup %s failed: %s", name, secure(err.Error()))
		}
	}
	t.Log("isolated fixture", name)
	sqlRun(in, "CREATE DATABASE "+name)
	defer clean(in, "DROP DATABASE "+name)
	if cfg.Forward {
		defer func() {
			task := Task{ID: name + "f", Engine: "oracle", TargetEngine: "tidb", Objects: []Object{{Kind: "table", Source: ora, TargetSchema: name, TargetTable: "orders"}}}
			if err := deleteTaskCheckpoints(ctx, in, task); err != nil {
				t.Error(secure(err.Error()))
			}
			for _, q := range []string{
				"DELETE FROM tidb_cdc.external_source_incarnation WHERE applier_name = ? AND source_id = 'oracle:" + task.ID + ":table'",
				"DELETE FROM tidb_cdc.external_source_write_counters WHERE applier_name = ?",
			} {
				if _, err := in.Exec(q, task.ID+"_table"); err != nil && !missingStateTable(err) {
					t.Error(secure(err.Error()))
				}
			}
		}()
	}
	sqlRun(out, "CREATE USER "+schema+" IDENTIFIED BY \"CeX9"+name+"\" DEFAULT TABLESPACE USERS QUOTA 10M ON USERS ACCOUNT LOCK")
	defer clean(out, "DROP USER "+schema+" CASCADE")
	idType := "NUMBER(19,0)"
	if cfg.Forward {
		idType = "NUMBER(10,0)"
	}
	sqlRun(out, "CREATE TABLE "+ora+" (ID "+idType+" PRIMARY KEY, AMOUNT NUMBER(18,4) NOT NULL, NOTE VARCHAR2(64 CHAR) NOT NULL)")
	sqlRun(out, "CREATE SEQUENCE "+schema+".ORDER_SEQ START WITH 5 INCREMENT BY 1 NOCACHE NOCYCLE")
	keyType := "BIGINT"
	if cfg.Forward {
		keyType = "DECIMAL(10,0)"
	}
	sqlRun(in, "CREATE TABLE "+src+" (id "+keyType+" PRIMARY KEY, amount DECIMAL(18,4) NOT NULL, note VARCHAR(64) NOT NULL)")
	for _, values := range []string{"(1,11.1234,'baseline')", "(2,12,'old')", "(4,40,'remove')"} {
		sqlRun(out, "INSERT INTO "+ora+" VALUES"+values)
		sqlRun(in, "INSERT INTO "+src+" VALUES"+values)
	}
	var objectID, initialSCN int64
	must(out.QueryRow("SELECT DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OWNER='" + schema + "' AND OBJECT_NAME='ORDERS' AND OBJECT_TYPE='TABLE'").Scan(&objectID))
	must(out.QueryRow("SELECT ORA_ROWSCN FROM " + ora + " WHERE ID=1").Scan(&initialSCN))
	dir := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	addr := listener.Addr().String()
	listener.Close()
	pw := "Test." + name + "C9!"
	cmd := exec.Command(cfg.Web, "-addr", addr, "-disable-captcha", "-db-driver", "sqlite", "-db-dsn", filepath.Join(dir, "web.db"), "-ui-dir", filepath.Join(dir, "no-ui"))
	cmd.Dir = dir
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "TIBRIDGE_ROLLBACK_LIVE=") && !strings.HasPrefix(kv, "DBNGINX_WEB_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "DBNGINX_WEB_INITIAL_ADMIN_USERNAME=admin", "DBNGINX_WEB_INITIAL_ADMIN_PASSWORD="+pw, "DBNGINX_WEB_TICDC_BINARY="+cfg.Binary, "DBNGINX_WEB_TICDC_DATA_DIR="+filepath.Join(dir, "data"))
	var logs bytes.Buffer
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	must(cmd.Start())
	defer func() {
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(35 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		if t.Failed() {
			s := secure(strings.ReplaceAll(logs.String(), pw, "***"))
			if len(s) > 1300 {
				s = s[len(s)-1300:]
			}
			t.Log(s)
		}
	}()
	base := "http://" + addr
	client := http.Client{Timeout: 165 * time.Second}
	var auth string
	call := func(method, path string, v, output any) error {
		var b []byte
		if v != nil {
			b, _ = json.Marshal(v)
		}
		req, err := http.NewRequest(method, base+path, bytes.NewReader(b))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if auth != "" {
			req.Header.Set("Authorization", "Bearer "+auth)
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode >= 300 {
			return fmt.Errorf("%s: HTTP %v %.1200s", path, resp.StatusCode, data)
		}
		if output != nil {
			return json.Unmarshal(data, output)
		}
		return nil
	}
	until := func(label string, secs int, check func() bool) {
		t.Helper()
		end := time.Now().Add(time.Duration(secs) * time.Second)
		for time.Now().Before(end) {
			if check() {
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatalf("timeout: %s", label)
	}
	until("ready", 60, func() bool { return call("GET", "/api/ready", nil, nil) == nil })
	var login struct{ Token string }
	must(call("POST", "/api/auth/login", map[string]string{"username": "admin", "password": pw}, &login))
	auth = login.Token
	const tasks = "/api/ticdc/tasks"
	const resolve = "/api/ticdc/incremental/resolve"
	path := tasks + "/" + name
	task := Task{ID: name, Name: name, Engine: "tidb", TargetEngine: "oracle", Source: cfg.TiDB, Target: cfg.Oracle, TiDBCDCAddress: cfg.CDC, TiDBPDAddress: cfg.PD, TiDBTimeZone: "UTC", TargetTableMode: "existing", CaptureMode: "log", Objects: []Object{{Kind: "table", Source: src, TargetSchema: schema, TargetTable: "ORDERS"}}, Incremental: &IncrementalStart{Mode: "current"}}
	latest := func(p string) Task {
		var v Task
		must(call("GET", p, nil, &v))
		if v.State == "failed" || v.Error != "" {
			t.Fatalf("task %s: %s %s", p, v.State, secure(v.Error))
		}
		return v
	}
	pause := func(p string) {
		start := time.Now()
		must(call("POST", p+"/pause", nil, nil))
		until("pause", 130, func() bool { return latest(p).State == "paused" })
		v := latest(p)
		if v.StopResult == nil || v.StopResult.CheckpointStatus != "confirmed" {
			t.Fatalf("unconfirmed stop %+v", v.StopResult)
		}
		t.Logf("pause %s in %v, %s, checkpoints %+v", p, time.Since(start), v.StopResult.Method, v.StopResult.Points)
	}
	var preview IncrementalStart
	fwd := path + "f"
	if cfg.Forward {
		sqlRun(out, "ALTER TABLE "+ora+" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
		forward := Task{ID: name + "f", Name: name + "f", Engine: "oracle", TargetEngine: "tidb", Source: cfg.Oracle, Target: cfg.TiDB, TargetTableMode: "existing", CaptureMode: "log", Objects: []Object{{Kind: "table", Source: ora, TargetSchema: name, TargetTable: "orders"}}, Incremental: &IncrementalStart{Mode: "current", BaselineConfirmed: true}}
		must(call("POST", tasks, forward, nil))
		must(call("POST", fwd+"/start", nil, nil))
		task.ReverseOf = forward.ID
		if call("POST", resolve, task, &preview) == nil {
			t.Fatal("reverse allowed during forward capture")
		}
		sqlRun(out, "INSERT INTO "+ora+" VALUES(0,1,'forward')")
		until("forward DML", 210, func() bool {
			latest(fwd)
			var n int
			must(in.QueryRow("SELECT COUNT(*) FROM " + src + " WHERE id=0").Scan(&n))
			return n == 1
		})
		pause(fwd)
	}
	must(call("POST", resolve, task, &preview))
	ts, err := parseTSO(preview.Resolved)
	must(err)
	when := time.UnixMilli(int64(ts >> 18)).UTC().Format("2006-01-02 15:04:05.000")
	probe := task
	probe.ReverseOf = ""
	probe.Incremental = &IncrementalStart{Mode: "time", Time: when, Zone: "UTC"}
	var timed IncrementalStart
	must(call("POST", resolve, probe, &timed))
	if timed.Resolved != strconv.FormatUint(ts>>18<<18, 10) {
		t.Fatal("time did not resolve to start of requested millisecond")
	}
	task.Incremental = &IncrementalStart{Mode: "position", Position: preview.Resolved}
	must(call("POST", resolve, task, &preview))
	if preview.Resolved != task.Incremental.Position || preview.Proof == "" {
		t.Fatal("preview changed native TSO")
	}
	t.Log("time/native TSO", when, timed.Resolved, preview.Resolved)
	if !cfg.Forward {
		preview = timed
		ts, err = parseTSO(preview.Resolved)
		must(err)
	}
	task.Incremental = &preview
	if call("POST", tasks, task, nil) == nil {
		t.Fatal("missing baseline confirmation accepted")
	}
	preview.BaselineConfirmed = true
	var created Task
	must(call("POST", tasks, task, &created))
	if created.Incremental == nil || created.Incremental.Resolved != preview.Resolved || created.TiDBChangefeedID == "" {
		t.Fatal("persisted start differs")
	}
	cdc := newNativeHTTP(cfg.CDC)
	feedID := created.TiDBChangefeedID
	if _, err := cdc.feed(ctx, feedID); !errors.Is(err, errNativeMissing) {
		t.Fatal("feed not known to be absent")
	}
	defer func() {
		if !t.Failed() {
			return
		}
		_ = call("POST", path+"/pause", nil, nil)
		if f, err := cdc.feed(ctx, feedID); err == nil && f.StartTS == ts && f.ID == feedID {
			if err = cdc.request(ctx, "DELETE", "/api/v2/changefeeds/"+feedID, nil, nil); err != nil {
				t.Error("clean up isolated feed", feedID, secure(err.Error()))
			}
		}
	}()
	var originalRow string
	must(out.QueryRow("SELECT ROWIDTOCHAR(ROWID) FROM " + ora + " WHERE ID=1").Scan(&originalRow))
	sqlRun(in, "INSERT INTO "+src+" VALUES (3,33.4567,'new')")
	sqlRun(in, "UPDATE "+src+" SET note='changed' WHERE id=2")
	sqlRun(in, "DELETE FROM "+src+" WHERE id=4")
	must(call("POST", path+"/start", nil, nil))
	if cfg.Forward {
		if e := call("POST", fwd+"/resume", nil, nil); e == nil || !strings.Contains(e.Error(), "正反向") {
			t.Fatalf("forward resume guard: %v", e)
		}
	}
	readRows := func() string {
		rows, err := out.Query("SELECT ID,NOTE FROM " + ora + " ORDER BY ID")
		must(err)
		defer rows.Close()
		var s string
		for rows.Next() {
			var n int
			var note string
			must(rows.Scan(&n, &note))
			s += fmt.Sprintf("%d=%s ", n, note)
		}
		must(rows.Err())
		return s
	}
	expected := "1=baseline 2=changed 3=new "
	if cfg.Forward {
		expected = "0=forward " + expected
	}
	until("reverse insert, update, delete", 150, func() bool { latest(path); return readRows() == expected })
	f, err := cdc.feed(ctx, feedID)
	must(err)
	if f.StartTS != ts {
		t.Fatal("changefeed start changed")
	}
	t.Log("DML applied", readRows(), "feed", feedID, "start", f.StartTS)
	pause(path)
	sqlRun(in, "INSERT INTO "+src+" VALUES (5,5,'resumed')")
	stop, err := nativeBootstrapStartTS(ctx, in)
	must(err)
	if readRows() != expected {
		t.Fatal("Oracle mutated while paused")
	}
	must(call("POST", path+"/resume", nil, nil))
	if cfg.Forward {
		var fence RollbackReport
		until("capture stop TSO", 60, func() bool {
			latest(path)
			err = call("POST", path+"/rollback-check", RollbackRequest{CaptureFence: true, WritesIsolated: true}, &fence)
			return err == nil
		})
		stop, err = parseTSO(fence.StopTS)
		must(err)
		t.Log("captured write fence", stop)
	}
	nativeDir := filepath.Join(dir, "data", name)
	until("resume and checkpoint", 120, func() bool {
		latest(path)
		f, err = cdc.feed(ctx, feedID)
		state, readErr := readNativeState(filepath.Join(nativeDir, "tidb-native.json"))
		return err == nil && readErr == nil && state.IncrementalBound && f.CheckpointTS >= stop && readRows() == expected+"5=resumed "
	})
	pause(path)
	state, err := readNativeState(filepath.Join(nativeDir, "tidb-native.json"))
	must(err)
	if !state.IncrementalBound || state.Complete || state.SnapshotTS != 0 || state.StartTS != ts || state.Generation == nil || *state.Generation != f.Generation {
		t.Fatal("unexpected snapshot state or changefeed generation")
	}
	intent, err := bootstrapCreateAttempted(nativeDir, &state, created)
	must(err)
	if !intent {
		t.Fatal("missing incremental handoff")
	}
	t.Logf("verified %s start %d, snapshot TSO %d, same changefeed generation on resume", preview.Mode, ts, state.SnapshotTS)
	var finalID int64
	var finalRow string
	must(out.QueryRow("SELECT DATA_OBJECT_ID FROM ALL_OBJECTS WHERE OWNER='" + schema + "' AND OBJECT_NAME='ORDERS' AND OBJECT_TYPE='TABLE'").Scan(&finalID))
	must(out.QueryRow("SELECT ROWIDTOCHAR(ROWID) FROM " + ora + " WHERE ID=1 AND AMOUNT=11.1234").Scan(&finalRow))
	if finalID != objectID || originalRow != finalRow {
		t.Fatal("baseline object or row changed")
	}
	t.Log("same Oracle DATA_OBJECT_ID / baseline ROWID", objectID, finalRow, "initial block SCN", initialSCN, "final", readRows())

	if cfg.Forward {
		time.Sleep(1500 * time.Millisecond)
		must(call("POST", path+"/compare", nil, nil))
		until("full compare", 100, func() bool {
			v := latest(path)
			if v.Compare == "failed" || v.Compare == "different" {
				t.Fatal("compare", v.Compare)
			}
			return v.Compare == "equal"
		})
		check := RollbackRequest{StopTS: strconv.FormatUint(stop, 10), WritesIsolated: true, ExternalVerified: true, AllocatorsReviewed: true, Bindings: []RollbackBinding{{Table: ora, Column: "ID", Sequence: schema + ".ORDER_SEQ"}}}
		var report RollbackReport
		must(call("POST", path+"/rollback-check", check, &report))
		var guarded bool
		for _, item := range report.Checks {
			if item.Status == "blocked" && strings.Contains(item.Name, "序列") {
				guarded = true
			}
		}
		if report.Ready || !guarded {
			t.Fatalf("expected sequence block: %+v", report.Checks)
		}
		var next int
		must(out.QueryRow("SELECT " + schema + ".ORDER_SEQ.NEXTVAL FROM DUAL").Scan(&next))
		if next != 5 {
			t.Fatal("report consumed a sequence number")
		}
		must(call("POST", path+"/rollback-check", check, &report))
		if !report.Ready {
			t.Fatalf("not ready after fixture sequence moved: %+v", report.Checks)
		}
		t.Log("sequence 5 blocked; 6 ready after independent test advance; full compare equal")
	}
	must(call("DELETE", path, nil, nil))
	if _, err := cdc.feed(ctx, feedID); !errors.Is(err, errNativeMissing) {
		t.Error("failed to remove test changefeed", feedID)
	}
	if cfg.Forward {
		must(call("DELETE", fwd, nil, nil))
	}
}

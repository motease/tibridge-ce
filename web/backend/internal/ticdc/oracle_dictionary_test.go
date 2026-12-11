// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func dictionaryTask(id string) Task {
	task := newTestTask(id)
	task.Engine = "oracle"
	task.Source = Endpoint{Address: "127.0.0.1:1521", Service: "FREE", PDB: "FREEPDB1", User: "C##CAPTURE", Password: "fixture-password"}
	task.TargetTableMode = TargetTableModeExisting
	task.Objects = task.Objects[:1]
	task.Objects[0].Source = "FREEPDB1.APP.T"
	return task
}

func dictionaryRunner(t *testing.T, s *store, help string) *runner {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cdc")
	script := "#!/bin/sh\nif [ \"$4\" = \"--help\" ]; then\n" + help + "\nexit 0\nfi\n" +
		"trap 'exit 0' INT TERM\nwhile :; do sleep 0.1; done\n"
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	r := newRunner(s, path)
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	r.preflightTask = func(context.Context, Task) (Preflight, error) { return Preflight{}, nil }
	t.Cleanup(r.shutdownAll)
	return r
}

func checkDictionaryWorker(t *testing.T, r *runner, id string, managed bool) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	cmd := r.processes[id]["table"]
	if cmd == nil {
		t.Fatal("ordinary Oracle worker missing")
	}
	if got := slices.Contains(cmd.Args, "--"+oracleDictionaryFlag); got != managed {
		t.Fatalf("managed flag = %t, want %t", got, managed)
	}
	if got := slices.Contains(cmd.Args, "--logminer-dictionary"); got == managed {
		t.Fatalf("legacy dictionary flag = %t, managed = %t", got, managed)
	}
	scheme := "mysql://"
	if managed {
		scheme = "tidb://"
	}
	if !slices.ContainsFunc(cmd.Env, func(item string) bool { return strings.HasPrefix(item, sinkEnv("oracle")+"="+scheme) }) {
		t.Fatalf("Oracle worker missing %s target scheme", scheme)
	}
	if managed && (slices.Contains(cmd.Args, "--runtime-policy-file") || slices.Contains(cmd.Args, "--self-heal-mode")) {
		t.Fatal("managed worker received live policy or self-heal flags")
	}
}

const dictionaryHelp = "printf '%s\\n' '  -oracle-managed-dictionary' '  -runtime-policy-file' '  -runtime-policy-status-file'"

func TestOracleDictionaryLaunchPersistsAcrossRestart(t *testing.T) {
	for _, tc := range []struct {
		name, firstHelp string
		old, managed    bool
	}{
		{name: "new managed", firstHelp: dictionaryHelp, managed: true},
		{name: "new old engine", firstHelp: "printf '%s\\n' '  -oracle-managed-dictionary-preview'"},
		{name: "legacy file", firstHelp: dictionaryHelp, old: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			task := dictionaryTask("dictionary_restart")
			if err := json.Unmarshal([]byte(`{"oracle_dictionary_generation":"managed"}`), &task); err != nil || task.oracleDictionaryGeneration != "" {
				t.Fatal("public JSON set trusted generation")
			}
			if _, err := s.create(task); err != nil {
				t.Fatal(err)
			}
			if tc.old {
				if err := s.update(task.ID, func(t *Task) error { t.oracleDictionaryGeneration = ""; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			first := dictionaryRunner(t, s, tc.firstHelp)
			if err := first.start(task.ID); err != nil {
				t.Fatal(err)
			}
			checkDictionaryWorker(t, first, task.ID, tc.managed)
			current, _ := s.get(task.ID)
			encoded, err := json.Marshal(current)
			if err != nil || bytes.Contains(encoded, []byte("oracle_dictionary_generation")) {
				t.Fatal("public JSON exposed generation state")
			}
			first.shutdownAll()

			reopened, err := newStore(s.dir)
			if err != nil {
				t.Fatal(err)
			}
			if tc.managed {
				without := dictionaryRunner(t, reopened, "true")
				if err := without.startAttempt(task.ID, true); err == nil || !strings.Contains(err.Error(), "持久 Oracle 字典") {
					t.Fatalf("pinned task accepted old engine: %v", err)
				}
			}
			second := dictionaryRunner(t, reopened, dictionaryHelp)
			if tc.managed {
				second.preflightTask = func(context.Context, Task) (Preflight, error) {
					return Preflight{oracleReadOnlyStandby: true}, nil
				}
			}
			if err := second.startAttempt(task.ID, true); err != nil {
				t.Fatal(err)
			}
			checkDictionaryWorker(t, second, task.ID, tc.managed)
		})
	}
}

func TestOracleDictionaryExplicitResync(t *testing.T) {
	s := newTestStore(t)
	task := dictionaryTask("dictionary_resync")
	if _, err := s.createWithBaseline(task, "legacy_origin", false); err != nil {
		t.Fatal(err)
	}
	r := dictionaryRunner(t, s, dictionaryHelp)
	resetFailed := errors.New("reset failed")
	current, _ := s.get(task.ID)
	if err := r.fullResync(context.Background(), task.ID, resyncFingerprint(current), resyncTargets(current), nil, func(context.Context, Task) error { return resetFailed }); !errors.Is(err, resetFailed) {
		t.Fatalf("expected interrupted reset: %v", err)
	}
	current, _ = s.get(task.ID)
	if !current.ResyncPending || current.oracleDictionaryGeneration != "" {
		t.Fatal("incomplete reset allowed a new dictionary generation")
	}
	if err := r.fullResync(context.Background(), task.ID, resyncFingerprint(current), resyncTargets(current), nil, func(context.Context, Task) error { return nil }); err != nil {
		t.Fatal(err)
	}
	checkDictionaryWorker(t, r, task.ID, true)
}

func TestOracleDictionaryAlternatePaths(t *testing.T) {
	task := dictionaryTask("dictionary_scope")
	for name, change := range map[string]func(*Task){
		"isolated": func(t *Task) { t.ObjectFailurePolicy = "isolate" },

		"shared":       func(t *Task) { t.SharedCapture = &SharedCaptureStatus{Mode: sharedModeShared} },
		"watermark":    func(t *Task) { t.CaptureMode = CaptureModeWatermark },
		"snapshot":     func(t *Task) { t.CaptureMode = CaptureModeSnapshot },
		"structure":    func(t *Task) { t.SchemaRecovery = "follow" },
		"repair":       func(t *Task) { t.SelfHealMode = "auto" },
		"SCN":          func(t *Task) { t.SCNSync = &SCNSyncState{} },
		"baseline":     func(t *Task) { t.BaselineSourceTaskID = "origin" },
		"missing PDB":  func(t *Task) { t.Source.PDB = "" },
		"saved policy": func(t *Task) { t.RuntimePolicy = &RuntimePolicyFile{} },
		"user DDL":     func(t *Task) { t.TargetTableDDL = "CREATE TABLE IF NOT EXISTS db.t(id INT PRIMARY KEY)" },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := task
			change(&candidate)
			if newOracleDictionaryGeneration(candidate) != "" {
				t.Fatal("alternate task admitted to new dictionary generation")
			}
			candidate.oracleDictionaryGeneration = oracleDictionaryManaged
			if err := (&runner{}).prepareOracleDictionary(context.Background(), &candidate, false); !errors.Is(err, errOracleDictionaryRecovery) {
				t.Fatalf("managed task changed protocol: %v", err)
			}
		})
	}
}

func TestOracleDictionaryTargetPreparationUsesDDLOnly(t *testing.T) {
	s := newTestStore(t)
	task := dictionaryTask("dictionary_ddl")
	task.TargetTableMode = TargetTableModeAuto
	created, err := s.create(task)
	if err != nil {
		t.Fatal(err)
	}
	created.oracleDictionaryGeneration = ""
	binary := filepath.Join(t.TempDir(), "cdc")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.args\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := newRunner(s, binary).prepareInferredTargetTables(context.Background(), created); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(binary + ".args")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Fields(string(data))
	if !slices.Contains(args, "--prepare-target-tables-only") || slices.Contains(args, "--"+oracleDictionaryFlag) {
		t.Fatalf("DDL preparation touched the capture protocol: %s", args)
	}
}

func TestOracleDictionaryManagedDDLRejectsBeforePausing(t *testing.T) {
	store := newTestStore(t)
	task := dictionaryTask("dictionary_managed_ddl")
	task.TargetTableMode = TargetTableModeAuto
	created, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	r := dictionaryRunner(t, store, dictionaryHelp)
	if err := r.start(created.ID); err != nil {
		t.Fatal(err)
	}
	checkDictionaryWorker(t, r, created.ID, true)
	before, _ := store.get(created.ID)
	if err := r.repairTargetStructure(created.ID); !errors.Is(err, errManagedOracleTargetDDL) {
		t.Fatalf("structural repair failed with unexpected error: %v", err)
	}
	after, _ := store.get(created.ID)
	if after.State != "running" || after.PIDs["table"] == 0 || after.PIDs["table"] != before.PIDs["table"] {
		t.Fatal("structural repair changed the active worker")
	}
	r.shutdownAll()
	if err := r.applyTargetTables(context.Background(), created.ID); !errors.Is(err, errManagedOracleTargetDDL) {
		t.Fatalf("explicit target preparation failed with unexpected error: %v", err)
	}
	config := TargetTableConfig{Mode: TargetTableModeManaged, DDL: "CREATE TABLE db.t (id INT PRIMARY KEY)"}
	if _, err := r.updateTargetTables(created.ID, config); !errors.Is(err, errOracleDictionaryRecovery) {
		t.Fatalf("saved a target preparation mode that would prevent resume: %v", err)
	}
	saved, _ := store.get(created.ID)
	if saved.TargetTableMode != TargetTableModeAuto || saved.TargetTableDDL != "" {
		t.Fatalf("failed save changed target preparation: %s, %q", saved.TargetTableMode, saved.TargetTableDDL)
	}
}

type oracleStandbyTestConnector struct {
	driver.Connector
	conn *oracleStandbyTestConn
}

func (c oracleStandbyTestConnector) Connect(context.Context) (driver.Conn, error) { return c.conn, nil }

type oracleStandbyTestConn struct {
	driver.Conn
	t      *testing.T
	values []driver.Value
	err    error
}

func (c *oracleStandbyTestConn) Close() error { return nil }

func (c *oracleStandbyTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.Contains(query, "p.NAME = SYS_CONTEXT('USERENV','CON_NAME')") ||
		!strings.Contains(query, "p.CON_ID = TO_NUMBER(SYS_CONTEXT('USERENV','CON_ID'))") ||
		len(args) != 1 || args[0].Value != "FREEPDB1" {
		c.t.Error("role metadata was not bound to the configured PDB in this session")
	}
	if c.err != nil {
		return nil, c.err
	}
	return &oracleStandbyTestRows{values: c.values}, nil
}

type oracleStandbyTestRows struct{ values []driver.Value }

func (*oracleStandbyTestRows) Columns() []string { return []string{"role", "cdb_mode", "pdb_mode"} }
func (*oracleStandbyTestRows) Close() error      { return nil }

func (r *oracleStandbyTestRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(dest, r.values)
	r.values = nil
	return nil
}

func TestOracleDictionaryReadOnlyStandbyProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values []driver.Value
		err    error
		proved bool
	}{
		{name: "physical read only", values: []driver.Value{"PHYSICAL STANDBY", "READ ONLY", "READ ONLY"}, proved: true},
		{name: "physical applying", values: []driver.Value{"PHYSICAL STANDBY", "READ ONLY WITH APPLY", "READ ONLY"}, proved: true},
		{name: "writable primary", values: []driver.Value{"PRIMARY", "READ WRITE", "READ WRITE"}},
		{name: "read-only primary", values: []driver.Value{"PRIMARY", "READ ONLY", "READ ONLY"}},
		{name: "wrong PDB mode", values: []driver.Value{"PHYSICAL STANDBY", "READ ONLY", "MOUNTED"}},
		{name: "unknown", values: []driver.Value{"", "READ ONLY", "READ ONLY"}},
		{name: "no matching PDB"},
		{name: "permission denied", err: errors.New("fixture permission denied")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := sql.OpenDB(oracleStandbyTestConnector{conn: &oracleStandbyTestConn{t: t, values: tc.values, err: tc.err}})
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if got := oracleReadOnlyPhysicalStandby(context.Background(), conn, "freepdb1"); got != tc.proved {
				t.Fatalf("proved physical read-only standby = %t, want %t", got, tc.proved)
			}
		})
	}
}

func TestOracleDictionaryStandbyLaunchAndRestart(t *testing.T) {
	var payload Preflight
	if err := json.Unmarshal([]byte(`{"oracleReadOnlyStandby":true,"oracle_read_only_standby":true}`), &payload); err != nil || payload.oracleReadOnlyStandby {
		t.Fatal("public preflight payload injected a standby verdict")
	}
	proof := Preflight{oracleReadOnlyStandby: true}
	encoded, err := json.Marshal(proof)
	if err != nil || bytes.Contains(bytes.ToLower(encoded), []byte("standby")) {
		t.Fatal("public preflight payload included the standby verdict")
	}
	store := newTestStore(t)
	created, err := store.create(dictionaryTask("dictionary_standby"))
	if err != nil {
		t.Fatal(err)
	}
	if oracleDictionaryNeedsStandbyProof(created) == CommunityEdition {
		t.Fatal("standby probe must only run in EE")
	}
	first := dictionaryRunner(t, store, dictionaryHelp)
	first.preflightTask = func(context.Context, Task) (Preflight, error) { return proof, nil }
	if err := first.start(created.ID); err != nil {
		t.Fatal(err)
	}
	checkDictionaryWorker(t, first, created.ID, CommunityEdition)
	first.shutdownAll()
	store, err = newStore(store.dir)
	if err != nil {
		t.Fatal(err)
	}
	current, _ := store.get(created.ID)
	want := oracleDictionaryStandby
	if CommunityEdition {
		want = oracleDictionaryManaged
	}
	if current.oracleDictionaryGeneration != want {
		t.Fatalf("persisted launch mode = %q, want %q", current.oracleDictionaryGeneration, want)
	}
	second := dictionaryRunner(t, store, dictionaryHelp)
	if !CommunityEdition {
		if err := second.startAttempt(created.ID, true); err == nil || !strings.Contains(err.Error(), "无法确认源仍为只读物理备库") {
			t.Fatalf("EE restarted without fresh standby proof: %v", err)
		}
	}
	second.preflightTask = first.preflightTask
	if err := second.startAttempt(created.ID, true); err != nil {
		t.Fatal(err)
	}
	checkDictionaryWorker(t, second, created.ID, CommunityEdition)
}

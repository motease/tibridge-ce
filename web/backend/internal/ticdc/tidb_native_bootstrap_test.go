// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"go.etcd.io/bbolt"
)

func nativeBootstrapTestTask() Task {
	return Task{
		Engine: "tidb", TargetEngine: "postgres", TargetTableMode: TargetTableModeExisting,
		TiDBCDCAddress: "http://cdc.test:8300", TiDBChangefeedID: "web-test",
		Source:  Endpoint{Address: "source.test:4000", User: "snapshot"},
		Target:  Endpoint{Address: "target.test:5432", User: "replicator", Database: "sales"},
		Objects: []Object{{Kind: "table", Source: "sales.orders", TargetSchema: "public", TargetTable: "orders"}},
	}
}

func TestNativeBootstrapRouteAndGeneration(t *testing.T) {
	task := nativeBootstrapTestTask()
	if err := validateTiDBSourceTask(task); err != nil {
		t.Fatal(err)
	}
	var feed nativeFeed
	if err := json.Unmarshal([]byte(`{
		"id":"web-test","upstream_id":321,"start_ts":412,"checkpoint_ts":514,
		"gid":{"low":14,"high":15},
		"sink_uri":"postgres://replicator:masked@target.test:5432/sales?time-zone=UTC",
		"config":{"filter":{"rules":["sales.orders"]},"sink":{"dispatchers":[
			{"matcher":["sales.orders"],"target-schema":"public","target-table":"orders"}
		]}}
	}`), &feed); err != nil {
		t.Fatal(err)
	}
	state := nativeState{
		FeedID: task.TiDBChangefeedID, Fingerprint: nativeFingerprint(task), ClusterID: 321, StartTS: 412,
	}
	if !nativeBootstrapFeedMatches(feed, state, task) || nativeFeedMatches(feed, state, task) {
		t.Fatal("bootstrap match alone must not grant Web lifecycle ownership")
	}
	state.Complete, state.Generation = true, &nativeGeneration{Low: 14, High: 15}
	if !nativeFeedMatches(feed, state, task) {
		t.Fatal("confirmed feed was rejected")
	}
	feed.Generation.Low = 16
	if nativeFeedMatches(feed, state, task) {
		t.Fatal("a recreated feed must not inherit ownership")
	}
	feed.Generation.Low = 14
	feed.Config.Sink.Dispatchers[0].TargetSchema = "other"
	if nativeFeedMatches(feed, state, task) {
		t.Fatal("a changed target route must not inherit ownership")
	}
}

func TestNativeBootstrapReadsTSOInTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT @@tidb_current_ts").WillReturnRows(sqlmock.NewRows([]string{"tso"}).AddRow(uint64(412)))
	mock.ExpectRollback()
	if got, err := nativeBootstrapStartTS(context.Background(), db); err != nil || got != 412 {
		t.Fatalf("TSO = %d, err = %v", got, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeBootstrapMySQLUsesAllowedURLOptions(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.TargetEngine, task.Target.Address, task.Target.Database = "mysql", "target.test:3306", ""
	sink := nativeBootstrapSinkURL(task, "target-test-secret")
	if sink.Scheme != "mysql" || sink.Host != task.Target.Address ||
		sink.Query().Has("worker-count") || sink.Query().Has("max-txn-row") || sink.Query().Get("time-zone") != "UTC" {
		t.Fatalf("unexpected MySQL bootstrap URI shape: %s", sink.Redacted())
	}
	if value, ok := sink.User.Password(); !ok || value != "target-test-secret" {
		t.Fatal("target credential not provided to child")
	}
}

func TestNativeBootstrapChildHandoffAndRedaction(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.SnapshotConcurrency = 4
	dir := t.TempDir()
	binary := filepath.Join(dir, "engine")
	t.Setenv("TIBRIDGE_TEST_BOOTSTRAP_DIR", dir)
	script := `#!/bin/sh
set -eu
workers=missing
while [ "$#" -gt 0 ]; do
  case "$1" in
    --snapshot-concurrency) workers="$2"; shift ;;
    --target-uri-file) target="$2"; shift ;;
    --source-password-file) source="$2"; shift ;;
    --start-ts) test "$2" = 412; shift ;;
    --state-file) test "$2" = "$TIBRIDGE_TEST_BOOTSTRAP_DIR/tidb-native-bootstrap.db"; shift ;;
    *source-test-secret*|*target-test-secret*) exit 77 ;;
  esac
  shift
done
test "$workers" = 4
test "$(cat "$source")" = source-test-secret
test "$(ls -l "$target" | cut -c1-10)" = "-rw-r-----"
grep -q 'postgres://replicator:target-test-secret@target.test:5432/sales' "$target"
printf '%s' "$target" > "$TIBRIDGE_TEST_BOOTSTRAP_DIR/uri-path"
if [ -e "$TIBRIDGE_TEST_BOOTSTRAP_DIR/fail" ]; then
  printf 'failure: %s source-test-secret\n' "$(cat "$target")" >&2
  exit 1
fi
printf '%s\n' '{"source_cluster_id":321,"keyspace":"default","start_ts":412,"changefeed":"web-test","routes":[{"source":"sales.orders","target_schema":"public","target_table":"orders"}]}'
`
	for name, content := range map[string]string{"engine": script, "source.pwd": "source-test-secret"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0700); err != nil {
			t.Fatal(err)
		}
	}
	state := nativeState{FeedID: task.TiDBChangefeedID, ClusterID: 321, StartTS: 412}
	run := func() error {
		return executeNativeBootstrap(context.Background(), task, dir, binary, "http://pd.test:2379", "source-test-secret", "target-test-secret", state)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	uriPath, err := os.ReadFile(filepath.Join(dir, "uri-path"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(string(uriPath)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary sink credentials left on disk: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "fail"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(); err == nil || strings.Contains(err.Error(), "test-secret") || !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("expected redacted error, got %v", err)
	}
}

func TestNativeParallelSnapshot(t *testing.T) {
	for _, targetEngine := range []string{"tidb", "postgres"} {
		t.Run(targetEngine, func(t *testing.T) {
			task := newTestTask("native_parallel")
			task.Engine, task.TargetEngine = "tidb", targetEngine
			task.TiDBCDCAddress = "http://cdc.test:8300"
			task.Objects = task.Objects[:1]
			task.Target.Database = "db"
			task.SnapshotConcurrency = 8
			store := newTestStore(t)
			created, err := store.create(task)
			if err != nil {
				t.Fatal(err)
			}
			n := 4
			updated, err := newRunner(store, "/unused-cdc").updateSnapshotSpeed(created.ID, SnapshotSpeedConfig{Speed: created.SnapshotSpeed, Concurrency: &n})
			if err != nil || updated.SnapshotConcurrency != 4 || nativeFingerprint(updated) != nativeFingerprint(created) {
				t.Fatalf("change readers on saved TiDB task: %v, concurrency=%d", err, updated.SnapshotConcurrency)
			}
		})
	}
	source, reads, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	target, writes, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	reads.MatchExpectationsInOrder(false)
	writes.MatchExpectationsInOrder(false)
	task := Task{SnapshotConcurrency: 2, SnapshotSpeed: "high"}
	for range task.SnapshotConcurrency {
		reads.ExpectExec("SET SESSION tidb_snapshot='412'").WillReturnResult(sqlmock.NewResult(0, 0))
	}
	for _, name := range []string{"orders", "items", "customers"} {
		task.Objects = append(task.Objects, Object{Source: "app." + name, TargetSchema: "app", TargetTable: name})
		reads.ExpectQuery("SELECT s.INDEX_NAME").WithArgs("app", name, "app", name).
			WillReturnRows(sqlmock.NewRows([]string{"INDEX_NAME", "COLUMN_NAME"}).AddRow("PRIMARY", "id"))
		reads.ExpectQuery("SELECT COLUMN_NAME").WithArgs("app", name).
			WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME"}).AddRow("id"))
		reads.ExpectQuery("SELECT .* FROM .*" + name + ".* ORDER BY .* LIMIT 256").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(7))
		writes.ExpectExec("REPLACE INTO .*" + name).WithArgs(int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	total, err := copyNativeTables(context.Background(), source, target, task, "", 412)
	if err != nil || total != 3 {
		t.Fatalf("copied %d rows: %v", total, err)
	}
	if err := reads.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if err := writes.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeTiDBRecoveryTargetCluster(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.TargetEngine = "tidb"
	path := filepath.Join(t.TempDir(), "tidb-native.json")
	fresh, err := tiDBTargetState(path, task, 11, 22)
	if err != nil || fresh.TargetClusterID != 22 || fresh.ClusterID != 11 {
		t.Fatalf("initial cluster binding: %+v, %v", fresh, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("preflight created recovery state: %v", err)
	}
	feed := nativeFeed{ID: fresh.FeedID, UpstreamID: 11, StartTS: 123, SinkURI: targetSinkURL(task).String()}
	feed.Config.Filter.Rules = nativeRules(task)
	if nativeFeedMatches(feed, fresh, task) {
		t.Fatal("fresh binding adopted an existing remote feed")
	}
	fresh.Prepared[task.Objects[0].Source] = true
	if !nativeFeedMatches(feed, fresh, task) {
		t.Fatal("prepared snapshot could not accept the TiCDC-selected start TSO")
	}
	for _, complete := range []bool{false, true} {
		fresh.StartTS, fresh.SnapshotTS, fresh.Complete = 100, 200, complete
		if err := writeNativeState(path, fresh); err != nil {
			t.Fatal(err)
		}
		if got, err := tiDBTargetState(path, task, 11, 22); err != nil || got.SnapshotTS != 200 || got.Complete != complete {
			t.Fatalf("matching cluster failed recovery: %+v, %v", got, err)
		}
		for _, pair := range [][2]uint64{{11, 33}, {11, 11}, {10, 22}, {11, 0}} {
			if _, err := tiDBTargetState(path, task, pair[0], pair[1]); err == nil {
				t.Errorf("accepted recovery with clusters %v", pair)
			}
		}
	}
	fresh.TargetClusterID = 0
	if err := writeNativeState(path, fresh); err != nil {
		t.Fatal(err)
	}
	if _, err := tiDBTargetState(path, task, 11, 22); err == nil || !strings.Contains(err.Error(), "重新全量") {
		t.Fatalf("legacy checkpoint needs explicit recovery: %v", err)
	}
	if got, err := readNativeState(path); err != nil || got.TargetClusterID != 0 {
		t.Fatalf("legacy binding was rewritten: %+v, %v", got, err)
	}
}

func TestNativeBootstrapPauseHandoff(t *testing.T) {
	for _, tc := range []struct {
		name, gid                                 string
		attempted, delayed, changedRoute, success bool
	}{
		{name: "engine has not attempted creation"},
		{name: "create returned before Engine saved GID", attempted: true, delayed: true, success: true},
		{name: "Engine saved GID before handoff", attempted: true, gid: "0e000000000000000f00000000000000", success: true},
		{name: "foreign generation", attempted: true, gid: "10000000000000000f00000000000000"},
		{name: "different routing", attempted: true, changedRoute: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			task := nativeBootstrapTestTask()
			task.TiDBChangefeedID = nativeFeedID(filepath.Join(dir, "task.json"))
			feed := nativeFeed{ID: task.TiDBChangefeedID, State: "normal", UpstreamID: 321, StartTS: 412, CheckpointTS: 412,
				Generation: nativeGeneration{Low: 14, High: 15}, SinkURI: nativeBootstrapSinkURL(task, "masked").String()}
			feed.Config.Filter.Rules = nativeRules(task)
			feed.Config.Sink.Dispatchers = []nativeDispatcher{{Matcher: []string{"sales.orders"}, TargetSchema: "public", TargetTable: "orders"}}
			if tc.changedRoute {
				feed.Config.Sink.Dispatchers[0].TargetTable = "other"
			}
			var mu sync.Mutex
			reads, pauses, resumes := 0, 0, 0
			counts := func() (int, int, string) {
				mu.Lock()
				defer mu.Unlock()
				return pauses, resumes, feed.State
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v2/changefeeds/" + feed.ID:
					reads++
					if tc.delayed && reads == 1 {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					_ = json.NewEncoder(w).Encode(feed)
				case "POST /api/v2/changefeeds/" + feed.ID + "/pause":
					pauses++
					feed.State = "stopped"
				case "POST /api/v2/changefeeds/" + feed.ID + "/resume":
					resumes++
					feed.State = "normal"
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			task.TiDBCDCAddress = server.URL
			state := nativeState{FeedID: feed.ID, Fingerprint: nativeFingerprint(task), ClusterID: 321, StartTS: 412, SnapshotTS: 412}
			path := filepath.Join(dir, "tidb-native.json")
			if err := writeNativeState(path, state); err != nil {
				t.Fatal(err)
			}
			record := map[string]any{"version": 1, "ready": tc.attempted, "create_attempted": tc.attempted, "native_gid": tc.gid,
				"handoff": nativeBootstrapHandoff{ClusterID: 321, Keyspace: "default", StartTS: 412, FeedID: feed.ID, Routes: nativeBootstrapRoutes(task)}}
			raw, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			db, err := bbolt.Open(filepath.Join(dir, nativeBootstrapFile), 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			err = db.Update(func(tx *bbolt.Tx) error {
				b, err := tx.CreateBucketIfNotExists([]byte("tidb-bootstrap"))
				if err != nil {
					return err
				}
				return b.Put([]byte("state"), raw)
			})
			if closeErr := db.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err = pauseTiDBTask(ctx, task, path)
			pauseCount, _, remoteState := counts()
			if !tc.success {
				if err == nil || pauseCount != 0 {
					t.Fatalf("unowned feed paused: %v, requests %d", err, pauseCount)
				}
				return
			}
			if err != nil || pauseCount != 1 || remoteState != "stopped" {
				t.Fatalf("pause = %v, requests %d", err, pauseCount)
			}
			err = pauseTiDBTask(ctx, task, path)
			pauseCount, _, _ = counts()
			if err != nil || pauseCount != 1 {
				t.Fatalf("second pause = %v, requests %d", err, pauseCount)
			}
			saved, err := readNativeState(path)
			if err != nil || saved.Complete || saved.Generation == nil || *saved.Generation != feed.Generation || saved.SinkIdentity == "" {
				t.Fatalf("paused handoff state: %+v, %v", saved, err)
			}
			if err := deleteTiDBFeed(ctx, task, path); err == nil {
				t.Fatal("incomplete handoff permitted deletion")
			}
			err = resumeBootstrapFeed(ctx, newNativeHTTP(server.URL), saved, task)
			_, resumeCount, _ := counts()
			if err != nil || resumeCount != 1 {
				t.Fatalf("resume = %v, requests %d", err, resumeCount)
			}
			mu.Lock()
			feed.State, feed.Generation.Low = "stopped", 20
			mu.Unlock()
			err = resumeBootstrapFeed(ctx, newNativeHTTP(server.URL), saved, task)
			_, resumeCount, _ = counts()
			if err == nil || resumeCount != 1 {
				t.Fatal("resumed a recreated changefeed")
			}
		})
	}
}

func TestNativeBootstrapPauseStatus(t *testing.T) {
	for _, tc := range []struct {
		name, expected string
		status         int
	}{
		{"snapshot has not created a feed", "paused", http.StatusNotFound},
		{"remote pause unavailable", "failed", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			store := newTestStore(t)
			task := nativeBootstrapTestTask()
			task.ID, task.Name, task.TiDBCDCAddress = "handoff_pause", "handoff pause", server.URL
			task.Source.Password, task.Target.Password = "source-test", "target-test"
			task, err := store.create(task)
			if err != nil {
				t.Fatal(err)
			}
			path := store.path(task.ID, "tidb-native.json")
			s := nativeState{FeedID: task.TiDBChangefeedID, Fingerprint: nativeFingerprint(task), ClusterID: 321, StartTS: 412, SnapshotTS: 412}
			if err := writeNativeState(path, s); err != nil {
				t.Fatal(err)
			}
			r := newRunner(store, "unused")
			r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
			cmd := exec.Command(os.Args[0], "-test.run=^$")
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			r.processes[task.ID] = map[string]*exec.Cmd{"table": cmd}
			err = r.pause(task.ID)
			// Windows does not implement os.Interrupt. The worker exits on its own
			// and wait must still confirm the remote result for the recorded intent.
			if err != nil && runtime.GOOS != "windows" {
				t.Fatal(err)
			}
			if !r.pausing[task.ID] || requests.Load() != 0 {
				t.Fatal("controller inspected the handoff before interrupting the worker")
			}
			r.wait(task.ID, "table", cmd)
			got, _ := store.get(task.ID)
			if got.State != tc.expected || got.AutoResume || (got.Error != "") != (tc.expected == "failed") {
				t.Fatalf("pause finalization: state=%s, auto=%v, error=%q", got.State, got.AutoResume, got.Error)
			}
			if _, err := os.Stat(store.path(task.ID, nativeBootstrapFile)); !os.IsNotExist(err) {
				t.Fatalf("pause created an Engine state file: %v", err)
			}
		})
	}
}

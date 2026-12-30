// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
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

// Re-exec the test binary as the bootstrap CLI so the argument and handoff
// contract is exercised on both Windows and Linux.
func TestMain(m *testing.M) {
	if dir := os.Getenv("TIBRIDGE_TEST_BOOTSTRAP_DIR"); dir != "" && len(os.Args) > 1 && os.Args[1] == "cli" {
		if err := bootstrapTestChild(dir, os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func bootstrapTestChild(dir string, args []string) error {
	flagValue := func(flag string) string {
		i := slices.Index(args, flag)
		if i < 0 || i+1 >= len(args) {
			return ""
		}
		return args[i+1]
	}
	if strings.Contains(strings.Join(args, " "), "test-secret") || flagValue("--snapshot-concurrency") != "4" ||
		flagValue("--changefeed-error-stuck-duration") != os.Getenv("TIBRIDGE_TEST_BOOTSTRAP_RETRY") ||
		flagValue("--start-ts") != "412" || flagValue("--snapshot-speed-file") != filepath.Join(dir, "task.json") ||
		flagValue("--state-file") != filepath.Join(dir, nativeBootstrapFile) {
		return errors.New("unexpected bootstrap arguments")
	}
	target := flagValue("--target-uri-file")
	info, err := os.Stat(target)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0640 {
		return errors.New("invalid target URI file permissions")
	}
	uri, err := os.ReadFile(target)
	if err != nil || !strings.Contains(string(uri), "postgres://replicator:target-test-secret@target.test:5432/sales") {
		return errors.New("unexpected URI file")
	}
	source, err := os.ReadFile(flagValue("--source-password-file"))
	if err != nil || string(source) != "source-test-secret" {
		return errors.New("unexpected source file")
	}
	if err := os.WriteFile(filepath.Join(dir, "uri-path"), []byte(target), 0600); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dir, "fail")); err == nil {
		return fmt.Errorf("failure: %s %s", uri, source)
	}
	task := nativeBootstrapTestTask()
	return json.NewEncoder(os.Stdout).Encode(nativeBootstrapHandoff{ClusterID: 321, Keyspace: "default", StartTS: 412, FeedID: task.TiDBChangefeedID, Routes: nativeBootstrapRoutes(task)})
}

func TestNativeBootstrapChildHandoffAndRedaction(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.SnapshotConcurrency = 4
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TIBRIDGE_TEST_BOOTSTRAP_DIR", dir)
	t.Setenv("TIBRIDGE_TEST_BOOTSTRAP_RETRY", "")
	if err := os.WriteFile(filepath.Join(dir, "source.pwd"), []byte("source-test-secret"), 0600); err != nil {
		t.Fatal(err)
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
	task.ErrorStuckMinutes = 0
	if nativeCreateRetry(task) != legacyNativeRetryHorizon {
		t.Fatal("unlimited retries must use the compatible create duration")
	}
	task.ErrorStuckMinutes = 45
	state.BootstrapRetry = nativeCreateRetry(task)
	task.ErrorStuckMinutes = 60
	t.Setenv("TIBRIDGE_TEST_BOOTSTRAP_RETRY", "45m0s")
	if err := run(); err != nil {
		t.Fatal(err)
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
		task.Objects = append(task.Objects, Object{Source: "app." + name, TargetSchema: "archive", TargetTable: name})
		reads.ExpectQuery("SELECT s.INDEX_NAME").WithArgs("app", name, "app", name).
			WillReturnRows(sqlmock.NewRows([]string{"INDEX_NAME", "COLUMN_NAME"}).AddRow("PRIMARY", "id"))
		reads.ExpectQuery("SELECT COLUMN_NAME").WithArgs("app", name).
			WillReturnRows(sqlmock.NewRows([]string{"COLUMN_NAME"}).AddRow("id"))
		reads.ExpectQuery("SELECT .* FROM .*" + name + ".* ORDER BY .* LIMIT 256").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(7))
		writes.ExpectExec("REPLACE INTO " + quoteNativeIdentifier("archive") + "[.]" + quoteNativeIdentifier(name)).WithArgs(int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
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
	feed.Config.Sink.Dispatchers = nativeDispatchers(task)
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

func TestNativeBootstrapCanReviseDDLBeforeSnapshotWrites(t *testing.T) {
	store := newTestStore(t)
	task := nativeBootstrapTestTask()
	task.ID, task.Name = "bootstrap_ddl", "bootstrap DDL"
	task.Source.Password = "source-test"
	task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, "CREATE TABLE public.orders (id INT PRIMARY KEY)"
	task, err := store.create(task)
	if err != nil {
		t.Fatal(err)
	}
	state := nativeState{FeedID: task.TiDBChangefeedID, Fingerprint: nativeFingerprint(task), ClusterID: 7, StartTS: 100, SnapshotTS: 100}
	statePath := store.path(task.ID, "tidb-native.json")
	if err := writeNativeState(statePath, state); err != nil {
		t.Fatal(err)
	}
	r := newRunner(store, "unused")
	r.findTaskProcesses = func(Task) ([]taskProcess, error) { return nil, nil }
	revised := TargetTableConfig{Mode: TargetTableModeManaged, DDL: "CREATE TABLE public.orders (id BIGINT PRIMARY KEY)"}
	if _, err := r.updateTargetTables(task.ID, revised); err == nil {
		t.Fatal("missing Engine state file must not prove a snapshot has never written")
	}
	path := store.path(task.ID, nativeBootstrapFile)
	db, err := bbolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.updateTargetTables(task.ID, TargetTableConfig{Mode: TargetTableModeAuto}); err == nil {
		t.Fatal("an assigned snapshot TSO should still pin the target preparation mode")
	}
	updated, err := r.updateTargetTables(task.ID, revised)
	if err != nil || updated.TargetTableDDL != revised.DDL {
		t.Fatalf("failed catalog admission should allow DDL correction, got %v", err)
	}
	retry, err := nativeBootstrapCanRetryDDL(filepath.Dir(path), state, updated)
	if err != nil || !retry {
		t.Fatalf("corrected DDL was not eligible to run again: %v", err)
	}
	if saved, err := readNativeState(statePath); err != nil || saved.StartTS != state.StartTS || saved.Fingerprint != state.Fingerprint {
		t.Fatalf("DDL correction changed the bootstrap binding: %+v, %v", saved, err)
	}
	source, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT @@tidb_current_ts").WillReturnRows(sqlmock.NewRows([]string{"tso"}).AddRow(uint64(412)))
	mock.ExpectRollback()
	if err := persistNativeBootstrapStartTS(t.Context(), source, statePath, &state); err != nil {
		t.Fatal(err)
	}
	saved, err := readNativeState(statePath)
	if err != nil || saved.StartTS != 412 || saved.SnapshotTS != 412 || saved.Fingerprint != nativeFingerprint(updated) || state.StartTS != saved.StartTS {
		t.Fatalf("retry did not persist and use the fresh TSO: %+v, %v", saved, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	db, err = bbolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		bucket, err := tx.CreateBucket([]byte("tidb-bootstrap"))
		if err != nil {
			return err
		}
		return bucket.Put([]byte("state"), []byte(`{"version":1,"progress":[{}]}`))
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("could not seed Engine snapshot state: %v, %v", err, closeErr)
	}
	if _, err := r.updateTargetTables(task.ID, TargetTableConfig{Mode: TargetTableModeManaged, DDL: task.TargetTableDDL}); err == nil {
		t.Fatal("editing must be blocked as soon as the Engine records a snapshot shape, even before recorded progress")
	}
	retry, err = nativeBootstrapCanRetryDDL(filepath.Dir(path), state, updated)
	if err != nil || retry {
		t.Fatalf("DDL must not run after snapshot admission: retry=%v, %v", retry, err)
	}
}

func TestNativeRetryPolicyPreservesMappedFeed(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.TargetEngine = "tidb"
	for _, minutes := range []int{0, 30, 60} {
		task.ErrorStuckMinutes = minutes
		state := nativeState{FeedID: task.TiDBChangefeedID, StartTS: 123, ClusterID: 12, Complete: true}
		feed := nativeFeed{ID: state.FeedID, StartTS: 123, UpstreamID: 12, CheckpointTS: 234, State: "normal", SinkURI: targetSinkURL(task).String()}
		feed.Config.Filter.Rules = nativeRules(task)
		feed.Config.Sink.Dispatchers = nativeDispatchers(task)
		var updates int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == "GET":
				json.NewEncoder(w).Encode(feed)
			case strings.HasSuffix(r.URL.Path, "/pause"):
				feed.State = "stopped"
			case r.Method == "PUT":
				var body struct {
					Config struct {
						Duration time.Duration `json:"changefeed_error_stuck_duration"`
						Sink     struct {
							Rules []nativeDispatcher `json:"dispatchers"`
						} `json:"sink"`
					} `json:"replica_config"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Config.Duration != time.Duration(minutes)*time.Minute ||
					feed.State != "stopped" || len(body.Config.Sink.Rules) != 1 || body.Config.Sink.Rules[0].TargetSchema != "public" {
					t.Errorf("wrong retry update for %d minutes: %+v, %v", minutes, body, err)
				}
				updates++
			case strings.HasSuffix(r.URL.Path, "/resume"):
				feed.State = "normal"
			default:
				http.Error(w, "unexpected", 400)
			}
		}))
		err := configureNativeRetries(t.Context(), newNativeHTTP(srv.URL), task, state)
		srv.Close()
		if err != nil || updates != 1 || feed.State != "normal" {
			t.Fatalf("retry policy %d: updates=%d state=%s err=%v", minutes, updates, feed.State, err)
		}
	}
}

func TestNativeTargetColumnsFeedBinding(t *testing.T) {
	task := nativeBootstrapTestTask()
	task.Objects[0].IgnoreTargetColumns = []string{"remark"}
	var feed nativeFeed
	feed.Config.Sink.Dispatchers = nativeDispatchers(task)
	if nativeDispatchersMatch(feed, task) {
		t.Fatal("feed missing the write policy was accepted")
	}
	feed.Config.Sink.IgnoreTargetColumns = nativeTargetColumns(task)
	if !nativeDispatchersMatch(feed, task) {
		t.Fatal("matching policy was rejected")
	}
	task.Objects[0].IgnoreTargetColumns = []string{"different"}
	if nativeDispatchersMatch(feed, task) {
		t.Fatal("changed policy was accepted")
	}
}

func TestNativeTargetPreparationModes(t *testing.T) {
	for _, engine := range []string{"tidb", "mysql", "postgres", "mssql", "oracle"} {
		for _, mode := range []string{TargetTableModeExisting, TargetTableModeAuto, TargetTableModeManaged} {
			task := nativeBootstrapTestTask()
			task.Objects[0].IgnoreTargetColumns = []string{"remark"}
			task.TargetEngine, task.TargetTableMode = engine, mode
			task.Target.Service = "sales"
			if mode == TargetTableModeManaged {
				task.TargetTableDDL = "CREATE TABLE public.orders(id INT PRIMARY KEY)"
			}
			if err := validateTaskTarget(task); err != nil {
				t.Fatalf("%s %s: %v", engine, mode, err)
			}
			if err := validateTiDBSourceTask(task); err != nil {
				t.Fatalf("%s %s: %v", engine, mode, err)
			}
		}
	}
}

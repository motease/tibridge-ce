// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.etcd.io/bbolt"
)

const nativeBootstrapFile = "tidb-native-bootstrap.db"

type nativeGeneration struct {
	Low  uint64 `json:"low"`
	High uint64 `json:"high"`
}

type nativeDispatcher struct {
	Matcher      []string `json:"matcher"`
	TargetSchema string   `json:"target-schema"`
	TargetTable  string   `json:"target-table"`
}

type nativeBootstrapRoute struct {
	IgnoreTargetColumns []string `json:"ignore_target_columns,omitempty"`
	Source              string   `json:"source"`
	TargetSchema        string   `json:"target_schema"`
	TargetTable         string   `json:"target_table"`
}

type nativeBootstrapHandoff struct {
	IncrementalOnly bool                   `json:"incremental_only,omitempty"`
	ClusterID       uint64                 `json:"source_cluster_id"`
	Keyspace        string                 `json:"keyspace"`
	StartTS         uint64                 `json:"start_ts"`
	FeedID          string                 `json:"changefeed"`
	Routes          []nativeBootstrapRoute `json:"routes"`
}

var nativeBootstrapIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validNativeBootstrapRoute(object Object) bool {
	schema, table, ok := strings.Cut(object.Source, ".")
	return ok && nativeBootstrapIdentifier.MatchString(schema) && nativeBootstrapIdentifier.MatchString(table) &&
		nativeBootstrapIdentifier.MatchString(object.TargetSchema) && nativeBootstrapIdentifier.MatchString(object.TargetTable)
}

func nativeBootstrapRoutes(t Task) []nativeBootstrapRoute {
	routes := make([]nativeBootstrapRoute, 0, len(t.Objects))
	for _, o := range t.Objects {
		routes = append(routes, nativeBootstrapRoute{IgnoreTargetColumns: o.IgnoreTargetColumns, Source: o.Source, TargetSchema: o.TargetSchema, TargetTable: o.TargetTable})
	}
	slices.SortFunc(routes, func(a, b nativeBootstrapRoute) int { return strings.Compare(a.Source, b.Source) })
	return routes
}

func nativeBootstrapFeedMatches(f nativeFeed, s nativeState, t Task) bool {
	if s.StartTS <= 1 || f.ID != s.FeedID || f.UpstreamID != s.ClusterID || f.StartTS != s.StartTS ||
		f.CheckpointTS < s.StartTS || f.Generation == (nativeGeneration{}) ||
		s.Generation != nil && *s.Generation != f.Generation || !nativeFeedTimeZoneMatches(f, t) {
		return false
	}
	want := targetSinkURL(t)
	have, err := url.Parse(f.SinkURI)
	if err != nil || want == nil || want.User == nil || have.User == nil || want.Host != have.Host ||
		want.User.Username() != have.User.Username() || strings.TrimSuffix(want.Path, "/") != strings.TrimSuffix(have.Path, "/") ||
		nativeSinkScheme(want.Scheme) != nativeSinkScheme(have.Scheme) || want.Query().Get("database") != have.Query().Get("database") ||
		targetEngine(t) == "oracle" && have.Query().Get("oracle-strict") != "true" {
		return false
	}
	if !matchingIncrementalPolicy(have, s.ProtectedSQL) {
		return false
	}
	if s.SinkIdentity != "" && s.SinkIdentity != nativeSinkIdentity(have) {
		return false
	}
	gotRules := slices.Clone(f.Config.Filter.Rules)
	slices.Sort(gotRules)
	if !slices.Equal(gotRules, nativeRules(t)) {
		return false
	}
	return nativeDispatchersMatch(f, t)
}

func nativeDispatchers(t Task) []nativeDispatcher {
	rules := []nativeDispatcher{}
	for _, route := range nativeBootstrapRoutes(t) {
		if route.Source != route.TargetSchema+"."+route.TargetTable {
			rules = append(rules, nativeDispatcher{[]string{route.Source}, route.TargetSchema, route.TargetTable})
		}
	}
	return rules
}

func nativeTargetColumns(t Task) map[string][]string {
	var cols map[string][]string
	for _, o := range t.Objects {
		if len(o.IgnoreTargetColumns) > 0 {
			if cols == nil {
				cols = make(map[string][]string)
			}
			cols[o.Source] = o.IgnoreTargetColumns
		}
	}
	return cols
}

func nativeSinkConfig(t Task) map[string]any {
	cfg := map[string]any{"dispatchers": nativeDispatchers(t)}
	if cols := nativeTargetColumns(t); len(cols) > 0 {
		cfg["ignore_target_columns"] = cols
	}
	return cfg
}

func nativeDispatchersMatch(f nativeFeed, t Task) bool {
	// A feed can point to the right table and still overwrite columns owned by
	// the target. Verify its write policy before resuming from its checkpoint.
	if !maps.EqualFunc(f.Config.Sink.IgnoreTargetColumns, nativeTargetColumns(t), slices.Equal[[]string]) {
		return false
	}
	expected := map[string]nativeDispatcher{}
	for _, rule := range nativeDispatchers(t) {
		expected[rule.Matcher[0]] = rule
	}
	if len(f.Config.Sink.Dispatchers) != len(expected) {
		return false
	}
	for _, rule := range f.Config.Sink.Dispatchers {
		if len(rule.Matcher) != 1 {
			return false
		}
		want, ok := expected[rule.Matcher[0]]
		if !ok || want.TargetSchema != rule.TargetSchema || want.TargetTable != rule.TargetTable {
			return false
		}
		delete(expected, rule.Matcher[0])
	}
	return true
}

func (h nativeBootstrapHandoff) matches(s nativeState, t Task) bool {
	return h.IncrementalOnly == (t.Incremental != nil) && h.ClusterID == s.ClusterID && h.Keyspace == "default" && h.StartTS == s.StartTS &&
		h.FeedID == s.FeedID && slices.EqualFunc(h.Routes, nativeBootstrapRoutes(t), func(a, b nativeBootstrapRoute) bool {
		return a.Source == b.Source && a.TargetSchema == b.TargetSchema && a.TargetTable == b.TargetTable && slices.Equal(a.IgnoreTargetColumns, b.IgnoreTargetColumns)
	})
}

// After the bootstrap child exits, inspect the Engine's durable create intent.
// A snapshot TSO alone does not prove that the Engine created a feed.
func bootstrapCreateAttempted(dir string, s *nativeState, t Task) (bool, error) {
	if !nativeBootstrapStateMatches(dir, *s, t) {
		return false, errors.New("跨库任务的引导身份与恢复点不符")
	}
	db, err := bbolt.Open(filepath.Join(dir, nativeBootstrapFile), 0600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("读取引擎引导状态: %w", err)
	}
	defer db.Close()
	var record struct {
		Version         int
		Handoff         nativeBootstrapHandoff
		Ready           bool
		CreateAttempted bool   `json:"create_attempted"`
		NativeGID       string `json:"native_gid"`
	}
	err = db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte("tidb-bootstrap"))
		if b == nil {
			return nil // Engine opened the file but has not started the snapshot.
		}
		if err := json.Unmarshal(b.Get([]byte("state")), &record); err != nil {
			return err
		}
		if record.Version != 1 || !record.Handoff.matches(*s, t) || record.CreateAttempted && !record.Ready {
			return errors.New("引擎引导记录与任务不符")
		}
		if record.NativeGID != "" {
			gid, err := hex.DecodeString(record.NativeGID)
			if err != nil || len(gid) != 16 || !record.CreateAttempted {
				return errors.New("引擎引导记录的 changefeed 代际无效")
			}
			generation := nativeGeneration{Low: binary.LittleEndian.Uint64(gid), High: binary.LittleEndian.Uint64(gid[8:])}
			if generation == (nativeGeneration{}) || s.Generation != nil && *s.Generation != generation {
				return errors.New("引擎与 Web 记录的 changefeed 代际不符")
			}
			s.Generation = &generation
		}
		return nil
	})
	return record.CreateAttempted, err
}

func nativeBootstrapStateMatches(dir string, s nativeState, t Task) bool {
	startMatches := s.StartTS == s.SnapshotTS && !s.IncrementalBound
	if i := t.Incremental; i != nil {
		startMatches = s.SnapshotTS == 0 && !s.Complete && i.Resolved == strconv.FormatUint(s.StartTS, 10) && i.Identity == fmt.Sprintf("tidb:%d", s.ClusterID)
	}
	return startMatches && s.FeedID == t.TiDBChangefeedID && s.FeedID == nativeFeedID(filepath.Join(dir, "task.json")) &&
		s.Fingerprint == nativeFingerprint(t) && s.StartTS > 1
}

func nativeBootstrapCanRetryDDL(dir string, s nativeState, t Task) (bool, error) {
	if nativeBound(s) || s.Generation != nil || s.FeedCreationPending || s.SinkIdentity != "" {
		return false, nil
	}
	if !nativeBootstrapStateMatches(dir, s, t) {
		return false, errors.New("跨库任务的引导身份与恢复点不符")
	}
	db, err := bbolt.Open(filepath.Join(dir, nativeBootstrapFile), 0600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("读取引擎引导状态: %w", err)
	}
	defer db.Close()
	var empty bool
	err = db.View(func(tx *bbolt.Tx) error {
		// The Engine durably records the admitted shape before its first write.
		// Once the bucket exists, even an unrecorded page may have committed.
		key, _ := tx.Cursor().First()
		empty = key == nil
		return nil
	})
	return empty, err
}

func requireNativeBootstrapFeedMissing(ctx context.Context, c nativeHTTP, id string) error {
	_, err := c.feed(ctx, id)
	if errors.Is(err, errNativeMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("原生 changefeed 已存在，拒绝覆盖或接管")
}

func resumeBootstrapFeed(ctx context.Context, c nativeHTTP, s nativeState, t Task) error {
	f, err := c.feed(ctx, s.FeedID)
	if errors.Is(err, errNativeMissing) {
		return errors.New("已绑定的原生 changefeed 已被删除，不能在现有目标上静默重建")
	}
	if err != nil {
		return err
	}
	if s.Generation == nil || !nativeBootstrapFeedMatches(f, s, t) {
		return errors.New("原生 changefeed 已变化，不能从现有检查点恢复")
	}
	if f.State == "stopped" || f.State == "failed" {
		return c.request(ctx, "POST", "/api/v2/changefeeds/"+s.FeedID+"/resume", map[string]any{}, nil)
	}
	return nil
}

func nativeSinkScheme(scheme string) string {
	switch scheme {
	case "postgresql":
		return "postgres"
	case "mssql":
		return "sqlserver"
	default:
		return scheme
	}
}

func nativeSinkIdentity(sink *url.URL) string {
	clean := *sink
	clean.User = url.User(sink.User.Username())
	clean.RawQuery = sink.Query().Encode()
	digest := sha256.Sum256([]byte(clean.String()))
	return hex.EncodeToString(digest[:])
}

func nativeBootstrapSinkURL(t Task, password string) *url.URL {
	sink := targetSinkURL(t)
	if sink == nil || sink.User == nil {
		return nil
	}
	sink.User = url.UserPassword(sink.User.Username(), password)
	if targetEngine(t) == "mysql" || targetEngine(t) == "tidb" {
		// The bootstrap validates a strict list of MySQL connection options.
		// External-source applier tuning does not configure its snapshot loader.
		q := sink.Query()
		q.Del("worker-count")
		q.Del("max-txn-row")
		sink.RawQuery = q.Encode()
	} else {
		// The engine pins the manual DDL policy before POST. A pause can
		// arrive after POST but before the worker records the returned URI.
		q := sink.Query()
		q.Set("ddl-policy", "manual")
		sink.RawQuery = q.Encode()
	}
	return sink
}

// Snapshot pacing is mutable; the sink URI is part of the bootstrap digest.
func (s nativeState) bootstrapSinkURL(t Task, password string) *url.URL {
	if s.BootstrapSinkSpeed != nil {
		t.SnapshotSpeed = *s.BootstrapSinkSpeed
	}
	u := nativeBootstrapSinkURL(t, password)
	if u != nil && s.ProtectedSQL {
		if !supportsProtectedSQL(t) {
			return nil
		}
		q := u.Query()
		q.Set("tibridge-incremental", "true")
		u.RawQuery = q.Encode()
	}
	return u
}

func supportsProtectedSQL(t Task) bool {
	switch targetEngine(t) {
	case "postgres", "mssql", "oracle":
		return t.Incremental != nil
	}
	return false
}

func matchingIncrementalPolicy(u *url.URL, protected bool) bool {
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	if protected {
		return slices.Equal(q["tibridge-incremental"], []string{"true"})
	}
	return !q.Has("tibridge-incremental")
}

func nativeBootstrapStartTS(ctx context.Context, db *sql.DB) (uint64, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var tso uint64
	if err := tx.QueryRowContext(ctx, "SELECT @@tidb_current_ts").Scan(&tso); err != nil {
		return 0, err
	}
	if tso <= 1 {
		return 0, errors.New("源 TiDB 未返回有效的全量起点 TSO")
	}
	return tso, nil
}

func persistNativeBootstrapStartTS(ctx context.Context, db *sql.DB, stateFile string, state *nativeState) error {
	tso, err := nativeBootstrapStartTS(ctx, db)
	if err != nil {
		return err
	}
	next := *state
	next.StartTS, next.SnapshotTS = tso, tso
	if err := writeNativeState(stateFile, next); err != nil {
		return err
	}
	*state = next
	return nil
}

func runNativeBootstrap(ctx context.Context, t Task, dir, binary string, db *sql.DB, source Endpoint, targetPassword string) (retErr error) {
	if !filepath.IsAbs(binary) {
		return errors.New("TiDB 跨库引导需要配置同发行版引擎的绝对路径")
	}
	binding, err := inspectNativeBinding(ctx, t, source)
	if err != nil {
		return err
	}
	cluster := binding.Info.SourceClusterID
	if t.Incremental != nil {
		if err := validateIncremental(t); err != nil {
			return err
		}
		if t.Incremental.Identity != fmt.Sprintf("tidb:%d", cluster) {
			return errors.New("增量起点不属于当前 TiDB 源集群")
		}
	}
	if t.TiDBChangefeedID != nativeFeedID(filepath.Join(dir, "task.json")) {
		return errors.New("TiDB 跨库引导的任务与 changefeed 身份不符")
	}
	stateFile := filepath.Join(dir, "tidb-native.json")
	bootstrapFile := filepath.Join(dir, nativeBootstrapFile)
	c := newNativeHTTP(t.TiDBCDCAddress)
	s, err := readNativeState(stateFile)
	prepare := false
	if errors.Is(err, os.ErrNotExist) {
		if _, err := os.Stat(bootstrapFile); !errors.Is(err, os.ErrNotExist) {
			return errors.New("引擎引导状态已有记录，但 Web 任务起点不可用；请检查原有任务状态")
		}
		s = nativeState{
			FeedID: t.TiDBChangefeedID, Fingerprint: nativeFingerprint(t), ClusterID: cluster,
			BootstrapSinkSpeed: &t.SnapshotSpeed, BootstrapRetry: nativeCreateRetry(t),
		}
		prepare = true
	} else if err != nil {
		return err
	} else if (targetTableMode(t) == TargetTableModeManaged || !s.ProtectedSQL && supportsProtectedSQL(t) && binding.Status.IncrementalSQL) && s.ClusterID == cluster {
		prepare, err = nativeBootstrapCanRetryDDL(dir, s, t)
		if err != nil {
			return err
		}
	}
	// Never change a persisted handoff, including a paused pre-upgrade feed.
	if prepare {
		s.ProtectedSQL = supportsProtectedSQL(t) && binding.Status.IncrementalSQL
	}
	if s.ProtectedSQL && (!supportsProtectedSQL(t) || !binding.Status.IncrementalSQL) {
		return errors.New("当前 TiCDC 服务不支持原任务的增量写入保护，请核实服务版本")
	}
	if t.Incremental != nil && targetEngine(t) == "tidb" {
		out, openErr := openTaskTarget(ctx, t, targetPassword)
		if openErr != nil {
			return openErr
		}
		targetID, err := sqlClusterID(ctx, out)
		out.Close()
		if err != nil {
			return err
		}
		if targetID == 0 || targetID == cluster || !prepare && s.TargetClusterID != targetID {
			return errors.New("TiDB 源和目标为同一集群或目标集群已变化")
		}
		s.TargetClusterID = targetID
	}
	if prepare {
		if err := requireNativeBootstrapFeedMissing(ctx, c, t.TiDBChangefeedID); err != nil {
			return err
		}
		if t.Incremental != nil {
			s.StartTS, err = parseTSO(t.Incremental.Resolved)
			if err != nil {
				return err
			}
			if err := writeNativeState(stateFile, s); err != nil {
				return err
			}
		} else {
			if err := prepareNativeCrossTarget(ctx, t, dir, binary, targetPassword); err != nil {
				return err
			}
			// Empty Engine state and an absent feed allow a fresh TSO. A failed
			// admission may have left the previous TSO past the GC safepoint.
			if err := persistNativeBootstrapStartTS(ctx, db, stateFile, &s); err != nil {
				return err
			}
		}
	}
	if !nativeBootstrapStateMatches(dir, s, t) || s.ClusterID != cluster {
		return errors.New("任务端点、对象或源 PD 集群已变化；不能复用原有跨库引导起点")
	}
	if s.BootstrapSinkSpeed == nil && !nativeBound(s) {
		s.BootstrapSinkSpeed = &t.SnapshotSpeed
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
	}
	defer func() {
		if errors.Is(retErr, errNativeJoined) {
			retErr = nil
			return
		}
		if ctx.Err() != nil && errors.Is(retErr, context.Canceled) {
			retErr = nil
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := pauseTiDBTask(shutdown, t, stateFile); err != nil && retErr == nil {
			retErr = err
		}
	}()
	nativeLog("tidb native applier started", "[resumePosition=native]")
	if nativeBound(s) || s.Generation != nil {
		// A pause can bind the generation before the Engine finishes transferring history.
		if !nativeBound(s) {
			attempted, err := bootstrapCreateAttempted(dir, &s, t)
			if err != nil {
				return err
			}
			if !attempted {
				return errors.New("缺少原有引导创建记录，不能恢复未完成交接的 changefeed")
			}
		}
		if err := resumeBootstrapFeed(ctx, c, s, t); err != nil {
			return err
		}
	}
	if !nativeBound(s) {
		if t.Incremental != nil {
			nativeLog("tidb native incremental admission", fmt.Sprintf("[startTS=%d]", s.StartTS))
		} else {
			nativeLog("tidb native bootstrap started", fmt.Sprintf("[snapshotTS=%d]", s.StartTS))
		}
		if err := executeNativeBootstrap(ctx, t, dir, binary, binding.EffectivePD[0], source.Password, targetPassword, s); err != nil {
			return err
		}
		f, err := c.feed(ctx, s.FeedID)
		if err != nil {
			return err
		}
		if !nativeBootstrapFeedMatches(f, s, t) {
			return errors.New("引导结束后原生 changefeed 身份与目标路由不符，拒绝接管")
		}
		u, _ := url.Parse(f.SinkURI)
		s.Complete, s.IncrementalBound = t.Incremental == nil, t.Incremental != nil
		s.Generation, s.SinkIdentity = &f.Generation, nativeSinkIdentity(u)
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
		if s.Complete {
			nativeLog("tidb native snapshot completed", fmt.Sprintf("[snapshotTS=%d]", s.StartTS))
		}
	}
	nativeLog("tidb cdc streaming started", "[changefeed="+s.FeedID+"] [incrementalCounters=sink-metrics]")
	return watchNativeFeed(ctx, c, t, s)
}

// Prepare once before establishing the snapshot TSO. The bootstrap state owns
// all later retries: a resume must never recreate a missing target.
func prepareNativeCrossTarget(ctx context.Context, t Task, dir, binary, password string) error {
	switch targetTableMode(t) {
	case TargetTableModeManaged:
		db, err := openTaskTarget(ctx, t, password)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := executeManagedDDL(ctx, db, t, password); err != nil {
			return err
		}
		// Missing mapped tables must be reported before the snapshot TSO is fixed.
		if check := mappedTargetTablesCheck(ctx, db, t, password); !check.OK {
			return errors.New(check.Detail)
		}
	case TargetTableModeAuto:
		// TiDB exposes its source catalog over the MySQL SQL interface.
		t.Engine = "mysql"
		args := []string{"source", "mysql", "sync", "--prepare-target-tables-only", "--source-id", "tidb:" + t.ID + ":table", "--mapping", filepath.Join(dir, "tables.json")}
		args = append(args, autoCreateArgs(t)...)
		args = append(args, sourceArgs(t, filepath.Join(dir, "source.pwd"))...)
		if targetEngine(t) == "oracle" {
			args = append(args, "--checkpoint-schema", targetCheckpointSchema(t))
		}
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(os.Environ(), sinkEnv("mysql")+"="+sinkURI(t, password))
		output, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("自动建表失败: %w: %s", err, RedactPublicText(string(output), password))
		}
	}
	return nil
}

func executeNativeBootstrap(ctx context.Context, t Task, dir, binary, pd, sourcePassword, targetPassword string, state nativeState) error {
	return runNativeBootstrapCommand(ctx, t, dir, binary, pd, sourcePassword, targetPassword, state, false)
}

func runNativeBootstrapCommand(ctx context.Context, t Task, dir, binary, pd, sourcePassword, targetPassword string, state nativeState, checkOnly bool) error {
	mapping := struct {
		Tables []nativeBootstrapRoute `json:"tables"`
	}{nativeBootstrapRoutes(t)}
	payload, err := json.Marshal(mapping)
	if err != nil {
		return err
	}
	sink := state.bootstrapSinkURL(t, targetPassword)
	if sink == nil {
		return errors.New("TiDB 跨库目标地址不可用")
	}
	secretDir, err := os.MkdirTemp("", "tibridge-native-bootstrap-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(secretDir)
	workDir := dir
	if checkOnly {
		workDir = secretDir
	}
	mappingPath := filepath.Join(workDir, "tidb-native-bootstrap-mapping.json")
	if err := os.WriteFile(mappingPath, payload, 0600); err != nil {
		return err
	}
	secretPath := filepath.Join(secretDir, "target.uri")
	if err := os.WriteFile(secretPath, []byte(sink.String()), 0640); err != nil {
		return err
	}
	if err := os.Chmod(secretPath, 0640); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, binary, "cli", "--server", t.TiDBCDCAddress, "changefeed", "bootstrap-tidb",
		"--source-pd", pd, "--source-address", t.Source.Address, "--source-user", t.Source.User,
		"--source-password-file", filepath.Join(dir, "source.pwd"), "--target-uri-file", secretPath,
		"--mapping", mappingPath, "--state-file", filepath.Join(workDir, nativeBootstrapFile),
		"--changefeed-id", state.FeedID, "--start-ts", strconv.FormatUint(state.StartTS, 10))
	// Preserve the original request across retries, including pre-upgrade
	// handoffs which used the Engine default and have no stored duration.
	if state.BootstrapRetry != 0 {
		cmd.Args = append(cmd.Args, "--changefeed-error-stuck-duration", state.BootstrapRetry.String())
	}
	if t.Incremental != nil {
		cmd.Args = append(cmd.Args, "--incremental-only")
		if checkOnly {
			cmd.Args = append(cmd.Args, "--check-only")
		}
	} else {
		cmd.Args = append(cmd.Args, "--snapshot-speed-file", filepath.Join(dir, "task.json"))
		cmd.Args = append(cmd.Args, snapshotConcurrencyArgs(t, "snapshot-concurrency")...)
	}
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 8 * time.Second
	// Stream the Engine's structure events to the worker log while leaving
	// stdout exclusively for the durable handoff JSON.
	diagnostics, err := os.CreateTemp(secretDir, "diagnostics-")
	if err != nil {
		return err
	}
	writer := &redactingLog{file: diagnostics, mirror: os.Stderr, secrets: []string{sourcePassword, targetPassword}}
	if checkOnly {
		writer.mirror = nil
	}
	cmd.Stderr = writer
	stdout, err := cmd.Output()
	if closeErr := writer.Close(); err == nil && closeErr != nil {
		return closeErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			last, _ := tail(diagnostics.Name(), 8<<20)
			detail := strings.TrimSpace(RedactPublicText(last, sourcePassword, targetPassword))
			if summary := engineStructureSummary(detail); summary != "" {
				return errors.New(summary)
			}
			return fmt.Errorf("TiDB 跨库引导失败: %w\n%s", err, detail)
		}
		return fmt.Errorf("启动 TiDB 跨库引导: %w", err)
	}
	var handoff nativeBootstrapHandoff
	if json.Unmarshal(stdout, &handoff) != nil || !handoff.matches(state, t) {
		return errors.New("TiDB 跨库引导返回的交接记录与原任务身份不符")
	}
	return nil
}

// Only a first admission needs historical metadata. A previously handed-off
// feed must be allowed to resume even after the initial TSO has been GC'd.
func (r *runner) nativeIncrementalCheck(ctx context.Context, t Task, src, dst string, info *TiDBNativeInfo) *Check {
	check := &Check{Name: "仅增量表结构与起点"}
	fail := func(err error) *Check {
		check.Detail = RedactPublicText(err.Error(), src, dst)
		return check
	}
	if info == nil || info.effectivePD == "" || info.SourceClusterID == 0 {
		return fail(errors.New("无法核实增量源集群"))
	}
	dir := r.store.path(t.ID, "")
	s, err := readNativeState(filepath.Join(dir, "tidb-native.json"))
	if err == nil {
		if !nativeBootstrapStateMatches(dir, s, t) || s.ClusterID != info.SourceClusterID {
			return fail(errors.New("原增量起点或集群身份已变化"))
		}
		if s.ProtectedSQL && !info.incrementalSQL {
			return fail(errors.New("当前 TiCDC 服务不支持原任务的增量写入保护"))
		}
		if nativeBound(s) || s.Generation != nil {
			return nil
		}
		attempted, err := bootstrapCreateAttempted(dir, &s, t)
		if err != nil {
			return fail(err)
		}
		if attempted {
			return nil
		}
		empty, err := nativeBootstrapCanRetryDDL(dir, s, t)
		if err != nil {
			return fail(err)
		}
		if empty {
			s.ProtectedSQL = supportsProtectedSQL(t) && info.incrementalSQL
		}
	} else if os.IsNotExist(err) {
		if t.LastStartedAt != "" {
			return fail(errors.New("已启动任务缺少原生断点，不能回到初始位点"))
		}
		if _, statErr := os.Stat(filepath.Join(dir, nativeBootstrapFile)); !os.IsNotExist(statErr) {
			return fail(errors.New("缺少与引擎引导状态配对的起点"))
		}
		start, err := parseTSO(t.Incremental.Resolved)
		if err != nil {
			return fail(err)
		}
		s = nativeState{FeedID: t.TiDBChangefeedID, StartTS: start, ClusterID: info.SourceClusterID, ProtectedSQL: supportsProtectedSQL(t) && info.incrementalSQL}
	} else {
		return fail(err)
	}
	if t.Incremental.Identity != fmt.Sprintf("tidb:%d", s.ClusterID) {
		return fail(errors.New("增量起点不属于当前 TiDB 源集群"))
	}
	if err := checkTiDBRetention(ctx, info.effectivePD, s.StartTS); err != nil {
		return fail(err)
	}
	if err := runNativeBootstrapCommand(ctx, t, dir, r.cdc, info.effectivePD, src, dst, s, true); err != nil {
		return fail(err)
	}
	check.OK = true
	check.Detail = fmt.Sprintf("已按起点核对 %d 张表的列类型、行键和唯一约束，保留已有数据", len(t.Objects))
	return check
}

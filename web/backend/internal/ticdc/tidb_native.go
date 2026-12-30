// Copyright 2026 TenSafe, Inc.

package ticdc

// TiDB uses native TiCDC over TiKV/PD. The MySQL-compatible connection here
// only reads a fixed-TSO snapshot; it is never used as a binlog source.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
)

func nativeURL(value string) error {
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || strings.Trim(u.Path, "/") != "" {
		return errors.New("地址必须为不含账号、查询参数或路径的 http(s)://host:port")
	}
	return nil
}
func validateTiDBSourceTask(t Task) error {
	if _, err := validateTiDBTimeZone(t.TiDBTimeZone); err != nil {
		return err
	}
	if err := nativeURL(t.TiDBCDCAddress); err != nil {
		return fmt.Errorf("TiDB 原生 TiCDC 服务: %w", err)
	}
	if strings.TrimSpace(t.TiDBPDAddress) != "" {
		if _, err := nativePDAddresses(t.TiDBPDAddress); err != nil {
			return fmt.Errorf("源库 PD: %w", err)
		}
	}
	legacyTarget := targetEngine(t) == "tidb"
	if legacyTarget && t.Source.Address == t.Target.Address {
		return errors.New("源库与目标库不能是同一 TiDB 连接")
	}
	if t.SchemaRecovery == "follow" || t.PprofAddr != "" || len(t.ChaosProxies) > 0 {
		return errors.New("TiDB 原生链路不支持外部源的自动重建、进程分析或连接故障代理选项")
	}
	if !legacyTarget {
		switch targetEngine(t) {
		case "mysql", "oracle", "postgres", "mssql":
		default:
			return errors.New("TiDB 原生链路目标类型无效")
		}
		if taskTimeZone(t) != "UTC" {
			return errors.New("TiDB 跨库引导与原生 TiCDC 服务须使用 UTC")
		}
	}
	for _, o := range t.Objects {
		if o.Kind != "table" {
			return errors.New("TiDB 原生 TiCDC 仅支持基表；不能选择视图")
		}
		if (!legacyTarget || o.Source != o.TargetSchema+"."+o.TargetTable) && !validNativeBootstrapRoute(o) {
			return errors.New("TiDB 跨库引导要求源和目标 Schema、表名为普通标识符")
		}
		if o.ExchangeType != nil {
			return errors.New("TiDB 原生链路暂不支持软删除操作标记")
		}
		if len(o.Columns)+len(o.IgnoreColumns)+len(o.ColumnTypes)+len(o.Key) > 0 {
			return errors.New("TiDB 原生链路使用源表唯一键与完整列，不支持列映射、类型覆盖或键覆盖")
		}
	}
	return nil
}

type nativeHTTP struct {
	base   string
	client *http.Client
}

type nativeStatus struct {
	IncrementalSQL bool     `json:"supports_incremental_sql"`
	ClusterID      string   `json:"cluster_id,omitempty"`
	TargetColumns  bool     `json:"supports_ignore_target_columns"`
	Version        string   `json:"version"`
	Liveness       int      `json:"liveness"`
	UpstreamID     uint64   `json:"upstream_id,omitempty"`
	PDEndpoints    []string `json:"pd_endpoints,omitempty"`
}

func (c nativeHTTP) status(ctx context.Context) (nativeStatus, error) {
	var status nativeStatus
	err := c.request(ctx, "GET", "/api/v2/status", nil, &status)
	return status, err
}

func nativePDAddresses(value string) ([]string, error) {
	var addresses []string
	seen := map[string]bool{}
	for _, address := range strings.Split(value, ",") {
		address = strings.TrimSpace(address)
		if address == "" {
			continue
		}
		if !strings.Contains(address, "://") {
			address = "http://" + address
		}
		if err := nativeURL(address); err != nil {
			return nil, err
		}
		address = strings.TrimRight(address, "/")
		if !seen[address] {
			addresses = append(addresses, address)
			seen[address] = true
		}
	}
	if len(addresses) == 0 {
		return nil, errors.New("请填写至少一个 PD 地址")
	}
	return addresses, nil
}

var nativeTransport = func() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return transport
}()

func newNativeHTTP(base string) nativeHTTP {
	return nativeHTTP{strings.TrimRight(base, "/"), &http.Client{Transport: nativeTransport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

var errNativeMissing = errors.New("原生 changefeed 不存在")

type nativeAPIError struct {
	status int
	code   string
	method string
}

func (e *nativeAPIError) Error() string {
	hint := "请查服务脱敏日志"
	if strings.Contains(e.code, "ErrMySQLInvalidConfig") {
		hint = "请检查任务时区与原生 TiCDC 服务 --tz 是否一致，以及目标连接设置"
	}
	return fmt.Sprintf("原生 TiCDC API %s 失败（HTTP %d %s）；%s", e.method, e.status, e.code, hint)
}

func (c nativeHTTP) request(ctx context.Context, method, path string, body, out any) error {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(data))
	if err != nil {
		return errors.New("原生 TiCDC 请求地址无效")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("原生 TiCDC 服务不可达: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return errNativeMissing
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// The API can echo sink_uri/password in an error body. Never expose it.
		var failure struct {
			Code string `json:"error_code"`
		}
		_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&failure)
		if strings.Contains(failure.Code, "ErrChangeFeedNotExists") {
			return errNativeMissing
		}
		if !regexp.MustCompile(`^[A-Za-z0-9_:.-]{0,100}$`).MatchString(failure.Code) {
			failure.Code = ""
		}
		return &nativeAPIError{status: resp.StatusCode, code: failure.Code, method: method}
	}
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(out); err != nil {
			return errors.New("原生 TiCDC API 返回内容无法解析")
		}
	}
	return nil
}

type nativeFeed struct {
	DispatcherResolvedTS uint64 `json:"dispatcher_resolved_ts"`
	SinkURI      string           `json:"sink_uri"`
	ID           string           `json:"id"`
	State        string           `json:"state"`
	UpstreamID   uint64           `json:"upstream_id"`
	StartTS      uint64           `json:"start_ts"`
	CheckpointTS uint64           `json:"checkpoint_ts"`
	Generation   nativeGeneration `json:"gid"`
	Config       struct {
		Filter struct {
			Rules []string `json:"rules"`
		} `json:"filter"`
		Sink struct {
			IgnoreTargetColumns map[string][]string `json:"ignore_target_columns"`
			Dispatchers         []nativeDispatcher  `json:"dispatchers"`
		} `json:"sink"`
	} `json:"config"`
	Error *struct {
		Code string `json:"code"`
	} `json:"error"`
}

func (c nativeHTTP) feed(ctx context.Context, id string) (nativeFeed, error) {
	var f nativeFeed
	err := c.request(ctx, "GET", "/api/v2/changefeeds/"+id, nil, &f)
	return f, err
}
func nativeTransient(err error) bool {
	var api *nativeAPIError
	if errors.As(err, &api) {
		return api.status == 429 || api.status >= 500
	}
	var network net.Error
	return errors.As(err, &network)
}

// Creating a changefeed is asynchronous in classic TiCDC. Do not create it
// twice or fail until the owner has published its readable checkpoint.
func (c nativeHTTP) waitCreatedFeed(ctx context.Context, id string) (nativeFeed, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		f, err := c.feed(waitCtx, id)
		if err == nil && f.ID == id && f.StartTS > 0 && f.CheckpointTS > 0 {
			return f, nil
		}
		if err != nil && !errors.Is(err, errNativeMissing) && !nativeTransient(err) {
			return f, err
		}
		select {
		case <-waitCtx.Done():
			return f, errors.New("原生 changefeed 尚未就绪；请稍后重试，已保留创建起点")
		case <-time.After(200 * time.Millisecond):
		}
	}
}
func (c nativeHTTP) pauseFeed(ctx context.Context, f nativeFeed) (nativeFeed, error) {
	id, generation := f.ID, f.Generation
	var err error
	if f.State != "stopped" {
		if err := c.request(ctx, "POST", "/api/v2/changefeeds/"+id+"/pause", map[string]any{}, nil); err != nil {
			return f, err
		}
	}
	// A 200 response only acknowledges the request, not that writers stopped.
	for {
		f, err = c.feed(ctx, id)
		if err != nil {
			return f, err
		}
		if f.ID != id || f.Generation != generation {
			return f, errors.New("等待暂停时原生 changefeed 身份已变化")
		}
		if f.State == "stopped" {
			return f, nil
		}
		select {
		case <-ctx.Done():
			return f, errors.New("原生 TiCDC 尚未确认暂停，不能标记为已暂停")
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func nativeUsesBootstrap(t Task) bool { return targetEngine(t) != "tidb" || t.Incremental != nil }
func nativeBound(s nativeState) bool  { return s.Complete || s.IncrementalBound }

type nativeState struct {
	ProtectedSQL        bool                              `json:"protected_sql,omitempty"`
	IncrementalBound    bool                              `json:"incremental_bound,omitempty"`
	BootstrapSinkSpeed  *string                           `json:"bootstrap_sink_speed,omitempty"`
	BootstrapRetry      time.Duration                     `json:"bootstrap_retry_ns,omitempty"`
	FeedID              string                            `json:"feed_id"`
	Fingerprint         string                            `json:"fingerprint"`
	ClusterID           uint64                            `json:"cluster_id"`
	TargetClusterID     uint64                            `json:"target_cluster_id,omitempty"`
	FeedCreationPending bool                              `json:"feed_creation_pending,omitempty"`
	StartTS             uint64                            `json:"start_ts"`
	SnapshotTS          uint64                            `json:"snapshot_ts"`
	Complete            bool                              `json:"snapshot_complete"`
	TablePreparation    map[string]nativeTablePreparation `json:"table_preparation,omitempty"`
	Prepared            map[string]bool                   `json:"prepared_tables"`
	SnapshotRows        int64                             `json:"snapshot_rows"`
	Generation          *nativeGeneration                 `json:"native_generation,omitempty"`
	SinkIdentity        string                            `json:"native_sink_identity,omitempty"`
}

func (s nativeState) canCreateInitialFeed() bool {
	return !s.Complete && s.SnapshotTS == 0 && (s.StartTS == 0 || s.FeedCreationPending)
}

func readNativeState(path string) (nativeState, error) {
	var s nativeState
	b, e := os.ReadFile(path)
	if e == nil {
		e = json.Unmarshal(b, &s)
	}
	return s, e
}
func writeNativeState(path string, s nativeState) error {
	b, e := json.Marshal(s)
	if e != nil {
		return e
	}
	if e = os.WriteFile(path+".tmp", b, 0600); e != nil {
		return e
	}
	return os.Rename(path+".tmp", path)
}

// Both preflight and the worker check physical identity. A replacement cluster
// can use the same addresses, leaving the task fingerprint unchanged.
func tiDBTargetState(path string, t Task, sourceID, targetID uint64) (nativeState, error) {
	if sourceID == 0 || targetID == 0 || sourceID == targetID {
		return nativeState{}, errors.New("源端和目标端必须是两个已识别的独立 TiDB 集群")
	}
	s, err := readNativeState(path)
	if os.IsNotExist(err) {
		s = nativeState{FeedID: t.TiDBChangefeedID, Fingerprint: nativeFingerprint(t), ClusterID: sourceID,
			TargetClusterID: targetID, Prepared: map[string]bool{}}
		return s, nil
	}
	if err != nil {
		return s, err
	}
	if s.Fingerprint != nativeFingerprint(t) || s.ClusterID != sourceID || s.FeedID != t.TiDBChangefeedID {
		return s, errors.New("任务对象、端点、源集群或同步时区已变化；请确认重新全量，不能复用旧恢复点")
	}
	if s.TargetClusterID == 0 {
		return s, errors.New("旧恢复点缺少目标 TiDB 集群身份；请核实目标并重新全量同步")
	}
	if s.TargetClusterID != targetID {
		return s, errors.New("目标 TiDB 集群已变化；请恢复原目标，或核实新目标并重新全量同步")
	}
	return s, nil
}

func nativeFingerprint(t Task) string {
	engine := ""
	if targetEngine(t) != "tidb" {
		engine = targetEngine(t)
	}
	b, _ := json.Marshal(struct {
		Source, Target Endpoint
		PD, CDC        string
		Objects        []Object
		TimeZone       string            `json:",omitempty"`
		TargetEngine   string            `json:",omitempty"`
		Start          *IncrementalStart `json:",omitempty"`
	}{t.Source, t.Target, t.TiDBPDAddress, t.TiDBCDCAddress, t.Objects, nativeFingerprintZone(t), engine, t.Incremental})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func nativeFeedID(taskFile string) string {
	h := sha256.Sum256([]byte(taskFile))
	return "web-" + hex.EncodeToString(h[:12])
}
func nativeRules(t Task) []string {
	r := make([]string, 0, len(t.Objects))
	for _, o := range t.Objects {
		r = append(r, o.Source)
	}
	sort.Strings(r)
	return r
}
func nativeFeedMatches(f nativeFeed, s nativeState, t Task) bool {
	if nativeUsesBootstrap(t) {
		return nativeBound(s) && (t.Incremental != nil) == s.IncrementalBound && s.Generation != nil &&
			s.Fingerprint == nativeFingerprint(t) && nativeBootstrapFeedMatches(f, s, t)
	}
	a, b := append([]string(nil), f.Config.Filter.Rules...), nativeRules(t)
	sort.Strings(a)
	sinkMatches := true
	if t.Target.Address != "" {
		u, err := url.Parse(f.SinkURI)
		sinkMatches = err == nil && u.Host == t.Target.Address && u.User != nil && u.User.Username() == t.Target.User
	}
	// A zero TSO delegates start selection to TiCDC only after we prepared
	// the targets. A newly bound state must not adopt an already-existing feed.
	allPrepared := len(t.Objects) > 0
	for _, o := range t.Objects {
		allPrepared = allPrepared && s.Prepared[o.Source]
	}
	startMatches := f.StartTS != 0 && (f.StartTS == s.StartTS || s.StartTS == 0 && allPrepared && (s.FeedCreationPending || len(s.TablePreparation) == 0))
	return (s.Generation == nil || *s.Generation == f.Generation) && nativeDispatchersMatch(f, t) && sinkMatches && f.ID == s.FeedID && f.UpstreamID == s.ClusterID && startMatches && strings.Join(a, "\n") == strings.Join(b, "\n")
}
func pdClusterID(ctx context.Context, address string) (uint64, error) {
	var r struct {
		ID uint64 `json:"id"`
	}
	err := newNativeHTTP(address).request(ctx, "GET", "/pd/api/v1/cluster", nil, &r)
	if err == nil && r.ID == 0 {
		err = errors.New("PD 未返回有效集群身份")
	}
	return r.ID, err
}

func reachablePDCluster(ctx context.Context, addresses []string) (uint64, []string, error) {
	var found uint64
	var last error
	var reachable []string
	for _, address := range addresses {
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		id, err := pdClusterID(probeCtx, address)
		cancel()
		if err == nil {
			if found != 0 && found != id {
				return 0, nil, errors.New("PD 地址属于不同集群")
			}
			found = id
			reachable = append(reachable, address)
			continue
		}
		last = err
	}
	if found != 0 {
		return found, reachable, nil
	}
	if last != nil {
		return 0, nil, last
	}
	return 0, nil, errors.New("没有可访问的 PD 地址")
}

type nativeClusterMember struct {
	Instance      string
	StatusAddress string
}

func sqlClusterMembers(ctx context.Context, db targetQuerier, kind string) ([]nativeClusterMember, error) {
	query := "SELECT INSTANCE, STATUS_ADDRESS FROM information_schema.CLUSTER_INFO WHERE TYPE='pd'"
	if kind == "ticdc" {
		query = "SELECT INSTANCE, STATUS_ADDRESS FROM information_schema.CLUSTER_INFO WHERE TYPE='ticdc'"
	}
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var members []nativeClusterMember
	for rows.Next() {
		var member nativeClusterMember
		if err := rows.Scan(&member.Instance, &member.StatusAddress); err != nil {
			return nil, err
		}
		members = append(members, member)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return members, nil
}

func clusterMemberAddresses(members []nativeClusterMember) []string {
	var addresses []string
	seen := map[string]bool{}
	for _, member := range members {
		// STATUS_ADDRESS is normally the PD HTTP endpoint. INSTANCE is kept as
		// a second candidate because older and container deployments sometimes
		// expose the usable client address in the other column.
		for _, value := range []string{member.StatusAddress, member.Instance} {
			normalized, err := nativePDAddresses(value)
			if err != nil || len(normalized) == 0 || seen[normalized[0]] {
				continue
			}
			seen[normalized[0]] = true
			addresses = append(addresses, normalized[0])
		}
	}
	return addresses
}

func sqlPDAddresses(ctx context.Context, db targetQuerier) ([]string, error) {
	members, err := sqlClusterMembers(ctx, db, "pd")
	if err != nil {
		return nil, err
	}
	addresses := clusterMemberAddresses(members)
	if len(addresses) == 0 {
		return nil, errors.New("TiDB CLUSTER_INFO 未登记 PD 地址")
	}
	return addresses, nil
}

func sqlClusterID(ctx context.Context, db targetQuerier) (uint64, error) {
	addresses, err := sqlPDAddresses(ctx, db)
	if err != nil {
		return 0, err
	}
	id, _, err := reachablePDCluster(ctx, addresses)
	if err != nil {
		return 0, errors.New("无法访问 TiDB CLUSTER_INFO 登记的 PD；请检查平台到 PD 的网络")
	}
	return id, nil
}

func registeredTiCDC(ctx context.Context, db *sql.DB) []TiDBClusterServiceInfo {
	members, err := sqlClusterMembers(ctx, db, "ticdc")
	if err != nil {
		return nil
	}
	services := make([]TiDBClusterServiceInfo, 0, len(members))
	for _, member := range members {
		services = append(services, TiDBClusterServiceInfo{Instance: member.Instance, StatusAddress: member.StatusAddress})
	}
	return services
}

func formatRegisteredTiCDC(services []TiDBClusterServiceInfo) string {
	if len(services) == 0 {
		return "未登记"
	}
	values := make([]string, 0, len(services))
	for _, service := range services {
		value := strings.TrimSpace(service.Instance)
		if status := strings.TrimSpace(service.StatusAddress); value == "" {
			value = status
		} else if status != "" && status != value {
			value += "（状态地址 " + status + "）"
		}
		if value != "" {
			values = append(values, value)
		}
	}
	if len(values) == 0 {
		return "未登记"
	}
	return strings.Join(values, "、")
}

// Bind the API service before creating anything. A new-architecture server
// exposes its immutable upstream in /status even before the first changefeed.
// Older servers have no such field, so retain the metadata compatibility check.
func (c nativeHTTP) requireCluster(ctx context.Context, id uint64, status nativeStatus) error {
	if status.UpstreamID != 0 {
		if status.UpstreamID != id {
			endpoints, _ := nativePDAddresses(strings.Join(status.PDEndpoints, ","))
			return fmt.Errorf("该 TiCDC 服务绑定的是集群 %d（PD %s），与源库不一致", status.UpstreamID, strings.Join(endpoints, ", "))
		}
		return nil
	}
	var entries []struct {
		Key string `json:"key"`
	}
	if err := c.request(ctx, "GET", "/api/v2/unsafe/metadata", nil, &entries); err != nil {
		return fmt.Errorf("无法核实原生服务的源集群: %w", err)
	}
	ids := map[uint64]bool{}
	for _, entry := range entries {
		if strings.Contains(entry.Key, "/upstream/") {
			value, err := strconv.ParseUint(entry.Key[strings.LastIndex(entry.Key, "/")+1:], 10, 64)
			if err == nil {
				ids[value] = true
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	if len(ids) != 1 || !ids[id] {
		return errors.New("原生 TiCDC 服务未绑定唯一的所选源集群；请核实服务 --pd 地址")
	}
	return nil
}

type nativeBinding struct {
	Status      nativeStatus
	Info        TiDBNativeInfo
	EffectivePD []string
}

var tidbVersionPattern = regexp.MustCompile(`(?i)TiDB-v?(\d+)\.(\d+)`)

func tidbVersionAtLeast65(version string) bool {
	parts := tidbVersionPattern.FindStringSubmatch(version)
	if len(parts) != 3 {
		return false
	}
	major, _ := strconv.Atoi(parts[1])
	minor, _ := strconv.Atoi(parts[2])
	return major > 6 || major == 6 && minor >= 5
}

func inspectNativeBinding(ctx context.Context, t Task, source Endpoint) (nativeBinding, error) {
	var binding nativeBinding
	if err := validateTiDBSourceTask(t); err != nil {
		return binding, err
	}
	client := newNativeHTTP(t.TiDBCDCAddress)
	status, err := client.status(ctx)
	if err != nil {
		return binding, err
	}
	binding.Status = status
	binding.Info.TiCDCVersion = status.Version
	if hasIgnoreTargetColumns(t) && !status.TargetColumns {
		return binding, errors.New("源端 TiCDC 服务需要升级至支持下游维护字段的 TiBridge 版本")
	}
	binding.Info.Architecture = "旧架构/兼容模式"
	binding.Info.UpstreamID = status.UpstreamID
	binding.Info.PDEndpoints = append([]string(nil), status.PDEndpoints...)
	if endpoints, normalizeErr := nativePDAddresses(strings.Join(status.PDEndpoints, ",")); normalizeErr == nil {
		binding.Info.PDEndpoints = endpoints
	}
	if status.UpstreamID != 0 {
		binding.Info.Architecture = "新架构"
	}
	if status.Version == "" || status.Liveness != 0 {
		return binding, errors.New("原生 TiCDC 未就绪")
	}
	db, err := openNativeTaskDB(ctx, source, taskTimeZone(t), 10*time.Second)
	if err != nil {
		return binding, err
	}
	defer db.Close()
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&binding.Info.SourceVersion); err != nil {
		return binding, err
	}
	binding.Info.RegisteredTiCDC = registeredTiCDC(ctx, db)
	autoPD, err := sqlPDAddresses(ctx, db)
	if err != nil {
		return binding, err
	}
	binding.Info.SourcePDEndpoints = append([]string(nil), autoPD...)
	var sourceID uint64
	if strings.TrimSpace(t.TiDBPDAddress) != "" {
		manualPD, parseErr := nativePDAddresses(t.TiDBPDAddress)
		if parseErr != nil {
			return binding, fmt.Errorf("源库 PD 高级兜底地址: %w", parseErr)
		}
		manualID, reachable, probeErr := reachablePDCluster(ctx, manualPD)
		if probeErr != nil {
			return binding, fmt.Errorf("无法访问手工填写的 PD 地址: %w", probeErr)
		}
		if autoID, _, autoErr := reachablePDCluster(ctx, autoPD); autoErr == nil && autoID != manualID {
			return binding, errors.New("手工填写的 PD 不属于此 TiDB 源库，拒绝启动")
		}
		sourceID = manualID
		binding.EffectivePD = reachable
		binding.Info.PDDiscoverySource = "高级项手工填写"
	} else {
		var probeErr error
		sourceID, binding.EffectivePD, probeErr = reachablePDCluster(ctx, autoPD)
		if probeErr != nil {
			return binding, fmt.Errorf("无法访问源库 CLUSTER_INFO 登记的 PD 地址（%s）；请展开高级选项填写平台可访问的 PD 地址", strings.Join(autoPD, ", "))
		}
		binding.Info.PDDiscoverySource = "源库 CLUSTER_INFO 自动发现"
	}
	binding.Info.SourceClusterID = sourceID
	if (targetEngine(t) != "tidb" || len(nativeDispatchers(t)) > 0) && status.UpstreamID != sourceID {
		return binding, errors.New("TiDB 跨库或改名映射需要支持表路由并声明源 PD 集群的新架构 TiCDC")
	}
	if status.UpstreamID != 0 && !tidbVersionAtLeast65(binding.Info.SourceVersion) {
		return binding, fmt.Errorf("新架构 TiCDC 要求上游 TiDB 6.5 或更高版本；当前源库为 %s", binding.Info.SourceVersion)
	}
	if err := client.requireCluster(ctx, sourceID, status); err != nil {
		return binding, err
	}
	return binding, nil
}

func tiDBNativePreflight(ctx context.Context, t Task, source Endpoint) (Check, *TiDBNativeInfo) {
	c := Check{Name: "TiDB 原生 TiCDC 与 PD"}
	binding, err := inspectNativeBinding(ctx, t, source)
	info := binding.Info
	if len(binding.EffectivePD) > 0 {
		info.effectivePD = binding.EffectivePD[0]
		info.incrementalSQL = binding.Status.IncrementalSQL
	}
	if err != nil {
		c.Detail = err.Error()
		return c, &info
	}
	c.OK = true
	upstream := strconv.FormatUint(binding.Info.UpstreamID, 10)
	if binding.Info.UpstreamID == 0 {
		upstream = "由请求的源 PD 选择"
	}
	c.Detail = fmt.Sprintf("TiCDC %s；架构 %s；绑定上游 %s；服务 PD %s；源库 %s；源 PD %s（%s）；源库登记 TiCDC %s；同步时区 %s", binding.Info.TiCDCVersion, binding.Info.Architecture, upstream, strings.Join(binding.Info.PDEndpoints, ", "), binding.Info.SourceVersion, strings.Join(binding.EffectivePD, ", "), binding.Info.PDDiscoverySource, formatRegisteredTiCDC(binding.Info.RegisteredTiCDC), taskTimeZone(t))
	return c, &info
}

// pauseBoundFeed never writes the bootstrap state or acquires its handoff
// lock. A failed early request is retried by pauseTiDBTask after local exit.
func pauseBoundFeed(ctx context.Context, t Task, path string) {
	s, err := readNativeState(path)
	if err != nil || !nativeBound(s) || s.Generation == nil || s.FeedID != t.TiDBChangefeedID || s.Fingerprint != nativeFingerprint(t) {
		return
	}
	c := newNativeHTTP(t.TiDBCDCAddress)
	f, err := c.feed(ctx, s.FeedID)
	if err == nil && f.State != "stopped" && nativeFeedMatches(f, s, t) {
		_, _ = c.pauseFeed(ctx, f)
	}
}

func pauseTiDBTask(ctx context.Context, t Task, path string) error {
	return pauseTiDBTaskWithState(ctx, t, path, false)
}

func pauseTiDBTaskWithState(ctx context.Context, t Task, path string, required bool) error {
	s, err := readNativeState(path)
	if os.IsNotExist(err) {
		if required {
			return errors.New("缺少已接管新增表的 TiCDC 状态，无法确认 changefeed 已暂停")
		}
		if nativeUsesBootstrap(t) {
			if _, statErr := os.Stat(filepath.Join(filepath.Dir(path), nativeBootstrapFile)); !os.IsNotExist(statErr) {
				return errors.New("缺少 Web 引导身份，不能确认原生 changefeed 已暂停")
			}
		}
		return nil
	}
	if err != nil {
		return errors.New("原生恢复状态无法读取，不能确认暂停")
	}
	pending := nativeUsesBootstrap(t) && !nativeBound(s)
	var attempted bool
	if pending {
		attempted, err = bootstrapCreateAttempted(filepath.Dir(path), &s, t)
		if err != nil {
			return err
		}
	}
	c := newNativeHTTP(t.TiDBCDCAddress)
	f, err := c.feed(ctx, s.FeedID)
	if attempted && (errors.Is(err, errNativeMissing) || err == nil && f.CheckpointTS == 0) {
		// POST may already be committed before GET can observe its checkpoint.
		f, err = c.waitCreatedFeed(ctx, s.FeedID)
	}
	if errors.Is(err, errNativeMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	if pending {
		if s.SinkIdentity == "" {
			want := s.bootstrapSinkURL(t, "")
			if want == nil {
				return errors.New("引导目标地址无效")
			}
			s.SinkIdentity = nativeSinkIdentity(want)
		}
		if !attempted || !nativeBootstrapFeedMatches(f, s, t) {
			return errors.New("引导中的原生 changefeed 身份不符，拒绝暂停")
		}
		// Pin the generation before pause. The Engine still needs to confirm
		// transfer of history before the handoff can be marked complete.
		s.Generation = &f.Generation
		if err := writeNativeState(path, s); err != nil {
			return err
		}
	} else if !nativeFeedMatches(f, s, t) {
		return errors.New("原生 changefeed 身份与任务不符，拒绝操作")
	}
	_, err = c.pauseFeed(ctx, f)
	return err
}
func deleteTiDBFeed(ctx context.Context, t Task, path string) error {
	s, err := readNativeState(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	c := newNativeHTTP(t.TiDBCDCAddress)
	f, err := c.feed(ctx, s.FeedID)
	if errors.Is(err, errNativeMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	if !nativeFeedMatches(f, s, t) {
		return errors.New("原生 changefeed 身份不符，拒绝删除")
	}
	if _, err = c.pauseFeed(ctx, f); err != nil {
		return err
	}
	if err = c.request(ctx, "DELETE", "/api/v2/changefeeds/"+s.FeedID, nil, nil); err != nil {
		return err
	}
	for {
		_, err = c.feed(ctx, s.FeedID)
		if errors.Is(err, errNativeMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.New("原生 changefeed 删除尚未确认")
		case <-time.After(200 * time.Millisecond):
		}
	}
}
func tiDBCheckpoints(ctx context.Context, t Task, ownership ...string) ([]Checkpoint, error) {
	var s nativeState
	if nativeUsesBootstrap(t) {
		if len(ownership) == 0 {
			return nil, errors.New("缺少 TiDB 跨库任务的原生状态路径")
		}
		var err error
		s, err = readNativeState(ownership[0])
		if errors.Is(err, os.ErrNotExist) || err == nil && !nativeBound(s) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	}
	var f nativeFeed
	err := newNativeHTTP(t.TiDBCDCAddress).request(ctx, "GET", "/api/v2/changefeeds/"+t.TiDBChangefeedID+"?include_watermark=true", nil, &f)
	if errors.Is(err, errNativeMissing) {
		if nativeBound(s) {
			return nil, errors.New("TiDB 跨库任务的原生 changefeed 已被移除")
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if nativeBound(s) && !nativeFeedMatches(f, s, t) {
		return nil, errors.New("TiDB 跨库任务的原生 changefeed 身份不符")
	}
	if f.CheckpointTS == 0 {
		return nil, nil
	}
	at := time.UnixMilli(int64(f.CheckpointTS >> 18))
	ck := Checkpoint{Kind: "table", PositionFile: "tso:" + strconv.FormatUint(f.CheckpointTS, 10), PositionOffset: f.CheckpointTS, UpdatedAt: at.UTC().Format(time.RFC3339Nano)}
	if !nativeUsesBootstrap(t) && len(ownership) != 0 {
		// Retain legacy checkpoint behavior even if the optional independent
		// watermark cannot be associated with this task.
		s, _ = readNativeState(ownership[0])
	}
	ck.nativeFrontier = nativeFrontierForFeed(t, s, f, time.Now())
	return []Checkpoint{ck}, nil
}

func nativeLog(message string, fields string) {
	fmt.Printf("[%s] [INFO] [%q] %s\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), message, fields)
}

// RunTiDBWorker is a child mode of the packaged Web binary, so every supported
// Web platform ships the same worker and the existing PID lifecycle owns it.
func RunTiDBWorker(args []string) (retErr error) {
	flags := flag.NewFlagSet("tidb-worker", flag.ContinueOnError)
	taskFile := flags.String("task-file", "", "")
	mappingFile := flags.String("mapping", "", "")
	applier := flags.String("applier-name", "", "")
	sourceID := flags.String("source-id", "", "")
	cdcBinary := flags.String("cdc-binary", "", "")
	if err := flags.Parse(args); err != nil {
		return err
	}
	raw, err := os.ReadFile(*taskFile)
	if err != nil {
		return err
	}
	var t Task
	if err = json.Unmarshal(raw, &t); err != nil {
		return err
	}
	if t.Engine != "tidb" || *mappingFile != filepath.Join(filepath.Dir(*taskFile), "tables.json") || *applier != t.ID+"_table" || *sourceID != "tidb:"+t.ID+":table" {
		return errors.New("原生 TiDB worker 任务身份无效")
	}
	if err := validateTiDBSourceTask(t); err != nil {
		return err
	}
	if t.SnapshotConcurrency != 0 {
		if err := validateSnapshotConcurrency(t.SnapshotConcurrency); err != nil {
			return err
		}
	}
	dir := filepath.Dir(*taskFile)
	src, err := os.ReadFile(filepath.Join(dir, "source.pwd"))
	if err != nil {
		return err
	}
	dst, err := os.ReadFile(filepath.Join(dir, "target.pwd"))
	if err != nil {
		return err
	}
	defer func() {
		if retErr != nil {
			retErr = redactDBError(redactDBError(retErr, string(src)), string(dst))
		}
	}()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	watchWorkerStop(ctx, cancel)
	source, target := t.Source, t.Target
	source.Password, target.Password = string(src), string(dst)
	db, err := openNativeTaskDB(ctx, source, taskTimeZone(t), 30*time.Minute)
	if err != nil {
		return err
	}
	defer db.Close()
	if nativeUsesBootstrap(t) {
		return runNativeBootstrap(ctx, t, dir, *cdcBinary, db, source, string(dst))
	}
	out, err := openNativeTaskDB(ctx, target, taskTimeZone(t), 10*time.Second)
	if err != nil {
		return err
	}
	defer out.Close()
	binding, err := inspectNativeBinding(ctx, t, source)
	if err != nil {
		return err
	}
	cluster := binding.Info.SourceClusterID
	targetCluster, err := sqlClusterID(ctx, out)
	if err != nil {
		return err
	}
	c := newNativeHTTP(t.TiDBCDCAddress)
	stateFile := filepath.Join(dir, "tidb-native.json")
	s, err := tiDBTargetState(stateFile, t, cluster, targetCluster)
	if err != nil {
		return err
	}
	if err := writeNativeState(stateFile, s); err != nil {
		return err
	}
	// Even failure during initial copying must stop remote writers. A forced kill
	// is handled by the platform's pause path, which does not rely on worker PID.
	defer func() {
		if errors.Is(retErr, errNativeJoined) {
			retErr = nil
			return
		}
		// A user pause cancels an in-flight snapshot query or its throttle wait.
		// Keep real errors, including failure to confirm the remote pause, visible.
		if ctx.Err() != nil && errors.Is(retErr, context.Canceled) {
			retErr = nil
			nativeLog("tidb native worker stopped", "")
		}
		shutdown, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		if e := pauseTiDBTask(shutdown, t, stateFile); e != nil && retErr == nil {
			retErr = e
		}
	}()
	nativeLog("tidb native applier started", "[resumePosition=native]")
	f, feedErr := c.feed(ctx, s.FeedID)
	if errors.Is(feedErr, errNativeMissing) && s.Complete {
		return errors.New("原生恢复点已被删除，不能静默重新创建；请确认重新全量")
	}
	if feedErr != nil && !errors.Is(feedErr, errNativeMissing) {
		return feedErr
	}
	if errors.Is(feedErr, errNativeMissing) {
		if !s.canCreateInitialFeed() {
			return errors.New("原生 changefeed 已丢失，请重新全量")
		}
		// Fail closed if an existing target has data; no implicit deletion.
		var failures []structureFailure
		report := func(checked int, source string) {
			nativeLog("initial structure progress", fmt.Sprintf("[operation=prepare] [source=%q] [checked=%d] [failed=%d] [total=%d]", source, checked, len(failures), len(t.Objects)))
		}
		if targetTableMode(t) == TargetTableModeManaged && !s.FeedCreationPending {
			if err := executeManagedDDL(ctx, out, t, string(dst)); err != nil {
				return err
			}
		}
		for i, o := range t.Objects {
			report(i, o.Source)
			if err := prepareNativeTable(ctx, db, out, t, o, &s, stateFile); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				var fileError *os.PathError
				if errors.As(err, &fileError) {
					return err
				}
				fmt.Printf("[%s] [ERROR] [%q] [source=%q] [reason=%q]\n", time.Now().Format("2006/01/02 15:04:05.000 -07:00"), "initial structure object failed", o.Source, redactDBError(redactDBError(err, string(src)), string(dst)).Error())
				failures = append(failures, structureFailure{o.Source, err.Error()})
			}
		}
		report(len(t.Objects), "")
		if len(failures) != 0 {
			return errors.New(structureFailureSummary(failures))
		}
		if !s.FeedCreationPending {
			if err := db.QueryRowContext(ctx, "SELECT @@tidb_current_ts").Scan(&s.StartTS); err != nil {
				return err
			}
			s.FeedCreationPending = true
		}
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
		u, _ := url.Parse(sinkURI(t, string(dst)))
		q := u.Query()
		q.Set("safe-mode", "true")
		u.RawQuery = q.Encode()
		payload := map[string]any{"changefeed_id": s.FeedID, "start_ts": s.StartTS, "pd_addrs": binding.EffectivePD, "sink_uri": u.String(),
			"replica_config": map[string]any{
				"filter": map[string]any{"rules": nativeRules(t)}, "case_sensitive": true, "sink": nativeSinkConfig(t),
				"changefeed_error_stuck_duration": nativeCreateRetry(t),
			}}
		if err := c.request(ctx, "POST", "/api/v2/changefeeds", payload, nil); err != nil {
			// An explicit validation rejection is not an accepted creation. Allow
			// correcting the configuration without discarding copied targets.
			// Ambiguous network/5xx outcomes retain their start TSO.
			var rejected *nativeAPIError
			if errors.As(err, &rejected) && (rejected.status == 400 || rejected.status == 422) {
				if _, verifyErr := c.feed(ctx, s.FeedID); errors.Is(verifyErr, errNativeMissing) {
					s.StartTS = 0
					s.FeedCreationPending = false
					if persistErr := writeNativeState(stateFile, s); persistErr != nil {
						return persistErr
					}
				}
			}
			return err
		}
		f, err = c.waitCreatedFeed(ctx, s.FeedID)
		if err != nil {
			return err
		}
	}
	if !nativeFeedMatches(f, s, t) || !nativeFeedTimeZoneMatches(f, t) {
		return errors.New("原生 changefeed 起点、过滤对象、时区或集群身份不符，拒绝接管")
	}
	// TiDB can return zero for @@tidb_current_ts outside a transaction. Native
	// TiCDC then chooses the start TSO; persist it so subsequent restarts still
	// verify the exact start, rather than retaining the initial zero sentinel.
	if s.StartTS == 0 {
		if f.StartTS == 0 {
			return errors.New("原生 TiCDC 尚未返回有效起点，不能启动快照")
		}
		s.StartTS = f.StartTS
	}
	if s.FeedCreationPending || s.SnapshotTS == 0 && !s.Complete || s.Generation == nil && f.Generation != (nativeGeneration{}) {
		if f.Generation != (nativeGeneration{}) {
			s.Generation = &f.Generation
		}
		s.FeedCreationPending = false
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
	}
	if !s.Complete {
		f, err = c.pauseFeed(ctx, f)
		if err != nil {
			return err
		}
		if f.CheckpointTS == 0 {
			return errors.New("原生 TiCDC 未返回可读恢复点")
		}
		if s.SnapshotTS != 0 && s.SnapshotTS != f.CheckpointTS {
			return errors.New("未完成快照的原生恢复点被外部移动；拒绝漏数据恢复")
		}
		s.SnapshotTS = f.CheckpointTS
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
		total, err := copyNativeTables(ctx, db, out, t, *taskFile, s.SnapshotTS)
		if err != nil {
			return err
		}
		s.SnapshotRows = total
		s.Complete = true
		if err := writeNativeState(stateFile, s); err != nil {
			return err
		}
		nativeLog("tidb native snapshot completed", fmt.Sprintf("[rows=%d] [snapshotTS=%d]", total, s.SnapshotTS))
	}
	if err := c.request(ctx, "POST", "/api/v2/changefeeds/"+s.FeedID+"/resume", map[string]any{}, nil); err != nil {
		return err
	}
	nativeLog("tidb cdc streaming started", "[changefeed="+s.FeedID+"] [incrementalCounters=sink-metrics]")
	return watchNativeFeed(ctx, c, t, s)
}

// Older upstream servers reject a zero backoff duration.
const legacyNativeRetryHorizon = 100 * 365 * 24 * time.Hour

// Configure retries before the first write. Updating a running feed requires
// pause/resume, which can replay transactions ahead of its durable checkpoint.
func nativeCreateRetry(t Task) time.Duration {
	if t.ErrorStuckMinutes == 0 {
		return legacyNativeRetryHorizon
	}
	return time.Duration(t.ErrorStuckMinutes) * time.Minute
}

// Only update the replica configuration after durable handoff. Changing the
// create request during an unfinished bootstrap would invalidate its digest.
func configureNativeRetries(ctx context.Context, c nativeHTTP, t Task, s nativeState) error {
	path := "/api/v2/changefeeds/" + s.FeedID
	var detail struct {
		Replica map[string]json.RawMessage `json:"config"`
	}
	// Preserve unknown replica fields and integer precision across the API update.
	read := func() (nativeFeed, error) {
		var raw json.RawMessage
		if err := c.request(ctx, "GET", path, nil, &raw); err != nil {
			return nativeFeed{}, err
		}
		var f nativeFeed
		if err := json.Unmarshal(raw, &f); err != nil {
			return f, err
		}
		if !nativeFeedMatches(f, s, t) || !nativeFeedTimeZoneMatches(f, t) {
			return f, errors.New("原生 changefeed 身份或路由已变化")
		}
		detail.Replica = nil
		return f, json.Unmarshal(raw, &detail)
	}
	f, err := read()
	if err != nil {
		return err
	}
	duration := time.Duration(t.ErrorStuckMinutes) * time.Minute
	key := "changefeed_error_stuck_duration"
	want := strconv.FormatInt(int64(duration), 10)
	if string(detail.Replica[key]) == want || duration == 0 && string(detail.Replica[key]) == strconv.FormatInt(int64(legacyNativeRetryHorizon), 10) {
		return nil
	}
	if detail.Replica == nil {
		return errors.New("原生服务未返回 changefeed 配置")
	}
	generation := f.Generation
	if _, err = c.pauseFeed(ctx, f); err != nil {
		return err
	}
	f, err = read()
	if err != nil {
		return err
	}
	if f.State != "stopped" || generation != f.Generation || detail.Replica == nil {
		return errors.New("更新重试策略前无法确认 changefeed 已暂停")
	}
	for _, raw := range detail.Replica {
		if bytes.Contains(raw, []byte("******")) {
			return errors.New("原生配置含脱敏字段，无法安全回写重试策略")
		}
	}
	detail.Replica[key] = json.RawMessage(want)
	update := func() error {
		return c.request(ctx, "PUT", path, map[string]any{"replica_config": detail.Replica}, nil)
	}
	if err := update(); err != nil {
		var api *nativeAPIError
		if duration != 0 || !errors.As(err, &api) || !strings.Contains(api.code, "ErrInvalidReplicaConfig") {
			return err
		}
		detail.Replica[key] = json.RawMessage(strconv.FormatInt(int64(legacyNativeRetryHorizon), 10))
		if err := update(); err != nil {
			return err
		}
	}
	return c.request(ctx, "POST", path+"/resume", map[string]any{}, nil)
}

func watchNativeFeed(ctx context.Context, c nativeHTTP, t Task, s nativeState) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	if err := configureNativeRetries(ctx, c, t, s); err != nil {
		return err
	}
	var retrySince time.Time
	root := os.Getenv("TIBRIDGE_JOIN_ROOT")
	var progress chan uint64
	if root != "" && os.Getenv("TIBRIDGE_JOIN_WORKER") == "" {
		progress = make(chan uint64, 1)
		watchCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		defer func() { cancel(); <-done }()
		go func() {
			defer close(done)
			watches := nativeWatches{}
			for {
				select {
				case <-watchCtx.Done():
					return
				case frontier := <-progress:
					watches.poll(watchCtx, c, root, t, s, frontier)
				}
			}
		}()
	}
	for {
		select {
		case <-ctx.Done():
			nativeLog("tidb cdc streaming stopped", "")
			return nil
		case <-ticker.C:
			f, err := c.feed(ctx, s.FeedID)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				if nativeTransient(err) {
					if retrySince.IsZero() {
						retrySince = time.Now()
						nativeLog("原生 TiCDC 状态读取失败，正在重试", "")
					}
					if t.ErrorStuckMinutes == 0 || time.Since(retrySince) < time.Duration(t.ErrorStuckMinutes)*time.Minute {
						continue
					}
				}
				return err
			}
			retrySince = time.Time{}
			if !nativeFeedMatches(f, s, t) || !nativeFeedTimeZoneMatches(f, t) {
				return errors.New("原生 changefeed 配置在运行期间变化，已停止平台任务")
			}
			if f.State == "failed" || f.State == "finished" || f.State == "stopped" || f.Error != nil && f.State != "warning" {
				return fmt.Errorf("原生 changefeed 状态 %s，请检查原生服务脱敏日志", f.State)
			}
			if f.State == "normal" && f.Error == nil && f.CheckpointTS > 0 {
				if nativeHandoff(root, t) {
					return errNativeJoined
				}
				select {
				case progress <- f.CheckpointTS:
				default:
				}
			}
			nativeLog("tidb native checkpoint", fmt.Sprintf("[checkpointPosition=tso:%d] [checkpointLagSeconds=%.3f]", f.CheckpointTS, nonNegative(time.Since(time.UnixMilli(int64(f.CheckpointTS>>18))).Seconds())))
		}
	}
}

// The source and target pools set the task time zone on every connection.
func copyNativeTables(ctx context.Context, source, target *sql.DB, t Task, taskFile string, tso uint64) (int64, error) {
	workers := min(max(1, t.SnapshotConcurrency), len(t.Objects))
	source.SetMaxOpenConns(workers)
	target.SetMaxOpenConns(workers)
	jobs := make(chan Object, len(t.Objects))
	for _, o := range t.Objects {
		jobs <- o
	}
	close(jobs)
	group, ctx := errgroup.WithContext(ctx)
	var total atomic.Int64
	for range workers {
		group.Go(func() error {
			reader, err := source.Conn(ctx)
			if err != nil {
				return err
			}
			defer reader.Close()
			if _, err := reader.ExecContext(ctx, "SET SESSION tidb_snapshot='"+strconv.FormatUint(tso, 10)+"'"); err != nil {
				return err
			}
			writer, err := target.Conn(ctx)
			if err != nil {
				return err
			}
			defer writer.Close()
			task := t // Each reader refreshes its speed from the task file between pages.
			for o := range jobs {
				n, err := copyNativeSnapshot(ctx, reader, writer, o, &task, taskFile)
				if err != nil {
					return err
				}
				total.Add(n)
				pause := 500 * time.Millisecond
				if task.SnapshotSpeed == "low" {
					pause = 2 * time.Second
				} else if task.SnapshotSpeed == "high" {
					pause = 0
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(pause):
				}
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return 0, err
	}
	return total.Load(), nil
}

func copyNativeSnapshot(ctx context.Context, source *sql.Conn, target *sql.Conn, o Object, t *Task, taskFile string) (int64, error) {
	rel, err := relationFromObject(Task{Engine: "tidb"}, o)
	if err != nil {
		return 0, err
	}
	q := rel.quoted("tidb")
	destination := sourceRelation{o.TargetSchema, o.TargetTable}.quoted("tidb")
	// Use a non-null unique index. PRIMARY is preferred; nullable indexes are
	// deliberately excluded, matching native TiCDC's eligible-table contract.
	rows, err := source.QueryContext(ctx, `SELECT s.INDEX_NAME,s.COLUMN_NAME FROM information_schema.STATISTICS s JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA=s.TABLE_SCHEMA AND c.TABLE_NAME=s.TABLE_NAME AND c.COLUMN_NAME=s.COLUMN_NAME WHERE s.TABLE_SCHEMA=? AND s.TABLE_NAME=? AND s.NON_UNIQUE=0 AND s.INDEX_NAME IN (SELECT s2.INDEX_NAME FROM information_schema.STATISTICS s2 JOIN information_schema.COLUMNS c2 ON c2.TABLE_SCHEMA=s2.TABLE_SCHEMA AND c2.TABLE_NAME=s2.TABLE_NAME AND c2.COLUMN_NAME=s2.COLUMN_NAME WHERE s2.TABLE_SCHEMA=? AND s2.TABLE_NAME=? AND s2.NON_UNIQUE=0 GROUP BY s2.INDEX_NAME HAVING SUM(c2.IS_NULLABLE='YES')=0) ORDER BY (s.INDEX_NAME='PRIMARY') DESC,s.INDEX_NAME,s.SEQ_IN_INDEX`, rel.schema, rel.name, rel.schema, rel.name)
	if err != nil {
		return 0, err
	}
	var keys []string
	index := ""
	for rows.Next() {
		var ix, k string
		if err := rows.Scan(&ix, &k); err != nil {
			rows.Close()
			return 0, err
		}
		if index == "" {
			index = ix
		}
		if ix == index {
			keys = append(keys, k)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		return 0, errors.New("TiDB 快照要求全部列非空的唯一键")
	}
	projectionRows, err := source.QueryContext(ctx, "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND (GENERATION_EXPRESSION IS NULL OR GENERATION_EXPRESSION='') ORDER BY ORDINAL_POSITION", rel.schema, rel.name)
	if err != nil {
		return 0, err
	}
	var projection []string
	for projectionRows.Next() {
		var col string
		if err := projectionRows.Scan(&col); err != nil {
			projectionRows.Close()
			return 0, err
		}
		if nativeOwnedColumn(o.IgnoreTargetColumns, col) {
			continue
		}
		projection = append(projection, "`"+strings.ReplaceAll(col, "`", "``")+"`")
	}
	err = projectionRows.Err()
	projectionRows.Close()
	if err != nil {
		return 0, err
	}
	if len(projection) == 0 {
		return 0, errors.New("源表没有可写列")
	}
	var last []any
	var copied int64
	started := time.Now()
	keySQL := make([]string, len(keys))
	for i, k := range keys {
		keySQL[i] = "`" + strings.ReplaceAll(k, "`", "``") + "`"
	}
	for {
		statement := "SELECT " + strings.Join(projection, ",") + " FROM " + q
		var args []any
		if last != nil {
			statement += " WHERE (" + strings.Join(keySQL, ",") + ") > (" + strings.TrimRight(strings.Repeat("?,", len(keys)), ",") + ")"
			args = last
		}
		statement += " ORDER BY " + strings.Join(keySQL, ",") + " LIMIT 256"
		result, err := source.QueryContext(ctx, statement, args...)
		if err != nil {
			return copied, err
		}
		cols, err := result.Columns()
		if err != nil {
			result.Close()
			return copied, err
		}
		columnSQL := make([]string, len(cols))
		keyPositions := make([]int, len(keys))
		for i := range keyPositions {
			keyPositions[i] = -1
		}
		for i, col := range cols {
			columnSQL[i] = "`" + strings.ReplaceAll(col, "`", "``") + "`"
			for j, k := range keys {
				if col == k {
					keyPositions[j] = i
				}
			}
		}
		for _, pos := range keyPositions {
			if pos < 0 {
				result.Close()
				return copied, errors.New("唯一键列未出现在快照投影")
			}
		}
		insertPrefix := "REPLACE INTO " + destination + " (" + strings.Join(columnSQL, ",") + ") VALUES "
		suffix := ""
		if len(o.IgnoreTargetColumns) > 0 {
			// Replaying a snapshot page must preserve values set downstream.
			// REPLACE would delete the row and reset the omitted columns.
			insertPrefix = "INSERT INTO " + destination + " (" + strings.Join(columnSQL, ",") + ") VALUES "
			updates := make([]string, 0, len(columnSQL))
			for _, col := range columnSQL {
				updates = append(updates, col+"=VALUES("+col+")")
			}
			suffix = " ON DUPLICATE KEY UPDATE " + strings.Join(updates, ",")
		}
		rowSQL := "(" + strings.TrimRight(strings.Repeat("?,", len(cols)), ",") + ")"
		values := []any{}
		batchRows := 0
		pageRows := 0
		batchBytes := 0
		flush := func() error {
			if batchRows == 0 {
				return nil
			}
			_, e := target.ExecContext(ctx, insertPrefix+strings.TrimRight(strings.Repeat(rowSQL+",", batchRows), ",")+suffix, values...)
			if e != nil {
				return e
			}
			copied += int64(batchRows)
			values = nil
			batchRows = 0
			batchBytes = 0
			return nil
		}
		for result.Next() {
			v := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range v {
				ptrs[i] = &v[i]
			}
			if err := result.Scan(ptrs...); err != nil {
				result.Close()
				return copied, err
			}
			size := 0
			for i, x := range v {
				if b, ok := x.([]byte); ok {
					// Keep an empty SQL value distinct from NULL while owning the
					// driver's row buffer until the batch is written.
					v[i] = bytes.Clone(b)
					size += len(b)
				} else {
					size += 32
				}
			}
			if size > 16<<20 {
				result.Close()
				return copied, errors.New("快照单行超过 16MiB，当前平台快照需专用大行迁移方案")
			}
			if batchBytes+size > 4<<20 || len(values)+len(v) > 60000 {
				if err := flush(); err != nil {
					result.Close()
					return copied, err
				}
			}
			values = append(values, v...)
			batchRows++
			batchBytes += size
			pageRows++
			last = make([]any, len(keys))
			for i, p := range keyPositions {
				last[i] = v[p]
			}
		}
		err = result.Err()
		result.Close()
		if err != nil {
			return copied, err
		}
		if err := flush(); err != nil {
			return copied, err
		}
		nativeLog("tidb snapshot progress", fmt.Sprintf("[table=%s] [rowsRead=%d] [tableRowsRead=%d] [rowsPerSecond=%.2f]", o.Source, copied, copied, float64(copied)/time.Since(started).Seconds()))
		if pageRows < 256 {
			break
		}
		// Read the task's latest persisted speed, without restarting capture.
		if data, e := os.ReadFile(taskFile); e == nil {
			var current Task
			if json.Unmarshal(data, &current) == nil {
				t.SnapshotSpeed = current.SnapshotSpeed
			}
		}
		pause := 75 * time.Millisecond
		if t.SnapshotSpeed == "low" {
			pause = 250 * time.Millisecond
		} else if t.SnapshotSpeed == "high" {
			pause = 0
		}
		select {
		case <-ctx.Done():
			return copied, ctx.Err()
		case <-time.After(pause):
		}
	}
	nativeLog("tidb snapshot copied a table", fmt.Sprintf("[table=%s] [rows=%d]", o.Source, copied))
	return copied, nil
}

func (c *Controller) TiDBSourcePreflight(ctx context.Context, source Endpoint, cdc, pd string, zones ...string) Preflight {
	zone := "UTC"
	if len(zones) > 0 {
		zone = zones[0]
	}
	result := c.Preflight(ctx, "tidb", source)
	if allChecksPass(result.Checks) {
		check, info := tiDBNativePreflight(ctx, Task{Engine: "tidb", Source: source, TiDBCDCAddress: cdc, TiDBPDAddress: pd, TiDBTimeZone: zone}, source)
		check.Detail = RedactPublicText(check.Detail, source.Password)
		result.Checks = append(result.Checks, check)
		result.TiDBNative = info
	}
	return result
}

// Check target identity before the platform reports a successful start. Different
// SQL addresses can still refer to the same cluster.
func tiDBTargetClusterCheck(ctx context.Context, t Task, target Endpoint, sourceID uint64, statePath string) Check {
	check := Check{Name: "TiDB 源目标集群隔离"}
	if sourceID == 0 {
		check.Detail = "请先通过 TiDB 原生服务与源库绑定核对"
		return check
	}
	db, err := openDB(ctx, "tidb", target)
	if err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	defer db.Close()
	id, err := sqlClusterID(ctx, db)
	if err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	if _, err := tiDBTargetState(statePath, t, sourceID, id); err != nil {
		check.Detail = err.Error()
		return check
	}
	check.OK = true
	check.Detail = "源端与目标端为不同 TiDB 集群"
	return check
}

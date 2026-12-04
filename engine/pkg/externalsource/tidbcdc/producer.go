// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbcdc

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

func getJSON(ctx context.Context, endpoint string, out any) error {
	return getJSONWithTransport(ctx, endpoint, out, nil)
}

func getJSONWithTransport(ctx context.Context, endpoint string, out any, transport http.RoundTripper) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return invalid("producer/PD endpoint must be an http(s) URL without credentials")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "create producer request")
	}
	client := &http.Client{
		Transport:     transport,
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return errors.WrapError(errors.ErrSQLTargetQuery, err, "query TiDB CDC/PD identity")
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests {
		return errors.ErrSQLTargetQuery.GenWithStackByArgs("TiDB CDC/PD API temporarily unavailable")
	}
	if resp.StatusCode != http.StatusOK {
		return invalid("producer/PD API did not return HTTP 200")
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read producer response")
	}
	if len(b) > 4<<20 {
		return invalid("producer API response is oversized")
	}
	if err := json.Unmarshal(b, out); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode producer response")
	}
	return nil
}

// ClusterIdentity binds a SQL connection to the PD cluster through its actual
// advertised PD member addresses. A TiDB SQL node ID is not a cluster ID.
// HTTPS uses the system certificate roots. The SQL connection has its own TLS
// settings; endpoints must refer to the same trusted deployment.
func ClusterIdentity(ctx context.Context, db *sql.DB, pdURL string) (string, error) {
	return ClusterIdentityWithTLS(ctx, db, pdURL, nil)
}

// ClusterIdentityWithTLS uses the supplied cluster credentials for PD HTTPS
// requests. A nil config uses the default system trust and HTTP transport.
func ClusterIdentityWithTLS(ctx context.Context, db *sql.DB, pdURL string, tlsConfig *tls.Config) (string, error) {
	if pdURL == "" {
		return "", invalid("bidirectional TiDB requires a verified PD cluster identity (--bidirectional-tidb-pd-url)")
	}
	var transport http.RoundTripper
	if tlsConfig != nil {
		endpoint, err := url.Parse(pdURL)
		if err != nil || endpoint.Scheme != "https" {
			return "", invalid("PD cluster identity with TLS requires an HTTPS endpoint")
		}
		tlsTransport := &http.Transport{
			Proxy:             http.ProxyFromEnvironment,
			TLSClientConfig:   tlsConfig.Clone(),
			ForceAttemptHTTP2: true,
		}
		defer tlsTransport.CloseIdleConnections()
		transport = tlsTransport
	}

	var cluster struct {
		ID uint64 `json:"id"`
	}
	if err := getJSONWithTransport(ctx, strings.TrimRight(pdURL, "/")+"/pd/api/v1/cluster", &cluster, transport); err != nil {
		return "", err
	}
	var members struct {
		Members []struct {
			ClientURLs []string `json:"client_urls"`
		} `json:"members"`
	}
	if err := getJSONWithTransport(ctx, strings.TrimRight(pdURL, "/")+"/pd/api/v1/members", &members, transport); err != nil {
		return "", err
	}
	addresses := map[string]bool{}
	for _, m := range members.Members {
		for _, endpoint := range m.ClientURLs {
			u, err := url.Parse(endpoint)
			if err != nil {
				return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "parse PD advertised address")
			}
			addresses[u.Host] = true
		}
	}
	if cluster.ID == 0 || len(addresses) == 0 {
		return "", invalid("PD cluster identity/members are empty")
	}
	rows, err := db.QueryContext(ctx, "SELECT INSTANCE FROM INFORMATION_SCHEMA.CLUSTER_INFO WHERE TYPE='pd'")
	if err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "match TiDB SQL and PD cluster")
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var address string
		if err := rows.Scan(&address); err != nil {
			return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read SQL PD members")
		}
		seen[address] = true
	}
	if err := rows.Err(); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read SQL PD members")
	}
	if !reflect.DeepEqual(addresses, seen) {
		return "", invalid("SQL connection and PD endpoint advertise different PD members")
	}
	return "tidb:" + strconv.FormatUint(cluster.ID, 10), nil
}

const StartTSProducerVersion = "v8.5.8-bidir.startts.1"

// Producer pins one startTs-capable file-storage changefeed. The native reader currently
// accepts this verified format only, with no dispatcher/column/event filters,
// no table splitting, and complete old values for DELETE and UPDATE.
type Producer struct {
	URL, FeedID, Dir, ClusterID string
	Tables                      []string
	StartTS                     uint64
	Hash                        string
}

type feedDetail struct {
	ID             string          `json:"id"`
	UpstreamID     uint64          `json:"upstream_id"`
	SinkURI        string          `json:"sink_uri"`
	CreateTime     string          `json:"create_time"`
	StartTS        uint64          `json:"start_ts"`
	State          string          `json:"state"`
	CreatorVersion string          `json:"creator_version"`
	Config         json.RawMessage `json:"config"`
}

func (p *Producer) inspect(ctx context.Context) (feedDetail, string, error) {
	var d feedDetail
	if p.FeedID == "" || strings.ContainsAny(p.FeedID, "/?#") {
		return d, "", invalid("invalid changefeed ID")
	}
	if err := getJSON(ctx, strings.TrimRight(p.URL, "/")+"/api/v2/changefeeds/"+url.PathEscape(p.FeedID), &d); err != nil {
		return d, "", err
	}
	if d.CreatorVersion != StartTSProducerVersion {
		return d, "", invalid("changefeed must be created by " + StartTSProducerVersion + " to publish native transaction startTs")
	}
	if d.ID != p.FeedID || strconv.FormatUint(d.UpstreamID, 10) != p.ClusterID || d.StartTS == 0 || d.CreateTime == "" || d.State != "normal" {
		return d, "", invalid("changefeed identity, version or running state differs from the verified producer")
	}
	u, err := url.Parse(d.SinkURI)
	if err != nil {
		return d, "", errors.WrapError(errors.ErrExternalSourceFeed, err, "parse producer sink")
	}
	q := u.Query()
	if u.Scheme != "file" || u.Host != "" || filepath.Clean(u.Path) != filepath.Clean(p.Dir) || q.Get("protocol") != "canal-json" || q.Get("enable-tidb-extension") != "true" {
		return d, "", invalid("changefeed must publish canal-json with TiDB extensions into the configured local directory")
	}
	for key := range q {
		if key != "protocol" && key != "enable-tidb-extension" && key != "flush-interval" {
			return d, "", invalid("unverified storage sink option: " + key)
		}
	}
	var cfg struct {
		Filter struct {
			Rules            []string          `json:"rules"`
			IgnoreTxnStartTS []uint64          `json:"ignore_txn_start_ts"`
			EventFilters     []json.RawMessage `json:"event_filters"`
		} `json:"filter"`
		Sink struct {
			Protocol        string            `json:"protocol"`
			DateSeparator   string            `json:"date_separator"`
			FileIndexWidth  int               `json:"file_index_width"`
			OnlyUpdated     bool              `json:"only_output_updated_columns"`
			DeleteKeyOnly   bool              `json:"delete_only_output_handle_key_columns"`
			ColumnSelectors []json.RawMessage `json:"column_selectors"`
			Dispatchers     []json.RawMessage `json:"dispatchers"`
		} `json:"sink"`
		Scheduler struct {
			AcrossNodes bool `json:"enable_table_across_nodes"`
		} `json:"scheduler"`
	}
	if err := json.Unmarshal(d.Config, &cfg); err != nil {
		return d, "", errors.WrapError(errors.ErrExternalSourceFeed, err, "parse producer configuration")
	}
	rules := append([]string(nil), cfg.Filter.Rules...)
	want := append([]string(nil), p.Tables...)
	sort.Strings(rules)
	sort.Strings(want)
	if !reflect.DeepEqual(rules, want) || len(cfg.Filter.EventFilters) != 0 || len(cfg.Filter.IgnoreTxnStartTS) != 0 || cfg.Sink.Protocol != "canal-json" || cfg.Sink.DateSeparator != "day" || cfg.Sink.FileIndexWidth != 20 || cfg.Sink.OnlyUpdated || cfg.Sink.DeleteKeyOnly || len(cfg.Sink.ColumnSelectors) != 0 || len(cfg.Sink.Dispatchers) != 0 || cfg.Scheduler.AcrossNodes {
		return d, "", invalid("producer must capture exactly all business tables and ledger, full images, v1 day layout and unsplit tables")
	}
	bindingConfig, err := fileProducerBindingConfig(d.Config)
	if err != nil {
		return d, "", errors.WrapError(errors.ErrExternalSourceFeed, err, "normalize producer binding configuration")
	}
	b, err := json.Marshal(struct {
		ID            string
		Upstream      uint64
		Sink, Created string
		Start         uint64
		Config        json.RawMessage
	}{d.ID, d.UpstreamID, d.SinkURI, d.CreateTime, d.StartTS, bindingConfig})
	if err != nil {
		return d, "", errors.WrapError(errors.ErrExternalSourceFeed, err, "encode producer binding")
	}
	return d, Binding(b), nil
}

func fileProducerBindingConfig(raw json.RawMessage) (json.RawMessage, error) {
	var config, sink map[string]json.RawMessage
	if err := json.Unmarshal(raw, &config); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(config["sink"], &sink); err != nil {
		return nil, err
	}
	if syncPoint := string(config["enable_sync_point"]); syncPoint == "" || syncPoint == "null" || syncPoint == "false" {
		omitProducerDefault(config, "enable_sync_point", "false")
		omitProducerDefault(config, "sync_point_interval", "600000000000")
		omitProducerDefault(config, "sync_point_retention", "86400000000000")
	}
	omitProducerDefault(config, "bdr_mode", "false")
	omitProducerDefault(sink, "content_compatible", "false")
	omitProducerDefault(sink, "delete_only_output_handle_key_columns", "false")
	omitProducerDefault(sink, "only_output_updated_columns", "false")
	omitProducerDefault(sink, "encoder_concurrency", "32")
	sinkJSON, err := json.Marshal(sink)
	if err != nil {
		return nil, err
	}
	config["sink"] = sinkJSON
	return json.Marshal(config)
}

func omitProducerDefault(fields map[string]json.RawMessage, name, defaultJSON string) {
	if value := string(fields[name]); value == "null" || value == defaultJSON {
		delete(fields, name)
	}
}

// Bind records a producer's immutable identity before a new target checkpoint
// is saved. Its hash must also be included in the target's replication binding.
func (p *Producer) Bind(ctx context.Context) error {
	var status struct {
		Version    string `json:"version"`
		UpstreamID uint64 `json:"upstream_id"`
	}
	if err := getJSON(ctx, strings.TrimRight(p.URL, "/")+"/api/v2/status", &status); err != nil {
		return err
	}
	if status.Version != StartTSProducerVersion || strconv.FormatUint(status.UpstreamID, 10) != p.ClusterID {
		return invalid("native producer must run " + StartTSProducerVersion + " on the verified TiDB upstream")
	}
	d, hash, err := p.inspect(ctx)
	if err != nil {
		return err
	}
	p.StartTS, p.Hash = d.StartTS, hash
	return nil
}

// Verify rejects feed recreation or reconfiguration even when its ID is reused.
func (p *Producer) Verify(ctx context.Context) error {
	d, hash, err := p.inspect(ctx)
	if err != nil {
		return err
	}
	if hash != p.Hash || d.StartTS != p.StartTS {
		return invalid("changefeed was recreated or reconfigured")
	}
	return nil
}

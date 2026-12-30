// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	apiv2 "github.com/pingcap/ticdc/api/v2"
	apiv2client "github.com/pingcap/ticdc/pkg/api/v2"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/tidbcdc"
	"github.com/pingcap/ticdc/pkg/util"
)

const transferTimeout = 45 * time.Second

var simpleName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Start loads a fixed-TSO TiDB snapshot and creates a native changefeed
// from that exact TSO. A failed run leaves its bounded GC lease to expire. A
// completed run records the native generation before releasing the lease.
// The configured SQL endpoints must stay bound to the same deployment. This
// first version uses the classic/default keyspace and UTC sessions.
func Start(ctx context.Context, cfg Config, pdURL string, pd PDClient, api apiv2client.APIV2Interface) (Handoff, error) {
	return runBootstrap(ctx, cfg, pdURL, pd, api, false)
}

// CheckIncremental verifies the exact catalog and routing rules used on first
// start. It never opens the state file, takes a GC lease or creates a feed.
func CheckIncremental(ctx context.Context, cfg Config, pdURL string, pd PDClient, api apiv2client.APIV2Interface) (Handoff, error) {
	if !cfg.IncrementalOnly {
		return Handoff{}, bootstrapConfigError("--check-only requires --incremental-only")
	}
	return runBootstrap(ctx, cfg, pdURL, pd, api, true)
}

func runBootstrap(ctx context.Context, cfg Config, pdURL string, pd PDClient, api apiv2client.APIV2Interface, checkOnly bool) (Handoff, error) {
	if !kerneltype.IsClassic() || cfg.Keyspace != common.DefaultKeyspaceName {
		return Handoff{}, bootstrapConfigError("native bootstrap requires classic TiDB and the default keyspace")
	}
	if cfg.StartTS <= 1 || pd == nil || api == nil {
		return Handoff{}, bootstrapConfigError("native bootstrap requires a fixed start TSO, source PD and TiCDC API clients")
	}
	uri, err := normalizeTargetURI(cfg.TargetURI)
	if err != nil {
		return Handoff{}, err
	}
	request, err := nativeChangefeedRequest(cfg, uri)
	if err != nil {
		return Handoff{}, err
	}
	clusterID, err := verifyNativeSource(ctx, cfg, pdURL, pd, api.Status())
	if err != nil {
		return Handoff{}, err
	}
	cfg.SourceClusterID = clusterID
	digest, err := nativeRequestDigest(request, clusterID)
	if err != nil {
		return Handoff{}, err
	}
	cfg.FeedDigest = digest
	cfg.VerifySourceAndLease = context.Cause
	binding, uri, err := cfg.validate()
	if err != nil {
		return Handoff{}, err
	}
	backend, err := bindSnapshotTarget(ctx, &binding, uri)
	if err != nil {
		return Handoff{}, err
	}
	if backend != nil {
		defer backend.Close()
	}
	if checkOnly {
		if err := inspectTables(ctx, cfg, binding, uri, backend); err != nil {
			return Handoff{}, err
		}
		return binding, nil
	}
	stateDB, err := openState(cfg.StateFile)
	if err != nil {
		return Handoff{}, err
	}
	defer stateDB.Close()
	state, err := loadState(stateDB, binding)
	if err != nil {
		return Handoff{}, err
	}

	feedClient := api.Changefeeds()
	feed, err := lookupFeed(ctx, feedClient, request)
	if err != nil {
		return Handoff{}, err
	}
	if feed != nil && (state == nil || !state.Ready || !state.CreateAttempted) {
		return Handoff{}, bootstrapConfigError("changefeed ID already exists before bootstrap creation; use a different task and empty targets")
	}
	if feed == nil && state != nil && state.NativeGID != "" {
		return Handoff{}, bootstrapConfigError("the native changefeed recorded by bootstrap was removed")
	}
	leaseID := bootstrapLeaseID(binding, cfg.StateFile)
	if feed != nil {
		if err := verifyNativeFeed(feed, request, clusterID, state.NativeGID); err != nil {
			return Handoff{}, err
		}
		if nativeOwnsHistory(feed, request.StartTs) {
			if err := verifyTiDBTargetForHandoff(ctx, backend); err != nil {
				return Handoff{}, err
			}
			if err := markNativeFeed(state, feed); err != nil {
				return Handoff{}, err
			}
			if err := state.save(stateDB); err != nil {
				return Handoff{}, err
			}
			if err := releaseTransferredLease(ctx, pd, leaseID, cfg.StartTS); err != nil {
				return Handoff{}, err
			}
			return binding, nil
		}
	}

	protected, stop, err := acquireLease(ctx, pd, leaseID, cfg.StartTS, time.Minute)
	if err != nil {
		return Handoff{}, err
	}
	defer stop()
	if feed == nil {
		if _, err := loadSnapshot(protected, cfg, binding, uri, stateDB, backend); err != nil {
			if cause := context.Cause(protected); cause != nil {
				return Handoff{}, cause
			}
			return Handoff{}, err
		}
		state, err = loadState(stateDB, binding)
		if err != nil {
			return Handoff{}, err
		}
		if state == nil || !state.Ready {
			return Handoff{}, bootstrapConfigError("durable snapshot handoff is not ready")
		}
		if err := verifyTiDBTargetForHandoff(protected, backend); err != nil {
			return Handoff{}, err
		}
		state.CreateAttempted = true
		if err := state.save(stateDB); err != nil {
			return Handoff{}, err
		}
		// A request may have committed when its response is lost. Do not
		// publish anything based on POST output; inspect the actual native feed.
		createCtx, cancel := context.WithTimeout(protected, 20*time.Second)
		_, createErr := feedClient.Create(createCtx, request, request.Keyspace)
		cancel()
		feed, err = lookupFeed(protected, feedClient, request)
		if err != nil {
			return Handoff{}, err
		}
		if feed == nil {
			if createErr != nil {
				return Handoff{}, bootstrapConfigError("native create was not confirmed; inspect TiCDC and retry the same state and TSO")
			}
			return Handoff{}, bootstrapConfigError("native create returned without a discoverable feed; retry the same state and TSO")
		}
	}
	if err := verifyNativeFeed(feed, request, clusterID, state.NativeGID); err != nil {
		return Handoff{}, err
	}
	if err := markNativeFeed(state, feed); err != nil {
		return Handoff{}, err
	}
	if err := state.save(stateDB); err != nil {
		return Handoff{}, err
	}
	if err := awaitNativeHistory(protected, feedClient, request, clusterID, state.NativeGID); err != nil {
		return Handoff{}, err
	}
	if err := verifyTiDBTargetForHandoff(protected, backend); err != nil {
		return Handoff{}, err
	}
	stop()
	if err := releaseTransferredLease(ctx, pd, leaseID, cfg.StartTS); err != nil {
		return Handoff{}, err
	}
	return binding, nil
}

func verifyTiDBTargetForHandoff(ctx context.Context, backend snapshotTarget) error {
	if target, ok := backend.(*mySQLSnapshotTarget); ok && target.tidbClusterID != 0 {
		return target.verifyTiDBIdentity(ctx, target.db)
	}
	return nil
}

func bootstrapLeaseID(binding Handoff, stateFile string) string {
	sum := sha256.Sum256([]byte(binding.FeedDigest + "\n" + stateFile))
	return "tibridge-bootstrap-" + hex.EncodeToString(sum[:])
}

func verifyNativeSource(ctx context.Context, cfg Config, pdURL string, pd PDClient, status apiv2client.StatusInterface) (uint64, error) {
	endpoint, err := url.Parse(pdURL)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		endpoint.Path != "" && endpoint.Path != "/" || endpoint.Scheme != "http" && endpoint.Scheme != "https" {
		return 0, bootstrapConfigError("source PD is an HTTP(S) base URL without credentials")
	}
	db, err := mysqlbinlog.Open(cfg.SourceAddress, cfg.SourceUser, cfg.SourcePass, cfg.SourceTLS, cfg.ReadTimeout)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceFeed, err, "connect to the TiDB SQL source")
	}
	identity, err := tidbcdc.ClusterIdentityWithTLS(ctx, db, pdURL, cfg.SourcePDTLS)
	if err != nil {
		return 0, err
	}
	clusterID := pd.GetClusterID(ctx)
	if clusterID == 0 || identity != "tidb:"+strconv.FormatUint(clusterID, 10) {
		return 0, bootstrapConfigError("source SQL and source PD gRPC cluster identities do not match")
	}
	detail, err := status.Get(ctx)
	if err != nil || detail == nil || detail.UpstreamID != clusterID {
		return 0, bootstrapConfigError("TiCDC API is unavailable or does not serve the declared TiDB source cluster")
	}
	if cfg.TargetURI.Query().Has("tibridge-incremental") && (!cfg.IncrementalOnly || !detail.SupportsIncrementalSQL) {
		return 0, bootstrapConfigError("protected SQL writes require incremental-only and a compatible TiCDC server")
	}
	if len(targetColumns(cfg.Routes)) != 0 && !detail.SupportsIgnoreTargetColumns {
		return 0, bootstrapConfigError("source TiCDC does not support downstream-maintained columns")
	}
	return clusterID, nil
}

func nativeChangefeedRequest(cfg Config, uri *url.URL) (*apiv2.ChangefeedConfig, error) {
	switch config.GetScheme(uri) {
	case config.PostgresScheme, config.PostgreSQLScheme, config.SQLServerScheme, config.MSSQLScheme, config.OracleScheme,
		config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme:
	default:
		return nil, bootstrapConfigError("native bootstrap requires a PostgreSQL, SQL Server, strict Oracle, MySQL or TiDB target")
	}
	if err := common.ValidateChangefeedID(cfg.Changefeed); err != nil || len(cfg.Routes) == 0 {
		return nil, bootstrapConfigError("requires a valid native changefeed ID and explicit ordinary-table routes")
	}
	routes := slices.Clone(cfg.Routes)
	slices.SortFunc(routes, func(a, b Route) int { return strings.Compare(a.Source, b.Source) })
	replica := config.GetDefaultReplicaConfig()
	if cfg.ChangefeedErrorStuckDuration != nil {
		// Bind retries before creation. Updating a running feed would require a
		// pause and resume while its first commits may still await checkpointing.
		replica.ChangefeedErrorStuckDuration = cfg.ChangefeedErrorStuckDuration
	}
	caseSensitive := true
	replica.CaseSensitive = &caseSensitive
	replica.Sink.IgnoreTargetColumns = targetColumns(routes)
	replica.Filter.Rules = nil
	for _, route := range routes {
		schema, table, ok := strings.Cut(route.Source, ".")
		if !ok || !simpleName.MatchString(schema) || !simpleName.MatchString(table) ||
			!simpleName.MatchString(route.TargetSchema) || !simpleName.MatchString(route.TargetTable) {
			return nil, bootstrapConfigError("native bootstrap routes require simple identifiers for exact matching")
		}
		replica.Filter.Rules = append(replica.Filter.Rules, route.Source)
		if schema != route.TargetSchema || table != route.TargetTable {
			replica.Sink.DispatchRules = append(replica.Sink.DispatchRules, &config.DispatchRule{
				Matcher: []string{route.Source}, TargetSchema: route.TargetSchema, TargetTable: route.TargetTable,
			})
		}
	}
	if err := replica.ValidateAndAdjust(uri); err != nil {
		return nil, err
	}
	return &apiv2.ChangefeedConfig{ID: cfg.Changefeed, Keyspace: cfg.Keyspace, StartTs: cfg.StartTS,
		SinkURI: uri.String(), ReplicaConfig: apiv2.ToAPIReplicaConfig(replica)}, nil
}

func nativeRequestDigest(request *apiv2.ChangefeedConfig, clusterID uint64) (string, error) {
	masked := *request
	masked.SinkURI = util.MaskSensitiveDataInURI(request.SinkURI)
	input, err := json.Marshal(struct {
		ClusterID uint64
		Request   apiv2.ChangefeedConfig
	}{clusterID, masked})
	if err != nil {
		return "", stateError(err, "encode native feed binding")
	}
	sha := sha256.Sum256(input)
	return hex.EncodeToString(sha[:]), nil
}

func lookupFeed(ctx context.Context, client apiv2client.ChangefeedInterface, request *apiv2.ChangefeedConfig) (*apiv2.ChangeFeedInfo, error) {
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	feed, err := client.Get(call, request.Keyspace, request.ID)
	if err == nil {
		if feed == nil {
			return nil, bootstrapConfigError("native changefeed API returned no metadata")
		}
		return feed, nil
	}
	// The v2 REST client exposes the RFC code through the serialized error
	// string, including for 400. Other HTTP errors never mean absence.
	if strings.Contains(err.Error(), "["+string(errors.ErrChangeFeedNotExists.RFCCode())+"]") {
		return nil, nil
	}
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	return nil, bootstrapConfigError("could not verify the native changefeed on TiCDC; inspect its API and retry")
}

func verifyNativeFeed(feed *apiv2.ChangeFeedInfo, request *apiv2.ChangefeedConfig, clusterID uint64, nativeGID string) error {
	if feed == nil || feed.GID.IsZero() || feed.ID != request.ID || feed.Keyspace != request.Keyspace ||
		feed.UpstreamID != clusterID || feed.StartTs != request.StartTs || feed.TargetTs != request.TargetTs ||
		feed.CheckpointTs < request.StartTs || util.MaskSensitiveDataInURI(feed.SinkURI) != util.MaskSensitiveDataInURI(request.SinkURI) {
		return bootstrapConfigError("native changefeed does not match the requested source, target or fixed start TSO")
	}
	gid := hex.EncodeToString(feed.GID.Marshal())
	if nativeGID != "" && nativeGID != gid {
		return bootstrapConfigError("native changefeed was removed and recreated with a different generation")
	}
	want, err := json.Marshal(request.ReplicaConfig)
	if err != nil {
		return stateError(err, "encode requested replica configuration")
	}
	actual, err := json.Marshal(feed.Config)
	if err != nil {
		return stateError(err, "encode native replica configuration")
	}
	if bytes.Equal(want, actual) {
		return nil
	}
	// Scheduling the first maintainer reloads the stored config and completes
	// it for the sink type. Match that projection without altering the request
	// binding or ignoring any unexpected change in the native response.
	reloaded := &config.ChangeFeedInfo{SinkURI: request.SinkURI, Config: request.ReplicaConfig.ToInternalReplicaConfig()}
	reloaded.VerifyAndComplete()
	want, err = json.Marshal(apiv2.ToAPIReplicaConfig(reloaded.Config))
	if err != nil {
		return stateError(err, "encode reloaded replica configuration")
	}
	if !bytes.Equal(want, actual) {
		return bootstrapConfigError("native changefeed replica configuration does not match the fixed snapshot binding")
	}
	return nil
}

func markNativeFeed(state *state, feed *apiv2.ChangeFeedInfo) error {
	if state == nil || !state.Ready || !state.CreateAttempted || feed == nil || feed.GID.IsZero() {
		return bootstrapConfigError("cannot record an unconfirmed native changefeed generation")
	}
	state.NativeGID = hex.EncodeToString(feed.GID.Marshal())
	return nil
}

func nativeOwnsHistory(feed *apiv2.ChangeFeedInfo, startTS uint64) bool {
	return feed.State == config.StateNormal && feed.CheckpointTs > startTS
}

func awaitNativeHistory(ctx context.Context, client apiv2client.ChangefeedInterface,
	request *apiv2.ChangefeedConfig, source uint64, gid string,
) error {
	wait, cancel := context.WithTimeout(ctx, transferTimeout)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		feed, err := lookupFeed(wait, client, request)
		if err != nil {
			return err
		}
		if err := verifyNativeFeed(feed, request, source, gid); err != nil {
			return err
		}
		if nativeOwnsHistory(feed, request.StartTs) {
			return nil
		}
		select {
		case <-wait.Done():
			if err := context.Cause(ctx); err != nil {
				return err
			}
			return bootstrapConfigError("native changefeed has not advanced; keeping the lease until its TTL, retry the same state")
		case <-ticker.C:
		}
	}
}

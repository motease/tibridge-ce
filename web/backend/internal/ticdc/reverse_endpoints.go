// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"net/url"
	"os"
	"slices"
	"sync"
	"time"
)

// ReverseEndpoints contains hints only. Resolution and startup still bind
// the submitted addresses to the source TiDB cluster independently.
type ReverseEndpoints struct {
	CDC string `json:"tidb_cdc_address,omitempty"`
	PD  string `json:"tidb_pd_address,omitempty"`
}

func (c *Controller) DiscoverReverseEndpoints(ctx context.Context, id string) (ReverseEndpoints, error) {
	t, ok := c.store.get(id)
	if !ok || t.parentID != "" || t.Engine == "tidb" || targetEngine(t) != "tidb" || t.ReverseOf != "" || t.LastStartedAt == "" ||
		t.AutoResume || (t.State != "stopped" && t.State != "paused" && t.State != "completed") {
		return ReverseEndpoints{}, errors.New("请先停稳正向任务")
	}
	// Only use the persisted forward target. No caller-supplied destination
	// or password is accepted by this discovery endpoint.
	password, err := os.ReadFile(c.store.path(id, "target.pwd"))
	if err != nil {
		return ReverseEndpoints{}, errors.New("无法读取正向任务连接")
	}
	target := t.Target
	target.Password = string(password)
	db, err := openNativeTaskDB(ctx, target, "UTC", 5*time.Second)
	if err != nil {
		return ReverseEndpoints{}, errors.New("无法连接正向任务的 TiDB 目标库")
	}
	defer db.Close()
	return discoverReverseEndpoints(ctx, db)
}

func discoverReverseEndpoints(ctx context.Context, db targetQuerier) (ReverseEndpoints, error) {
	var out ReverseEndpoints
	addresses, err := sqlPDAddresses(ctx, db)
	if err != nil {
		return out, errors.New("无法读取 TiDB 登记的 PD 地址")
	}
	cluster, reachable, err := reachablePDCluster(ctx, addresses)
	if err != nil {
		return out, errors.New("无法核实 PD 集群")
	}
	out.PD = reachable[0]
	members, err := sqlClusterMembers(ctx, db, "ticdc")
	if err != nil {
		return out, nil
	}
	candidates := clusterMemberAddresses(members)
	// Bound fan-out even for a large or stale registry. Never choose an
	// arbitrary service when multiple independent deployments match.
	if len(candidates) > 16 {
		return out, nil
	}
	slices.Sort(candidates)
	type match struct{ address, group string }
	matches := make([]match, len(candidates))
	var wg sync.WaitGroup
	for i, address := range candidates {
		u, err := url.Parse(address)
		if err != nil || u.Hostname() == "" || u.Port() == "" {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			probe, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			client := newNativeHTTP(address)
			status, err := client.status(probe)
			if err != nil || status.Version == "" || status.Liveness != 0 || status.UpstreamID != cluster {
				return
			}
			if client.request(probe, "GET", "/api/v2/health", nil, nil) != nil {
				return
			}
			matches[i] = match{address, status.ClusterID}
		}()
	}
	wg.Wait()
	var selected match
	for _, m := range matches {
		if m.address == "" {
			continue
		}
		if selected.address == "" {
			selected = m
		} else if m.group == "" || m.group != selected.group {
			return out, nil
		}
	}
	out.CDC = selected.address
	return out, nil
}

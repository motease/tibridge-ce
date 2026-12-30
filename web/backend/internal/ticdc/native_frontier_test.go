// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestNativeFrontier(t *testing.T) {
	const base = uint64(471494596904615952)
	task := nativeBootstrapTestTask()
	task.State = "running"
	gid := nativeGeneration{Low: 19, High: 1}
	feed := nativeFeed{ID: task.TiDBChangefeedID, Generation: gid, StartTS: base, UpstreamID: 321, CheckpointTS: base + 10, State: "normal", SinkURI: "postgres://replicator:masked@target.test:5432/sales?time-zone=UTC"}
	feed.Config.Filter.Rules = nativeRules(task)
	feed.Config.Sink.Dispatchers = nativeDispatchers(task)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("include_watermark") != "true" {
			t.Error("no independent watermark requested")
		}
		json.NewEncoder(w).Encode(feed)
	}))
	defer srv.Close()
	task.TiDBCDCAddress = srv.URL
	state := nativeState{FeedID: feed.ID, Complete: true, Generation: &gid, ClusterID: 321, StartTS: base, Fingerprint: nativeFingerprint(task)}
	file := filepath.Join(t.TempDir(), "tidb-native.json")
	if err := writeNativeState(file, state); err != nil {
		t.Fatal(err)
	}
	check := func() *NativeFrontier {
		t.Helper()
		points, err := tiDBCheckpoints(context.Background(), task, file)
		if err != nil || len(points) != 1 || points[0].PositionOffset != feed.CheckpointTS {
			t.Fatal("checkpoint lost", err)
		}
		return points[0].nativeFrontier
	}
	if check() != nil {
		t.Fatal("missing independent resolved TSO reported as caught up")
	}
	feed.DispatcherResolvedTS = feed.CheckpointTS + 1
	if f := check(); f == nil || f.CaughtUp || f.LagMS != 0 || f.ResolvedTS != "471494596904615963" {
		t.Fatalf("logical TSO: %+v", f)
	}
	feed.DispatcherResolvedTS = feed.CheckpointTS + (1500 << 18)
	if f := check(); f == nil || f.CaughtUp || f.LagMS != 1500 {
		t.Fatalf("physical TSO: %+v", f)
	}
	feed.CheckpointTS = feed.DispatcherResolvedTS
	if f := check(); f == nil || !f.CaughtUp || f.ResolvedTS != f.CheckpointTS {
		t.Fatal(f)
	}
	task.State = "paused"
	if check() != nil {
		t.Fatal("paused task")
	}
	task.State = "running"
	feed.Generation.Low++
	if nativeFrontierForFeed(task, state, feed, time.Now()) != nil {
		t.Fatal("foreign generation")
	}
}

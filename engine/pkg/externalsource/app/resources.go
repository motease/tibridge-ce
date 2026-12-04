// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strings"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

type taskMemoryBudgetKey struct{}

func WithTaskMemoryBudget(ctx context.Context, bytes int64) context.Context {
	return context.WithValue(ctx, taskMemoryBudgetKey{}, bytes)
}

type processResources struct {
	PID               int       `json:"pid"`
	CollectedAt       time.Time `json:"collected_at"`
	RSS               *uint64   `json:"rss_bytes,omitempty"`
	CPU               *float64  `json:"cpu_percent,omitempty"`
	Heap              uint64    `json:"heap_bytes"`
	Live              uint64    `json:"live_heap_bytes"`
	GoMemory          uint64    `json:"go_memory_bytes"`
	HeapGoal          uint64    `json:"heap_goal_bytes"`
	GoLimit           uint64    `json:"go_memory_limit_bytes"`
	TaskLimit         int64     `json:"task_memory_limit_bytes"`
	GCCPU             *float64  `json:"gc_cpu_percent,omitempty"`
	GCCycles          uint64    `json:"gc_cycles"`
	HighMemorySeconds float64   `json:"high_memory_seconds"`
}

// A small overwrite-only diagnostic file, sampled away from the sync pipeline.
// It never retains row payloads, forces GC, or changes source/checkpoint state.
func startResourceMetrics(ctx context.Context, logFile string) func() {
	if logFile == "" {
		return func() {}
	}
	name := strings.TrimSuffix(logFile, filepath.Ext(logFile)) + "-resources.json"
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		var previousAt, highSince, lastWarning time.Time
		var previousCPU *float64
		var previousGC float64
		failed := false
		for {
			now := time.Now()
			samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}, {Name: "/gc/heap/goal:bytes"}, {Name: "/gc/gomemlimit:bytes"}, {Name: "/cpu/classes/gc/total:cpu-seconds"}, {Name: "/gc/cycles/total:gc-cycles"}}
			metrics.Read(samples)
			rss, cpu := processResourceUsage()
			limit, _ := ctx.Value(taskMemoryBudgetKey{}).(int64)
			m := processResources{PID: os.Getpid(), CollectedAt: now, RSS: rss, Heap: samples[0].Value.Uint64(), Live: samples[1].Value.Uint64(), GoMemory: samples[2].Value.Uint64() - samples[3].Value.Uint64(), HeapGoal: samples[4].Value.Uint64(), GoLimit: samples[5].Value.Uint64(), TaskLimit: limit, GCCycles: samples[7].Value.Uint64()}
			gc := samples[6].Value.Float64()
			if !previousAt.IsZero() {
				elapsed := now.Sub(previousAt).Seconds()
				gcPercent := max(0, (gc-previousGC)/elapsed*100)
				m.GCCPU = &gcPercent
				if cpu != nil && previousCPU != nil {
					percent := max(0, (*cpu-*previousCPU)/elapsed*100)
					m.CPU = &percent
				}
			}
			used := m.GoMemory
			if rss != nil {
				used = max(used, *rss)
			}
			if limit > 0 && used >= uint64(limit)*85/100 {
				if highSince.IsZero() {
					highSince = now
				}
				m.HighMemorySeconds = now.Sub(highSince).Seconds()
				if m.HighMemorySeconds >= 120 && (lastWarning.IsZero() || now.Sub(lastWarning) >= 5*time.Minute) {
					log.Warn("external source memory remains near its configured limit", zap.Uint64("usedBytes", used), zap.Int64("limitBytes", limit), zap.Float64("highMemorySeconds", m.HighMemorySeconds), zap.String("action", "inspect heap and GC; increase the finite task budget only when host capacity permits"))
					lastWarning = now
				}
			} else {
				highSince = time.Time{}
				lastWarning = time.Time{}
			}
			data, err := json.Marshal(m)
			if err == nil {
				err = os.WriteFile(name+".tmp", data, 0600)
			}
			if err == nil {
				err = os.Rename(name+".tmp", name)
			}
			if err != nil && !failed {
				log.Warn("external source cannot publish process resource metrics", zap.String("path", name), zap.Error(err))
			}
			failed = err != nil
			previousAt, previousCPU, previousGC = now, cpu, gc
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

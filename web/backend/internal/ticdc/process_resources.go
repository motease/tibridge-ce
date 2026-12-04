// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"io"
	"os"
	"time"
)

type ProcessResources struct {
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

func readProcessResources(path string, pid int, now time.Time, started string) *ProcessResources {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var m ProcessResources
	if json.NewDecoder(io.LimitReader(f, 16384)).Decode(&m) != nil || m.PID != pid || pid <= 0 {
		return nil
	}
	if now.Sub(m.CollectedAt) > 45*time.Second || m.CollectedAt.After(now.Add(time.Second)) {
		return nil
	}
	if start, err := time.Parse(time.RFC3339, started); err == nil && m.CollectedAt.Before(start) {
		return nil
	}
	return &m
}

// A missing live-process sample must leave a gap, not underreport a task's
// total. Current per-process samples remain visible in the diagnostic panel.
func collectProcessResourceHistory(point *MetricHistoryPoint, processes map[string]TaskProcessMetric) {
	var rss, cpu, heap, gc float64
	var count, rssCount, cpuCount, gcCount int
	for _, process := range processes {
		if !process.Up {
			continue
		}
		m := process.Resources
		if m == nil {
			return
		}
		count++
		heap += float64(m.Heap)
		if m.RSS != nil {
			rss += float64(*m.RSS)
			rssCount++
		}
		if m.CPU != nil {
			cpu += *m.CPU
			cpuCount++
		}
		if m.GCCPU != nil {
			gc += *m.GCCPU
			gcCount++
		}
	}
	if count == 0 {
		return
	}
	point.CollectorHeapBytes = &heap
	if rssCount == count {
		point.CollectorRSSBytes = &rss
	}
	if cpuCount == count {
		point.CollectorCPUPercent = &cpu
	}
	if gcCount == count {
		point.CollectorGCCPUPercent = &gc
	}
}

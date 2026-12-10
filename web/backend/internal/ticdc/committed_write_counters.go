// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"os"
	"time"
)

type committedWriteSample struct {
	Since   string `json:"since"`
	At      string `json:"at"`
	Objects []struct {
		Schema      string
		Table       string
		Full        int64 `json:"full"`
		Incremental int64 `json:"incremental"`
	} `json:"objects"`
}

func (c *Controller) readCommittedWriteCounters(task Task, kind string, result *taskLogStats) {
	raw, err := os.ReadFile(c.store.path(task.ID, kind+"-committed-write-counters.json"))
	if err != nil {
		return
	}
	var sample committedWriteSample
	if json.Unmarshal(raw, &sample) != nil {
		return
	}
	since, err := time.Parse(time.RFC3339Nano, sample.Since)
	if err != nil {
		return
	}
	at, err := time.Parse(time.RFC3339Nano, sample.At)
	if err != nil || at.Before(since) {
		return
	}
	state := writeCounterLedger{Reliable: true, Reported: true, ObjectWrites: make(map[string]objectWriteCounts)}
	for _, object := range sample.Objects {
		if object.Schema == "" || object.Table == "" || object.Full < 0 || object.Incremental < 0 {
			return
		}
		state.ObjectWrites[object.Schema+"."+object.Table] = objectWriteCounts{Snapshot: object.Full, Change: object.Incremental}
		state.Snapshot += object.Full
		state.Change += object.Incremental
	}
	report := mappedObjectWrites(task, kind, state)
	// Objects removed from a mapping still contribute to the task's epoch.
	// Current objects without a row have zero committed writes in that epoch.
	report.partial = false
	result.objectWrites[kind] = report
	result.snapshotWritten[kind] = state.Snapshot
	result.incrementalRows[kind] = state.Change
	delete(result.partialWrites, kind)
	result.writeCountSince, result.writeCountAt = sample.Since, sample.At
}

// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// Package snapshotstatus logs the state of an initial snapshot as one record
// of fixed fields, which a console reads by its fields instead of by the text
// of the other logs: the status JSON of Message records.
package snapshotstatus

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// Message is the message of the status records; their status field holds the
// Status as JSON.
const Message = "external source snapshot status"

// Version is the version of the fields of Status.
const Version = 1

// Interval is how often a snapshot logs its status while it lasts.
var Interval = 15 * time.Second

// RunID identifies the process: the records of a log that holds several runs
// tell them apart by it.
var RunID = fmt.Sprintf("%x-%d", time.Now().UnixNano(), os.Getpid())

// Phases of a snapshot.
const (
	// PhasePreparing describes, counts and checks the objects before any is
	// copied.
	PhasePreparing = "preparing"
	// PhaseCopying copies the objects.
	PhaseCopying = "copying"
	// PhaseDone copied every object; a hybrid snapshot may still catch some
	// up (ObjectsStreaming < Objects).
	PhaseDone = "done"
)

// Object is an object of a snapshot being copied, or copied.
type Object struct {
	Name    string  `json:"name"`
	Rows    int64   `json:"rows"`
	Seconds float64 `json:"seconds"`
	// NoRowYet marks an object that is planned, takes its watermark, or whose
	// query sorts or computes before its first row.
	NoRowYet bool `json:"no_row_yet,omitempty"`
}

// Prepare is the step a snapshot prepares its objects in.
type Prepare struct {
	Step        string `json:"step"`
	Objects     int    `json:"objects"`
	Done        int    `json:"done"`
	Concurrency int    `json:"concurrency"`
	// Slowest is the object prepared longest, still or when it ended.
	Slowest        string  `json:"slowest,omitempty"`
	SlowestSeconds float64 `json:"slowest_seconds,omitempty"`
}

// Status is the state of a snapshot.
type Status struct {
	Version int    `json:"version"`
	RunID   string `json:"run_id"`
	// Source is "watermark" or "oracle logminer".
	Source  string   `json:"source"`
	Phase   string   `json:"phase"`
	Prepare *Prepare `json:"prepare,omitempty"`
	Workers int      `json:"workers,omitempty"`
	// Objects are those of the snapshot; ObjectsDone those copied, in this
	// run or before a restart (ObjectsResumed); ObjectsReading those being
	// copied, ObjectsWaiting those not started.
	Objects        int `json:"objects"`
	ObjectsDone    int `json:"objects_done"`
	ObjectsReading int `json:"objects_reading"`
	ObjectsWaiting int `json:"objects_waiting"`
	ObjectsResumed int `json:"objects_resumed"`
	// ObjectsResumedReading are the objects a restarted snapshot reads on
	// from where it left them.
	ObjectsResumedReading int `json:"objects_resumed_reading,omitempty"`
	// Hybrid marks a snapshot whose objects stream once copied and caught up;
	// ObjectsStreaming of them do.
	Hybrid           bool `json:"hybrid,omitempty"`
	ObjectsStreaming int  `json:"objects_streaming,omitempty"`
	// Rows are the rows written in this run; RowsTotal those of the objects,
	// 0 when they are not known, as without a count of them.
	Rows          int64   `json:"rows"`
	RowsPerSecond float64 `json:"rows_per_second"`
	RowsTotal     int64   `json:"rows_total"`
	// FirstRowWaitSeconds is how long the object waiting longest for its first
	// row has.
	FirstRowWaitSeconds float64  `json:"first_row_wait_seconds,omitempty"`
	Slowest             *Object  `json:"slowest,omitempty"`
	Copying             []Object `json:"copying,omitempty"`
	// ResumedFrom is the checkpoint position a restarted snapshot resumed.
	ResumedFrom string `json:"resumed_from,omitempty"`
	StartedAt   string `json:"started_at"`
	// LastProgressAt is when rows were last written or an object copied.
	LastProgressAt         string  `json:"last_progress_at"`
	LastProgressAgeSeconds float64 `json:"last_progress_age_seconds"`
	RecordedAt             string  `json:"recorded_at"`
}

// TopCopying bounds the objects being copied a status lists.
const TopCopying = 10

// Stamp formats a time of a status.
func Stamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// Observe, when set, sees every status logged, as tests do.
var Observe func(Status)

// Log logs a status.
func Log(s Status) {
	s.Version, s.RunID = Version, RunID
	now := time.Now()
	s.RecordedAt = Stamp(now)
	if Observe != nil {
		Observe(s)
	}
	data, err := json.Marshal(s)
	if err != nil {
		return
	}
	log.Info(Message, zap.String("runID", RunID), zap.String("source", s.Source), zap.String("phase", s.Phase),
		zap.String("status", string(data)))
}

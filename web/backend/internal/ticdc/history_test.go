// Copyright 2026 TenSafe, Inc.

package ticdc

import "testing"

func TestIncrementalWriteRate(t *testing.T) {
	const kind = "table"
	number := func(value float64) *float64 { return &value }
	for _, test := range []struct {
		name      string
		state     string
		processUp bool
		age       *float64
		window    string
		change    string
		want      *float64
	}{
		{"separates incremental writes from snapshot writes", "running", true, number(5), "[window=5s]", "[writtenChangeRows=3]", number(0.6)},
		{"keeps a reported zero", "running", true, number(5), "[window=5s]", "[writtenChangeRows=0]", number(0)},
		{"missing incremental counter", "running", true, number(5), "[window=5s]", "", nil},
		{"missing duration", "running", true, number(5), "", "[writtenChangeRows=3]", nil},
		{"unknown progress time", "running", true, nil, "[window=5s]", "[writtenChangeRows=3]", nil},
		{"stale progress", "running", true, number(31), "[window=5s]", "[writtenChangeRows=3]", nil},
		{"process exited", "running", false, number(5), "[window=5s]", "[writtenChangeRows=3]", nil},
		{"task paused", "paused", true, number(5), "[window=5s]", "[writtenChangeRows=3]", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			phase, ok := parseSyncProgress(`[INFO] ["external source applier progress"] [writtenRows=8] [writtenRowsPerSecond=1.6] ` + test.window + " " + test.change)
			if !ok {
				t.Fatal("expected applier progress")
			}
			telemetry := TaskTelemetry{
				State:              test.state,
				Processes:          map[string]TaskProcessMetric{kind: {Up: test.processUp}},
				Phases:             map[string]SyncProgress{kind: phase},
				ProgressAgeSeconds: map[string]float64{},
			}
			if test.age != nil {
				telemetry.ProgressAgeSeconds[kind] = *test.age
			}
			got := incrementalWriteRate(telemetry)
			if test.want == nil {
				if got != nil {
					t.Fatalf("got %v, want no sample", *got)
				}
			} else if got == nil || *got != *test.want {
				t.Fatalf("got %v, want %v", got, *test.want)
			}
		})
	}
}

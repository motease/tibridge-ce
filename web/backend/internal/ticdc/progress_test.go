// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"testing"
)

func TestOracleFusionStartupProgress(t *testing.T) {
	const applier = `["oracle applier started"]`
	const prepare = `["oracle fusion starts fixed SCN capture without watermark polling"] [source=logminer] [snapshot=true] [snapshotSCN=63178491]`
	const resume = `["oracle fusion starts fixed SCN capture without watermark polling"] [source=logminer] [snapshot=false]`
	const capture = `["oracle logminer capture started"] [startSCN=62987393]`
	const emptyWrite = `["external source applier progress"] [writtenSnapshotRows=0] [writtenChangeRows=0] [inflightTxns=0] [checkpointPosition=snapshot:63174253:63178491]`
	const copy = `["oracle logminer snapshot progress"] [rowsRead=100]`
	const durable = `["oracle fusion snapshot is durable and buffered log replay begins"] [source=logminer] [snapshotSCN=63178491]`
	const finalWrite = `["external source applier progress"] [writtenSnapshotRows=100] [writtenChangeRows=0] [checkpointPosition=scn:63178491]`
	for _, tc := range []struct {
		name     string
		logs     []string
		phase    string
		ready    bool
		complete bool
		rows     int64
	}{
		{name: "preparing before log capture", logs: []string{applier, prepare}, phase: "snapshot_preparing"},
		{name: "capturing before the first snapshot rows", logs: []string{applier, prepare, capture}, phase: "snapshot_preparing", ready: true},
		{name: "empty snapshot write window", logs: []string{applier, prepare, capture, emptyWrite}, phase: "snapshot_preparing", ready: true},
		{name: "snapshot copying", logs: []string{applier, prepare, capture, copy, emptyWrite}, phase: "snapshot", ready: true, rows: 100},
		{name: "empty snapshot durably completed", logs: []string{applier, prepare, capture, durable}, phase: "incremental", ready: true, complete: true},
		{name: "snapshot completes while capture is still starting", logs: []string{applier, prepare, durable}, phase: "incremental", complete: true},
		{name: "late write window cannot restore the snapshot phase", logs: []string{applier, prepare, capture, copy, durable, finalWrite}, phase: "writing", ready: true},
		{name: "resuming from an incremental checkpoint", logs: []string{applier, prepare, capture, workerLaunchMarker, resume, capture}, phase: "incremental", ready: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Object isolation wraps the inner Oracle worker log on deployed tasks.
			var text string
			for i, line := range tc.logs {
				inner := fmt.Sprintf("[2026/12/08 16:51:%02d.000 +08:00] [INFO] %s", i, line)
				text += fmt.Sprintf(`[INFO] ["external source object worker log"] [cohort=base] [workerLog=%q]`+"\n", inner)
			}
			p, ok := latestSyncProgress(normalizedSyncLogLines(text))
			if !ok || p.Phase != tc.phase || p.IncrementalReady != tc.ready || p.SnapshotComplete != tc.complete || p.RowsRead != tc.rows || p.RecordedAt == "" {
				t.Fatalf("unexpected progress: %+v (ok=%v)", p, ok)
			}
		})
	}
}

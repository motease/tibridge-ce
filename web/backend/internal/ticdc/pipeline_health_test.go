// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"strings"
	"testing"
	"time"
)

func TestMSSQLCDCWaitingAndJobError(t *testing.T) {
	const wait = "[2026/12/08 11:33:00.000 +08:00] [INFO] [\"mssql cdc waiting for LSN\"] [captureInstance=capture_test]"
	const jobError = "[2026/12/08 11:33:08.000 +08:00] [ERROR] [\"mssql cdc capture job error\"] [error=\"SQL Server CDC job cdc.test_capture (error 217): limit [32]\"]"
	const recovery = "[2026/12/08 11:34:09.000 +08:00] [INFO] [\"mssql cdc capture job recovered\"]"
	var health PipelineHealth
	health.observe("[INFO] [\"mssql applier started\"] [resumePosition=fork/0000008c00005c47001f:0]")
	health.observe(wait)
	if !health.SourceCDC || health.Status != "waiting" || health.CaptureInstance != "capture_test" || health.affected() {
		t.Fatalf("expected CDC startup waiting, got %+v", health)
	}
	if elapsed := health.at(time.Date(2026, 12, 8, 3, 33, 40, 0, time.UTC)).DurationSeconds; elapsed != 40 {
		t.Fatalf("expected elapsed waiting time, got %v", elapsed)
	}
	health.observe(jobError)
	health.observe("[INFO] [\"external source applier progress\"] [checkpointPosition=fork/0000008c00005c5f0007:0]")
	if !health.SourceCDC || health.Status != "blocked" || health.LastError != "SQL Server CDC job cdc.test_capture (error 217): limit [32]" || health.RetryCount != 0 {
		t.Fatalf("expected source job detail until recovery, got %+v", health)
	}
	health.observe(recovery)
	health.observe(wait)
	health.observe("[INFO] [\"mssql cdc LSN ready\"]")
	if health.SourceCDC || health.Status != "healthy" || health.Checkpoint != "fork/0000008c00005c47001f:0" {
		t.Fatalf("expected LSN ready using the existing checkpoint, got %+v", health)
	}

	report := analyzeTiCDCLogs(Task{State: "running", Engine: "mssql"}, map[string]string{"table": jobError})
	if report.Status != "error" || len(report.Findings) != 1 || report.Findings[0].Code != "mssql_cdc_job_error" ||
		!strings.Contains(report.Findings[0].Message, "error 217") {
		t.Fatalf("expected source job error in diagnostics, got %+v", report)
	}
}

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestPendingCaptureRegistration(t *testing.T) {
	const start = "2026-12-29T06:03:54.944004273Z"
	first, _ := time.Parse(time.RFC3339Nano, start)
	task := Task{State: "running", FirstStartedAt: start, LastStartedAt: start, TargetEngine: "mysql"}
	missing := &mysql.MySQLError{Number: 1146}
	for _, tc := range []struct {
		name string
		task Task
		err  error
		age  time.Duration
		want bool
	}{
		{"first worker starting", Task{State: "starting", FirstStartedAt: start}, nil, 0, true},
		{"usage not published", task, nil, time.Second, true},
		{"usage table not created", task, missing, time.Second, true},
		{"permission denied", task, &mysql.MySQLError{Number: 1142}, time.Second, false},
		{"ambiguous privilege error", Task{State: "running", FirstStartedAt: start, LastStartedAt: start, TargetEngine: "oracle"}, errors.New("ORA-00942: missing"), 0, false},
		{"table still missing", task, missing, time.Minute, false},
		{"worker still missing", task, nil, time.Minute, false},
		{"paused", Task{State: "paused", FirstStartedAt: start, LastStartedAt: start}, nil, time.Second, false},
		{"resumed", Task{State: "running", FirstStartedAt: start, LastStartedAt: "2026-12-29T06:03:55Z"}, nil, 2 * time.Second, false},
		{"old task", Task{State: "running", LastStartedAt: start}, nil, time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := first.Add(tc.age)
			var pending []string
			if got := pendingCaptureRegistration(tc.task, "task_table", tc.err, &pending, now); got != tc.want ||
				(len(pending) == 1 && pending[0] == "task_table") != tc.want {
				t.Fatalf("got %t, pending %q", got, pending)
			}
			if pendingCaptureRegistration(tc.task, "task_table", tc.err, nil, now) {
				t.Fatal("retirement path accepted incomplete registration")
			}
		})
	}
}

func TestMSSQLCaptureJob217Advice(t *testing.T) {
	for _, version := range []string{"14.0.1000.169", "14.0.3015.40", "14.0.3022.27"} {
		if !mssqlCDCBefore2017CU4(version) {
			t.Errorf("missing notice for %s", version)
		}
	}
	for _, version := range []string{"14.0.3022.28", "14.0.3023.8", "13.0.4001.0", "15.0.1000.1", "", "14.0.abc.1"} {
		if mssqlCDCBefore2017CU4(version) {
			t.Errorf("unexpected notice for %s", version)
		}
	}
	for _, code := range []string{"217", "2170", "22801"} {
		line := `[ERROR] ["mssql cdc capture job error"] [error="SQL Server CDC job cdc.test_capture (error ` + code + `): capture failure"]`
		report := analyzeTiCDCLogs(Task{State: "running", Engine: "mssql"}, map[string]string{"table": line})
		if report.Status != "error" || len(report.Findings) != 1 || !strings.Contains(report.Findings[0].Message, "error "+code) ||
			strings.Contains(report.Findings[0].Advice, "KB4073684") != (code == "217") {
			t.Fatalf("job %s: %+v", code, report)
		}
	}
}

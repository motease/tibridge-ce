// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestSnapshotWriteFailureKeepsMatchingObject(t *testing.T) {
	reason := "[CDC:ErrExternalSourceConvertValue]external source value conversion failed: column free_number: convert to decimal(65,30): out of range"
	event := fmt.Sprintf(`[WARN] ["oracle logminer snapshot object read failed"] [table=APP.AUDIT_NUMERIC] [phase="flush target"] [error=%q]`, reason)
	exit := fmt.Sprintf(`[ERROR] ["oracle applier exited with error"] [error=%q]`, "the initial snapshot is incomplete: "+reason)
	log := strings.Join([]string{workerLaunchMarker, event, exit}, "\n")
	result := analyzeTiCDCLogs(Task{State: "failed", Error: "table: exit status 1"}, map[string]string{"table": log})
	if got := result.SnapshotWriteFailure; got == nil || got.Object != "APP.AUDIT_NUMERIC" || got.Reason != reason {
		t.Fatalf("missing precise failure location: %+v", got)
	}
	for _, other := range []string{log + "\n" + workerLaunchMarker,
		log + "\n" + `[ERROR] ["oracle applier exited with error"] [error="connection failed"]`,
		strings.Replace(log, `"flush target"`, `"read source"`, 1)} {
		if got := latestWriteFailure(other); got != nil {
			t.Fatalf("incorrect failure attribution: %+v", got)
		}
	}
	if got := analyzeTiCDCLogs(Task{State: "failed", Error: "启动未完成: Oracle 启动预检失败"},
		map[string]string{"table": log}).SnapshotWriteFailure; got != nil {
		t.Fatalf("startup failure reused history: %+v", got)
	}
}

func TestStructuredTargetFailureSurvivesSnapshotReaderCancellation(t *testing.T) {
	const reason = "SQL Server target collation does not support supplementary characters for nvarchar(40)"
	reader := `[WARN] ["oracle logminer snapshot object read failed"] [table=APP.TEXT] [phase="flush target"] [error="context canceled"]`
	exit := fmt.Sprintf(`[ERROR] ["oracle applier exited with error"] [error=%q]`, "the initial snapshot is incomplete: "+reason)
	for _, phase := range []string{"snapshot", "incremental"} {
		target := fmt.Sprintf(`[ERROR] ["target DML write failed"] [phase=%s] [target_schema=replica] [target_table=text] [target_column="national variable"] [error=%q]`, phase, reason)
		log := strings.Join([]string{workerLaunchMarker, reader, target, exit}, "\n")
		got := analyzeTiCDCLogs(Task{State: "failed"}, map[string]string{"table": log})
		if got.TargetWriteFailure == nil || got.TargetWriteFailure.Object != "replica.text" ||
			got.TargetWriteFailure.Column != "national variable" || got.TargetWriteFailure.Reason != reason ||
			got.TargetWriteFailure.Phase != phase || (got.SnapshotWriteFailure != nil) != (phase == "snapshot") {
			t.Fatalf("unexpected %s failure attribution: %+v", phase, got)
		}
		if failure := latestWriteFailure(log + "\n" + workerLaunchMarker); failure != nil {
			t.Fatalf("unexpected attribution to a previous worker: %+v", failure)
		}
	}
}

func TestTargetExecutionFailureWithoutDriverColumnStillReportsTable(t *testing.T) {
	const reason = "[CDC:ErrSQLTargetInvalidConfig]SQL target sink config invalid: SQL Server rejected target DML: String or binary data would be truncated."
	log := workerLaunchMarker + "\n" +
		fmt.Sprintf(`[ERROR] ["target DML write failed"] [phase=snapshot] [target_schema=replica] [target_table=text] [target_column=""] [error=%q]`, reason) + "\n" +
		fmt.Sprintf(`[ERROR] ["oracle applier exited with error"] [error=%q]`, "the initial snapshot is incomplete: "+reason)
	report := analyzeTiCDCLogs(Task{State: "failed"}, map[string]string{"table": log})
	if got := report.TargetWriteFailure; got == nil || got.Object != "replica.text" || got.Column != "" ||
		got.Phase != "snapshot" || got.Reason != reason || !needsTaskCorrection(reason) {
		t.Fatalf("unexpected target execution failure: %+v", got)
	}
}

func TestVectorSetupNotice(t *testing.T) {
	hint := fmt.Sprintf("[WARN] [helper.go:444] [%q] [hasVectorType=false]", vectorSetupNotice)
	wrapped := fmt.Sprintf("[INFO] [\"external source object worker log\"] [cohort=abc] [workerLog=%q]", hint)
	realError := "[ERROR] [\"failed to write vector column\"] [error=\"has-vector-type conversion failed\"]"
	other := "[WARN] [\"target retry\"]"
	for _, tc := range []struct {
		source, target      string
		vector, want, probe bool
	}{
		{"mysql", "tidb", true, false, false},
		{"oracle", "tidb", false, false, false},
		{"tidb", "mysql", true, false, false},
		{"tidb", "tidb", false, false, true},
		{"tidb", "tidb", true, true, true},
		{"tidb", "", true, true, true},
	} {
		t.Run(fmt.Sprintf("%s_%s_%t", tc.source, tc.target, tc.vector), func(t *testing.T) {
			task := Task{Engine: tc.source, TargetEngine: tc.target, State: "running"}
			calls := 0
			lookup := func() bool { calls++; return tc.vector }
			log := strings.Join([]string{hint, wrapped, other, realError}, "\n")
			filtered := filterVectorSetupNotice(log, task, lookup)
			if (calls == 1) != tc.probe || calls > 1 || strings.Contains(filtered, vectorSetupNotice) != tc.want || !strings.Contains(filtered, other) || !strings.Contains(filtered, realError) {
				t.Fatalf("lookup calls %d, filtered log %s", calls, filtered)
			}
			result := analyzeTiCDCLogs(task, map[string]string{"table": filtered})
			notice := false
			for _, finding := range result.Findings {
				if finding.Code == "vector_type_notice" {
					notice = true
				}
			}
			if result.Status != "error" || notice != tc.want {
				t.Fatalf("findings %+v", result)
			}
			if got := filterVectorSetupNotice(other, task, func() bool { t.Fatal("metadata lookup without notice"); return false }); got != other {
				t.Fatal(got)
			}
		})
	}
}

func TestSelectedTiDBVectorColumn(t *testing.T) {
	task := Task{Engine: "tidb", Objects: []Object{{Source: "s.a"}, {Source: "s.b"}}}
	for _, hasVector := range []bool{false, true} {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		if err != nil {
			t.Fatal(err)
		}
		mock.ExpectQuery("SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS WHERE DATA_TYPE='vector' AND (TABLE_SCHEMA,TABLE_NAME) IN ((?,?),(?,?)))").
			WithArgs("s", "a", "s", "b").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(hasVector))
		got, err := selectedTiDBVectorColumn(context.Background(), db, task)
		if err != nil || got != hasVector {
			t.Fatalf("got %v, %v", got, err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}
}

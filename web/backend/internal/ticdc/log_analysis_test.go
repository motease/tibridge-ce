// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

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

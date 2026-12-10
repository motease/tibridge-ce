// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestOraclePositionTimeUsesOnlyUntimedSCNCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		point Checkpoint
		scn   uint64
	}{
		{Checkpoint{PositionFile: "scn", PositionOffset: 65435177}, 65435177},
		{Checkpoint{PositionFile: "scn:65435177"}, 65435177},
		{Checkpoint{PositionFile: "scn:18446744073709551616"}, 0},
		{Checkpoint{PositionFile: "snapshot:65435177", PositionOffset: 65435177}, 0},
		{Checkpoint{PositionFile: "scn", PositionOffset: 65435177, SourceCommitTime: "2026-12-09 15:02:10"}, 0},
	} {
		if got := checkpointPositionSCN(tc.point); got != tc.scn {
			t.Errorf("position %v: SCN %d, want %d", tc.point, got, tc.scn)
		}
	}
}

func TestOraclePositionTimeIsOptionalAndRetainsSourceOffset(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const stamp = "2026-12-09T15:02:10+08:00"
	mock.ExpectQuery(oraclePositionTimeSQL).WithArgs("65435177").
		WillReturnRows(sqlmock.NewRows([]string{"position_time"}).AddRow(stamp))
	mock.ExpectQuery(oraclePositionTimeSQL).WithArgs("1").
		WillReturnError(fmt.Errorf("ORA-08181: specified number is not a valid system change number"))
	if got := queryOraclePositionTime(context.Background(), db, 65435177); got != stamp {
		t.Fatalf("expected source clock time %s, got %s", stamp, got)
	}
	if got := queryOraclePositionTime(context.Background(), db, 1); got != "" {
		t.Fatalf("an unavailable mapping produced an estimate: %s", got)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

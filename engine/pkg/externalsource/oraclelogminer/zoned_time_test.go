// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestOracleZonedColumnExpressions(t *testing.T) {
	wide, err := SelectExpr("STAMP_ZONE", "TIMESTAMP(9) WITH TIME ZONE")
	require.NoError(t, err)
	require.Contains(t, wide, "FF9 TZH:TZM TZR")
	native, err := SelectExpr("STAMP_ZONE", "TIMESTAMP(6) WITH TIME ZONE")
	require.NoError(t, err)
	require.Contains(t, native, `SYS_EXTRACT_UTC("STAMP_ZONE")`)
	require.Contains(t, native, ".FF6")
	local, err := SelectExpr("STAMP_LOCAL", "TIMESTAMP(6) WITH LOCAL TIME ZONE")
	require.NoError(t, err)
	require.Contains(t, local, `SYS_EXTRACT_UTC("STAMP_LOCAL" AT TIME ZONE '+00:00')`)
	require.Contains(t, local, ".FF6")
}

func TestOracleZonedOnlyRedoKeepsKeyForCommitRead(t *testing.T) {
	const table = "APP.CLOCKS"
	reader, err := NewRowReader([]string{"ID", "STAMP_ZONE", "STAMP_LOCAL"},
		[]string{"NUMBER", "TIMESTAMP(9) WITH TIME ZONE", "TIMESTAMP(6) WITH LOCAL TIME ZONE"}, 0)
	require.NoError(t, err)
	lt := &lobTable{name: table, mode: lobRead, hasZonedTime: true, reader: reader, key: []int{0}, keyTypes: []string{"NUMBER"},
		lobs: map[string]bool{"STAMP_ZONE": true, "STAMP_LOCAL": true}}
	for _, column := range []string{"STAMP_ZONE", "STAMP_LOCAL"} {
		t.Run(column, func(t *testing.T) {
			a := newAssembler([]string{table}, nil, "", 10)
			a.lobs = map[string]*lobTable{table: lt}
			row := minedRow{Owner: "APP", Table: "CLOCKS", XID: "1", SCN: 42, Op: opUpdate,
				Redo: `update "APP"."CLOCKS" set "` + column + `"=TO_TIMESTAMP_TZ('01-NOV-26 01.30.00.123456789 AM AMERICA/NEW_YORK') where "ID"='1'`}
			require.NoError(t, a.change(row))
			rows, err := a.open[row.XID].netRows()
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, []externalsource.Column{{Name: "ID", Value: "1"}}, rows[0].After)
			require.Equal(t, []string{column}, rows[0].LOBs)
			read, err := lt.readsAtCommit(rows, table)
			require.NoError(t, err)
			require.True(t, read)
		})
	}
}

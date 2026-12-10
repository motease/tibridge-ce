// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestXMLRedoDeleteUsesAlias(t *testing.T) {
	st, err := parseRedo(`delete from "APP"."DOCUMENTS" a where a."ID" = '203416001' and a."TITLE" = 'before'`)
	require.NoError(t, err)
	require.Equal(t, externalsource.OpDelete, st.op)
	require.Equal(t, "APP.DOCUMENTS", st.table)
	require.Equal(t, []externalsource.Column{
		{Name: "ID", Value: "203416001"},
		{Name: "TITLE", Value: "before"},
	}, st.where)
	_, err = parseRedo(`delete from "APP"."DOCUMENTS" a where other."ID" = '1'`)
	require.ErrorContains(t, err, "unexpected column qualifier")
}

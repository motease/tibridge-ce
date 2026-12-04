// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package postgresdiff

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompareSourceObjectAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		reject     bool
	}{
		{name: "ordinary table", kind: "r"},
		{name: "partitioned table", kind: "p"},
		{name: "view", kind: "v", reject: true},
		{name: "materialized view", kind: "m", reject: true},
		{name: "foreign table", kind: "f", reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := []string{"42", "public.orders", "t", tc.kind}
			unrestricted := source{}
			rel, err := unrestricted.selectRelation("public.orders", [][]string{row})
			require.NoError(t, err)
			require.Equal(t, row, rel)

			restricted := source{baseTablesOnly: true}
			rel, err = restricted.selectRelation("public.orders", [][]string{row})
			if tc.reject {
				require.ErrorContains(t, err, "not an ordinary or partitioned table")
				require.Nil(t, rel)
			} else {
				require.NoError(t, err)
				require.Equal(t, row, rel)
			}
		})
	}
	t.Run("exact sequence does not fall through to a case variant", func(t *testing.T) {
		restricted := source{baseTablesOnly: true}
		rel, err := restricted.selectRelation("public.orders", [][]string{
			{"42", "public.orders", "t", "S"},
			{"43", `public."Orders"`, "f", "r"},
		})
		require.ErrorContains(t, err, "not an ordinary or partitioned table")
		require.Nil(t, rel)
	})
}

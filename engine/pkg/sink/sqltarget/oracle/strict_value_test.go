// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-23.
// TiBridge CE contributions by TenSafe.

package oracle

import "testing"

func TestRejectsNonNullEmpty(t *testing.T) {
	for _, tc := range []struct {
		typ  string
		want bool
	}{
		{"VARCHAR", true},
		{"VARCHAR2(32 CHAR)", true},
		{"NVARCHAR2(32 CHAR)", true},
		{"RAW(8)", true},
		{"BLOB", false},
		{"CLOB", false},
		{"NCLOB", false},
		{"LONG RAW", false},
		{"CHAR(8 CHAR)", false},
		{"NUMBER(18,5)", false},
	} {
		t.Run(tc.typ, func(t *testing.T) {
			if got := rejectsNonNullEmpty(true, tc.typ); got != tc.want {
				t.Fatalf("strict rejectsNonNullEmpty = %t, want %t", got, tc.want)
			}
			if rejectsNonNullEmpty(false, tc.typ) {
				t.Fatal("legacy policy unexpectedly rejects the empty value")
			}
		})
	}
}

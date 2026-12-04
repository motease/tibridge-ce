// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-23.
// TiBridge CE contributions by TenSafe.

package config

import "testing"

func TestOracleStrictOption(t *testing.T) {
	for _, tc := range []struct {
		query    string
		oracle   bool
		enabled  bool
		rejected bool
	}{
		{"", true, false, false},
		{"a=%bad&file=wallet", false, false, false},
		{"oracle-strict=true&file=wallet", true, true, false},
		{"oracle%2Dstrict=%74rue", true, true, false},
		{"oracle-strict=false", true, false, false},
		{"oracle-strict", true, false, true},
		{"oracle-strict=1", true, false, true},
		{"oracle-strict=%", true, false, true},
		{"oracle-strict=true;other=value", true, false, true},
		{"Oracle-Strict=true", true, false, true},
		{"oracle-strict=false&oracle%2Dstrict=true", true, false, true},
		{"oracle-strict=true", false, false, true},
		{"oracle-strict=false", false, false, true},
		{"Oracle-Strict=true", false, false, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			enabled, problem := parseOracleStrictOption(tc.query, tc.oracle)
			if enabled != tc.enabled || (problem != "") != tc.rejected {
				t.Fatalf("enabled=%t problem=%q, want enabled=%t rejected=%t", enabled, problem, tc.enabled, tc.rejected)
			}
		})
	}
}

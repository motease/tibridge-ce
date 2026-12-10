// Copyright 2026 TenSafe, Inc.

package ir

import "testing"

func TestIntervalAssignmentKeepsAllFields(t *testing.T) {
	src := Type{Kind: KindInterval, FracDigits: 6}
	for _, tc := range []struct {
		target Type
		want   bool
	}{
		{Type{Kind: KindString, Length: 100}, true},
		{Type{Kind: KindString, Length: 99}, false},
		{Type{Kind: KindString}, true},
		{Type{Kind: KindInterval, FracDigits: 6}, true},
		{Type{Kind: KindInterval, FracDigits: 5}, false},
	} {
		got, reason := Assignable(src, tc.target)
		if got != tc.want {
			t.Errorf("Assignable(%s, %s) = %t, want %t (%s)", src, tc.target, got, tc.want, reason)
		}
	}
}

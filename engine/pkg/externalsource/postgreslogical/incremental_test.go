// Copyright 2026 TenSafe, Inc.

package postgreslogical

import "testing"

func TestParseStartLSN(t *testing.T) {
	for _, text := range []string{"0/0", "-1/0", "1/2junk", "1/100000000", "0000000FF/0", "1", "0/1/2"} {
		if _, err := ParseStartLSN(text); err == nil {
			t.Errorf("accepted %q", text)
		}
	}
	lsn, err := ParseStartLSN("1/0a")
	if err != nil || uint64(lsn) != 1<<32|10 {
		t.Fatalf("%v %v", lsn, err)
	}
}

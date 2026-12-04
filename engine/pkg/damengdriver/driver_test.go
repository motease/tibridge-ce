// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

// TiBridge CE contributions by TenSafe.

package damengdriver

import (
	"database/sql"
	"slices"
	"testing"
)

func TestDamengDriverRegistration(t *testing.T) {
	if got := slices.Contains(sql.Drivers(), "dm"); got != Available() {
		t.Fatalf("database/sql registered Dameng = %t, adapter available = %t", got, Available())
	}
}

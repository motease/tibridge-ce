// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-23.
// TiBridge CE contributions by TenSafe.

package oracle

import "strings"

// rejectsNonNullEmpty reports whether the strict Oracle policy rejects a
// known non-NULL empty value of the given physical target type.
func rejectsNonNullEmpty(strict bool, typeName string) bool {
	if !strict {
		return false
	}
	name, _, _ := strings.Cut(typeName, "(")
	switch name {
	case "VARCHAR", "VARCHAR2", "NVARCHAR2", "RAW":
		return true
	default:
		return false
	}
}

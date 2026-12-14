// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import "testing"

func TestMySQL57StorageType(t *testing.T) {
	for typ, want := range map[string]string{
		"int(11)":                      "int",
		"bigint(20) unsigned":          "bigint unsigned",
		"bigint(20) unsigned zerofill": "bigint(20) unsigned zerofill",
		"decimal(16,5)":                "decimal(16,5)",
		"varbinary(8)":                 "varbinary(8)",
	} {
		if got := (Column{ColumnType: typ}).StorageType(); got != want {
			t.Errorf("%s: got %s, want %s", typ, got, want)
		}
	}
}

// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package sqltarget

import "strings"

// LiveDeleteSQL deletes one keyed row unless column marks it deleted. The key
// arguments are bound first, followed by the flag.
func LiveDeleteSQL(d Dialect, t *TargetTable, key []int, column string) string {
	conds := make([]string, len(key))
	for i, k := range key {
		conds[i] = d.QuoteIdent(t.Columns[k].Name) + " = " + d.Placeholder(i+1)
	}
	marker, flag := d.QuoteIdent(column), d.Placeholder(len(key)+1)
	return "DELETE FROM " + d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name) + " WHERE " + strings.Join(conds, " AND ") +
		" AND (" + marker + " IS NULL OR " + marker + " <> " + flag + ")"
}

// SoftDeleteSQL marks one keyed row, leaving its business and reserved columns
// intact. The flag is the first bind argument, followed by the key arguments.
func SoftDeleteSQL(d Dialect, t *TargetTable, key []int, column string) string {
	conds := make([]string, len(key))
	for i, k := range key {
		conds[i] = d.QuoteIdent(t.Columns[k].Name) + " = " + d.Placeholder(i+2)
	}
	return "UPDATE " + d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name) + " SET " + d.QuoteIdent(column) + " = " + d.Placeholder(1) + " WHERE " + strings.Join(conds, " AND ")
}

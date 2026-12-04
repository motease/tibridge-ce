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

package externalsource

import (
	"fmt"
	"sort"
	"strings"
)

// SourceUnique is the primary key or a unique index of a source table.
type SourceUnique struct {
	Name    string
	Primary bool
	// Columns are source column names.
	Columns []string
	// Partial marks an index that holds only some rows, such as a filtered
	// SQL Server index: it does not make its columns unique.
	Partial bool
	// Unsafe tells why a TiDB unique key cannot hold the index as the source
	// does, "" when it can.
	Unsafe string
}

// StructureNotes lists how a target table differs from the structure of its
// source table: the source unique keys it lacks, with the reason where one
// cannot be created; its unique keys that no source unique key enforces,
// over which source rows can collide and replace each other; and the
// computed columns of the source, which are not replicated. targetColumn
// names the target column of a source column, false when the mapping
// ignores it; targetUniques are the column names of the handle key and the
// unique indexes of the target (TargetUniqueKeys).
func StructureNotes(uniques []SourceUnique, computed []string, targetColumn func(string) (string, bool),
	targetUniques [][]string,
) []string {
	var notes []string
	have := make(map[string]bool, len(targetUniques))
	for _, u := range targetUniques {
		have[uniqueSet(u)] = true
	}
	enforced := make(map[string]bool, len(uniques))
	for _, u := range uniques {
		mapped, ignored := mapUnique(u, targetColumn)
		if !u.Partial && ignored == "" {
			enforced[uniqueSet(mapped)] = true
		}
	}
	for _, u := range uniques {
		mapped, ignored := mapUnique(u, targetColumn)
		if ignored == "" && !u.Partial && have[uniqueSet(mapped)] {
			continue
		}
		what := "unique index"
		if u.Primary {
			what = "primary key"
		}
		note := fmt.Sprintf("%s %s (%s) is not in the target", what, u.Name, strings.Join(u.Columns, ", "))
		switch {
		case ignored != "":
			note += fmt.Sprintf(": the mapping ignores its column %s", ignored)
		case u.Unsafe != "":
			note += ": " + u.Unsafe
		}
		notes = append(notes, note)
	}
	for _, u := range targetUniques {
		// the row key is unique by its making
		if !enforced[uniqueSet(u)] && !IsRowKey(u) {
			notes = append(notes, fmt.Sprintf("target unique key (%s) is not unique in the source: source rows that share it "+
				"replace each other in the target", strings.Join(u, ", ")))
		}
	}
	for _, c := range computed {
		notes = append(notes, fmt.Sprintf("computed column %s is not replicated", c))
	}
	return notes
}

// mapUnique returns the target columns of a source unique key, or the first
// of its columns that the mapping ignores.
func mapUnique(u SourceUnique, targetColumn func(string) (string, bool)) ([]string, string) {
	mapped := make([]string, 0, len(u.Columns))
	for _, c := range u.Columns {
		name, ok := targetColumn(c)
		if !ok {
			return nil, c
		}
		mapped = append(mapped, name)
	}
	return mapped, ""
}

func uniqueSet(cols []string) string {
	lower := make([]string, len(cols))
	for i, c := range cols {
		lower[i] = strings.ToLower(c)
	}
	sort.Strings(lower)
	return strings.Join(lower, "\x00")
}

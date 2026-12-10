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

package app

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// cutObject is a mapped source table or View for refuseCutKeys: its key, by
// source column names, and its time columns whose values lose digits below
// a microsecond in the target.
type cutObject struct {
	key              []string
	cuts             []cutColumn
	xmlColumns       []string
	utcColumns       []cutColumn
	zonedTextColumns []string
}

type cutColumn struct{ name, typ string }

// refuseCutKeys stops an applier whose target keys hold times with digits
// below a microsecond, such as SQL Server times of scale 7 or Oracle
// TIMESTAMP(9), before any target table is created or written: TiDB keeps
// none of them, so source rows whose keys differ only in them would become
// one target row, and deleting one would remove the other. The keys are
// those of the existing target table, its primary key and every unique
// index, since a row written over a unique index replaces the row it
// collides with; or the one a new target table gets: the key of the mapping
// rule, or else the key of the source object. objects are nil where one is
// missing.
func refuseCutKeys(ctx context.Context, ts targetSQL, target *sql.DB, objects []*cutObject,
	mapping *externalsource.MappingConfig, router *externalsource.Router, schemas externalsource.TableSource, initial bool,
) error {
	return inspectStructures(ctx, mapping.Tables, initial, "target_keys", func(i int, r externalsource.TableRule) error {
		object := objects[i]
		if object == nil || len(object.cuts) == 0 {
			return nil
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		exists, err := targetExists(ctx, ts, target, rule)
		if err != nil {
			return err
		}
		var keys [][]string
		switch {
		case exists:
			table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
			if err != nil {
				return err
			}
			keys = externalsource.TargetUniqueKeys(table)
		default:
			source := r.Key
			if len(source) == 0 {
				source = object.key
			}
			var key []string
			for _, k := range source {
				if name, ignored := rule.TargetColumn(strings.TrimSpace(k)); !ignored {
					key = append(key, name)
				}
			}
			keys = append(keys, key)
		}
		for _, c := range object.cuts {
			name, ignored := rule.TargetColumn(c.name)
			if ignored {
				continue
			}
			for _, key := range keys {
				for _, k := range key {
					if strings.EqualFold(k, name) {
						return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
							"%s: key column %s of %s.%s is %s, whose digits below a microsecond TiDB does not keep: "+
								"source rows whose keys differ only in them would become one target row; key the target "+
								"by other columns (the key of the mapping rule) and drop target unique indexes over the "+
								"column, or give the source column a scale of 6 or less",
							r.Source, c.name, rule.TargetSchema, rule.TargetTable, c.typ))
					}
				}
			}
		}
		return nil
	})
}

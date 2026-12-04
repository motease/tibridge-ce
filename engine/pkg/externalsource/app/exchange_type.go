// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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
	"flag"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Validate managed targets before starting the writer, including empty sources.
func validateExchangeTargets(ctx context.Context, mapping *externalsource.MappingConfig, router *externalsource.Router, tables externalsource.TableSource) error {
	for _, item := range mapping.Tables {
		if item.ExchangeType == nil && len(item.IgnoreTargetColumns) == 0 {
			continue
		}
		rule, ok, err := router.Resolve(item.Source)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		target, err := tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		if err := rule.ValidateTargetContext(ctx, target); err != nil {
			return err
		}
	}
	return nil
}

// The assertion flag deliberately has no setting to apply: its presence on a
// command guarantees that the command understands exchange_type. Old binaries
// reject it before opening a source or target instead of ignoring JSON fields.
func (o *Options) registerExchangeTypeFlags(fs *flag.FlagSet) {
	fs.Bool("require-ignore-target-columns", false, "require target-owned columns support; names absent from the target are skipped")
	fs.Bool("require-exchange-type", false, "require exchange_type soft-delete mapping support; older engines reject this flag")
	fs.Bool("require-exchange-type-auto-create", false, "require automatic creation of the exchange_type column in new target tables")
	fs.BoolVar(&o.ExchangeTypeResnapshot, "exchange-type-resnapshot", false, "write INSERT instead of ADDHIS during a restarted full copy, even without a checkpoint")
}

func initialExchangeSnapshot(o *Options, existingCheckpoint, recovering bool) bool {
	snapshot := o.SnapshotMode != SnapshotNone
	return !o.ExchangeTypeResnapshot && !existingCheckpoint && snapshot && !recovering
}

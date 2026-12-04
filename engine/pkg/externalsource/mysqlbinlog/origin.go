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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysqlbinlog

import (
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"slices"
)

func (cfg *Config) validateOrigin() error {
	if cfg.OriginTable == "" && cfg.OriginSite == "" && len(cfg.OriginSites) == 0 {
		return nil
	}
	if _, err := oraclebidir.Table(cfg.OriginTable); err != nil {
		return err
	}
	if len(cfg.OriginSites) == 0 && !oraclebidir.Site(cfg.OriginSite) || len(cfg.OriginSites) != 0 && cfg.OriginSite != "" {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("binlog origin capture requires a stable peer site")
	}
	seen := map[string]bool{}
	for _, site := range cfg.OriginSites {
		if !oraclebidir.Site(site) || seen[site] {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("binlog authorized origin sites must be valid and unique")
		}
		seen[site] = true
	}
	found := false
	for _, t := range cfg.Tables {
		if t.source() == cfg.OriginTable {
			found = true
		}
	}
	if !found {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("binlog origin ledger must be included in captured tables")
	}
	// The snapshot cannot copy old markers as independent transactions: their
	// business changes were already reflected in the snapshot's consistent view.
	for _, t := range cfg.Snapshot {
		if t.source() == cfg.OriginTable {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("binlog origin ledger cannot be a snapshot table")
		}
	}
	return nil
}

func (a *assembler) checkOrigin(row externalsource.RowChange) error {
	if err := oraclebidir.Marker(row); err != nil {
		return err
	}
	if a.group.origin {
		return errUnsupported("multiple origin markers in one binlog transaction")
	}
	for _, c := range row.After {
		if c.Name == "ORIGIN_SITE" && c.Value != a.originSite && !slices.Contains(a.originSites, c.Value) {
			return errUnsupported("binlog origin marker belongs to an unexpected peer")
		}
	}
	a.group.origin = true
	return nil
}

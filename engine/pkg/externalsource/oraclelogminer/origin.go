// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
)

func (cfg *Config) validateOrigin() error {
	if cfg.OriginSite == "" && len(cfg.OriginSites) == 0 {
		return nil // retain legacy callers that only configured OriginTable.
	}
	if _, err := oraclebidir.Table(cfg.OriginTable); err != nil {
		return err
	}
	if len(cfg.OriginSites) != 0 && cfg.OriginSite != "" || cfg.OriginSite != "" && !oraclebidir.Site(cfg.OriginSite) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle origin capture requires one peer site or an explicit authorized set")
	}
	seen := map[string]bool{}
	for _, site := range cfg.OriginSites {
		if !oraclebidir.Site(site) || seen[site] {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle authorized origin sites must be valid and unique")
		}
		seen[site] = true
	}
	return nil
}

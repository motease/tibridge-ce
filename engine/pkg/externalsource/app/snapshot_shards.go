// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"context"
	"database/sql"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclediff"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleslice"
)

func (o *Options) fixedSnapshotShards(mapping *externalsource.MappingConfig, source, target *sql.DB) oraclelogminer.SnapshotShardFactory {
	// The verifier uses MySQL metadata and repair SQL. Other target dialects
	// retain their existing snapshot protocol.
	if !o.target().mysql() {
		return nil
	}
	return func(ctx context.Context, name string, plan *oracleslice.Plan, scn uint64, conn *sql.Conn) (oraclelogminer.SnapshotShardVerifier, error) {
		diff, err := o.DiffTarget()
		if err != nil {
			return nil, err
		}
		root := ""
		if o.LogMinerWindowStateDir != "" {
			root = filepath.Join(o.LogMinerWindowStateDir, "snapshot-recovery")
		}
		return oraclediff.NewSnapshotShardVerifier(ctx, oraclediff.Options{Mapping: mapping, Oracle: source, OracleLOB: source, PDB: o.Oracle.PDB, TiDB: target, TimeZone: diff.TimeZone, LOBMaxBytes: o.LOBMaxBytes, OutputDir: root}, name, plan, scn, conn)
	}
}

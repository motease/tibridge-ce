// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclefingerprint

import (
	"context"
	"database/sql"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
)

// InspectRepair uses the executor's metadata checks without opening a state
// file, scanning business rows or publishing a checkpoint.
func InspectRepair(ctx context.Context, db *sql.DB, pdb string, mapping *externalsource.MappingConfig) (map[string][]oracleschema.Column, map[string][]oracleschema.Column, error) {
	c, err := connect(ctx, db, pdb)
	if err != nil {
		return nil, nil, err
	}
	defer c.Close()
	algorithm, err := detectHash(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	if algorithm == cryptoSHA1 {
		algorithm = repairSHA1
	} else {
		algorithm = repairSHA256
	}
	objects, err := describe(ctx, c, mapping, algorithm)
	if err != nil {
		return nil, nil, err
	}
	e := &Engine{objects: objects}
	return e.Keys(), e.Columns(), nil
}

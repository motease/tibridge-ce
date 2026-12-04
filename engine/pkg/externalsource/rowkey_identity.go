// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"

	"github.com/pingcap/ticdc/pkg/errors"
)

type RowKeyIdentity struct {
	Key     string
	Token   string
	Hash    string
	Deleted bool
}

func identityToken(hash, key string) string {
	sum := sha256.Sum256([]byte(key))
	return hash + "#i" + hex.EncodeToString(sum[:8])
}

type RowKeyIdentityStore interface {
	Lookup(ctx context.Context, token string) (RowKeyIdentity, bool, error)
	ByHash(ctx context.Context, hashes []string) (map[string][]RowKeyIdentity, error)
	Apply(rows []RowKeyIdentity) func(context.Context, *sql.Tx) error
}

// WriteRowKeyRepair repairs only business rows; there is no metadata discovery
// or object-wide transaction to contend with the capture checkpoint loop.
func WriteRowKeyRepair(ctx context.Context, db *sql.DB, query string) error {
	_, err := db.ExecContext(ctx, query)
	return errors.WrapError(errors.ErrExternalSourceDiff, err, "repair business row keys")
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"database/sql"
	"encoding/hex"
	"sync/atomic"

	"github.com/pingcap/ticdc/pkg/errors"
)

const rowKeyIdentitySQLBatch = 200

type RowKeyIdentitySQL interface {
	QuoteName(string) string
	Rebind(string) string
	FirstRows(string, int) string
}

// RowKeyIdentitySQLConfig describes only the business table. No external
// identity index, object generation, or metadata discovery is used.
type RowKeyIdentitySQLConfig struct {
	DB           *sql.DB
	SQL          RowKeyIdentitySQL
	TargetTable  string
	KeyColumn    string
	DeleteColumn string
	DeleteValue  string
}

type SQLRowKeyIdentityStore struct {
	config RowKeyIdentitySQLConfig
	// Set only while a durable recovery job is running, before its writers start.
	recoveryGuard  atomic.Pointer[rowKeyRecoveryGuard]
	migratedReplay bool
}

func NewSQLRowKeyIdentityStore(config RowKeyIdentitySQLConfig) (*SQLRowKeyIdentityStore, error) {
	if config.SQL == nil || config.TargetTable == "" || config.KeyColumn == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("incomplete business row key configuration")
	}
	return &SQLRowKeyIdentityStore{config: config}, nil
}
func (*SQLRowKeyIdentityStore) ContentKeys() bool { return true }

type rowKeyRecoveryGuard struct {
	apply func(context.Context, *sql.Tx) error
}

func (s *SQLRowKeyIdentityStore) SetRecoveryGuard(guard func(context.Context, *sql.Tx) error) {
	if guard == nil {
		s.recoveryGuard.Store(nil)
	} else {
		s.recoveryGuard.Store(&rowKeyRecoveryGuard{guard})
	}
}
func (s *SQLRowKeyIdentityStore) SetMigratedReplay()   { s.migratedReplay = true }
func (s *SQLRowKeyIdentityStore) MigratedReplay() bool { return s.migratedReplay }
func (s *SQLRowKeyIdentityStore) Apply(_ []RowKeyIdentity) func(context.Context, *sql.Tx) error {
	if guard := s.recoveryGuard.Load(); guard != nil {
		return guard.apply
	}
	return nil
}
func (s *SQLRowKeyIdentityStore) Lookup(ctx context.Context, token string) (RowKeyIdentity, bool, error) {
	return s.lookupContentKey(ctx, token)
}
func (s *SQLRowKeyIdentityStore) ByHash(ctx context.Context, hashes []string) (map[string][]RowKeyIdentity, error) {
	return s.contentKeysByHash(ctx, hashes)
}
func (s *SQLRowKeyIdentityStore) ReadTable() string { return s.config.TargetTable }
func (s *SQLRowKeyIdentityStore) wrap(err error, operation string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, operation+" business row keys of "+s.config.TargetTable)
}
func (s *SQLRowKeyIdentityStore) live() (string, []any) {
	if s.config.DeleteColumn == "" {
		return "", nil
	}
	marker := "t." + s.config.DeleteColumn
	return " AND (" + marker + " IS NULL OR " + marker + " <> ?)", []any{s.config.DeleteValue}
}
func MySQLRowKeyIdentityLabelLiteral(value string) string {
	return "CONVERT(X'" + hex.EncodeToString([]byte(value)) + "' USING utf8mb4)"
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package runtimeguard

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pingcap/ticdc/pkg/errors"
)

// PreparePostgresReplay batches only locks, catalog reads and transaction-local
// settings on an already-begun READ COMMITTED transaction. No business or ledger
// writes may be sent until all catalog results have passed validation. The
// caller still owns sql.Tx rollback/commit. Custom fencing and other drivers
// retain Protect's ordinary path rather than bypassing their ownership checks.
func PreparePostgresReplay(ctx context.Context, conn *sql.Conn, tables []string) (bool, error) {
	if HasTransactionFence(ctx) || len(tables) == 0 {
		return false, nil
	}
	names := append([]string(nil), tables...)
	sort.Strings(names)
	wanted := make(map[string]bool, len(names))
	var locks []string
	var requested []map[string]string
	for _, name := range names {
		if _, exists := wanted[name]; exists {
			continue
		}
		parts := strings.Split(name, ".")
		if len(parts) != 2 || !validIdent(parts[0]) || !validIdent(parts[1]) {
			return false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid runtime guard table: " + name)
		}
		wanted[name] = false
		locks = append(locks, `"`+parts[0]+`"."`+parts[1]+`"`)
		requested = append(requested, map[string]string{"owner": parts[0], "name": parts[1]})
	}
	payload, err := json.Marshal(requested)
	if err != nil {
		return false, errors.WrapError(errors.ErrSQLTargetQuery, err, "encode protected replay tables")
	}
	handled := false
	err = conn.Raw(func(raw any) (resultErr error) {
		driver, ok := raw.(*stdlib.Conn)
		if !ok {
			return nil
		}
		handled = true
		batch := &pgx.Batch{}
		batch.Queue("LOCK TABLE " + strings.Join(locks, ", ") + " IN SHARE UPDATE EXCLUSIVE MODE")
		batch.Queue(postgresLayouts, string(payload))
		batch.Queue("SELECT set_config('synchronous_commit','on',true), set_config('TimeZone','UTC',true), set_config('DateStyle','ISO,YMD',true)")
		results := driver.Conn().SendBatch(ctx, batch)
		defer func() {
			if err := results.Close(); resultErr == nil && err != nil {
				resultErr = errors.WrapError(errors.ErrSQLTargetQuery, err, "finish protected replay preparation")
			}
		}()
		if _, err := results.Exec(); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "protect replay tables against DDL")
		}
		rows, err := results.Query()
		if err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "inspect protected replay tables")
		}
		err = inspectPostgresRows(rows, wanted)
		rows.Close()
		if err != nil {
			return err
		}
		if _, err := results.Exec(); err != nil {
			return errors.WrapError(errors.ErrSQLTargetQuery, err, "set PostgreSQL replay transaction semantics")
		}
		return nil
	})
	if !handled && err != nil {
		return false, errors.WrapError(errors.ErrSQLTargetQuery, err, "access protected PostgreSQL connection")
	}
	return handled, err
}

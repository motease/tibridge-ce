// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/tidb/pkg/meta/model"
)

const tiDBTargetIdentity = `SELECT VARIABLE_VALUE, @@GLOBAL.tidb_super_read_only,
 @@GLOBAL.tidb_restricted_read_only, @@GLOBAL.tidb_enable_metadata_lock
 FROM mysql.tidb WHERE VARIABLE_NAME = 'cluster_id'`

// Use the cluster ID persisted by TiDB from its storage, not a SQL node's ID.
// Both the connection pool and each write transaction must pass this check.
func writableTiDBClusterID(ctx context.Context, q sqltarget.Querier) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var id, superReadOnly, restrictedReadOnly, metadataLock string
	if err := q.QueryRowContext(ctx, tiDBTargetIdentity).Scan(&id, &superReadOnly, &restrictedReadOnly, &metadataLock); err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read TiDB target cluster identity and state")
	}
	clusterID, err := strconv.ParseUint(id, 10, 64)
	if err != nil || clusterID == 0 {
		return 0, bootstrapConfigError("TiDB target does not report a valid cluster ID")
	}
	if !tiDBSettingMatches(superReadOnly, "OFF", "0") || !tiDBSettingMatches(restrictedReadOnly, "OFF", "0") {
		return 0, bootstrapConfigError("TiDB snapshot target requires tidb_super_read_only and tidb_restricted_read_only OFF")
	}
	if !tiDBSettingMatches(metadataLock, "ON", "1") {
		return 0, bootstrapConfigError("TiDB snapshot target requires tidb_enable_metadata_lock ON")
	}
	return clusterID, nil
}

func tiDBSettingMatches(value, name, numeric string) bool {
	return strings.EqualFold(value, name) || value == numeric
}

const tiDBTargetLayout = `SELECT TABLE_SCHEMA, TABLE_NAME, COALESCE(ENGINE,''), TABLE_TYPE,
 COALESCE(TIDB_ROW_ID_SHARDING_INFO,''),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE
 (TABLE_SCHEMA=? AND TABLE_NAME=? AND REFERENCED_TABLE_NAME IS NOT NULL) OR
 (REFERENCED_TABLE_SCHEMA=? AND REFERENCED_TABLE_NAME=?)),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND EXTRA LIKE '%auto_increment%')
 FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?`

// The caller has already checked the TiDB cluster and its MDL setting on tx.
// Opening the table for a locking read registers its schema version in the
// transaction's MDL set, including when the table is empty. Use the same tx
// for catalog checks and writing the page.
func protectTiDBSnapshotTable(ctx context.Context, tx *sql.Tx, schema, table string) error {
	if !simpleName.MatchString(schema) || !simpleName.MatchString(table) {
		return bootstrapConfigError("TiDB target requires simple identifiers for exact matching")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	quoted := common.QuoteSchema(schema, table)
	var row int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+quoted+" LIMIT 1 FOR UPDATE").Scan(&row)
	if err != nil && !stderrors.Is(err, sql.ErrNoRows) {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open TiDB snapshot target with transaction metadata locking")
	}
	if err := checkTiDBCatalogVisibility(ctx, tx); err != nil {
		return err
	}
	var actualSchema, actualTable, engine, kind, sharding string
	var triggers, foreignKeys, allocated int
	if err := tx.QueryRowContext(ctx, tiDBTargetLayout, schema, table, schema, table, schema, table, schema, table, schema, table).
		Scan(&actualSchema, &actualTable, &engine, &kind, &sharding, &triggers, &foreignKeys, &allocated); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "inspect protected TiDB snapshot target")
	}
	if actualSchema != schema || actualTable != table || engine != "InnoDB" || kind != "BASE TABLE" ||
		sharding != "NOT_SHARDED" && sharding != "NOT_SHARDED(PK_IS_HANDLE)" || triggers != 0 || foreignKeys != 0 || allocated != 0 {
		return bootstrapConfigError("TiDB snapshot target requires an exact ordinary table without triggers, foreign keys or automatic key allocation: " + schema + "." + table)
	}
	// TiDB's TABLES catalog can classify global temporary tables as BASE TABLE.
	// A snapshot cannot advance its durable page cursor for rows that disappear
	// at commit, or for a target with its own background TTL deletions.
	var shownTable, definition string
	if err := tx.QueryRowContext(ctx, "SHOW CREATE TABLE "+quoted).Scan(&shownTable, &definition); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read protected TiDB snapshot table definition")
	}
	info, err := externalsource.TableInfoFromCreateSQL(definition, 0)
	if err != nil {
		return err
	}
	if shownTable != table || info.Name.O != table || info.TempTableType != model.TempTableNone || info.TTLInfo != nil {
		return bootstrapConfigError("TiDB snapshot target requires a persistent ordinary table without TTL: " + schema + "." + table)
	}
	return nil
}

const tiDBGlobalSelect = `SELECT EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USER_PRIVILEGES WHERE GRANTEE=? AND PRIVILEGE_TYPE='SELECT')`

func checkTiDBCatalogVisibility(ctx context.Context, tx *sql.Tx) error {
	const insufficient = "TiDB snapshot target requires direct global SELECT without privilege restrictions to check incoming foreign keys"
	var user string
	if err := tx.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&user); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "identify TiDB snapshot target catalog account")
	}
	at := strings.LastIndexByte(user, '@')
	if at <= 0 || at == len(user)-1 {
		return bootstrapConfigError(insufficient)
	}
	// USER_PRIVILEGES exposes direct grants, so an inbound foreign key cannot
	// be missed merely because its referencing schema is hidden from this user.
	var visible bool
	if err := tx.QueryRowContext(ctx, tiDBGlobalSelect, "'"+user[:at]+"'@'"+user[at+1:]+"'").Scan(&visible); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "verify TiDB snapshot target global catalog visibility")
	}
	if !visible {
		return bootstrapConfigError(insufficient)
	}
	grants, err := tx.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "inspect TiDB snapshot target privilege restrictions")
	}
	defer grants.Close()
	seen := false
	for grants.Next() {
		var grant string
		if err := grants.Scan(&grant); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read TiDB snapshot target grants")
		}
		if !strings.HasPrefix(strings.ToUpper(strings.TrimSpace(grant)), "GRANT ") {
			return bootstrapConfigError(insufficient)
		}
		seen = true
	}
	if err := grants.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read TiDB snapshot target privilege restrictions")
	}
	if !seen {
		return bootstrapConfigError(insufficient)
	}
	return nil
}

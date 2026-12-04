// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
// Modified by TenSafe for TiBridge Community Edition.

package app

import (
	"context"
	"database/sql"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/tidbcdc"
)

type bidirectionalMySQLColumn struct {
	name, typ, charset, collation string
	definition                    string
	length, precision, scale, fsp int64
	nullable                      bool
	autoIncrement                 bool
}

// describeBidirectionalMySQL rejects behavior that could add writes outside the
// captured transaction or make full before images incomparable.
func describeBidirectionalMySQL(ctx context.Context, db *sql.DB, table string) ([]bidirectionalMySQLColumn, []string, error) {
	return describeBidirectionalMySQLCatalog(ctx, db, table, table)
}

func describeBidirectionalMySQLCatalog(ctx context.Context, db *sql.DB, table, catalog string) ([]bidirectionalMySQLColumn, []string, error) {
	if _, err := oraclebidir.Table(table); err != nil {
		return nil, nil, err
	}
	parts := strings.Split(catalog, ".")
	var engine string
	if err := db.QueryRowContext(ctx, "SELECT ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'", parts[0], parts[1]).Scan(&engine); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "describe bidirectional MySQL table")
	}
	var triggers, foreignKeys int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?", parts[0], parts[1]).Scan(&triggers); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check MySQL triggers")
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND CONSTRAINT_TYPE='FOREIGN KEY'", parts[0], parts[1]).Scan(&foreignKeys); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check MySQL foreign keys")
	}
	var inbound int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE UNIQUE_CONSTRAINT_SCHEMA=? AND REFERENCED_TABLE_NAME=?", parts[0], parts[1]).Scan(&inbound); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check incoming MySQL foreign keys")
	}
	foreignKeys += inbound
	if engine != "InnoDB" || triggers != 0 || foreignKeys != 0 {
		return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL tables require InnoDB without triggers or foreign keys: " + table)
	}
	rows, err := db.QueryContext(ctx, "SELECT COLUMN_NAME,DATA_TYPE,COALESCE(CHARACTER_MAXIMUM_LENGTH,0),COALESCE(NUMERIC_PRECISION,-1),COALESCE(NUMERIC_SCALE,-1),COALESCE(DATETIME_PRECISION,-1),IS_NULLABLE,COALESCE(GENERATION_EXPRESSION,''),COALESCE(CHARACTER_SET_NAME,''),COALESCE(COLLATION_NAME,''),COLUMN_TYPE,EXTRA FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION", parts[0], parts[1])
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "describe MySQL columns")
	}
	var cols []bidirectionalMySQLColumn
	for rows.Next() {
		var c bidirectionalMySQLColumn
		var nullable, generated, extra string
		if err := rows.Scan(&c.name, &c.typ, &c.length, &c.precision, &c.scale, &c.fsp, &nullable, &generated, &c.charset, &c.collation, &c.definition, &extra); err != nil {
			rows.Close()
			return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read MySQL column")
		}
		if generated != "" {
			rows.Close()
			return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL generated columns are unsupported")
		}
		c.nullable = nullable == "YES"
		c.autoIncrement = strings.Contains(strings.ToLower(extra), "auto_increment")
		cols = append(cols, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read MySQL columns")
	}
	rows, err = db.QueryContext(ctx, "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX", parts[0], parts[1])
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "describe MySQL primary key")
	}
	defer rows.Close()
	var key []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read MySQL key")
		}
		key = append(key, c)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read MySQL keys")
	}
	return cols, key, nil
}

func checkMySQLOrigin(ctx context.Context, db *sql.DB, table string) error {
	return checkMySQLOriginCatalog(ctx, db, table, table)
}

func checkMySQLOriginCatalog(ctx context.Context, db *sql.DB, table, catalog string) error {
	cols, key, err := describeBidirectionalMySQLCatalog(ctx, db, table, catalog)
	if err != nil {
		return err
	}
	want := map[string]bool{"TX_ID": true, "ORIGIN_SITE": true, "PAYLOAD_HASH": true}
	if len(cols) != 3 || !reflect.DeepEqual(key, []string{"TX_ID"}) {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("MySQL origin ledger requires exactly three VARCHAR(64) NOT NULL columns and primary key TX_ID")
	}
	for _, c := range cols {
		if !want[c.name] || c.typ != "varchar" || c.length != 64 || c.nullable {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("invalid MySQL origin ledger column: " + c.name)
		}
	}
	return nil
}

func heterogeneousIdentity(ctx context.Context, db *sql.DB, pdURL ...string) (string, error) {
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "identify MySQL/TiDB target")
	}
	if strings.Contains(strings.ToLower(version), "tidb") {
		endpoint := ""
		if len(pdURL) > 0 {
			endpoint = pdURL[0]
		}
		return tidbcdc.ClusterIdentity(ctx, db, endpoint)
	}
	var id string
	if err := db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&id); err != nil {
		return "", errors.WrapError(errors.ErrSQLTargetQuery, err, "read stable MySQL server identity")
	}
	if id != "" {
		return "mysql:" + id, nil
	}
	return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL/TiDB requires a stable database cluster identity")
}

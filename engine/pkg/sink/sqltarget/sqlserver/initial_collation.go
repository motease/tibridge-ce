// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

var linguisticCollation = regexp.MustCompile(`(?i)^(.+?)(?:_[0-9]+)?(_C[IS]_A[IS](?:_KS)?(?:_WS)?)$`)

// InitialUnicodeCollation returns a column override when the database default
// cannot store supplementary characters. Keep a capable default, and prefer
// the same collation family and sensitivity settings when upgrading a legacy
// linguistic collation. Older servers may have no suitable override.
func InitialUnicodeCollation(ctx context.Context, db *sql.DB) (string, error) {
	const databaseCollation = `SELECT collation_name, CONVERT(int, COLLATIONPROPERTY(collation_name, 'Version'))
FROM sys.databases WHERE database_id = DB_ID()`
	var name string
	var version int
	if err := db.QueryRowContext(ctx, databaseCollation).Scan(&name, &version); err != nil {
		return "", fmt.Errorf("read SQL Server database collation: %w", err)
	}
	if supportsSupplementaryCharacters(name, version) {
		return "", nil
	}
	candidates := linguisticCollation.FindStringSubmatch(name)
	if candidates == nil {
		// A binary/non-linguistic default has different key comparison rules.
		return "", nil
	}
	const availableCollation = `SELECT TOP (1) name FROM sys.fn_helpcollations()
WHERE name IN (@p1, @p2, @p3)
ORDER BY CASE name WHEN @p1 THEN 1 WHEN @p2 THEN 2 ELSE 3 END`
	var selected sql.NullString
	override := name + "_SC"
	family := candidates[1] + "_100" + candidates[2] + "_SC"
	fallback := "Latin1_General_100" + strings.ToUpper(candidates[2]) + "_SC"
	if err := db.QueryRowContext(ctx, availableCollation, override, family, fallback).Scan(&selected); err != nil {
		if err == sql.ErrNoRows {
			return "", nil
		}
		return "", fmt.Errorf("find supplementary-character SQL Server collation: %w", err)
	}
	if !selected.Valid || !collationIdentifier.MatchString(selected.String) {
		return "", fmt.Errorf("SQL Server returned an invalid collation name")
	}
	return selected.String, nil
}

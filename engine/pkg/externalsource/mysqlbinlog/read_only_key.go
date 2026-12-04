// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
)

// ValidateReadOnlyTableKey checks the physical row identity shared by the
// read-only snapshot collector and its durable publication owner.
func ValidateReadOnlyTableKey(table *Table) error {
	if table == nil || table.View || len(table.Key) == 0 {
		return errUnsupported("read-only snapshot requires a keyed base table")
	}
	seen := make(map[int]bool, len(table.Key))
	for _, index := range table.Key {
		if index < 0 || index >= len(table.Columns) || seen[index] {
			return errUnsupported("read-only snapshot has invalid primary key metadata")
		}
		seen[index] = true
		col := table.Columns[index]
		if !col.PrimaryKey || col.Nullable || col.Generated != "" {
			return errUnsupported("read-only snapshot requires nonnullable physical primary key columns")
		}
		switch col.DataType {
		case "tinyint", "smallint", "mediumint", "int", "bigint":
		case "decimal":
			if err := readOnlyDecimalKeyType(col); err != nil {
				return err
			}
		case "varchar":
			if _, err := readOnlyTextKeyWidth(col); err != nil {
				return err
			}
		case "binary", "varbinary":
			if _, err := readOnlyBinaryKeyWidth(col); err != nil {
				return err
			}
		default:
			return errUnsupported("read-only snapshot admits only integer, DECIMAL, BINARY/VARBINARY or admitted utf8mb4 VARCHAR primary keys")
		}
	}
	for i, col := range table.Columns {
		if col.PrimaryKey && !seen[i] {
			return errUnsupported("read-only snapshot requires every primary key column")
		}
	}
	return nil
}

func readOnlyBinaryKeyWidth(col Column) (int, error) {
	prefix := col.DataType + "("
	if !strings.HasPrefix(col.ColumnType, prefix) || !strings.HasSuffix(col.ColumnType, ")") {
		return 0, errUnsupported("binary primary key requires its physical ColumnType width")
	}
	digits := col.ColumnType[len(prefix) : len(col.ColumnType)-1]
	width, err := strconv.Atoi(digits)
	maximum := 65535
	if col.DataType == "binary" {
		maximum = 255
	}
	if err != nil || width < 0 || width > maximum || strconv.Itoa(width) != digits {
		return 0, errUnsupported("binary primary key has invalid physical ColumnType width")
	}
	return width, nil
}

// readOnlyTextKeyWidth admits physical VARCHAR comparison domains whose
// native collation is retained by keyset ORDER BY and ReadOnlyKeyParameter.
// Stored-byte identity need not collapse SQL-equivalent spellings: FULL
// before/after images trace every changed spelling and remove it exactly.
// No CHAR padding, legacy transcoding or client normalization is inferred.
func readOnlyTextKeyWidth(col Column) (int, error) {
	if col.DataType != "varchar" || col.Charset != "utf8mb4" {
		return 0, errUnsupported("text primary key requires VARCHAR with utf8mb4")
	}
	// Keep SQL identifiers closed to this evaluated set, including PAD SPACE
	// and NO PAD domains. Metadata guards separately prove the physical type.
	switch col.Collation {
	case "utf8mb4_0900_bin", "utf8mb4_0900_ai_ci", "utf8mb4_0900_as_ci", "utf8mb4_0900_as_cs",
		"utf8mb4_bin", "utf8mb4_general_ci", "utf8mb4_unicode_ci":
	default:
		return 0, errUnsupported("text primary key has an unsupported utf8mb4 collation")
	}
	const prefix = "varchar("
	if !strings.HasPrefix(col.ColumnType, prefix) || !strings.HasSuffix(col.ColumnType, ")") {
		return 0, errUnsupported("text primary key requires its physical VARCHAR width")
	}
	digits := col.ColumnType[len(prefix) : len(col.ColumnType)-1]
	width, err := strconv.Atoi(digits)
	// utf8mb4 reserves up to four bytes per character in a VARCHAR. Real
	// catalog metadata separately proves this is a complete physical PK.
	if err != nil || width < 1 || width > 65535/4 || strconv.Itoa(width) != digits {
		return 0, errUnsupported("text primary key has invalid physical VARCHAR width")
	}
	return width, nil
}

// ValidateReadOnlyTextKeyValue checks a non-NULL physical text key image. It
// preserves every UTF-8 byte, including NUL and trailing spaces; neither NFC
// normalization nor trimming preserves the FULL stored-value trajectory.
func ValidateReadOnlyTextKeyValue(col Column, value string) error {
	width, err := readOnlyTextKeyWidth(col)
	if err != nil {
		return err
	}
	if !utf8.ValidString(value) || utf8.RuneCountInString(value) > width {
		return errUnsupported("text primary key image is invalid UTF-8 or exceeds its physical character width")
	}
	return nil
}

func readOnlyDecimalKeyType(col Column) error {
	if col.DataType != "decimal" || col.Precision < 1 || col.Precision > 65 || col.Scale < 0 || col.Scale > 30 || col.Scale > col.Precision {
		return errUnsupported("decimal primary key requires exact physical precision and scale")
	}
	physical := fmt.Sprintf("decimal(%d,%d)", col.Precision, col.Scale)
	if col.ColumnType != physical && col.ColumnType != physical+" unsigned" && col.ColumnType != physical+" unsigned zerofill" {
		return errUnsupported("decimal primary key ColumnType differs from its physical precision and scale")
	}
	return nil
}

func readOnlyDecimalKeyValue(col Column, value string) (string, error) {
	if err := readOnlyDecimalKeyType(col); err != nil {
		return "", err
	}
	units, err := decimalUnits(value, int(col.Scale))
	if err != nil {
		return "", err
	}
	if col.unsigned() && units.Sign() < 0 || len(strings.TrimPrefix(units.String(), "-")) > int(col.Precision) {
		return "", errUnsupported("decimal primary key image exceeds its physical precision or signedness")
	}
	return formatDecimalUnits(units, int(col.Scale)), nil
}

// ReadOnlyKeyParameter preserves exact DECIMAL and admitted text comparisons
// in both source keyset reads and the publication owner's old-key DELETE.
// The full table identity is validated separately by ValidateReadOnlyTableKey.
func ReadOnlyKeyParameter(col Column) (string, error) {
	switch col.DataType {
	case "varchar":
		if _, err := readOnlyTextKeyWidth(col); err != nil {
			return "", err
		}
		// No length is specified: a key parameter must never be truncated.
		// The collation matches the unchanged native key columns in ORDER BY.
		return "CAST(? AS CHAR CHARACTER SET utf8mb4) COLLATE " + col.Collation, nil
	case "decimal":
		if err := readOnlyDecimalKeyType(col); err != nil {
			return "", err
		}
		return fmt.Sprintf("CAST(? AS DECIMAL(%d,%d))", col.Precision, col.Scale), nil
	default:
		return "?", nil
	}
}

// CheckReadOnlyTextKeySession proves the actual SQL connection preserves the
// admitted UTF-8 key bytes. Callers only invoke it for text-key tables; native
// Binlog row decoding uses column metadata, not this SQL session encoding.
func CheckReadOnlyTextKeySession(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
},
) error {
	var client, connection, results string
	if err := q.QueryRowContext(ctx, "SELECT @@character_set_client,@@character_set_connection,COALESCE(@@character_set_results,'<NULL>')").Scan(&client, &connection, &results); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if client != "utf8mb4" || connection != "utf8mb4" || results != "utf8mb4" {
		return errUnsupported("text primary key requires an actual utf8mb4 client/connection/results SQL session")
	}
	return nil
}

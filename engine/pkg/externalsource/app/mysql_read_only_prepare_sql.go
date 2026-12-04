// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// mysqlReadOnlyTargetTableSQL renders only the metadata that the read-only
// owner admits. The caller proves target capabilities and session settings,
// describes the created object again, and retains the existing strict guards.
func mysqlReadOnlyTargetTableSQL(table *mysqlbinlog.Table) (string, error) {
	invalid := func(reason string) (string, error) {
		return "", mysqlReadOnlyRefused("cannot prepare target table: " + reason)
	}
	identifier := func(name string) bool {
		return name != "" && utf8.ValidString(name) && utf8.RuneCountInString(name) <= 64 && !strings.ContainsRune(name, 0)
	}
	// These names occupy SQL identifier positions. Availability and the actual
	// charset/collation pairing must also be checked in the target catalog.
	nameSQL := regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	if table == nil || table.View || table.Rows != 0 || !identifier(table.Schema) || !identifier(table.Name) || len(table.Columns) == 0 || !nameSQL.MatchString(table.Charset) {
		return invalid("requires a described base table, zero estimated rows, names and an explicit character set")
	}
	if len(table.Key) == 0 && table.Key != nil {
		return invalid("an absent primary key must retain its canonical nil metadata")
	}
	keys := make(map[int]bool, len(table.Key))
	quotedKey := make([]string, 0, len(table.Key))
	for _, index := range table.Key {
		if index < 0 || index >= len(table.Columns) || keys[index] {
			return invalid("invalid or repeated primary key index")
		}
		column := table.Columns[index]
		if !column.PrimaryKey || column.Nullable || column.Generated != "" {
			return invalid("primary key must consist of complete nonnullable physical columns")
		}
		keys[index] = true
		quotedKey = append(quotedKey, common.QuoteName(column.Name))
	}
	// No literals, expressions, comments or additional DDL clauses can occur
	// in an accepted type. ENUM/SET cannot be reconstructed: DescribeTable
	// lowercases their member literals along with the rest of ColumnType.
	typeSQL := regexp.MustCompile(`^([a-z]+)(?:\(([0-9]+)(?:,([0-9]+))?\))?( unsigned)?( zerofill)?$`)
	number := func(text string, minimum, maximum int) bool {
		n, err := strconv.Atoi(text)
		return err == nil && n >= minimum && n <= maximum && strconv.Itoa(n) == text
	}
	var definitions []string
	seen := make(map[string]bool, len(table.Columns))
	for index, column := range table.Columns {
		folded := strings.ToLower(column.Name)
		if !identifier(column.Name) || seen[folded] || column.Generated != "" || column.PrimaryKey != keys[index] || column.Precision < 0 || column.Scale < 0 {
			return invalid("invalid, repeated, generated or inconsistent column metadata")
		}
		seen[folded] = true
		parts := typeSQL.FindStringSubmatch(column.ColumnType)
		if parts == nil || parts[1] != column.DataType {
			return invalid("column " + column.Name + " has no exact allowed physical type")
		}
		first, second := parts[2], parts[3]
		unsigned, zerofill := parts[4] != "", parts[5] != ""
		numeric, text, valid := false, false, false
		switch column.DataType {
		case "tinyint", "smallint", "mediumint", "int", "bigint":
			numeric = true
			valid = second == "" && (first == "" || number(first, 0, 255))
		case "decimal":
			numeric = true
			precision, errP := strconv.Atoi(first)
			scale, errS := strconv.Atoi(second)
			valid = number(first, 1, 65) && number(second, 0, 30) && errP == nil && errS == nil && scale <= precision && column.Precision == int64(precision) && column.Scale == int64(scale)
		case "float", "double":
			numeric = true
			width, errW := strconv.Atoi(first)
			decimals, errD := strconv.Atoi(second)
			valid = first == "" && second == "" || number(first, 1, 255) && number(second, 0, 30) && errW == nil && errD == nil && decimals <= width
		case "char", "binary":
			text = column.DataType == "char"
			valid = second == "" && number(first, 0, 255)
		case "varchar", "varbinary":
			text = column.DataType == "varchar"
			valid = second == "" && number(first, 0, 65535)
		case "tinytext", "text", "mediumtext", "longtext":
			text, valid = true, first == "" && second == ""
		case "tinyblob", "blob", "mediumblob", "longblob", "json", "date", "year":
			valid = first == "" && second == ""
		case "datetime", "timestamp", "time":
			valid = second == "" && (first == "" || number(first, 0, 6))
		}
		if !valid || !numeric && (unsigned || zerofill) || zerofill && !unsigned {
			return invalid("column " + column.Name + " has an unsupported physical type")
		}
		definition := common.QuoteName(column.Name) + " " + column.ColumnType
		if text {
			if !nameSQL.MatchString(column.Charset) || !nameSQL.MatchString(column.Collation) || !strings.HasPrefix(column.Collation, column.Charset+"_") {
				return invalid("column " + column.Name + " lacks its exact character set and collation")
			}
			definition += " CHARACTER SET " + column.Charset + " COLLATE " + column.Collation
		} else if column.Charset != "" || column.Collation != "" {
			return invalid("nontext column " + column.Name + " has unexpected character metadata")
		}
		if column.Nullable {
			definition += " NULL"
		} else {
			definition += " NOT NULL"
		}
		definitions = append(definitions, "  "+definition)
	}
	if len(quotedKey) != 0 {
		definitions = append(definitions, "  PRIMARY KEY ("+strings.Join(quotedKey, ", ")+")")
	}
	return "CREATE TABLE " + common.QuoteSchema(table.Schema, table.Name) + " (\n" + strings.Join(definitions, ",\n") + "\n) ENGINE=InnoDB DEFAULT CHARACTER SET=" + table.Charset, nil
}

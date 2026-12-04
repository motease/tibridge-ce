// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package mssqlcdc

import "fmt"

// TiDBType is the TiDB type a created target table gives a column, as a
// column of the target primary key or not; false when the SQL Server type
// has none, as a decimal whose scale is above 30, which no TiDB DECIMAL
// keeps. datetimeoffset values are stored as DATETIME in the time zone of
// the target sessions, and uniqueidentifier as its text. Time values keep
// microseconds, TiDB's most: the 100ns digit of a scale of 7 is cut.
func TiDBType(c Column, key bool) (string, bool) {
	if typ, unlimited := KeyType(c, maxKeyLength); unlimited {
		if key {
			return typ, true
		}
		switch c.DataType {
		case "varbinary", "image":
			return "LONGBLOB", true
		}
		return "LONGTEXT", true
	}
	chars := c.MaxLength
	if c.DataType == "nchar" || c.DataType == "nvarchar" {
		chars /= 2
	}
	scale := min(c.Scale, 6)
	switch c.DataType {
	case "tinyint":
		return "TINYINT UNSIGNED", true
	case "smallint":
		return "SMALLINT", true
	case "int":
		return "INT", true
	case "bigint":
		return "BIGINT", true
	case "bit":
		return "TINYINT", true
	case "decimal", "numeric":
		if c.Scale > maxDecimalScale {
			return "", false
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", c.Precision, c.Scale), true
	case "money":
		return "DECIMAL(19,4)", true
	case "smallmoney":
		return "DECIMAL(10,4)", true
	case "float":
		return "DOUBLE", true
	case "real":
		return "FLOAT", true
	case "date":
		return "DATE", true
	case "smalldatetime":
		return "DATETIME", true
	case "datetime", "datetime2", "datetimeoffset":
		return fmt.Sprintf("DATETIME(%d)", scale), true
	case "time":
		return fmt.Sprintf("TIME(%d)", scale), true
	case "char", "nchar":
		if chars <= 255 {
			return fmt.Sprintf("CHAR(%d)", chars), true
		}
		return fmt.Sprintf("VARCHAR(%d)", chars), true
	case "varchar", "nvarchar":
		return fmt.Sprintf("VARCHAR(%d)", chars), true
	case "binary":
		if c.MaxLength <= 255 {
			return fmt.Sprintf("BINARY(%d)", c.MaxLength), true
		}
		return fmt.Sprintf("VARBINARY(%d)", c.MaxLength), true
	case "varbinary":
		return fmt.Sprintf("VARBINARY(%d)", c.MaxLength), true
	case "timestamp", "rowversion":
		return "BINARY(8)", true
	case "uniqueidentifier":
		return "CHAR(36)", true
	}
	return "", false
}

// maxKeyLength bounds a whole TiDB key (max-index-length).
const maxKeyLength = 3072

// maxDecimalScale is the largest scale of a TiDB DECIMAL.
const maxDecimalScale = 30

// TypeText is the type of a column as SQL Server declares it, with its
// precision, scale or length, for messages.
func TypeText(c Column) string {
	switch c.DataType {
	case "decimal", "numeric":
		return fmt.Sprintf("%s(%d,%d)", c.DataType, c.Precision, c.Scale)
	case "datetime2", "datetimeoffset", "time":
		return fmt.Sprintf("%s(%d)", c.DataType, c.Scale)
	case "char", "varchar", "nchar", "nvarchar", "binary", "varbinary":
		if c.MaxLength < 0 {
			return c.DataType + "(max)"
		}
		n := c.MaxLength
		if c.DataType == "nchar" || c.DataType == "nvarchar" {
			n /= 2
		}
		return fmt.Sprintf("%s(%d)", c.DataType, n)
	}
	return c.DataType
}

// CutsTime reports whether the column holds times with a 100ns digit, which
// their values lose in TiDB.
func (c *Column) CutsTime() bool {
	switch c.DataType {
	case "datetime2", "datetimeoffset", "time":
		return c.Scale > 6
	}
	return false
}

// KeyType returns the type of a key column of n bytes for a column whose
// values have no length limit: varchar(max), nvarchar(max), varbinary(max),
// text, ntext, image and xml. Other types have their own length.
func KeyType(c Column, n int) (string, bool) {
	switch c.DataType {
	case "text", "ntext", "xml", "image":
	case "varchar", "nvarchar", "varbinary":
		if !c.max() {
			return "", false
		}
	default:
		return "", false
	}
	if c.DataType == "varbinary" || c.DataType == "image" {
		return fmt.Sprintf("VARBINARY(%d)", n), true
	}
	// TiDB counts each utf8mb4 character as four bytes of the key.
	return fmt.Sprintf("VARCHAR(%d)", n/4), true
}

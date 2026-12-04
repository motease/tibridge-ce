// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"encoding/hex"
	"regexp"
	"strings"
	"time"
)

var ansiTemporal = regexp.MustCompile(`(?is)^(DATE|TIMESTAMP)\s+'([^']+)'$`)

func binaryValue(s string) (Default, bool) {
	if len(s)%2 != 0 {
		return Default{}, false
	}
	if _, err := hex.DecodeString(s); err != nil {
		return Default{}, false
	}
	return Default{BinaryDefault, strings.ToUpper(s)}, true
}

func temporalValue(typ, value string) (Default, bool) {
	kind := DateDefault
	layout := "2006-01-02"
	if typ != "date" {
		kind = TimestampDefault
		layout += " 15:04:05"
	}
	if _, err := time.Parse(layout, value); err != nil {
		return Default{}, false
	}
	return Default{kind, value}, true
}

func (d Default) literalSQL(target string) (string, bool) {
	switch d.Kind {
	case BinaryDefault, BinaryUUIDLiteral:
		value, ok := binaryValue(d.Value)
		if !ok || d.Kind == BinaryUUIDLiteral && len(value.Value) != 32 {
			return "", false
		}
		switch target {
		case "MySQL":
			if d.Kind == BinaryUUIDLiteral {
				return "(UUID_TO_BIN('" + value.Value + "'))", true
			}
			return "X'" + value.Value + "'", true
		case "PostgreSQL":
			return "decode('" + value.Value + "','hex')", true
		case "SQL Server":
			return "0x" + value.Value, true
		case "Oracle":
			if value.Value != "" {
				return "HEXTORAW('" + value.Value + "')", true
			}
		}
	case DateDefault, TimestampDefault:
		typ := "date"
		if d.Kind == TimestampDefault {
			typ = "timestamp"
		}
		v, valid := temporalValue(typ, d.Value)
		if !valid {
			return "", false
		}
		switch target {
		case "Oracle", "PostgreSQL":
			return strings.ToUpper(typ) + " '" + v.Value + "'", true
		case "SQL Server":
			return "'" + strings.ReplaceAll(v.Value, " ", "T") + "'", true
		case "MySQL":
			return "'" + v.Value + "'", true
		}
	}
	return "", false
}

var postgresDecode = regexp.MustCompile(`(?i)^decode\('([0-9a-f]*)'(?:::text)?,\s*'hex'(?:::text)?\)$`)
var oracleHex = regexp.MustCompile(`(?i)^hextoraw\('([0-9a-f]+)'\)$`)

// CatalogLiteral also decodes expressions emitted by the target for a known
// literal, so a catalog round-trip does not depend on SQL pretty printing.
func CatalogLiteral(target string, want Default, expr string) Default {
	s := strings.TrimSpace(expr)
	if target == "Oracle" && want.Kind == TextDefault && want.Value == "" && strings.EqualFold(s, "empty_clob()") {
		return want
	}
	got := ParseScalar(s)
	if target == "Oracle" && want.Kind == NullDefault && got == (Default{Kind: TextDefault}) {
		return Default{Kind: NullDefault}
	}
	if target == "PostgreSQL" {
		got = PostgresDefault(s)
	}
	if want.Kind == BinaryDefault || want.Kind == BinaryUUIDLiteral {
		var m []string
		switch target {
		case "PostgreSQL":
			m = postgresDecode.FindStringSubmatch(s)
		case "Oracle":
			m = oracleHex.FindStringSubmatch(s)
		}
		if m != nil {
			if value, ok := binaryValue(m[1]); ok {
				got = value
			}
		}
		if want.Kind == BinaryUUIDLiteral && got.Kind == BinaryDefault && got.Value == want.Value {
			return want
		}
	}
	if (want.Kind == DateDefault || want.Kind == TimestampDefault) && got.Kind == TextDefault {
		typ := "date"
		if want.Kind == TimestampDefault {
			typ = "timestamp"
		}
		if v, ok := temporalValue(typ, strings.Replace(got.Value, "T", " ", 1)); ok {
			return v
		}
	}
	return got
}

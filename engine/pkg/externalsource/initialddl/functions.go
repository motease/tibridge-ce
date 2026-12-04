// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"regexp"
	"strings"
)

var pgTransactionTime = regexp.MustCompile(`(?i)^current_timestamp(?:\(([0-6])\))?$`)
var oracleTime = regexp.MustCompile(`(?i)^(current_timestamp|localtimestamp|systimestamp|sysdate|current_date)(?:\(([0-9])\))?$`)
var mysqlUUIDCall = regexp.MustCompile(`^uuid\s*\(\s*\)$`)

// MySQL can add a character set introducer to a string in COLUMN_DEFAULT.
const dashedUUID = `[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}`

var mysqlUUIDLiteral = regexp.MustCompile(`^(?:_(?:ascii|utf8|utf8mb3|utf8mb4|binary)\s*)?'([0-9a-f]{32}|` + dashedUUID + `|\{` + dashedUUID + `\})'$`)

// SQL Server may quote the type name in a catalog default.
var sqlServerBinaryUUID = regexp.MustCompile(`^convert\s*\(\s*(?:\[varbinary\]|\[binary\]|varbinary|binary)\s*\(\s*16\s*\)\s*,\s*newid\s*\(\s*\)\s*\)$`)

// SourceFunction recognizes catalog defaults whose object binding is known.
// Only fixed built-ins are reusable. Unqualified business routines and
// sequence references require a separate dependency-aware mapping.
func SourceFunction(source, expr string) Default {
	s := trimDefaultParens(strings.ToLower(expr))
	switch source {
	case "MySQL":
		if mysqlUUIDCall.MatchString(s) {
			return Default{RandomUUID, "uuid()"}
		}
		if d, ok := mysqlBinaryUUID(s); ok {
			return d
		}
	case "PostgreSQL":
		switch s {
		case "now()", "transaction_timestamp()", "pg_catalog.now()", "pg_catalog.transaction_timestamp()":
			return Default{TransactionClock, "current_timestamp"}
		case "gen_random_uuid()", "pg_catalog.gen_random_uuid()":
			return Default{RandomUUID, "gen_random_uuid()"}
		case "statement_timestamp()", "pg_catalog.statement_timestamp()":
			return Default{CurrentTimestamp, "CURRENT_TIMESTAMP(6)"}
		}
		if pgTransactionTime.MatchString(s) {
			return Default{TransactionClock, s}
		}
	case "SQL Server":
		if sqlServerBinaryUUID.MatchString(s) {
			return Default{BinaryUUID, "CONVERT([varbinary](16),NEWID())"}
		}
		switch s {
		case "newid()":
			return Default{RandomUUID, "newid()"}
		case "sysutcdatetime()", "getutcdate()":
			return Default{UTCClock, s}
		case "getdate()", "sysdatetime()", "sysdatetimeoffset()", "current_timestamp", "newsequentialid()":
			return Default{SQLServerBuiltin, s}
		}
	case "Oracle":
		if s == "sys_guid()" || oracleTime.MatchString(s) {
			return Default{OracleBuiltin, s}
		}
	}
	return Default{NativeExpression, expr}
}

func trimDefaultParens(s string) string {
	s = strings.TrimSpace(s)
	for strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

func mysqlBinaryUUID(s string) (Default, bool) {
	name, args, ok := strings.Cut(s, "(")
	if !ok || strings.TrimSpace(name) != "uuid_to_bin" || !strings.HasSuffix(args, ")") {
		return Default{}, false
	}
	arg, flag, hasFlag := strings.Cut(args[:len(args)-1], ",")
	arg, flag = trimDefaultParens(arg), trimDefaultParens(flag)
	if hasFlag && flag != "0" && flag != "1" {
		return Default{}, false
	}
	if mysqlUUIDCall.MatchString(arg) {
		if flag == "1" {
			return Default{SwappedBinaryUUID, "UUID_TO_BIN(UUID(), 1)"}, true
		}
		return Default{BinaryUUID, "UUID_TO_BIN(UUID())"}, true
	}
	// MySQL 8 escapes the quotes around a literal in COLUMN_DEFAULT.
	literal := mysqlUUIDLiteral.FindStringSubmatch(strings.ReplaceAll(arg, `\'`, "'"))
	if literal == nil {
		return Default{}, false
	}
	hexUUID := strings.ReplaceAll(strings.Trim(literal[1], "{}"), "-", "")
	if flag == "1" {
		// Store time-high, time-mid, then time-low, as MySQL does.
		hexUUID = hexUUID[12:16] + hexUUID[8:12] + hexUUID[:8] + hexUUID[16:]
	}
	return Default{BinaryUUIDLiteral, strings.ToUpper(hexUUID)}, true
}

// portableFunction maps only recognized built-ins. Preserve the original clock
// on the same engine. Cross-engine clocks use the target's local timestamp.
func (d Default) portableFunction(target string) string {
	switch d.Kind {
	case UTCClock:
		if d.Value != "sysutcdatetime()" && d.Value != "getutcdate()" {
			return ""
		}
		switch target {
		case "SQL Server":
			return strings.ToUpper(d.Value)
		case "MySQL":
			if d.Value == "getutcdate()" {
				return "(UTC_TIMESTAMP(3))"
			}
			return "(UTC_TIMESTAMP(6))"
		}
		return ""
	case BinaryUUID:
		return binaryUUIDDefault(target)
	case SwappedBinaryUUID:
		if target == "MySQL" {
			return "(UUID_TO_BIN(UUID(), 1))"
		}
		return ""
	case SQLServerBuiltin:
		if SourceFunction("SQL Server", d.Value).Kind != SQLServerBuiltin {
			return ""
		}
		if target == "SQL Server" {
			return strings.ToUpper(d.Value)
		}
		switch d.Value {
		case "getdate()", "current_timestamp", "sysdatetime()", "sysdatetimeoffset()":
		default:
			return ""
		}
	case OracleBuiltin:
		if SourceFunction("Oracle", d.Value).Kind != OracleBuiltin {
			return ""
		}
		if target == "Oracle" {
			return strings.ToUpper(d.Value)
		}
		if d.Value == "sys_guid()" {
			return binaryUUIDDefault(target)
		}
	case TransactionClock:
		if !pgTransactionTime.MatchString(d.Value) {
			return ""
		}
		if target == "PostgreSQL" || target == "MySQL" || target == "Oracle" {
			return strings.ToUpper(d.Value)
		}
	case CurrentTimestamp:
		if !clockDefault.MatchString(d.Value) {
			return ""
		}
		if target == "MySQL" {
			return strings.ToUpper(d.Value)
		}
	case RandomUUID, TextUUID:
		switch target {
		case "MySQL":
			return "(UUID())"
		case "PostgreSQL":
			if d.Kind == TextUUID {
				return "(gen_random_uuid())::text"
			}
			return "gen_random_uuid()"
		case "SQL Server":
			if d.Kind == TextUUID {
				return "LOWER(CONVERT([char](36),NEWID()))"
			}
			return "NEWID()"
		case "Oracle":
			// UUID columns are rendered as CHAR(36); SYS_GUID returns RAW(16).
			return "LOWER(REGEXP_REPLACE(RAWTOHEX(SYS_GUID()), '(.{8})(.{4})(.{4})(.{4})(.{12})', '\\1-\\2-\\3-\\4-\\5'))"
		}
		return ""
	default:
		return ""
	}
	switch target {
	case "MySQL":
		return "CURRENT_TIMESTAMP"
	case "PostgreSQL":
		return "statement_timestamp()"
	case "SQL Server":
		return "SYSDATETIME()"
	case "Oracle":
		return "LOCALTIMESTAMP"
	}
	return ""
}

func binaryUUIDDefault(target string) string {
	switch target {
	case "MySQL":
		return "(UUID_TO_BIN(UUID()))"
	case "PostgreSQL":
		return "uuid_send(gen_random_uuid())"
	case "SQL Server":
		return "CONVERT([varbinary](16),NEWID())"
	case "Oracle":
		return "SYS_GUID()"
	}
	return ""
}

func PortableFunctionMatches(target string, want Default, expr string) bool {
	expected := want.portableFunction(target)
	if expected == "" {
		return false
	}
	s := strings.TrimSpace(expr)
	for strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return strings.EqualFold(s, expected)
}

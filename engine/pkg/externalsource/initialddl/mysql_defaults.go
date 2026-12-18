// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

type MySQLDefaultSupport uint8

const (
	MySQL8Defaults MySQLDefaultSupport = iota
	TiDBDefaults
	LegacyMySQLDefaults
)

// MySQLColumnDefault uses the final physical type, including any task override.
// An omitted clause is reported here and is also absent from the expected DDL
// used to validate an existing table on a second preparation.
func (a Attributes) MySQLColumnDefault(name, typ string, d Default) (string, error) {
	if a.MySQLDefaults == LegacyMySQLDefaults {
		switch d.Kind {
		case RandomUUID, TextUUID, BinaryUUID, SwappedBinaryUUID, BinaryUUIDLiteral:
			return "", fmt.Errorf("UUID expression defaults require MySQL 8.0.13 or later")
		}
	}
	if d.Kind == UTCClock && a.MySQLDefaults != MySQL8Defaults {
		if !a.AllowDefaultLoss {
			return "", fmt.Errorf("目标只能使用会话时区的 CURRENT_TIMESTAMP，无法保证 UTC 时间")
		}
		Warn(a.Source, fmt.Sprintf("列 %s 的 UTC 默认值 %s 转为 CURRENT_TIMESTAMP；依赖该默认值的目标写入连接需使用 +00:00 时区", name, d.Value))
		return "CURRENT_TIMESTAMP", nil
	}
	if d.Kind != TextDefault {
		return d.MySQLDefault(a.NoBackslashEscapes)
	}
	fields := strings.Fields(strings.ToUpper(typ))
	if len(fields) == 0 {
		return "", fmt.Errorf("missing target column type")
	}
	base, _, _ := strings.Cut(fields[0], "(")
	switch base {
	case "JSON":
		if a.MySQLDefaults == LegacyMySQLDefaults {
			return "", fmt.Errorf("JSON expression defaults require MySQL 8.0.13 or later")
		}
		return mysqlJSONDefault(d.Value, a.NoBackslashEscapes, a.MySQLDefaults)
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		if a.MySQLDefaults != MySQL8Defaults {
			if !a.AllowDefaultLoss {
				return "", fmt.Errorf("目标不支持文本常量默认值")
			}
			Warn(a.Source, fmt.Sprintf("目标列 %s (%s) 跳过文本常量默认值：目标不支持此表达式；目标端单独插入时需显式提供该值", name, typ))
			return "", nil
		}
		return mysqlTextExpression(d.Value, a.NoBackslashEscapes), nil
	default:
		return d.MySQLDefault(a.NoBackslashEscapes)
	}
}

func mysqlTextExpression(value string, noBackslash bool) string {
	return "(CONCAT(_utf8mb4" + MySQLLiteral(value, noBackslash) + "))"
}

func mysqlJSONDefault(value string, noBackslash bool, support MySQLDefaultSupport) (string, error) {
	doc := strings.TrimSpace(value)
	if !json.Valid([]byte(doc)) {
		return "", fmt.Errorf("invalid JSON constant")
	}
	// Both engines accept JSON constructors. Extract each member as JSON so
	// that nested values, booleans, numbers and JSON null retain their type.
	member := func(raw json.RawMessage) string {
		return "JSON_EXTRACT(_utf8mb4" + MySQLLiteral(string(raw), noBackslash) + ", '$')"
	}
	var args []string
	switch doc[0] {
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal([]byte(doc), &obj); err != nil {
			return "", err
		}
		for _, k := range slices.Sorted(maps.Keys(obj)) {
			args = append(args, "_utf8mb4"+MySQLLiteral(k, noBackslash), member(obj[k]))
		}
		return "(JSON_OBJECT(" + strings.Join(args, ", ") + "))", nil
	case '[':
		var array []json.RawMessage
		if err := json.Unmarshal([]byte(doc), &array); err != nil {
			return "", err
		}
		for _, v := range array {
			args = append(args, member(v))
		}
		return "(JSON_ARRAY(" + strings.Join(args, ", ") + "))", nil
	case '"':
		var s string
		if err := json.Unmarshal([]byte(doc), &s); err != nil {
			return "", err
		}
		return "(JSON_QUOTE(_utf8mb4" + MySQLLiteral(s, noBackslash) + "))", nil
	default:
		if support == TiDBDefaults {
			return "", fmt.Errorf("TiDB cannot represent the scalar JSON default %s as a supported default expression", doc)
		}
		return mysqlTextExpression(doc, noBackslash), nil
	}
}

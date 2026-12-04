// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"encoding/json"
	"regexp"
	"strings"
)

var pgScalarCast = regexp.MustCompile(`(?is)^(.*)::(character varying|text|uuid|jsonb?|numeric|smallint|integer|bigint|boolean|bytea|date|timestamp without time zone)$`)

// PostgresDefault examines the cast as well as the literal. In particular,
// 'f'::boolean is false, and '001'::text retains the leading zeroes.
func PostgresDefault(expr string) Default {
	return PostgresCatalogDefault(expr, "")
}

// uuidV4 is the exact visible signature of the uuid-ossp routine on which
// this column default depends. A same-named user function is not equivalent.
func PostgresCatalogDefault(expr, uuidV4 string) Default {
	expr = strings.TrimSpace(expr)
	m := pgScalarCast.FindStringSubmatch(expr)
	call := expr
	if m != nil {
		call = strings.TrimSpace(m[1])
	}
	if strings.HasPrefix(call, "(") && strings.HasSuffix(call, ")") {
		call = strings.TrimSpace(call[1 : len(call)-1])
	}
	if uuidV4 != "" && call == uuidV4 {
		if m == nil {
			return Default{RandomUUID, "uuid_generate_v4()"}
		}
		if strings.EqualFold(m[2], "text") || strings.EqualFold(m[2], "character varying") {
			return Default{TextUUID, "uuid_generate_v4()"}
		}
	}
	if m == nil {
		d := ParseScalar(expr)
		if d.Kind == NativeExpression {
			return SourceFunction("PostgreSQL", expr)
		}
		return d
	}
	value := ParseScalar(m[1])
	typ := strings.ToLower(m[2])
	if value.Kind == NullDefault {
		return value
	}
	switch typ {
	case "character varying", "text":
		if value.Kind == TextDefault {
			return value
		}
		if d := SourceFunction("PostgreSQL", m[1]); d.Kind == RandomUUID {
			return Default{TextUUID, d.Value}
		}
	case "json", "jsonb":
		if value.Kind == TextDefault && json.Valid([]byte(value.Value)) {
			return value
		}
	case "uuid":
		// pg_get_expr prints uuid constants in canonical form.
		if value.Kind == TextDefault && pgUUIDLiteral.MatchString(value.Value) {
			return value
		}
	case "numeric", "bigint", "smallint", "integer":
		if value.Kind == NumberDefault || value.Kind == TextDefault {
			if typ == "numeric" && exactNumber.MatchString(value.Value) || typ != "numeric" && integerOption.MatchString(value.Value) {
				return Default{NumberDefault, value.Value}
			}
		}
	case "boolean":
		switch strings.ToLower(value.Value) {
		case "true", "t", "1":
			return Default{BooleanDefault, "true"}
		case "false", "f", "0":
			return Default{BooleanDefault, "false"}
		}
	case "bytea":
		if value.Kind == TextDefault && strings.HasPrefix(value.Value, `\x`) {
			if d, ok := binaryValue(value.Value[2:]); ok {
				return d
			}
		}
	case "date", "timestamp without time zone":
		if value.Kind == TextDefault {
			if d, ok := temporalValue(typ, value.Value); ok {
				return d
			}
		}
	}
	return Default{NativeExpression, expr}
}

var pgUUIDLiteral = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

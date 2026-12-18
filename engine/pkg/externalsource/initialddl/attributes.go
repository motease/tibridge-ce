// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strings"
)

// Attributes carries initial DDL metadata separately from capture schemas and
// their persistent fingerprints. Column and index names are catalog names.
type Attributes struct {
	Source               string // Source object used for reporting initial DDL omissions.
	NoBackslashEscapes   bool   // Target session literal mode, set before rendering.
	MySQLDefaults        MySQLDefaultSupport
	AllowDefaultLoss     bool // Explicit consent for non-equivalent defaults during automatic DDL.
	IgnoreIndexDirection bool // TiDB and MySQL 5.x accept DESC but store ascending index parts.
	Comment              string
	Columns              map[string]ColumnAttributes
	IndexComments        map[string]string
	PrimaryComment       string
}

type ColumnAttributes struct {
	Comment       string
	Default       Default
	Generator     *Generator
	OnUpdate      Default
	DefaultOnNull bool
}

// The definition is stable across retries. The changing allocator position
// belongs to the handoff, not to this structure.
type Generator struct {
	SequenceDefault bool // PostgreSQL default is exactly nextval of the catalog-bound sequence.
	Shared          bool // The source sequence also serves another column.
	Source          string
	Start           string
	Increment       string
	Cycle           bool
	// Next is a snapshot of the allocation boundary, separate from the configured seed.
	Next string
	// Min and Max are non-default bounds enforced by the source.
	Min, Max string
}

type DefaultKind uint8

const (
	NoDefault DefaultKind = iota
	NullDefault
	TextDefault
	NumberDefault
	BooleanDefault
	CurrentTimestamp
	NativeExpression
	TransactionClock
	RandomUUID
	SQLServerBuiltin
	OracleBuiltin
	DateDefault
	TimestampDefault
	BinaryDefault
	BinaryUUID
	UTCClock
	TextUUID          // PostgreSQL casts the generated UUID to lowercase, hyphenated text.
	SwappedBinaryUUID // MySQL's UUID_TO_BIN with time-part swapping.
	BinaryUUIDLiteral // The 16 bytes produced by UUID_TO_BIN on a fixed UUID.
)

type Default struct {
	Kind  DefaultKind
	Value string
}

// SameNumber reports whether both defaults denote the same exact number.
func (d Default) SameNumber(other Default) bool {
	if d.Kind != NumberDefault || other.Kind != NumberDefault {
		return false
	}
	a, ok := new(big.Rat).SetString(d.Value)
	b, valid := new(big.Rat).SetString(other.Value)
	return ok && valid && a.Cmp(b) == 0
}

var exactNumber = regexp.MustCompile(`^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$`)
var clockDefault = regexp.MustCompile(`(?i)^current_timestamp(?:\(([0-6]?)\))?$`)

// ParseScalar handles catalog expressions, never row values. Callers decoding
// unquoted catalog strings must construct TextDefault directly.
func ParseScalar(expression string) Default {
	text := strings.TrimSpace(expression)
	for len(text) >= 2 && text[0] == '(' && text[len(text)-1] == ')' {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	if strings.HasPrefix(strings.ToLower(text), "0x") {
		if d, ok := binaryValue(text[2:]); ok {
			return d
		}
	}
	if m := ansiTemporal.FindStringSubmatch(text); m != nil {
		if d, ok := temporalValue(strings.ToLower(m[1]), m[2]); ok {
			return d
		}
	}
	if strings.EqualFold(text, "null") {
		return Default{Kind: NullDefault}
	}
	if exactNumber.MatchString(text) {
		return Default{Kind: NumberDefault, Value: text}
	}
	if strings.EqualFold(text, "true") || strings.EqualFold(text, "false") {
		return Default{Kind: BooleanDefault, Value: strings.ToLower(text)}
	}
	if len(text) > 1 && (text[0] == 'N' || text[0] == 'n') && text[1] == 39 {
		text = text[1:]
	}
	if len(text) >= 2 && text[0] == 39 && text[len(text)-1] == 39 {
		var b strings.Builder
		for i := 1; i < len(text)-1; i++ {
			if text[i] == 39 {
				if i+1 >= len(text)-1 || text[i+1] != 39 {
					return Default{NativeExpression, expression}
				}
				i++
			}
			b.WriteByte(text[i])
		}
		return Default{TextDefault, b.String()}
	}
	return Default{NativeExpression, expression}
}

// MySQLDefault spells values for the MySQL-compatible target. Expressions must
// be recognized by the source reader before they reach this point.
func (d Default) MySQLDefault(noBackslash bool) (string, error) {
	if v, ok := d.literalSQL("MySQL"); ok {
		return v, nil
	}
	switch d.Kind {
	case NoDefault:
		return "", nil
	case NullDefault:
		return "NULL", nil
	case NumberDefault:
		if exactNumber.MatchString(d.Value) {
			return d.Value, nil
		}
	case TextDefault:
		return MySQLLiteral(d.Value, noBackslash), nil
	case BooleanDefault:
		switch d.Value {
		case "true":
			return "1", nil
		case "false":
			return "0", nil
		}
	default:
		if value := d.portableFunction("MySQL"); value != "" {
			return value, nil
		}
	}
	return "", fmt.Errorf("default expression %q has no equivalent MySQL-compatible mapping", d.Value)
}

func MySQLLiteral(text string, noBackslash bool) string {
	if !noBackslash {
		text = strings.ReplaceAll(text, `\`, `\\`)
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}

// NextAllocation computes the first number beyond an already reserved value.
// No conversion through float64 or a machine-width integer is permitted.
func NextAllocation(last, step string, called bool) (string, error) {
	n, ok := new(big.Int).SetString(last, 10)
	d, valid := new(big.Int).SetString(step, 10)
	if !ok || !valid || d.Sign() == 0 {
		return "", fmt.Errorf("invalid allocation boundary %q or step %q", last, step)
	}
	if called {
		n.Add(n, d)
	}
	return n.String(), nil
}

// Keep a primary index description only when the configured handle identifies
// the same ordered columns as the source primary key.
func (a *Attributes) SelectKey(source, configured []string) {
	if len(source) == 0 || len(configured) == 0 || slices.EqualFunc(source, configured, strings.EqualFold) {
		return
	}
	Warn(a.Source, fmt.Sprintf("源键 (%s) 由任务配置的目标主键 (%s) 替代", strings.Join(source, ", "), strings.Join(configured, ", ")))
	if a.PrimaryComment != "" {
		Warn(a.Source, "跳过源主键注释：任务配置的行键与源主键不同")
		a.PrimaryComment = ""
	}
}

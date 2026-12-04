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

// Package ir is the database-neutral intermediate representation between a
// change source and a target database. It describes what a column holds
// (Type) and carries one column value in a canonical form (Value), so that a
// source maps its types into ir once and a target maps ir into its own types
// once, instead of every source knowing every target.
//
// Row data still travels in TiCDC's DMLEvent chunks; ir only gives each
// column its meaning and defines the canonical text of a value.
package ir

import (
	"fmt"
	"strings"
)

// Kind is the logical kind of a column.
type Kind uint8

const (
	// KindUnknown is a type the source cannot describe.
	KindUnknown Kind = iota
	// KindInt is an integer of Bits bits, signed unless Unsigned.
	KindInt
	// KindDecimal is an exact number of Precision digits, Scale of them
	// after the point.
	KindDecimal
	// KindFloat32 is an IEEE 754 single.
	KindFloat32
	// KindFloat64 is an IEEE 754 double.
	KindFloat64
	// KindString is character data of at most Length characters; 0 means
	// unbounded.
	KindString
	// KindBytes is binary data of at most Length bytes; 0 means unbounded.
	KindBytes
	// KindDate is a calendar date.
	KindDate
	// KindTime is a time of day or a duration with FracDigits digits.
	KindTime
	// KindTimestamp is a wall-clock date and time without a time zone.
	KindTimestamp
	// KindTimestampTZ is an instant: its text carries the offset, or is
	// read in the session time zone.
	KindTimestampTZ
	// KindYear is a year number.
	KindYear
	// KindBit is a bit string of Length bits.
	KindBit
	// KindEnum is one of Values.
	KindEnum
	// KindSet is a subset of Values.
	KindSet
	// KindJSON is a JSON document.
	KindJSON
	// KindVector is a vector of floats, written as its JSON array text.
	KindVector
	// KindBool is a boolean.
	KindBool
	// KindInterval is a time span with FracDigits digits.
	KindInterval
	// KindUUID is a UUID.
	KindUUID
)

var kindNames = [...]string{
	KindUnknown:     "unknown",
	KindInt:         "int",
	KindDecimal:     "decimal",
	KindFloat32:     "float32",
	KindFloat64:     "float64",
	KindString:      "string",
	KindBytes:       "bytes",
	KindDate:        "date",
	KindTime:        "time",
	KindTimestamp:   "timestamp",
	KindTimestampTZ: "timestamptz",
	KindYear:        "year",
	KindBit:         "bit",
	KindEnum:        "enum",
	KindSet:         "set",
	KindJSON:        "json",
	KindVector:      "vector",
	KindBool:        "bool",
	KindInterval:    "interval",
	KindUUID:        "uuid",
}

func (k Kind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return fmt.Sprintf("kind(%d)", k)
}

// Type is the logical type of a column.
type Type struct {
	Kind Kind
	// Bits is the width of KindInt.
	Bits     int
	Unsigned bool
	// Precision and Scale describe KindDecimal.
	Precision int
	Scale     int
	// Length bounds KindString (characters), KindBytes (bytes) and KindBit
	// (bits); 0 means unbounded.
	Length int
	// Fixed marks a blank- or zero-padded fixed length string.
	Fixed bool
	// FracDigits is the fractional second precision of the time kinds.
	FracDigits int
	// Values are the members of KindEnum and KindSet.
	Values []string
	// Bool marks an integer used as a boolean, such as MySQL TINYINT(1).
	Bool bool
	// SourceName is the type as the source spells it, for messages only.
	SourceName string
}

func (t Type) String() string {
	var b strings.Builder
	b.WriteString(t.Kind.String())
	switch t.Kind {
	case KindInt:
		if t.Unsigned {
			fmt.Fprintf(&b, "(u%d)", t.Bits)
		} else {
			fmt.Fprintf(&b, "(%d)", t.Bits)
		}
	case KindDecimal:
		fmt.Fprintf(&b, "(%d,%d)", t.Precision, t.Scale)
	case KindString, KindBytes, KindBit:
		if t.Length > 0 {
			fmt.Fprintf(&b, "(%d)", t.Length)
		}
	case KindTime, KindTimestamp, KindTimestampTZ, KindInterval:
		fmt.Fprintf(&b, "(%d)", t.FracDigits)
	}
	if t.SourceName != "" {
		b.WriteString(" [")
		b.WriteString(t.SourceName)
		b.WriteString("]")
	}
	return b.String()
}

// Value is one column value in canonical form: NULL, text, or binary bytes.
//
// Canonical text by kind:
//   - int, year: decimal digits with an optional minus sign;
//   - decimal: plain decimal notation, never an exponent;
//   - float32/float64: the shortest text that reads back to the same value;
//   - date: YYYY-MM-DD;
//   - time: [-]HH:MM:SS[.f...] where HH may exceed 23;
//   - timestamp: YYYY-MM-DD HH:MM:SS[.f...];
//   - timestamptz: like timestamp, with a ±HH:MM offset when the source
//     knows it, otherwise read in the session time zone;
//   - bit: the unsigned decimal value of the bits;
//   - enum: the member name; set: member names joined by commas;
//   - json, vector: the document text;
//   - string: the characters; bytes: Bytes.
type Value struct {
	Null  bool
	Text  string
	Bytes []byte
	// Binary tells that the value is in Bytes, not in Text.
	Binary bool
}

// NullValue is the NULL value.
var NullValue = Value{Null: true}

// TextValue returns a text value.
func TextValue(s string) Value {
	return Value{Text: s}
}

// BytesValue returns a binary value.
func BytesValue(b []byte) Value {
	return Value{Bytes: b, Binary: true}
}

// Column is a column of a table.
type Column struct {
	Name     string
	Type     Type
	Nullable bool
	// Generated marks a column the database computes; it is never written.
	Generated bool
}

// Table is the shape of a table.
type Table struct {
	Schema  string
	Name    string
	Columns []Column
	// HandleKey are the offsets in Columns of the primary key or of a NOT
	// NULL unique key, which identify a row for updates and deletes.
	HandleKey []int
}

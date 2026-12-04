// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"strings"
	"testing"
)

func TestTextWidthProblem(t *testing.T) {
	const (
		utf8Collation = "Latin1_General_100_CI_AS_SC_UTF8"
		scCollation   = "Latin1_General_100_CI_AS_SC"
		legacy        = "SQL_Latin1_General_CP1_CI_AS"
	)
	for _, tc := range []struct {
		name, text, baseType, collation string
		width, codePage, version        int
		want                            string
	}{
		{"utf16 fits", "中😀", "nvarchar", scCollation, 3, 1252, 2, ""},
		{"utf16 overflow", strings.Repeat("😀", 33), "nvarchar", scCollation, 64, 1252, 2, "66 UTF-16 code units"},
		{"ucs2 rejects surrogate pair", "😀", "nvarchar", legacy, 0, 1252, 0, "supplementary characters"},
		{"version 140 supports surrogate pair", "😀", "nvarchar", "Japanese_XJIS_140_BIN2", 2, 932, 3, ""},
		{"utf8 fits", "😀中", "varchar", utf8Collation, 7, 65001, 2, ""},
		{"utf8 byte overflow", "😀中", "varchar", utf8Collation, 6, 65001, 2, "7 encoded bytes"},
		{"windows 1252 fits", "é€", "varchar", legacy, 2, 1252, 0, ""},
		{"windows 1252 length", "é€", "varchar", legacy, 1, 1252, 0, "2 encoded bytes"},
		{"windows 1252 would replace", "中", "varchar", legacy, 0, 1252, 0, "code page 1252"},
		{"windows 1251 Cyrillic", "Жя", "varchar", "Cyrillic_General_CI_AS", 2, 1251, 0, ""},
		{"unverified code page ASCII", "ordinary", "varchar", "Japanese_CI_AS", 8, 932, 0, ""},
		{"unverified code page other", "日", "varchar", "Japanese_CI_AS", 4, 932, 0, "no verified encoding"},
		{"invalid collation token", "A", "varchar", "invalid collation", 2, 1252, 0, "not a valid identifier"},
		{"missing collation", "é", "varchar", "", 2, 1252, 0, "no verified encoding"},
		{"legacy text ASCII", "A", "text", legacy, 0, 1252, 0, ""},
		{"legacy text no code-page translation", "é", "text", legacy, 0, 1252, 0, "no verified encoding"},
		{"empty nonnull text", "", "varchar", legacy, 4, 1252, 0, ""},
		{"bad UTF-8", "\xff", "nvarchar", scCollation, 0, 1252, 2, "not valid UTF-8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problem := textWidthProblem(tc.text, tc.baseType, tc.width, tc.collation, tc.codePage, tc.version)
			if (tc.want == "" && problem != "") || !strings.Contains(problem, tc.want) {
				t.Fatalf("problem = %q, want %q", problem, tc.want)
			}
		})
	}
}

func TestBinaryWidthProblem(t *testing.T) {
	for _, tc := range []struct {
		name          string
		length, width int
		fixed         bool
		want          string
	}{
		{"empty variable", 0, 4, false, ""},
		{"boundary variable", 4, 4, false, ""},
		{"overflow variable", 5, 4, false, "5 bytes"},
		{"unbounded variable", 50000, 0, false, ""},
		{"exact fixed", 4, 4, true, ""},
		{"padding fixed", 3, 4, true, "requires exactly 4 bytes"},
		{"truncation fixed", 5, 4, true, "requires exactly 4 bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problem := binaryWidthProblem(tc.length, tc.width, tc.fixed)
			if (tc.want == "" && problem != "") || !strings.Contains(problem, tc.want) {
				t.Fatalf("problem = %q, want %q", problem, tc.want)
			}
		})
	}
}

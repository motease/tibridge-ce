// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqlserver

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"golang.org/x/text/encoding/charmap"
)

// T-SQL's COLLATE production accepts an unquoted identifier only.
var collationIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

const supplementaryCharacterProblem = "SQL Server target collation does not support supplementary characters"

// SQL Server character widths are measured in UTF-16 code units or encoded
// bytes. A typed CAST can silently narrow the input, so check it before binding.
func textWidthProblem(value, baseType string, width int, collation string, codePage, collationVersion int) string {
	if collation != "" && !collationIdentifier.MatchString(collation) {
		return "SQL Server target collation is not a valid identifier"
	}
	if !utf8.ValidString(value) {
		return "SQL Server text is not valid UTF-8"
	}
	switch baseType {
	case "nchar", "nvarchar", "ntext":
		units := 0
		for _, r := range value {
			if r > 0xffff {
				if !supportsSupplementaryCharacters(collation, collationVersion) {
					return supplementaryCharacterProblem
				}
				units++
			}
			units++
		}
		return widthProblem(units, width, "UTF-16 code units")
	case "char", "varchar", "text":
		// SQL Server does not translate code pages for the legacy text type.
		// Without a known destination collation, only ASCII is portable.
		if baseType == "text" || collation == "" {
			codePage = 0
		}
		if codePage == 65001 {
			return widthProblem(len(value), width, "encoded bytes")
		}
		encoding := windowsSingleByteCodePages[codePage]
		bytes := 0
		for _, r := range value {
			if r >= utf8.RuneSelf {
				if encoding == nil {
					return "SQL Server target code page has no verified encoding for non-ASCII text"
				}
				if _, ok := encoding.EncodeRune(r); !ok {
					return fmt.Sprintf("SQL Server text cannot be represented in code page %d", codePage)
				}
			}
			bytes++
		}
		return widthProblem(bytes, width, "encoded bytes")
	}
	return ""
}

var windowsSingleByteCodePages = map[int]*charmap.Charmap{
	874:  charmap.Windows874,
	1250: charmap.Windows1250,
	1251: charmap.Windows1251,
	1252: charmap.Windows1252,
	1253: charmap.Windows1253,
	1254: charmap.Windows1254,
	1255: charmap.Windows1255,
	1256: charmap.Windows1256,
	1257: charmap.Windows1257,
	1258: charmap.Windows1258,
}

func supportsSupplementaryCharacters(collation string, version int) bool {
	// Version 140 collations have built-in support. Older supporting collations
	// are explicitly marked _SC or _UTF8.
	name := strings.ToUpper(collation)
	return name != "" && (version >= 3 || strings.HasSuffix(name, "_SC") ||
		strings.Contains(name, "_SC_") || strings.HasSuffix(name, "_UTF8"))
}

func binaryWidthProblem(length, width int, fixed bool) string {
	if fixed && width > 0 && length != width {
		return fmt.Sprintf("SQL Server fixed binary requires exactly %d bytes, got %d", width, length)
	}
	return widthProblem(length, width, "bytes")
}

func widthProblem(length, width int, units string) string {
	if width > 0 && length > width {
		return fmt.Sprintf("SQL Server value uses %d %s, greater than the declared width %d", length, units, width)
	}
	return ""
}

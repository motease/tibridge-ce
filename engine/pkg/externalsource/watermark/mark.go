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

package watermark

import (
	"fmt"
	"math/big"
	"strings"
	"time"
)

// A watermark is kept as text: a time as "2006-01-02 15:04:05.999999999",
// in the wall clock the dialect reads and compares it in, and a number as
// its decimal digits. The dialects render MAX(column) in that text
// (Dialect.MarkText) and turn it back into a value of the column
// (Dialect.MarkParam).
const markTimeLayout = "2006-01-02 15:04:05.999999999"

func parseMarkTime(s string) (time.Time, error) {
	t, err := time.Parse(markTimeLayout, strings.TrimSpace(s))
	if err != nil {
		return time.Time{}, fmt.Errorf("watermark %q is not a time: %w", s, err)
	}
	return t, nil
}

func parseMarkNumber(s string) (*big.Rat, error) {
	r, ok := new(big.Rat).SetString(strings.TrimSpace(s))
	if !ok {
		return nil, fmt.Errorf("watermark %q is not a number", s)
	}
	return r, nil
}

// markAfter reports whether watermark a is beyond b; an empty b is before
// everything.
func markAfter(typ MarkType, a, b string) (bool, error) {
	if b == "" {
		return a != "", nil
	}
	if a == "" {
		return false, nil
	}
	if typ == MarkTime {
		ta, err := parseMarkTime(a)
		if err != nil {
			return false, err
		}
		tb, err := parseMarkTime(b)
		if err != nil {
			return false, err
		}
		return ta.After(tb), nil
	}
	ra, err := parseMarkNumber(a)
	if err != nil {
		return false, err
	}
	rb, err := parseMarkNumber(b)
	if err != nil {
		return false, err
	}
	return ra.Cmp(rb) > 0, nil
}

// rewind moves a time watermark back by lag, truncated to digits fraction
// digits, which the dialect parameter keeps: the next window reads again
// the rows of a transaction that committed after rows with later times, and
// the upserts absorb the rows read twice (jync applySafetyLag). Numbers are
// kept as they are.
func rewind(typ MarkType, mark string, lag time.Duration, digits int) (string, error) {
	if typ != MarkTime || mark == "" || lag <= 0 {
		return mark, nil
	}
	t, err := parseMarkTime(mark)
	if err != nil {
		return "", err
	}
	return formatMarkTime(t.Add(-lag), digits), nil
}

// FormatMarkTime writes a time as the watermark text of a column that keeps
// digits fraction digits.
func FormatMarkTime(t time.Time, digits int) string { return formatMarkTime(t, digits) }

// MarkAfter reports whether watermark a is beyond b.
func MarkAfter(typ MarkType, a, b string) (bool, error) { return markAfter(typ, a, b) }

// formatMarkTime writes t with digits fraction digits; Format truncates.
func formatMarkTime(t time.Time, digits int) string {
	layout := "2006-01-02 15:04:05"
	if digits > 0 {
		layout += "." + strings.Repeat("0", min(digits, 9))
	}
	return t.Format(layout)
}

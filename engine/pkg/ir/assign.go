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

package ir

import (
	"fmt"
	"math/big"
	"strings"
)

// Assignable reports whether a target column of type dst keeps every value
// of a source column of type src unchanged. When it does not, reason says
// why, for an operator who fixes the target table.
//
// It is strict on purpose: a target that rounds or truncates silently is
// rejected before any row is written. Two exceptions are runtime checked by
// the target instead: a MySQL TIME outside a day written to a time of day,
// and integers written to a boolean.
func Assignable(src, dst Type) (ok bool, reason string) {
	if dst.Kind == KindString && dst.Length == 0 && src.Kind != KindBytes {
		// Every value except raw bytes has a text form.
		return true, ""
	}
	switch src.Kind {
	case KindInt:
		return intTo(src, dst)
	case KindYear:
		return intTo(Type{Kind: KindInt, Bits: 16}, dst)
	case KindDecimal:
		switch dst.Kind {
		case KindDecimal:
			if dst.Precision == 0 {
				return true, ""
			}
			if dst.Scale < src.Scale {
				return false, fmt.Sprintf("scale %d is less than %d", dst.Scale, src.Scale)
			}
			if dst.Precision-dst.Scale < src.Precision-src.Scale {
				return false, fmt.Sprintf("%d integer digits are less than %d",
					dst.Precision-dst.Scale, src.Precision-src.Scale)
			}
			return true, ""
		case KindString:
			return lengthAtLeast(dst, src.Precision+2)
		}
	case KindFloat32:
		switch dst.Kind {
		case KindFloat32, KindFloat64:
			return true, ""
		case KindDecimal:
			if dst.Precision == 0 {
				return true, ""
			}
		}
	case KindFloat64:
		switch dst.Kind {
		case KindFloat64:
			return true, ""
		case KindDecimal:
			if dst.Precision == 0 {
				return true, ""
			}
		}
	case KindString:
		switch dst.Kind {
		case KindString:
			if src.Length == 0 {
				return lengthAtLeast(dst, 0)
			}
			return lengthAtLeast(dst, src.Length)
		}
	case KindBytes:
		if dst.Kind == KindBytes {
			if dst.Length == 0 || src.Length > 0 && dst.Length >= src.Length {
				return true, ""
			}
			return false, fmt.Sprintf("length %d is less than %s", dst.Length, lengthText(src.Length))
		}
	case KindDate:
		switch dst.Kind {
		case KindDate, KindTimestamp, KindTimestampTZ:
			return true, ""
		case KindString:
			return lengthAtLeast(dst, 10)
		}
	case KindTime:
		switch dst.Kind {
		case KindTime, KindInterval:
			return fracAtLeast(src, dst)
		case KindString:
			return lengthAtLeast(dst, 11+src.FracDigits)
		}
	case KindTimestamp, KindTimestampTZ:
		switch dst.Kind {
		case KindTimestamp, KindTimestampTZ:
			return fracAtLeast(src, dst)
		case KindString:
			return lengthAtLeast(dst, 20+src.FracDigits)
		}
	case KindBit:
		switch dst.Kind {
		case KindBit:
			if dst.Length == 0 || dst.Length >= src.Length {
				return true, ""
			}
			return false, fmt.Sprintf("%d bits are less than %d", dst.Length, src.Length)
		case KindBytes:
			return true, ""
		case KindInt, KindDecimal:
			bits := src.Length
			if bits <= 0 || bits > 64 {
				bits = 64
			}
			return intTo(Type{Kind: KindInt, Bits: bits, Unsigned: true}, dst)
		}
	case KindEnum:
		switch dst.Kind {
		case KindEnum:
			if missing := missingValues(src.Values, dst.Values); len(missing) > 0 {
				return false, "it lacks the labels " + strings.Join(missing, ", ")
			}
			return true, ""
		case KindString:
			return lengthAtLeast(dst, maxLen(src.Values))
		}
	case KindSet:
		if dst.Kind == KindString {
			n := len(src.Values) - 1
			for _, v := range src.Values {
				n += len([]rune(v))
			}
			return lengthAtLeast(dst, n)
		}
	case KindJSON:
		if dst.Kind == KindJSON {
			return true, ""
		}
	case KindVector:
		if dst.Kind == KindVector {
			return true, ""
		}
	case KindBool:
		switch {
		case dst.Kind == KindBool:
			return true, ""
		case dst.Kind == KindDecimal && (dst.Precision == 0 || dst.Precision-dst.Scale >= 1):
			// 0 and 1
			return true, ""
		}
		return intTo(Type{Kind: KindInt, Bits: 8}, dst)
	case KindInterval:
		switch dst.Kind {
		case KindInterval:
			return fracAtLeast(src, dst)
		case KindString:
			// An interval has bounded month, day and microsecond fields.
			// The 100-character text used by the Oracle and SQL Server
			// dialects has room for all digits, signs and field labels.
			return lengthAtLeast(dst, 100)
		}
	case KindUUID:
		switch dst.Kind {
		case KindUUID:
			return true, ""
		case KindString:
			return lengthAtLeast(dst, 36)
		}
	}
	return false, fmt.Sprintf("%s cannot hold %s", dst, src)
}

func intTo(src, dst Type) (bool, string) {
	lo, hi := intRange(src)
	switch dst.Kind {
	case KindInt:
		dlo, dhi := intRange(dst)
		if dlo.Cmp(lo) <= 0 && dhi.Cmp(hi) >= 0 {
			return true, ""
		}
		return false, fmt.Sprintf("%s cannot hold %s..%s", dst, lo, hi)
	case KindDecimal:
		digits := len(hi.String())
		if l := len(new(big.Int).Abs(lo).String()); l > digits {
			digits = l
		}
		if dst.Precision == 0 || dst.Precision-dst.Scale >= digits {
			return true, ""
		}
		return false, fmt.Sprintf("%d integer digits are less than %d", dst.Precision-dst.Scale, digits)
	case KindFloat64:
		if src.Bits <= 53 {
			return true, ""
		}
	case KindFloat32:
		if src.Bits <= 24 {
			return true, ""
		}
	case KindBool:
		if src.Bool {
			return true, ""
		}
	case KindString:
		return lengthAtLeast(dst, len(lo.String()))
	}
	return false, fmt.Sprintf("%s cannot hold %s", dst, src)
}

func intRange(t Type) (lo, hi *big.Int) {
	bits := t.Bits
	if bits <= 0 || bits > 64 {
		bits = 64
	}
	one := big.NewInt(1)
	if t.Unsigned {
		return big.NewInt(0), new(big.Int).Sub(new(big.Int).Lsh(one, uint(bits)), one)
	}
	half := new(big.Int).Lsh(one, uint(bits-1))
	return new(big.Int).Neg(half), new(big.Int).Sub(half, one)
}

// lengthAtLeast checks a string target; n == 0 asks for an unbounded one.
func lengthAtLeast(dst Type, n int) (bool, string) {
	if dst.Kind != KindString {
		return false, fmt.Sprintf("%s is not a string type", dst)
	}
	if dst.Length == 0 || n > 0 && dst.Length >= n {
		return true, ""
	}
	return false, fmt.Sprintf("length %d is less than %s", dst.Length, lengthText(n))
}

func lengthText(n int) string {
	if n == 0 {
		return "unbounded"
	}
	return fmt.Sprint(n)
}

func fracAtLeast(src, dst Type) (bool, string) {
	if dst.FracDigits >= src.FracDigits {
		return true, ""
	}
	return false, fmt.Sprintf("%d fractional digits are less than %d", dst.FracDigits, src.FracDigits)
}

func missingValues(want, have []string) []string {
	set := make(map[string]struct{}, len(have))
	for _, v := range have {
		set[v] = struct{}{}
	}
	var missing []string
	for _, v := range want {
		if _, ok := set[v]; !ok {
			missing = append(missing, v)
		}
	}
	return missing
}

func maxLen(values []string) int {
	n := 1
	for _, v := range values {
		if l := len([]rune(v)); l > n {
			n = l
		}
	}
	return n
}

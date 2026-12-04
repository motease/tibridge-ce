// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"math/big"
	"regexp"
	"strings"
)

var fixedNumeric = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?$`)

func validIntegerSchema(c ColumnSchema) bool {
	if c.IntegerBits == 0 {
		return !c.Unsigned && !c.AutoIncrement
	}
	switch c.IntegerBits {
	case 8, 16, 24, 32, 64:
	default:
		return false
	}
	if c.Kind != "decimal" || c.Scale != 0 || c.AutoIncrement && c.Nullable {
		return false
	}
	lo, hi := integerBounds(c)
	digits := len(hi.String())
	if n := len(strings.TrimPrefix(lo.String(), "-")); n > digits {
		digits = n
	}
	return c.Precision == int64(digits)
}

func integerBounds(c ColumnSchema) (*big.Int, *big.Int) {
	limit := new(big.Int).Lsh(big.NewInt(1), uint(c.IntegerBits))
	if c.Unsigned {
		return new(big.Int), limit.Sub(limit, big.NewInt(1))
	}
	limit.Rsh(limit, 1)
	return new(big.Int).Neg(limit), new(big.Int).Sub(limit, big.NewInt(1))
}

func numericBounds(c ColumnSchema) (*big.Int, *big.Int) {
	if c.IntegerBits != 0 {
		return integerBounds(c)
	}
	hi := new(big.Int).Exp(big.NewInt(10), big.NewInt(c.Precision), nil)
	hi.Sub(hi, big.NewInt(1))
	return new(big.Int).Neg(hi), hi
}

// NumericCompatible keeps the existing decimal contract, and checks complete
// representable ranges when either column is a physical integer. Decimal digit
// counts alone cannot distinguish signed BIGINT from NUMERIC(19,0).
func NumericCompatible(source, target ColumnSchema) bool {
	if source.Kind != "decimal" || target.Kind != "decimal" {
		return false
	}
	if source.IntegerBits == 0 && target.IntegerBits == 0 {
		return source.Precision == target.Precision && source.Scale == target.Scale
	}
	if source.Scale != 0 || target.Scale != 0 || source.Precision < 1 || source.Precision > 65 || target.Precision < 1 || target.Precision > 65 || !validIntegerSchema(source) || !validIntegerSchema(target) {
		return false
	}
	sl, sh := numericBounds(source)
	tl, th := numericBounds(target)
	return sl.Cmp(tl) >= 0 && sh.Cmp(th) <= 0
}

func validNumericValue(value string, c ColumnSchema) bool {
	if !fixedNumeric.MatchString(value) {
		return false
	}
	parts := strings.SplitN(strings.TrimPrefix(value, "-"), ".", 2)
	if int64(len(strings.TrimLeft(parts[0], "0"))) > c.Precision-c.Scale {
		return false
	}
	if len(parts) > 1 && int64(len(strings.TrimRight(parts[1], "0"))) > c.Scale {
		return false
	}
	if c.IntegerBits == 0 {
		return true
	}
	number, ok := new(big.Rat).SetString(value)
	if !ok || !number.IsInt() {
		return false
	}
	lo, hi := integerBounds(c)
	return number.Num().Cmp(lo) >= 0 && number.Num().Cmp(hi) <= 0
}

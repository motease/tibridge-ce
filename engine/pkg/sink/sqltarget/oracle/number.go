// Copyright 2026 TenSafe, Inc.

package oracle

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var decimalNumber = regexp.MustCompile(`^[+-]?([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]+))?$`)

// checkNumberPrecision uses the guaranteed precision and range of Oracle NUMBER.
// Count digits in decimal text: converting through a float would lose precision
// before the check. Trailing zeros do not consume significant digits.
func checkNumberPrecision(text string) error {
	match := decimalNumber.FindStringSubmatch(strings.TrimSpace(text))
	if match == nil || match[1] == "" && match[2] == "" {
		return fmt.Errorf("expected a decimal number")
	}
	digits := match[1] + match[2]
	significant := strings.TrimLeft(digits, "0")
	if significant == "" {
		return nil
	}
	if len(strings.TrimRight(significant, "0")) > 38 {
		return fmt.Errorf("more than 38 significant digits")
	}
	var exponent int64
	if match[3] != "" {
		var err error
		exponent, err = strconv.ParseInt(match[3], 10, 32)
		if err != nil {
			return fmt.Errorf("outside the Oracle NUMBER exponent range")
		}
	}
	firstNonzero := len(digits) - len(significant)
	magnitude := exponent + int64(len(match[1])-firstNonzero-1)
	if magnitude < -130 || magnitude >= 126 {
		return fmt.Errorf("magnitude must be at least 1E-130 and less than 1E126 for a nonzero Oracle NUMBER")
	}
	return nil
}

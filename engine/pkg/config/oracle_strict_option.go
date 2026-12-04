// Copyright 2026 TenSafe, Inc.

// TiBridge CE, 2026-11-23.
// TiBridge CE contributions by TenSafe.

package config

import (
	"net/url"
	"strings"
)

// OracleStrictParam opts an Oracle sink into strict catalog and value checks.
const OracleStrictParam = "oracle-strict"

// parseOracleStrictOption checks the reserved option before a generic query
// parse can silently drop an invalid value. Other options are left alone.
func parseOracleStrictOption(rawQuery string, oracleTarget bool) (bool, string) {
	var seen, strict bool
	for _, pair := range strings.Split(rawQuery, "&") {
		key, value, _ := strings.Cut(pair, "=")
		name, err := url.QueryUnescape(key)
		if err != nil || !strings.EqualFold(name, OracleStrictParam) {
			continue
		}
		if !oracleTarget {
			return false, OracleStrictParam + " requires an oracle:// target"
		}
		if seen || name != OracleStrictParam {
			return false, OracleStrictParam + " must appear at most once and in lowercase"
		}
		seen = true
		text, err := url.QueryUnescape(value)
		if err != nil || (text != "true" && text != "false") {
			return false, OracleStrictParam + " must be true or false"
		}
		strict = text == "true"
	}
	return strict, ""
}

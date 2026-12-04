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

package externalsource

import (
	"fmt"
	"regexp"
)

// secretPatterns match the passwords of the connection strings a driver error
// can quote: the user information of a URL (mysql://, oracle://,
// sqlserver://, postgres://, dm://), a go-sql-driver DSN and password=value
// settings.
var secretPatterns = []struct {
	re   *regexp.Regexp
	repl string
}{
	{regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.\-]*://[^\s:/@"'<>]*:)[^\s"'<>]*@`), "${1}xxxxx@"},
	{regexp.MustCompile(`([^\s:/@"'<>()]+:)[^\s"'<>]*@(tcp|tcp4|tcp6|unix)\(`), "${1}xxxxx@${2}("},
	{regexp.MustCompile(`(?i)((?:password|passwd|pwd|sasl-password)\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s;&,"']+)`), "${1}xxxxx"},
}

// RedactSecrets masks the passwords of the connection strings in s.
func RedactSecrets(s string) string {
	for _, p := range secretPatterns {
		s = p.re.ReplaceAllString(s, p.repl)
	}
	return s
}

// RedactError returns err with the passwords of the connection strings in its
// text masked, for a log line or a message to the user. It returns err itself
// when there is nothing to mask; the masked error unwraps to err.
func RedactError(err error) error {
	if err == nil {
		return nil
	}
	msg, verbose := err.Error(), fmt.Sprintf("%+v", err)
	redacted, redactedVerbose := RedactSecrets(msg), RedactSecrets(verbose)
	if redacted == msg && redactedVerbose == verbose {
		return err
	}
	return &redactedError{msg: redacted, verbose: redactedVerbose, cause: err}
}

type redactedError struct {
	msg, verbose string
	cause        error
}

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Unwrap() error { return e.cause }

// Format prints the masked text, with %+v the masked details of the cause.
func (e *redactedError) Format(s fmt.State, verb rune) {
	if verb == 'v' && s.Flag('+') {
		fmt.Fprint(s, e.verbose)
		return
	}
	fmt.Fprint(s, e.msg)
}

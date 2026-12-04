// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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

// Package damengdriver connects optional Dameng adapters to the shared pipeline.
package damengdriver

import (
	"database/sql"
	"database/sql/driver"

	"github.com/pingcap/ticdc/pkg/errors"
)

// UnavailableMessage explains why a Dameng connection cannot be opened.
const UnavailableMessage = "the Dameng driver is unavailable in this build"

// The native driver registers these operations in full builds.
var (
	openConnector func(string) (driver.Connector, error)
	readErrorCode func(error) (int, bool)
	isRetryable   func(error) bool
	newClob       func(string) any
	newBlob       func([]byte) any
)

// Available reports whether this build includes the Dameng driver.
func Available() bool { return openConnector != nil }

// Open creates a database handle using the native driver's registered DSN parser.
func Open(dsn string) (*sql.DB, error) {
	if !Available() {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(UnavailableMessage)
	}
	return sql.Open("dm", dsn)
}

// OpenConnector creates a connector for sinks that configure each session.
func OpenConnector(dsn string) (driver.Connector, error) {
	if !Available() {
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(UnavailableMessage)
	}
	return openConnector(dsn)
}

// ErrorCode extracts the signed code of a native Dameng error.
func ErrorCode(err error) (int, bool) {
	if readErrorCode != nil {
		return readErrorCode(err)
	}
	return 0, false
}

// IsRetryable reports native driver failures that require reopening capture.
func IsRetryable(err error) bool { return isRetryable != nil && isRetryable(err) }

// Clob wraps a text LOB using the native driver.
func Clob(value string) (any, error) {
	if !Available() {
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(UnavailableMessage)
	}
	return newClob(value), nil
}

// Blob wraps a binary LOB using the native driver.
func Blob(value []byte) (any, error) {
	if !Available() {
		return nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(UnavailableMessage)
	}
	return newBlob(value), nil
}

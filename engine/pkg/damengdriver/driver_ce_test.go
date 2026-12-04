//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

// TiBridge CE contributions by TenSafe.

package damengdriver

import (
	"errors"
	"strings"
	"testing"
)

func TestDamengDriverUnavailableInCE(t *testing.T) {
	if Available() {
		t.Fatal("Dameng driver is registered in CE")
	}
	if db, err := Open(""); db != nil || err == nil || !strings.Contains(err.Error(), UnavailableMessage) {
		t.Fatalf("Open returned %v, %v", db, err)
	}
	if connector, err := OpenConnector(""); connector != nil || err == nil || !strings.Contains(err.Error(), UnavailableMessage) {
		t.Fatalf("OpenConnector returned %v, %v", connector, err)
	}
	if lob, err := Clob("test"); lob != nil || err == nil || !strings.Contains(err.Error(), UnavailableMessage) {
		t.Fatalf("Clob returned %v, %v", lob, err)
	}
	if lob, err := Blob([]byte{1}); lob != nil || err == nil || !strings.Contains(err.Error(), UnavailableMessage) {
		t.Fatalf("Blob returned %v, %v", lob, err)
	}
	genericError := errors.New("Error -6602")
	if _, ok := ErrorCode(genericError); ok || IsRetryable(genericError) {
		t.Fatal("non-driver error is classified as a Dameng error")
	}
}

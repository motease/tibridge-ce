//go:build !windows

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"syscall"
)

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	// EPERM means the process exists, but this account cannot signal it.
	return err == nil || errors.Is(err, syscall.EPERM)
}

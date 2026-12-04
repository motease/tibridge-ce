//go:build windows

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func lockDataDirFile(file *os.File) error {
	var overlapped windows.Overlapped
	return windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, &overlapped)
}

func unlockDataDirFile(file *os.File) error {
	var overlapped windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, &overlapped)
}

func isDataDirLockConflict(err error) bool {
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

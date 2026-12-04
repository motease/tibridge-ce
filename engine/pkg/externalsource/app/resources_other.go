//go:build !linux

// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package app

func processResourceUsage() (*uint64, *float64) { return nil, nil }

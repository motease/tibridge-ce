//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package main

import "log"

func runHotWeb(_ []string) {
	log.Fatal("当前 TiBridge CE 构建未启用 hot-web")
}

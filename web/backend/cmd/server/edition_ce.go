//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package main

import "dbnginx-web/backend/internal/service"

func initializeEdition(*service.Store) {}

const defaultListenAddr = "127.0.0.1:8080"

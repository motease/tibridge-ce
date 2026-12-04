//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package database

import (
	"context"

	"dbnginx-web/backend/internal/model"
)

// Leave existing full-edition draft tables untouched when using this metadata database.
func (r *Repository) migrateConfigDrafts(context.Context) error { return nil }

func (r *Repository) seedConfigDrafts(context.Context, []model.ConfigDraft) error { return nil }

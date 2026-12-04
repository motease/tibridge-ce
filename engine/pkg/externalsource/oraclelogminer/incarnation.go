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

package oraclelogminer

import (
	"context"
	"database/sql"
)

// DatabaseIncarnation returns the RESETLOGS_CHANGE# of the database the
// connection reads: the first SCN of its current incarnation. A different
// value than a capture recorded means the redo after its checkpoint is gone,
// as when a physical standby is recreated or the database is opened with
// RESETLOGS: the checkpoint position can never be mined again. Zero when
// V$DATABASE gives none.
func DatabaseIncarnation(ctx context.Context, db *sql.DB) (uint64, error) {
	var incarnation sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT RESETLOGS_CHANGE# FROM V$DATABASE").Scan(&incarnation); err != nil {
		return 0, err
	}
	if !incarnation.Valid {
		return 0, nil
	}
	return uint64(incarnation.Int64), nil
}

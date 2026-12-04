// Copyright 2026 TenSafe, Inc.

package database

import (
	"context"
	"fmt"
	"time"
)

// SessionRecord is a persisted login session. Only the SHA-256 of the
// token is stored, so the table never holds a usable credential.
type SessionRecord struct {
	TokenHash string
	UserID    string
	ExpiresAt time.Time
	LastSeen  time.Time
	CreatedAt time.Time
}

const sessionTimeLayout = time.RFC3339

func formatSessionTime(t time.Time) string { return t.UTC().Format(sessionTimeLayout) }

// SaveSession stores a new session, replacing one with the same hash.
func (r *Repository) SaveSession(ctx context.Context, session SessionRecord) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM auth_sessions WHERE token_hash = %s`, r.placeholder(1)), session.TokenHash); err != nil {
		_ = tx.Rollback()
		return err
	}
	query := fmt.Sprintf(`INSERT INTO auth_sessions (token_hash, user_id, expires_at, last_seen, created_at) VALUES (%s)`, r.placeholders(5))
	if _, err := tx.ExecContext(ctx, query, session.TokenHash, session.UserID,
		formatSessionTime(session.ExpiresAt), formatSessionTime(session.LastSeen), formatSessionTime(session.CreatedAt)); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// TouchSession records a session's last activity and expiry.
func (r *Repository) TouchSession(ctx context.Context, tokenHash string, lastSeen, expiresAt time.Time) error {
	query := fmt.Sprintf(`UPDATE auth_sessions SET last_seen = %s, expires_at = %s WHERE token_hash = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3))
	_, err := r.db.ExecContext(ctx, query, formatSessionTime(lastSeen), formatSessionTime(expiresAt), tokenHash)
	return err
}

func (r *Repository) DeleteSession(ctx context.Context, tokenHash string) error {
	_, err := r.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM auth_sessions WHERE token_hash = %s`, r.placeholder(1)), tokenHash)
	return err
}

// DeleteUserSessions ends every session of a user (password change, lock,
// disable).
func (r *Repository) DeleteUserSessions(ctx context.Context, userID string) error {
	_, err := r.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM auth_sessions WHERE user_id = %s`, r.placeholder(1)), userID)
	return err
}

// Sessions returns every stored session; rows with unreadable times are
// skipped (and so expire).
func (r *Repository) Sessions(ctx context.Context) ([]SessionRecord, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT token_hash, user_id, expires_at, last_seen, created_at FROM auth_sessions`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SessionRecord
	for rows.Next() {
		var session SessionRecord
		var expires, lastSeen, created string
		if err := rows.Scan(&session.TokenHash, &session.UserID, &expires, &lastSeen, &created); err != nil {
			return nil, err
		}
		var parseErr error
		if session.ExpiresAt, parseErr = time.Parse(sessionTimeLayout, expires); parseErr != nil {
			continue
		}
		if session.LastSeen, parseErr = time.Parse(sessionTimeLayout, lastSeen); parseErr != nil {
			continue
		}
		session.CreatedAt, _ = time.Parse(sessionTimeLayout, created)
		out = append(out, session)
	}
	return out, rows.Err()
}

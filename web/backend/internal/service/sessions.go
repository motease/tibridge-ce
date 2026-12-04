// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	metadb "dbnginx-web/backend/internal/database"
)

// sessionTouchInterval bounds how often a session's activity is written to
// the metadata database; after a restart a session can look up to this much
// more idle than it was.
const sessionTouchInterval = time.Minute

// sessionKey is how a session is found: the SHA-256 of its token. The
// database stores only this, never the token.
func sessionKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *Store) saveSessionLocked(key string, session sessionRecord) {
	session.storedSeen = session.LastSeen
	s.sessions[key] = session
	if s.repository != nil {
		_ = s.repository.SaveSession(context.Background(), metadb.SessionRecord{
			TokenHash: key, UserID: session.UserID, ExpiresAt: session.ExpiresAt,
			LastSeen: session.LastSeen, CreatedAt: session.CreatedAt,
		})
	}
}

func (s *Store) dropSessionLocked(key string) {
	delete(s.sessions, key)
	if s.repository != nil {
		_ = s.repository.DeleteSession(context.Background(), key)
	}
}

// touchSessionLocked writes the session's activity and expiry when forced
// or when the stored activity is older than sessionTouchInterval.
func (s *Store) touchSessionLocked(key string, session *sessionRecord, force bool) {
	if s.repository == nil || (!force && session.LastSeen.Sub(session.storedSeen) < sessionTouchInterval) {
		return
	}
	if s.repository.TouchSession(context.Background(), key, session.LastSeen, session.ExpiresAt) == nil {
		session.storedSeen = session.LastSeen
	}
}

// restoreSessionsLocked brings back the stored sessions that are still
// valid — not expired, not idle, of an active user — deletes the others,
// and stores sessions that were opened before the repository was attached.
func (s *Store) restoreSessionsLocked(stored []metadb.SessionRecord) {
	now := time.Now()
	active := map[string]bool{}
	for _, account := range s.users {
		active[account.User.ID] = account.User.Status == "active"
	}
	for _, record := range stored {
		if _, open := s.sessions[record.TokenHash]; open {
			continue
		}
		if now.After(record.ExpiresAt) || now.Sub(record.LastSeen) > sessionIdleTTL || !active[record.UserID] {
			_ = s.repository.DeleteSession(context.Background(), record.TokenHash)
			continue
		}
		s.sessions[record.TokenHash] = sessionRecord{
			UserID: record.UserID, ExpiresAt: record.ExpiresAt, LastSeen: record.LastSeen,
			CreatedAt: record.CreatedAt, storedSeen: record.LastSeen,
		}
	}
	known := map[string]bool{}
	for _, record := range stored {
		known[record.TokenHash] = true
	}
	for key, session := range s.sessions {
		if !known[key] {
			s.saveSessionLocked(key, session)
		}
	}
}

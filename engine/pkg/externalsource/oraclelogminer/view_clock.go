// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclelogminer

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// ViewClockDate resolves the database's SCN/time association once per read.
// Never substitute wall time when Oracle has discarded that association.
func ViewClockDate(ctx context.Context, conn *sql.Conn, scn uint64) (string, error) {
	if scn == 0 {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("Oracle View clock requires a nonzero read SCN")
	}
	var value string
	if err := conn.QueryRowContext(ctx, "SELECT TO_CHAR(CAST(SCN_TO_TIMESTAMP(:1) AS DATE), 'YYYY-MM-DD HH24:MI:SS') FROM DUAL", scn).Scan(&value); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "resolve Oracle View clock at its read SCN")
	}
	if _, err := time.Parse("2006-01-02 15:04:05", value); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "invalid Oracle SCN clock date")
	}
	return "TO_DATE('" + value + "', 'YYYY-MM-DD HH24:MI:SS')", nil
}

func (st *snapshotTable) atClock(ctx context.Context, conn *sql.Conn, scn uint64, asIs, dameng bool) (*snapshotTable, error) {
	if !st.clockSCN {
		return st, nil
	}
	if asIs || dameng || st.query == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN clock View snapshot requires exact Oracle reads")
	}
	dateSQL, err := ViewClockDate(ctx, conn, scn)
	if err != nil {
		return nil, err
	}
	frozen := *st
	var count int
	frozen.query, count, err = FreezeViewSysdate(st.query, dateSQL)
	if err != nil {
		return nil, err
	}
	if count == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("SCN clock View snapshot query has no SYSDATE expression")
	}
	return &frozen, nil
}

// FreezeViewSysdate replaces only unquoted, unqualified SYSDATE tokens in an
// already validated, fully expanded query. It preserves literals, identifiers,
// comments and Oracle alternative quoting. Other clocks are not equivalent to
// a DATE in the database's SCN time domain and must be rejected by admission.
func FreezeViewSysdate(query, dateSQL string) (string, int, error) {
	var out strings.Builder
	count, previous := 0, byte(0)
	for i := 0; i < len(query); {
		start := i
		switch {
		case i+1 < len(query) && query[i:i+2] == "--":
			if end := strings.IndexByte(query[i:], '\n'); end >= 0 {
				i += end + 1
			} else {
				i = len(query)
			}
		case i+1 < len(query) && query[i:i+2] == "/*":
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unterminated Oracle View comment")
			}
			i += end + 4
		case alternativeQuotePrefix(query[i:]) != 0:
			prefix := alternativeQuotePrefix(query[i:])
			close := query[i+prefix+1]
			switch close {
			case '[':
				close = ']'
			case '(':
				close = ')'
			case '{':
				close = '}'
			case '<':
				close = '>'
			}
			end := strings.Index(query[i+prefix+2:], string([]byte{close, '\''}))
			if end < 0 {
				return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unterminated Oracle View literal")
			}
			i += end + prefix + 4
			previous = '\''
		case query[i] == '\'' || query[i] == '"':
			quote, closed := query[i], false
			i++
			for i < len(query) {
				if query[i] != quote {
					i++
					continue
				}
				i++
				if i < len(query) && query[i] == quote {
					i++
					continue
				}
				closed = true
				break
			}
			if !closed {
				return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("unterminated Oracle View quoted token")
			}
			previous = quote
		case clockWordByte(query[i]):
			for i < len(query) && clockWordByte(query[i]) {
				i++
			}
			if previous != '.' && previous != ':' && strings.EqualFold(query[start:i], "SYSDATE") {
				out.WriteString(dateSQL)
				count++
				previous = 'w'
				continue
			}
			previous = 'w'
		default:
			if query[i] != ' ' && query[i] != '\t' && query[i] != '\r' && query[i] != '\n' {
				previous = query[i]
			}
			i++
		}
		out.WriteString(query[start:i])
	}
	return out.String(), count, nil
}

func alternativeQuotePrefix(text string) int {
	if len(text) >= 3 && (text[0] == 'q' || text[0] == 'Q') && text[1] == '\'' {
		return 1
	}
	if len(text) >= 4 && (text[0] == 'n' || text[0] == 'N') && (text[1] == 'q' || text[1] == 'Q') && text[2] == '\'' {
		return 2
	}
	return 0
}

func clockWordByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c == '#' || c >= 128
}

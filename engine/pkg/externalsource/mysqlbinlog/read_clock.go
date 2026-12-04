// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// ReadClock is the native time coordinate of a live consistent read. It is
// independent of its Binlog position, not a way to reopen a historical read.
// A clock-output owner must persist its policy and frozen output separately.
type ReadClock struct {
	Timestamp string
	At        time.Time
	Profile   ClockReadProfile
}

// ClockReadProfile records inputs to admitted SQL time/date expressions and
// the authorization/source identity. It is not a proof of arbitrary routines,
// loadable functions, unlogged writes or identical clone state.
type ClockReadProfile struct {
	ServerUUID             string
	ServerVersion          string
	CurrentUser            string
	SessionUser            string
	Roles                  string
	Database               string
	TimeZone               string
	SQLMode                string
	CharacterSetClient     string
	CharacterSetConnection string
	CharacterSetResults    string
	CollationConnection    string
	LCTimeNames            string
	DefaultWeekFormat      string
	DivPrecisionIncrement  string
	LowerCaseTableNames    string
}

const clockProfileQuery = `SELECT @@server_uuid,VERSION(),CURRENT_USER(),USER(),CURRENT_ROLE(),COALESCE(DATABASE(),''),
@@SESSION.time_zone,@@SESSION.sql_mode,@@SESSION.character_set_client,@@SESSION.character_set_connection,
COALESCE(@@SESSION.character_set_results,'<NULL>'),@@SESSION.collation_connection,@@SESSION.lc_time_names,
@@SESSION.default_week_format,@@SESSION.div_precision_increment,@@GLOBAL.lower_case_table_names`

func readClockProfile(ctx context.Context, conn *sql.Conn) (ClockReadProfile, error) {
	var p ClockReadProfile
	err := conn.QueryRowContext(ctx, clockProfileQuery).Scan(&p.ServerUUID, &p.ServerVersion, &p.CurrentUser, &p.SessionUser, &p.Roles, &p.Database,
		&p.TimeZone, &p.SQLMode, &p.CharacterSetClient, &p.CharacterSetConnection, &p.CharacterSetResults, &p.CollationConnection,
		&p.LCTimeNames, &p.DefaultWeekFormat, &p.DivPrecisionIncrement, &p.LowerCaseTableNames)
	if err != nil {
		return p, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return p, nil
}

func parseClockTimestamp(value string) (time.Time, error) {
	seconds, fraction, ok := strings.Cut(value, ".")
	if !ok || len(fraction) != 6 || len(seconds) == 0 || len(seconds) > 10 || seconds[0] == '0' {
		return time.Time{}, errUnsupported("MySQL clock requires canonical positive epoch seconds with six fractional digits")
	}
	for _, c := range seconds + fraction {
		if c < '0' || c > '9' {
			return time.Time{}, errUnsupported("invalid MySQL clock timestamp")
		}
	}
	whole, err := strconv.ParseInt(seconds, 10, 64)
	if err != nil || whole > 2147483647 || whole == 2147483647 && fraction != "000000" {
		return time.Time{}, errUnsupported("MySQL frozen clock exceeds the supported timestamp range")
	}
	micros, _ := strconv.ParseInt(fraction, 10, 64)
	return time.UnixMicro(whole*1000000 + micros).UTC(), nil
}

// Call only while the shared data write barrier is held, on adapter-owned idle
// read sessions whose transactions have already begun. All readers receive the
// same native timestamp; no application wall clock or floating point conversion
// enters it. Cleanup resets the timestamp override even after cancellation.
func freezeReadClock(ctx context.Context, readers []*sql.Conn, server string) (_ *ReadClock, cleanup func(), result error) {
	var profiles []ClockReadProfile
	touched := 0
	cleanup = sync.OnceFunc(func() {
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		for i, conn := range readers[:touched] {
			_, clockErr := conn.ExecContext(end, "SET SESSION timestamp = DEFAULT")
			_, zoneErr := conn.ExecContext(end, "SET SESSION time_zone = ?", profiles[i].TimeZone)
			if clockErr != nil || zoneErr != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	})
	defer func() {
		if result != nil {
			cleanup()
		}
	}()
	if len(readers) == 0 {
		return nil, cleanup, errUnsupported("frozen clock requires live snapshot readers")
	}
	for _, conn := range readers {
		p, err := readClockProfile(ctx, conn)
		if err != nil {
			return nil, cleanup, err
		}
		if p.ServerUUID != server {
			return nil, cleanup, errPositionLost("MySQL clock reader source identity changed")
		}
		if len(profiles) > 0 {
			first, current := profiles[0], p
			first.TimeZone, current.TimeZone = "+00:00", "+00:00"
			if first != current {
				return nil, cleanup, errUnsupported("MySQL clock readers have different authorization or SQL profiles")
			}
		}
		profiles = append(profiles, p)
	}
	for i, conn := range readers {
		touched = i + 1 // A failed SET may still have changed its server session.
		if _, err := conn.ExecContext(ctx, "SET SESSION time_zone = '+00:00'"); err != nil {
			return nil, cleanup, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if _, err := conn.ExecContext(ctx, "SET SESSION timestamp = DEFAULT"); err != nil {
			return nil, cleanup, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	var stamp string
	if err := readers[0].QueryRowContext(ctx, "SELECT CAST(UNIX_TIMESTAMP(NOW(6)) AS CHAR)").Scan(&stamp); err != nil {
		return nil, cleanup, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	at, err := parseClockTimestamp(stamp)
	if err != nil {
		return nil, cleanup, err
	}
	clock := &ReadClock{Timestamp: stamp, At: at, Profile: profiles[0]}
	clock.Profile.TimeZone = "+00:00"
	for _, conn := range readers {
		// Only the strictly validated decimal literal is placed into SET syntax.
		if _, err := conn.ExecContext(ctx, "SET SESSION timestamp = "+stamp); err != nil {
			return nil, cleanup, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if err := clock.Verify(ctx, conn); err != nil {
			return nil, cleanup, err
		}
	}
	return clock, cleanup, nil
}

// Verify rejects an accidental session reset or changed execution environment.
// The caller serializes queries with this check; arbitrary concurrent use of a
// borrowed connection is never supported. It does not validate View SQL.
func (c *ReadClock) Verify(ctx context.Context, conn *sql.Conn) error {
	if c == nil || conn == nil {
		return errUnsupported("missing frozen MySQL clock")
	}
	expected, err := parseClockTimestamp(c.Timestamp)
	if err != nil {
		return err
	}
	if !expected.Equal(c.At) || c.Profile.TimeZone != "+00:00" {
		return errUnsupported("invalid frozen MySQL clock identity")
	}
	p, err := readClockProfile(ctx, conn)
	if err != nil {
		return err
	}
	if p != c.Profile {
		return errPositionLost("MySQL clock execution profile changed during a read")
	}
	var actual string
	if err := conn.QueryRowContext(ctx, "SELECT CAST(UNIX_TIMESTAMP(NOW(6)) AS CHAR)").Scan(&actual); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if actual != c.Timestamp {
		return errPositionLost("MySQL clock timestamp changed during a read")
	}
	return nil
}

// OpenClockReadWindow establishes a fresh data+clock boundary for the clock
// output owner. This primitive neither publishes rows nor acknowledges CDC.
// CLI clock admission remains closed until durable output/recovery is wired.
func OpenClockReadWindow(ctx context.Context, cfg *Config) (*ReadWindow, error) {
	if cfg == nil || cfg.SealPosition == nil || len(cfg.Views) == 0 {
		return nil, errUnsupported("clock read window requires pinned Views and Binlog continuity verification")
	}
	copy := *cfg
	copy.freezeClock = true
	window, err := OpenReadWindow(ctx, &copy)
	if err != nil {
		return nil, err
	}
	end := window.close
	stop := context.AfterFunc(ctx, end)
	window.close = func() { stop(); end() }
	return window, nil
}

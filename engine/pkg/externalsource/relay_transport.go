// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package externalsource

import (
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"strings"
	"syscall"

	binlogmysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/sijms/go-ora/v2/network"
)

// RelayTransportExitCode is the opt-in relay worker exit status for a safe
// checkpoint restart after a database transport failure.
const RelayTransportExitCode = 75

var ErrRelayHeartbeatTimeout = errors.New("no binlog event or heartbeat from the server")

type relayTransportError struct{ error }

func (e *relayTransportError) Unwrap() error { return e.error }

// MarkRelayTransport is called at boundaries where reconnecting cannot repeat
// an unresolved business commit. Error text is for diagnosis only.
func MarkRelayTransport(err error) error {
	if err == nil || IsFatal(err) || IsRelayTransport(err) {
		return err
	}
	var connErr *net.OpError
	if errors.Is(err, ErrRelayHeartbeatTimeout) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, binlogmysql.ErrBadConn) ||
		errors.As(err, &connErr) && strings.HasPrefix(connErr.Net, "tcp") &&
			(connErr.Timeout() || errors.Is(connErr, syscall.ECONNRESET) ||
				errors.Is(connErr, syscall.ECONNREFUSED) || errors.Is(connErr, syscall.EPIPE)) {
		return &relayTransportError{err}
	}
	return err
}

func IsRelayTransport(err error) bool {
	var transport *relayTransportError
	return errors.As(err, &transport)
}

type relayDrainError struct{ error }

func (e *relayDrainError) Unwrap() error { return e.error }

// MarkRelayDrain records an interrupt observed during a read or before COMMIT.
// Drivers can return their own cancellation error for the interrupted query.
func MarkRelayDrain(ctx context.Context, err error) error {
	if err == nil || ctx.Err() != context.Canceled {
		return err
	}
	var oracle *network.OracleError
	if errors.Is(err, context.Canceled) || (errors.As(err, &oracle) && oracle.ErrCode == 1013) {
		return &relayDrainError{err}
	}
	return err
}

func IsRelayDrain(err error) bool {
	var drain *relayDrainError
	return errors.As(err, &drain)
}

// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	driver "github.com/go-sql-driver/mysql"
	"github.com/pingcap/log"
	"go.uber.org/zap"
	"time"
)

type orderedFailure struct {
	kind       string
	cause      error
	rolledBack bool
}

func (e *orderedFailure) Error() string {
	return fmt.Sprintf("ordered %s rollback_confirmed=%t: %v", e.kind, e.rolledBack, e.cause)
}
func (e *orderedFailure) Unwrap() error { return e.cause }

func orderedCommitResult(err error) error {
	if err == nil {
		return nil
	}
	return &orderedFailure{"commit_unknown", err, false}
}
func orderedAbort(tx *sql.Tx, err error) error {
	kind := "statement"
	var db *driver.MySQLError
	switch {
	case errors.Is(err, context.Canceled):
		kind = "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		kind = "deadline"
	case errors.As(err, &db):
		switch db.Number {
		case 1205:
			kind = "lock_timeout"
		case 1213:
			kind = "deadlock"
		case 1317:
			kind = "cancelled"
		}
	}
	rb := tx.Rollback()
	return &orderedFailure{kind, errors.Join(err, rb), rb == nil}
}
func orderedRetry(ctx context.Context, run func() error) error {
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		err := run()
		var f *orderedFailure
		if !errors.As(err, &f) || !f.rolledBack || (f.kind != "lock_timeout" && f.kind != "deadlock") || attempt >= 3 {
			return err
		}
		delay := 100 * time.Millisecond << attempt
		log.Warn("ordered retry", zap.String("reason", f.kind), zap.Duration("delay", delay))
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(delay):
		}
	}
}

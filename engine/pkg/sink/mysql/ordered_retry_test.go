// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"errors"
	"github.com/DATA-DOG/go-sqlmock"
	driver "github.com/go-sql-driver/mysql"
	"io"
	"testing"
)

func TestOrderedFaults(t *testing.T) {
	for _, c := range []struct {
		name      string
		cause, rb error
		tries     int
	}{
		{"lock_timeout", &driver.MySQLError{Number: 1205}, nil, 4},
		{"deadlock", &driver.MySQLError{Number: 1213}, nil, 2},
		{"deadlock", &driver.MySQLError{Number: 1213}, io.EOF, 1},
		{"cancelled", context.Canceled, nil, 1},
		{"commit_unknown", io.EOF, nil, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, m, e := sqlmock.New()
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			n := 0
			err := orderedRetry(context.Background(), func() error {
				n++
				if n == 2 && c.tries == 2 {
					return nil
				}
				m.ExpectBegin()
				tx, e := db.Begin()
				if e != nil {
					t.Fatal(e)
				}
				if c.name == "commit_unknown" {
					m.ExpectCommit().WillReturnError(c.cause)
					return orderedCommitResult(tx.Commit())
				}
				m.ExpectRollback().WillReturnError(c.rb)
				return orderedAbort(tx, c.cause)
			})
			var f *orderedFailure
			if n != c.tries || (c.tries == 2 && err != nil) || (c.tries != 2 && (!errors.As(err, &f) || f.kind != c.name)) || m.ExpectationsWereMet() != nil {
				t.Fatalf("tries=%d error=%v", n, err)
			}
		})
	}
}

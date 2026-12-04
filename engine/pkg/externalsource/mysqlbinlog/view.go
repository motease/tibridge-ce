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

package mysqlbinlog

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// Queryer is a *sql.DB, *sql.Conn or *sql.Tx.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// ViewDefinition returns the definition of a View as the server prints it,
// VIEW_DEFINITION of information_schema.VIEWS, and false when there is no
// such View. Read in the transaction of a query that read the View, which
// holds its metadata lock until the transaction ends, it is the definition
// that query read: replacing a View waits for that lock.
func ViewDefinition(ctx context.Context, q Queryer, schema, name string) (string, bool, error) {
	rows, err := q.QueryContext(ctx,
		"SELECT VIEW_DEFINITION FROM information_schema.VIEWS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", schema, name)
	if err != nil {
		return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		return "", false, nil
	}
	var definition sql.NullString
	if err := rows.Scan(&definition); err != nil {
		return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if err := rows.Err(); err != nil {
		return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	text := strings.TrimSpace(definition.String)
	if text == "" {
		// VIEW_DEFINITION is empty without the SHOW VIEW privilege.
		return "", false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the definition of View %s.%s is empty: the capture user needs the SHOW VIEW privilege", schema, name))
	}
	return text, true, nil
}

// suppliedPrefix starts the stand-in of SuppliedView.
const suppliedPrefix = "supplied definition; View columns: "

// SuppliedView returns the stand-in of the definition of a View that the
// capture user cannot read, which the mapping supplies: VIEW_DEFINITION is
// empty without the SHOW VIEW privilege, while COLUMNS shows the columns of
// the View. A View keeps it while it keeps its columns
// (CheckViewDefinition); a View replaced with the same columns keeps it too,
// which only a DDL in the binlog tells (Config.VerifyView).
func SuppliedView(ctx context.Context, q Queryer, schema, name string) (string, bool, error) {
	rows, err := q.QueryContext(ctx, `SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, schema, name)
	if err != nil {
		return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var b strings.Builder
	b.WriteString(suppliedPrefix)
	found := false
	for rows.Next() {
		var column, typ, nullable string
		if err := rows.Scan(&column, &typ, &nullable); err != nil {
			return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if found {
			b.WriteString(", ")
		}
		found = true
		fmt.Fprintf(&b, "%s %s %s", column, typ, nullable)
	}
	if err := rows.Err(); err != nil {
		return "", false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return b.String(), found, nil
}

// IsSuppliedView reports whether the definition a View must keep is the
// stand-in of SuppliedView.
func IsSuppliedView(definition string) bool {
	return strings.HasPrefix(definition, suppliedPrefix)
}

// CheckViewDefinition requires a View to have the definition its target
// rows follow; a View replaced or dropped since stops the applier. A View
// whose definition the mapping supplies must keep its columns.
func CheckViewDefinition(ctx context.Context, q Queryer, schema, name, want string) error {
	if IsSuppliedView(want) {
		got, found, err := SuppliedView(ctx, q, schema, name)
		if err != nil {
			return err
		}
		if !found || got != want {
			return errSchema(fmt.Sprintf("View %s.%s was replaced or dropped: its columns changed, and its target rows follow "+
				"the definition the mapping supplies; restore the View to go on, or supply its new definition and delete "+
				"the checkpoint and restart to take a new snapshot", schema, name))
		}
		return nil
	}
	got, found, err := ViewDefinition(ctx, q, schema, name)
	if err != nil {
		return err
	}
	if !found || got != strings.TrimSpace(want) {
		return errSchema(fmt.Sprintf("View %s.%s was replaced or dropped, and its target rows follow its old definition; "+
			"restore the definition to go on, or delete the checkpoint and restart to take a new snapshot", schema, name))
	}
	return nil
}

// GTIDSet returns GTIDs, as the checkpoint records them, as a GTID set: the
// numbers of each server UUID, and tag, as intervals.
func GTIDSet(gtids []string) (string, error) {
	numbers := map[string][]int64{}
	for _, gtid := range gtids {
		i := strings.LastIndexByte(gtid, ':')
		if i <= 0 {
			return "", fmt.Errorf("%q is not a GTID", gtid)
		}
		n, err := strconv.ParseInt(gtid[i+1:], 10, 64)
		if err != nil || n <= 0 {
			return "", fmt.Errorf("%q is not a GTID", gtid)
		}
		numbers[gtid[:i]] = append(numbers[gtid[:i]], n)
	}
	sids := make([]string, 0, len(numbers))
	for sid := range numbers {
		sids = append(sids, sid)
	}
	sort.Strings(sids)
	var b strings.Builder
	for i, sid := range sids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(sid)
		ns := numbers[sid]
		sort.Slice(ns, func(x, y int) bool { return ns[x] < ns[y] })
		for j := 0; j < len(ns); {
			k := j
			for k+1 < len(ns) && ns[k+1] <= ns[k]+1 {
				k++
			}
			fmt.Fprintf(&b, ":%d", ns[j])
			if ns[k] > ns[j] {
				fmt.Fprintf(&b, "-%d", ns[k])
			}
			j = k + 1
		}
	}
	return b.String(), nil
}

// WaitExecuted waits until the server has executed the GTIDs of set. MySQL
// sends a transaction to binlog readers once the binlog has it, before InnoDB
// commits it, and semi-synchronous replication holds that commit until a
// replica acknowledges the transaction; the GTID is executed after the
// commit. A read that must see the transactions the binlog showed waits for
// them first.
func WaitExecuted(ctx context.Context, q Queryer, set string) error {
	start, logged := time.Now(), time.Now()
	for {
		done, err := waitExecuted(ctx, q, set)
		if err != nil || done {
			return err
		}
		if time.Since(logged) >= 10*time.Second {
			logged = time.Now()
			log.Warn("waiting for MySQL to commit transactions its binlog holds already",
				zap.String("gtids", abbreviate(set)), zap.Duration("waited", time.Since(start).Round(time.Second)))
		}
	}
}

// waitExecuted waits a second at most, and reports whether the server has
// executed the GTIDs of set.
func waitExecuted(ctx context.Context, q Queryer, set string) (bool, error) {
	rows, err := q.QueryContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 1)", set)
	if err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var timedOut sql.NullInt64
	if rows.Next() {
		if err := rows.Scan(&timedOut); err != nil {
			return false, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	if err := rows.Err(); err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if !timedOut.Valid {
		return false, errors.WrapError(errors.ErrMySQLQueryError,
			fmt.Errorf("WAIT_FOR_EXECUTED_GTID_SET('%s') returned no result", abbreviate(set)))
	}
	return timedOut.Int64 == 0, nil
}

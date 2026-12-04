// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// Pick the first source-aligned value beyond the last explicit target row.
// Replays must not move an allocator back, in either increment direction.
func allocationFloor(anchor, step string, extreme sql.NullString) (string, error) {
	a, ok := new(big.Int).SetString(anchor, 10)
	inc, valid := new(big.Int).SetString(step, 10)
	if !ok || !valid || inc.Sign() == 0 {
		return "", fmt.Errorf("invalid generator range %s/%s", anchor, step)
	}
	if !extreme.Valid {
		return a.String(), nil
	}
	x, ok := new(big.Int).SetString(extreme.String, 10)
	if !ok {
		return "", fmt.Errorf("invalid existing generated key %q", extreme.String)
	}
	distance := new(big.Int).Sub(x, a)
	if distance.Sign()*inc.Sign() < 0 {
		return a.String(), nil
	}
	count := distance.Quo(distance, inc)
	count.Add(count, big.NewInt(1))
	return a.Add(a, count.Mul(count, inc)).String(), nil
}

func alignNativeAllocator(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, col string, g initialddl.Generator) error {
	if g.Cycle {
		return nil
	} // a cycling sequence has no monotone frontier
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	tbl := d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name)
	column := d.QuoteIdent(col)
	agg := "MAX"
	if strings.HasPrefix(g.Increment, "-") {
		agg = "MIN"
	}
	aggregate := "SELECT " + agg + "(" + column + ") FROM " + tbl
	if d.Name() == "PostgreSQL" {
		if _, err := tx.ExecContext(ctx, "LOCK TABLE "+tbl+" IN ACCESS EXCLUSIVE MODE"); err != nil {
			return err
		}
	} else {
		aggregate += " WITH (TABLOCKX,HOLDLOCK)"
	}
	var extreme sql.NullString
	if err := tx.QueryRowContext(ctx, aggregate).Scan(&extreme); err != nil {
		return err
	}
	anchor := g.Next
	if anchor == "" {
		anchor = g.Start
	}
	floor, err := allocationFloor(anchor, g.Increment, extreme)
	if err != nil {
		return err
	}
	var current string
	var last sql.NullString
	var sequence string
	if d.Name() == "PostgreSQL" {
		var schema, seq string
		err := tx.QueryRowContext(ctx, `SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=pg_get_serial_sequence($1,$2)::regclass`, tbl, col).Scan(&schema, &seq)
		if err != nil {
			return err
		}
		sequence = d.QuoteIdent(schema) + "." + d.QuoteIdent(seq)
		var called bool
		if err := tx.QueryRowContext(ctx, "SELECT last_value::text,is_called FROM "+d.QuoteIdent(schema)+"."+d.QuoteIdent(seq)).Scan(&current, &called); err != nil {
			return err
		}
		current, err = initialddl.NextAllocation(current, g.Increment, called)
		if err != nil {
			return err
		}
	} else {
		err := tx.QueryRowContext(ctx, `SELECT CONVERT(varchar(50),last_value) FROM sys.identity_columns WHERE object_id=OBJECT_ID(@p1,N'U') AND name=@p2`, tbl, col).Scan(&last)
		if err != nil {
			return err
		}
		current = g.Start
		if last.Valid {
			current, err = initialddl.NextAllocation(last.String, g.Increment, true)
			if err != nil {
				return err
			}
		}
	}
	cmp, err := compareAllocation(current, floor, g.Increment)
	if err != nil {
		return err
	}
	if cmp < 0 {
		stmt := "ALTER SEQUENCE " + sequence + " RESTART WITH " + floor
		if d.Name() == "SQL Server" {
			seed := floor
			if last.Valid {
				value, _ := new(big.Int).SetString(floor, 10)
				step, _ := new(big.Int).SetString(g.Increment, 10)
				seed = value.Sub(value, step).String()
			}
			stmt = "DBCC CHECKIDENT (N'" + strings.ReplaceAll(tbl, "'", "''") + "', RESEED, " + seed + ") WITH NO_INFOMSGS"
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

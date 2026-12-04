// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
)

func postgresTableRecoveryRefused(reason string) error {
	return externalsource.RecoveryRequired(errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
		"[manual_recovery_required] PostgreSQL table snapshot reconciliation: " + reason))
}

func postgresTableRecoveryError(err error) error {
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "reconcile PostgreSQL table snapshot")
}

type postgresRepairTable struct {
	source, target, stage string
	columns, keys         []string
}

// A recovering ordinary-table pipeline has only persisted its empty snapshot
// marker: no row work runs concurrently in its applier. The source coordinator
// keeps the export and source DDL locks alive and captures WAL independently.
// Target repair is one transaction; neither partial staging nor partial repair
// can escape a failed attempt, and only its successful commit permits the caller
// to publish the new streaming LSN. Temporary tables are never checkpoints.
func postgresTableSnapshotRecovery(o *Options, target *sql.DB, router *externalsource.Router, cfg postgreslogical.Config) postgreslogical.SnapshotRecovery {
	ts, ok := o.target().(sqlTarget)
	if !ok || ts.kind != targetPostgres || !cfg.ConsistentSnapshot || len(cfg.LargeObjects) != 0 {
		return nil
	}
	return func(ctx context.Context, snapshot string, marker externalsource.Position, _ uint64) (result error) {
		parent := ctx
		if o.Postgres.TableRepairTimeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, o.Postgres.TableRepairTimeout)
			defer cancel()
		}
		defer func() {
			// Preserve caller cancellation and do not report a committed repair
			// as failed merely because a timer expired immediately afterwards.
			if result == nil || parent.Err() != nil {
				return
			}
			if ctx.Err() == context.DeadlineExceeded {
				result = postgresTableRecoveryRefused("exceeded --pg-table-repair-timeout; repair rolled back or commit outcome requires reconciliation")
				return
			}
			var pgError *pgconn.PgError
			if o.Postgres.TableRepairLockTimeout > 0 && errors.As(result, &pgError) && pgError.Code == "55P03" {
				result = postgresTableRecoveryRefused("exceeded --pg-table-repair-lock-timeout; repair rolled back")
			}
		}()
		pcfg, err := pgx.ParseConfig("")
		if err != nil {
			return postgresTableRecoveryError(err)
		}
		pcfg.Config = *cfg.Conn.Copy()
		pcfg.RuntimeParams["row_security"] = "off"
		source := stdlib.OpenDB(*pcfg)
		defer source.Close()
		read, err := source.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			return postgresTableRecoveryError(err)
		}
		defer read.Rollback()
		if _, err := read.ExecContext(ctx, "SET TRANSACTION SNAPSHOT '"+strings.ReplaceAll(snapshot, "'", "''")+"'"); err != nil {
			return postgresTableRecoveryError(err)
		}
		write, err := target.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return postgresTableRecoveryError(err)
		}
		defer write.Rollback()
		if _, err := write.ExecContext(ctx, "SET LOCAL row_security=off"); err != nil {
			return postgresTableRecoveryError(err)
		}
		if timeout := o.Postgres.TableRepairLockTimeout; timeout > 0 {
			millis := (timeout + time.Millisecond - 1) / time.Millisecond
			if _, err := write.ExecContext(ctx, "SELECT set_config('lock_timeout',$1,true)", fmt.Sprintf("%dms", millis)); err != nil {
				return postgresTableRecoveryError(err)
			}
		}
		var tables []postgresRepairTable
		seen := map[string]bool{}
		for i, table := range cfg.Tables {
			rule, found, err := router.Resolve(postgreslogical.SourceName(cfg.Database, table))
			if err != nil {
				return err
			}
			if !found || rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0 || rule.LargeObjectCount() != 0 {
				return postgresTableRecoveryRefused("requires complete identity column mapping")
			}
			t := postgresRepairTable{source: ts.quote(table.Schema, table.Name), target: ts.quote(rule.TargetSchema, rule.TargetTable), stage: fmt.Sprintf("pg_temp.ticdc_repair_%d", i)}
			if seen[t.target] {
				return postgresTableRecoveryRefused("multiple sources map to " + t.target)
			}
			seen[t.target] = true
			if _, err := write.ExecContext(ctx, "LOCK TABLE "+t.target+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
				return postgresTableRecoveryError(err)
			}
			shape, err := postgresRepairShape(ctx, read, t.source, &t)
			if err != nil {
				return err
			}
			for _, name := range t.columns {
				mapped, ignored := rule.TargetColumn(name)
				if ignored || !strings.EqualFold(name, mapped) {
					return postgresTableRecoveryRefused("requires identity column mapping for " + t.source)
				}
			}
			actual := postgresRepairTable{}
			targetShape, err := postgresRepairShape(ctx, write, t.target, &actual)
			if err != nil {
				return err
			}
			if shape != targetShape || strings.Join(t.keys, "\x00") != strings.Join(actual.keys, "\x00") {
				return postgresTableRecoveryRefused("source and target types or primary keys differ: " + t.target)
			}
			var safe bool
			err = write.QueryRowContext(ctx, `SELECT
 NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid=$1::regclass AND tgenabled<>'D')
 AND NOT EXISTS(SELECT 1 FROM pg_constraint WHERE contype IN ('f','x','c') AND (conrelid=$1::regclass OR confrelid=$1::regclass))
 AND NOT EXISTS(SELECT 1 FROM pg_index WHERE indrelid=$1::regclass AND indisunique AND NOT indisprimary)
 AND NOT EXISTS(SELECT 1 FROM pg_rewrite WHERE ev_class=$1::regclass)`, t.target).Scan(&safe)
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			if !safe {
				return postgresTableRecoveryRefused("target has triggers, rules or additional constraints: " + t.target)
			}
			tables = append(tables, t)
		}
		log.Info("postgres applier reconciles interrupted table snapshot", zap.Int("tables", len(tables)), zap.Stringer("position", marker))
		var staged, deleted, inserted int64
		budget := postgresRepairSpace{limit: o.Postgres.TableRepairMaxBytes}
		for _, t := range tables {
			columns, keys := quotedPostgresRepairNames(t.columns), quotedPostgresRepairNames(t.keys)
			if _, err := write.ExecContext(ctx, "CREATE TEMP TABLE "+t.stage+" (LIKE "+t.target+") ON COMMIT DROP; ALTER TABLE "+t.stage+" ADD PRIMARY KEY ("+keys+")"); err != nil {
				return postgresTableRecoveryError(err)
			}
			n, err := stagePostgresRepairRows(ctx, read, write, t, o.MaxRowBytes, &budget)
			if err != nil {
				return err
			}
			staged += n
			var equal []string
			for _, k := range t.keys {
				q := quotedPostgresRepairNames([]string{k})
				equal = append(equal, "d."+q+"=s."+q)
			}
			match := strings.Join(equal, " AND ")
			// Remove missing and changed rows, retaining all unchanged rows.
			r, err := write.ExecContext(ctx, "DELETE FROM "+t.target+" d WHERE NOT EXISTS (SELECT 1 FROM "+t.stage+" s WHERE "+match+" AND ROW(d.*) IS NOT DISTINCT FROM ROW(s.*))")
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			n, err = r.RowsAffected()
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			deleted += n
			r, err = write.ExecContext(ctx, "INSERT INTO "+t.target+" ("+columns+") SELECT "+columns+" FROM "+t.stage+" s WHERE NOT EXISTS (SELECT 1 FROM "+t.target+" d WHERE "+match+")")
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			n, err = r.RowsAffected()
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			inserted += n
			var different bool
			err = write.QueryRowContext(ctx, "SELECT EXISTS ((TABLE "+t.target+" EXCEPT ALL TABLE "+t.stage+") UNION ALL (TABLE "+t.stage+" EXCEPT ALL TABLE "+t.target+"))").Scan(&different)
			if err != nil {
				return postgresTableRecoveryError(err)
			}
			if different {
				return postgresTableRecoveryRefused("target verification differs: " + t.target)
			}
		}
		if err := write.Commit(); err != nil {
			return postgresTableRecoveryError(err)
		}
		log.Info("postgres applier committed table snapshot reconciliation", zap.Int("tables", len(tables)), zap.Int64("stagedRows", staged), zap.Int64("stagedBytes", budget.used), zap.Int64("deletedRows", deleted), zap.Int64("insertedRows", inserted), zap.Stringer("position", marker))
		return nil
	}
}

func quotedPostgresRepairNames(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}
	return strings.Join(quoted, ",")
}

// Require native comparable columns and a nondeferrable primary key. Domains,
// generated/identity columns, partitions and inherited rows need other proofs.
func postgresRepairShape(ctx context.Context, tx *sql.Tx, name string, t *postgresRepairTable) (string, error) {
	var shape, columns, keys string
	var safe bool
	err := tx.QueryRowContext(ctx, `SELECT c.relkind='r' AND c.relpersistence='p'
 AND NOT EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
 AND bool_and(a.atttypid IN (16,17,20,21,23,25,700,701,1043,1082,1114,1184,1700,2950,3802)
 AND COALESCE(to_jsonb(a)->>'attgenerated','')='' AND COALESCE(to_jsonb(a)->>'attidentity','')=''
 AND COALESCE((to_jsonb(co)->>'collisdeterministic')::boolean,true)),
 jsonb_agg(jsonb_build_array(a.attname,a.atttypid,a.atttypmod) ORDER BY a.attnum)::text,
 jsonb_agg(a.attname ORDER BY a.attnum)::text,
 COALESCE((SELECT jsonb_agg(pa.attname ORDER BY k.ord)::text FROM pg_index i
 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(num,ord)
 JOIN pg_attribute pa ON pa.attrelid=i.indrelid AND pa.attnum=k.num
 WHERE i.indrelid=c.oid AND i.indisprimary AND i.indisvalid AND i.indisready AND i.indimmediate),'[]')
 FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
 LEFT JOIN pg_collation co ON co.oid=a.attcollation
 WHERE c.oid=$1::regclass GROUP BY c.oid`, name).Scan(&safe, &shape, &columns, &keys)
	if err != nil {
		return "", postgresTableRecoveryError(err)
	}
	if err := json.Unmarshal([]byte(columns), &t.columns); err != nil {
		return "", postgresTableRecoveryError(err)
	}
	if err := json.Unmarshal([]byte(keys), &t.keys); err != nil {
		return "", postgresTableRecoveryError(err)
	}
	if !safe || len(t.keys) == 0 {
		return "", postgresTableRecoveryRefused("requires ordinary typed columns and a nondeferrable primary key: " + name)
	}
	return shape, nil
}

// PostgreSQL serializes and parses the payload; Go never converts JSON numbers
// to float64. The client holds at most 128 rows/1 MiB plus one incoming row.
type postgresRepairSpace struct {
	limit, used int64
}

func stagePostgresRepairRows(ctx context.Context, read, write *sql.Tx, t postgresRepairTable, maxRowBytes int64, budget *postgresRepairSpace) (int64, error) {
	baseBytes := budget.used
	checkSpace := func() error {
		var size int64
		if err := write.QueryRowContext(ctx, "SELECT pg_total_relation_size($1::regclass)", t.stage).Scan(&size); err != nil {
			return postgresTableRecoveryError(err)
		}
		if budget.limit > 0 && size > budget.limit-baseBytes {
			return postgresTableRecoveryRefused("exceeded --pg-table-repair-max-bytes; temporary relation threshold is checked after each batch")
		}
		budget.used = baseBytes + size
		return nil
	}
	if err := checkSpace(); err != nil {
		return 0, err
	}
	rows, err := read.QueryContext(ctx, "SELECT row_to_json(s.*)::text FROM "+t.source+" s")
	if err != nil {
		return 0, postgresTableRecoveryError(err)
	}
	defer rows.Close()
	var batch []string
	var size int
	var count int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := write.ExecContext(ctx, "INSERT INTO "+t.stage+" SELECT * FROM jsonb_populate_recordset(NULL::"+t.stage+",$1::jsonb)", "["+strings.Join(batch, ",")+"]")
		count += int64(len(batch))
		batch, size = nil, 0
		if err != nil {
			return postgresTableRecoveryError(err)
		}
		return checkSpace()
	}
	for rows.Next() {
		var row string
		if err := rows.Scan(&row); err != nil {
			return count, postgresTableRecoveryError(err)
		}
		// This direct repair does not enter Builder's row-size gate. Bound its
		// serialized payload explicitly, including JSON framing and escaping.
		if maxRowBytes > 0 && int64(len(row)) > maxRowBytes {
			return count, postgresTableRecoveryRefused("serialized repair row exceeds --max-row-bytes: " + t.source)
		}
		batch, size = append(batch, row), size+len(row)
		if len(batch) >= 128 || size >= 1<<20 {
			if err := flush(); err != nil {
				return count, err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return count, postgresTableRecoveryError(err)
	}
	if err := flush(); err != nil {
		return count, err
	}
	return count, nil
}

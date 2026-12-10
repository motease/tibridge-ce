// Copyright 2026 TenSafe, Inc.

package writecounter

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common/event"
)

type Counts struct {
	Full        int64 `json:"full"`
	Incremental int64 `json:"incremental"`
}

type Object struct {
	Schema, Table string
	Counts
}

type Snapshot struct {
	Since   string   `json:"since"`
	At      string   `json:"at"`
	Objects []Object `json:"objects"`
}

type Statement struct {
	SQL  string
	Args []any
}

func table(schema string, mysql bool) string {
	quote := `"`
	if mysql {
		quote = "`"
	}
	return quote + strings.ReplaceAll(schema, quote, quote+quote) + quote + "." + quote + "external_source_write_counters" + quote
}

// Start records a counting epoch once. A resumed worker uses the stored epoch.
func Start(ctx context.Context, db *sql.DB, schema, applier string, mysql bool, started time.Time) error {
	if strings.HasPrefix(applier, ":") {
		return fmt.Errorf("committed write counter applier names cannot start with a colon")
	}
	name := table(schema, mysql)
	ddl := "CREATE TABLE IF NOT EXISTS " + name + ` (
	    applier_name VARCHAR(128) NOT NULL,
	    target_schema VARCHAR(128) NOT NULL,
	    target_table VARCHAR(128) NOT NULL,
	    full_rows BIGINT NOT NULL,
	    incremental_rows BIGINT NOT NULL,
	    started_at VARCHAR(32) NOT NULL DEFAULT '',
	    PRIMARY KEY (applier_name,target_schema,target_table))`
	begin := "INSERT INTO " + name + " (applier_name,target_schema,target_table,full_rows,incremental_rows,started_at)" +
		" VALUES ($1,'','',0,0,$2) ON CONFLICT DO NOTHING"
	if mysql {
		ddl += " ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
		begin = "INSERT INTO " + name + " (applier_name,target_schema,target_table,full_rows,incremental_rows,started_at)" +
			" VALUES (?,'','',0,0,?) ON DUPLICATE KEY UPDATE started_at=started_at"
	}
	// An already provisioned table can be used with DML-only permissions.
	probe := "SELECT COUNT(*) FROM " + name + " WHERE 1=0"
	var existing int
	if err := db.QueryRowContext(ctx, probe).Scan(&existing); err != nil {
		if _, ddlErr := db.ExecContext(ctx, ddl); ddlErr != nil {
			// PostgreSQL can report a catalog conflict when two workers
			// attempt the initial CREATE TABLE concurrently.
			if err := db.QueryRowContext(ctx, probe).Scan(&existing); err != nil {
				return ddlErr
			}
		}
	}
	_, err := db.ExecContext(ctx, begin, applier, started.UTC().Format(time.RFC3339Nano))
	return err
}

func Read(ctx context.Context, db *sql.DB, schema, applier string, mysql bool) (Snapshot, error) {
	selectSQL := "SELECT target_schema,target_table,full_rows,incremental_rows,started_at FROM " +
		table(schema, mysql) + " WHERE applier_name=$1 ORDER BY target_schema,target_table"
	args := []any{applier}
	if mysql {
		// Include the epoch and any counts recorded before writer sharding.
		selectSQL = "SELECT target_schema,target_table,SUM(full_rows),SUM(incremental_rows),MAX(started_at) FROM " +
			table(schema, true) + " WHERE applier_name=? OR applier_name LIKE ?" +
			" GROUP BY target_schema,target_table ORDER BY target_schema,target_table"
		args = append(args, writerPrefix(applier)+"%")
	}
	rows, err := db.QueryContext(ctx, selectSQL, args...)
	if err != nil {
		return Snapshot{}, err
	}
	defer rows.Close()
	out := Snapshot{At: time.Now().UTC().Format(time.RFC3339Nano)}
	for rows.Next() {
		var o Object
		var started string
		if err := rows.Scan(&o.Schema, &o.Table, &o.Full, &o.Incremental, &started); err != nil {
			return Snapshot{}, err
		}
		if o.Schema == "" && o.Table == "" {
			out.Since = started
			continue
		}
		out.Objects = append(out.Objects, o)
	}
	if err := rows.Err(); err != nil {
		return Snapshot{}, err
	}
	if out.Since == "" {
		return Snapshot{}, fmt.Errorf("missing committed write counter start")
	}
	return out, nil
}

type counterKey struct{ schema, applier, targetSchema, targetTable string }

func writerPrefix(applier string) string {
	// Keep each sink writer's counter independent, even if all writers
	// change the same target table. The hash keeps the key within 128 bytes.
	return fmt.Sprintf(":%x:", sha256.Sum256([]byte(applier)))
}

// Statements groups log events by target table and orders counter locks
// consistently. Writers append the updates before committing the business DML.
func Statements(events []*event.DMLEvent, mysql bool, writer int) []Statement {
	var totals map[counterKey]Counts
	var shards map[string]string
	for _, event := range events {
		tag := event.CommitCounter
		if tag == nil || event.Len() == 0 {
			continue
		}
		if totals == nil {
			totals = make(map[counterKey]Counts)
			if mysql {
				shards = make(map[string]string)
			}
		}
		name := event.TableInfo.TableName
		applier := tag.Applier
		if mysql {
			if shards[applier] == "" {
				shards[applier] = writerPrefix(applier) + strconv.Itoa(writer)
			}
			applier = shards[applier]
		}
		key := counterKey{tag.Schema, applier, name.Schema, name.Table}
		count := totals[key]
		if tag.Snapshot {
			count.Full += int64(event.Len())
		} else {
			count.Incremental += int64(event.Len())
		}
		totals[key] = count
	}
	if len(totals) == 0 {
		return nil
	}
	keys := make([]counterKey, 0, len(totals))
	for key := range totals {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.schema != b.schema {
			return a.schema < b.schema
		}
		if a.applier != b.applier {
			return a.applier < b.applier
		}
		if a.targetSchema != b.targetSchema {
			return a.targetSchema < b.targetSchema
		}
		return a.targetTable < b.targetTable
	})
	out := make([]Statement, 0, len(keys))
	for _, key := range keys {
		name := table(key.schema, mysql)
		prefix := "INSERT INTO " + name
		columns := " (applier_name,target_schema,target_table,full_rows,incremental_rows)"
		sql := prefix + " AS c" + columns + " VALUES ($1,$2,$3,$4,$5)" +
			" ON CONFLICT (applier_name,target_schema,target_table) DO UPDATE SET" +
			" full_rows=c.full_rows+EXCLUDED.full_rows, incremental_rows=c.incremental_rows+EXCLUDED.incremental_rows"
		if mysql {
			sql = prefix + columns + " VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE" +
				" full_rows=full_rows+VALUES(full_rows), incremental_rows=incremental_rows+VALUES(incremental_rows)"
		}
		count := totals[key]
		out = append(out, Statement{SQL: sql, Args: []any{key.applier, key.targetSchema, key.targetTable, count.Full, count.Incremental}})
	}
	return out
}

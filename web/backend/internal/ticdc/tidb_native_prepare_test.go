// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestNativeInitialDDLRecovery(t *testing.T) {
	for _, phase := range []string{"create", "rename", "foreign", "replaced", "drift", "legacy"} {
		t.Run(phase, func(t *testing.T) {
			source, sm, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			target, dm, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer target.Close()
			o := Object{Source: "s.t", TargetSchema: "s", TargetTable: "t"}
			path := filepath.Join(t.TempDir(), "state.json")
			s := nativeState{}
			id := func(table string, v int64) {
				q := dm.ExpectQuery("SELECT TIDB_TABLE_ID").WithArgs("s", table)
				if v == 0 {
					q.WillReturnError(sql.ErrNoRows)
				} else {
					q.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(v))
				}
			}
			schema := func() { dm.ExpectExec("CREATE DATABASE").WillReturnResult(sqlmock.NewResult(0, 0)) }
			show := func(m sqlmock.Sqlmock, table, body string) {
				m.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow(table, "CREATE TABLE "+quoteNativeIdentifier(table)+body))
			}
			const ddl = " (id BIGINT PRIMARY KEY)"
			run := func() error { return prepareNativeTarget(context.Background(), source, target, o, &s, path) }
			read := func() {
				var err error
				s, err = readNativeState(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if phase == "create" || phase == "rename" {
				// Simulate a CREATE that committed before its acknowledgement. The
				// second invocation only has the journal that made it to disk.
				schema()
				id("t", 0)
				show(sm, "t", ddl)
				dm.ExpectQuery("SELECT TIDB_TABLE_ID").WithArgs("s", sqlmock.AnyArg()).WillReturnError(sql.ErrNoRows)
				dm.ExpectExec("CREATE TABLE").WillReturnError(errors.New("lost CREATE acknowledgement"))
				if err := run(); err == nil {
					t.Fatal("expected interruption")
				}
				read()
				stage := s.TablePreparation[o.Source].Stage
				if stage == "" || s.Prepared[o.Source] {
					t.Fatal(s)
				}
				schema()
				id("t", 0)
				show(sm, "t", ddl)
				id(stage, 19)
				show(dm, stage, ddl)
				if phase == "rename" {
					dm.ExpectExec("RENAME TABLE").WillReturnError(errors.New("lost RENAME acknowledgement"))
					if err := run(); err == nil {
						t.Fatal("expected interruption")
					}
					read()
					if s.TablePreparation[o.Source].TableID != 19 {
						t.Fatal(s)
					}
					schema()
					id("t", 19)
					show(sm, "t", ddl)
				} else {
					dm.ExpectExec("RENAME TABLE").WillReturnResult(sqlmock.NewResult(0, 0))
					id("t", 19)
				}
				show(dm, "t", ddl)
				if err := run(); err != nil {
					t.Fatal(err)
				}
				read()
				if !s.Prepared[o.Source] || s.TablePreparation[o.Source].TableID != 19 {
					t.Fatal(s)
				}
			} else {
				if phase == "replaced" || phase == "drift" {
					s.TablePreparation = map[string]nativeTablePreparation{o.Source: {TableID: 19}}
				}
				if phase == "legacy" {
					s.Prepared = map[string]bool{o.Source: true}
				}
				schema()
				if phase == "replaced" {
					id("t", 20)
				} else {
					id("t", 19)
				}
				if phase == "drift" || phase == "legacy" {
					show(sm, "t", ddl)
					if phase == "drift" {
						show(dm, "t", " (id TEXT)")
					} else {
						show(dm, "t", ddl)
					}
				}
				err := run()
				if phase == "legacy" {
					if err != nil {
						t.Fatal(err)
					}
					read()
					if s.TablePreparation[o.Source].TableID != 19 {
						t.Fatal(s)
					}
				} else if err == nil {
					t.Fatal("accepted conflicting existing table")
				}
			}
			if err := dm.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
			if err := sm.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNativeInitialDDLDefinition(t *testing.T) {
	a := " (id int COMMENT ' AUTO_INCREMENT=14') ENGINE=InnoDB AUTO_INCREMENT=43"
	b := " (id int COMMENT ' AUTO_INCREMENT=14') ENGINE=InnoDB AUTO_INCREMENT=44"
	c := " (id int COMMENT ' AUTO_INCREMENT=15') ENGINE=InnoDB AUTO_INCREMENT=43"
	if nativeDefinitionShape(a) != nativeDefinitionShape(b) || nativeDefinitionShape(a) == nativeDefinitionShape(c) {
		t.Fatal("volatile counters must remain distinct from quoted schema text")
	}
}

func TestNativeInitialDDLFeedIntent(t *testing.T) {
	cases := []struct {
		s     nativeState
		allow bool
	}{
		{nativeState{}, true},
		{nativeState{FeedCreationPending: true, StartTS: 12}, true},
		{nativeState{StartTS: 12}, false},
		{nativeState{FeedCreationPending: true, StartTS: 12, SnapshotTS: 13}, false},
		{nativeState{FeedCreationPending: true, Complete: true}, false},
	}
	for _, tc := range cases {
		if tc.s.canCreateInitialFeed() != tc.allow {
			t.Fatal(tc.s)
		}
	}
}

func TestNativeExistingMappedTargetMustBeEmpty(t *testing.T) {
	for _, occupied := range []bool{false, true} {
		source, reads, _ := sqlmock.New()
		target, writes, _ := sqlmock.New()
		task := Task{Engine: "tidb", TargetTableMode: TargetTableModeExisting}
		object := Object{Source: "sales.orders", TargetSchema: "archive", TargetTable: "order_copy"}
		writes.ExpectQuery("SELECT TIDB_TABLE_ID").WithArgs("archive", "order_copy").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(12))
		for _, step := range []struct {
			m             sqlmock.Sqlmock
			schema, table string
		}{{reads, "sales", "orders"}, {writes, "archive", "order_copy"}} {
			step.m.ExpectQuery("SHOW CREATE TABLE " + quoteNativeIdentifier(step.schema) + "[.]" + quoteNativeIdentifier(step.table)).
				WillReturnRows(sqlmock.NewRows([]string{"table", "ddl"}).AddRow(step.table, "CREATE TABLE "+quoteNativeIdentifier(step.table)+" (id BIGINT PRIMARY KEY)"))
		}
		writes.ExpectQuery("SELECT EXISTS").WillReturnRows(sqlmock.NewRows([]string{"used"}).AddRow(occupied))
		var state nativeState
		err := prepareNativeTable(t.Context(), source, target, task, object, &state, filepath.Join(t.TempDir(), "state"))
		if (err != nil) != occupied || state.Prepared[object.Source] == occupied {
			t.Fatalf("occupied=%t, state=%+v, err=%v", occupied, state, err)
		}
		if err := reads.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		if err := writes.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		source.Close()
		target.Close()
	}
}

// Runs the SQL part of the native worker in two private schemas of a test TiDB.
// The changefeed binding itself requires a separate downstream cluster.
func TestNativeMappedSQLSnapshot(t *testing.T) {
	var endpoint Endpoint
	raw := os.Getenv("TIBRIDGE_TEST_TIDB_SQL")
	if raw == "" {
		t.Skip("test TiDB endpoint not configured")
	}
	if err := json.Unmarshal([]byte(raw), &endpoint); err != nil {
		t.Fatal("invalid test endpoint")
	}
	ctx := t.Context()
	db, err := openNativeTaskDB(ctx, endpoint, "UTC", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		t.Fatal(err)
	}
	suffix := hex.EncodeToString(token[:])
	src, dst := "tb_route_src_"+suffix, "tb_route_dst_"+suffix
	for _, schema := range []string{src, dst} {
		if _, err := db.ExecContext(ctx, "CREATE DATABASE "+schema); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := db.Exec("DROP DATABASE " + schema); err != nil {
				t.Error(err)
			}
		}()
	}
	const shape = " (id BIGINT NOT NULL PRIMARY KEY COMMENT 'Stable fixture key', amount INT NOT NULL COMMENT 'Snapshot test amount', remark VARCHAR(40) DEFAULT 'new' COMMENT 'Note maintained downstream') COMMENT='Mapped snapshot fixture'"
	orig := src + ".orders"
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+orig+shape); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO "+orig+" VALUES (1,21,'source note'),(2,22,'source note')"); err != nil {
		t.Fatal(err)
	}
	tso, err := nativeBootstrapStartTS(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE "+orig+" SET amount=100 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{TargetTableModeAuto, TargetTableModeExisting, TargetTableModeManaged} {
		o := Object{Source: orig, Kind: "table", TargetSchema: dst, IgnoreTargetColumns: []string{"REMARK", "downstream_only"}, TargetTable: "orders_" + mode}
		task := Task{Engine: "tidb", TargetTableMode: mode, Objects: []Object{o}, SnapshotSpeed: "high"}
		dest := dst + "." + o.TargetTable
		switch mode {
		case TargetTableModeExisting:
			_, err = db.ExecContext(ctx, "CREATE TABLE "+dest+shape)
		case TargetTableModeManaged:
			task.TargetTableDDL = "CREATE TABLE " + dest + shape
			err = executeManagedDDL(ctx, db, task, endpoint.Password)
		}
		if err != nil {
			t.Fatal(err)
		}
		var state nativeState
		if err := prepareNativeTable(ctx, db, db, task, o, &state, filepath.Join(t.TempDir(), "state.json")); err != nil {
			t.Fatal(err)
		}
		// The worker opens two independent pools (source sessions are pinned to a TSO).
		reader, err := openNativeTaskDB(ctx, endpoint, "UTC", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if mode != TargetTableModeAuto {
			if _, err := db.ExecContext(ctx, "ALTER TABLE "+dest+" ADD downstream_only VARCHAR(30) NULL COMMENT 'Note supplied only at the destination'"); err != nil {
				t.Fatal(err)
			}
			if err := prepareNativeTable(ctx, db, db, task, o, &state, filepath.Join(t.TempDir(), "verified.json")); err != nil {
				t.Fatal(err)
			}
		}
		n, err := copyNativeTables(ctx, reader, db, task, "", tso)
		defer reader.Close()
		if err != nil || n != 2 {
			t.Fatalf("mode %s copied %d: %v", mode, n, err)
		}
		var note string
		if err := db.QueryRowContext(ctx, "SELECT remark FROM "+dest+" WHERE id=1").Scan(&note); err != nil || note != "new" {
			t.Fatalf("initial default %q: %v", note, err)
		}
		if _, err := db.ExecContext(ctx, "UPDATE "+dest+" SET remark='downstream' WHERE id=1"); err != nil {
			t.Fatal(err)
		}
		if _, err := copyNativeTables(ctx, reader, db, task, "", tso); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT remark FROM "+dest+" WHERE id=1").Scan(&note); err != nil || note != "downstream" {
			t.Fatalf("replayed note %q: %v", note, err)
		}
		var sum int
		if err := db.QueryRowContext(ctx, "SELECT SUM(amount) FROM "+dest).Scan(&sum); err != nil || sum != 43 {
			t.Fatalf("mode %s: sum=%d err=%v", mode, sum, err)
		}
	}
}

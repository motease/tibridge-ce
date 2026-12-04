// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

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

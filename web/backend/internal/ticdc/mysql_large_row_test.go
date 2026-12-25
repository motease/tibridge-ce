// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestMySQLLargeRow(t *testing.T) {
	task := newTestTask("large_row")
	p := mysqlRowPolicy{Source: "db.t", Columns: []string{"source_blob", "package_blob"}, Fixed: 16, Limit: 24 << 20}
	q, err := p.query(task)
	if err != nil || !strings.Contains(q, "MAX(16+COALESCE(OCTET_LENGTH(`source_blob`),0)+COALESCE(OCTET_LENGTH(`package_blob`),0)") || !strings.HasSuffix(q, "FROM `db`.`t`") {
		t.Fatalf("query %s: %v", q, err)
	}
	for _, bad := range []mysqlRowPolicy{
		{Source: "other.t", Columns: p.Columns, Limit: p.Limit},
		{Source: p.Source, Columns: []string{"x` FROM t"}, Limit: p.Limit},
		{Source: p.Source, Columns: p.Columns, Limit: 0},
	} {
		if _, err := bad.query(task); err == nil {
			t.Fatal("unsafe policy", bad)
		}
	}
	for _, tc := range []struct {
		name, tidb, tikv, second string
		packet                   int64
		ok                       bool
	}{
		{"configured", "33554432", "64MiB", "", 64 << 20, true},
		{"default", "6291456", "8MiB", "", 64 << 20, false},
		{"mixed nodes", "33554432", "64MiB", "8MB", 64 << 20, false},
		{"missing node type", "32 MiB", "", "", 64 << 20, false},
		{"unreadable", "invalid", "64MiB", "", 64 << 20, false},
		{"small packet", "33554432", "64MiB", "", 16 << 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			m.ExpectQuery("SELECT @@GLOBAL.max_allowed_packet").WillReturnRows(sqlmock.NewRows([]string{"packet"}).AddRow(tc.packet))
			if tc.packet > 2*p.Limit {
				rows := sqlmock.NewRows([]string{"Type", "Instance", "Name", "Value"}).AddRow("tidb", "one", "performance.txn-entry-size-limit", tc.tidb)
				for _, v := range []string{tc.tikv, tc.second} {
					if v != "" {
						rows.AddRow("tikv", "kv", "raftstore.raft-entry-max-size", v)
					}
				}
				m.ExpectQuery(tidbRowSettings).WillReturnRows(rows)
			}
			err = checkRowTarget(context.Background(), db, p.Limit)
			if (err == nil) != tc.ok {
				t.Fatalf("target limits: %v", err)
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("preflight before clearing state", func(t *testing.T) {
		task.TargetTableMode = TargetTableModeExisting
		s := newTestStore(t)
		if _, err := s.create(task); err != nil {
			t.Fatal(err)
		}
		r := newRunner(s, "")
		c := &Controller{store: s, runner: r}
		plan, err := c.PrepareResync(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(s.path(task.ID, "mysql-large-row.json"), []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
		err = c.Resync(task.ID, ResyncRequest{Challenge: plan.Challenge, ConfirmationText: plan.ConfirmationText})
		if err == nil || !strings.Contains(err.Error(), "未清理") {
			t.Fatalf("unsafe resync: %v", err)
		}
		if _, err := c.PrepareResync(task.ID); err == nil || !strings.Contains(err.Error(), "大行预检失败") {
			t.Fatalf("unsafe plan: %v", err)
		}
	})
}

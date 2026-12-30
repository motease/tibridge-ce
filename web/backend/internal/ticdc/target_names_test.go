// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestTargetNames(t *testing.T) {
	task := func(engine string, names ...string) Task {
		x := Task{Engine: "tidb", TargetEngine: engine, Incremental: &IncrementalStart{Mode: "position"}, TargetTableMode: TargetTableModeExisting}
		for _, name := range names {
			x.Objects = append(x.Objects, Object{Source: "src." + name, Kind: "table", TargetSchema: "dst", TargetTable: name, Columns: map[string]string{"id": "OrderID"}})
		}
		return x
	}
	for _, tc := range []struct{ engine, catalog, where string }{
		{"mysql", "information_schema.TABLES", "LOWER(TABLE_SCHEMA)=LOWER(?) AND LOWER(TABLE_NAME) IN (LOWER(?),LOWER(?),LOWER(?),LOWER(?))"},
		{"tidb", "information_schema.TABLES", "LOWER(TABLE_SCHEMA)=LOWER(?) AND LOWER(TABLE_NAME) IN (LOWER(?),LOWER(?),LOWER(?),LOWER(?))"},
		{"postgres", "pg_class", "LOWER(n.nspname)=LOWER($1) AND LOWER(c.relname) IN (LOWER($2),LOWER($3),LOWER($4),LOWER($5))"},
		{"mssql", "sys.tables", "LOWER(s.name)=LOWER(@p1) AND LOWER(t.name) IN (LOWER(@p2),LOWER(@p3),LOWER(@p4),LOWER(@p5))"},
		{"oracle", "ALL_TABLES", "UPPER(OWNER)=UPPER(:1) AND UPPER(TABLE_NAME) IN (UPPER(:2),UPPER(:3),UPPER(:4),UPPER(:5))"},
	} {
		t.Run(tc.engine, func(t *testing.T) {
			db, m, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			x := task(tc.engine, "orders", "item", "audit", "total")
			rows := sqlmock.NewRows([]string{"schema", "table"}).
				AddRow("DST", "Orders").AddRow("dst", "orders").
				AddRow("Dst", "Item").AddRow("Dst", "Item").
				AddRow("dst", "Audit").AddRow("DST", "AUDIT").
				AddRow("dst", "tótal").AddRow("other", "total")
			m.ExpectQuery(regexp.QuoteMeta("FROM "+tc.catalog)+".*"+regexp.QuoteMeta(tc.where)).
				WithArgs("dst", "orders", "item", "audit", "total").WillReturnRows(rows).RowsWillBeClosed()
			r, err := resolveTargetNames(t.Context(), db, x)
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Items) != 4 || r.Changed != 1 || r.Unresolved != 2 {
				t.Fatalf("report: %+v", r)
			}
			for i, status := range []string{"exact", "matched", "ambiguous", "missing"} {
				if item := r.Items[i]; item.Status != status || item.Source != x.Objects[i].Source {
					t.Fatalf("item %d: %+v", i, item)
				}
			}
			if got := r.Items[1]; got.TargetSchema != "Dst" || got.TargetTable != "Item" {
				t.Fatalf("actual name lost: %+v", got)
			}
			want := []TargetNameCandidate{{"DST", "AUDIT"}, {"dst", "Audit"}}
			if !reflect.DeepEqual(r.Items[2].Candidates, want) {
				t.Fatalf("candidates: %+v", r.Items[2])
			}
			if err := r.Apply(&x); err == nil || !strings.Contains(err.Error(), "dst.Audit") || !strings.Contains(err.Error(), "dst.total") || x.Objects[1].TargetTable != "item" {
				t.Fatalf("partial or ambiguous mapping: %+v %v", x.Objects, err)
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("49 tables including 9 quoted names", func(t *testing.T) {
		db, m, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		rows := sqlmock.NewRows([]string{"schema", "table"})
		var names []string
		for i := 0; i < 49; i++ {
			name := fmt.Sprintf("order%d", i)
			names = append(names, name)
			if i < 9 {
				name = fmt.Sprintf("Order%d", i)
			}
			rows.AddRow("dst", name)
		}
		x := task("postgres", names...)
		m.ExpectQuery("FROM pg_class").WillReturnRows(rows).RowsWillBeClosed()
		r, err := resolveTargetNames(t.Context(), db, x)
		if err != nil || r.Changed != 9 || r.Unresolved != 0 {
			t.Fatalf("report: %+v %v", r, err)
		}
		original := x.Objects
		x.Incremental.Proof = "signed"
		if err := r.applyAtCreation(&x); err == nil || !strings.Contains(err.Error(), "dst.Order0") {
			t.Fatalf("signed mapping drift: %v", err)
		}
		x.Incremental.Proof = ""
		if err := r.applyAtCreation(&x); err != nil {
			t.Fatal(err)
		}
		if original[0].TargetTable != "order0" || x.Objects[0].TargetTable != "Order0" || x.Objects[8].TargetTable != "Order8" || x.Objects[9].TargetTable != "order9" || x.Objects[0].Columns["id"] != "OrderID" {
			t.Fatalf("wrong names or unexpected mutation: %+v", x.Objects[0])
		}
		x.Objects[1].Source = "src.altered"
		if err := r.Apply(&x); err == nil {
			t.Fatal("stale source accepted")
		}
		x.Objects[1].Source = original[1].Source
		x.Objects[1].TargetTable = "NewTable"
		if err := r.Apply(&x); err == nil {
			t.Fatal("stale target accepted")
		}
		x.Objects[1].TargetTable = x.Objects[0].TargetTable
		r.Items[1].TargetTable = r.Items[0].TargetTable
		if err := r.Apply(&x); err == nil || !strings.Contains(err.Error(), "重复") {
			t.Fatalf("duplicate target accepted: %v", err)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("batched lookup never accepts a partial catalog", func(t *testing.T) {
		db, m, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		x := task("oracle")
		rows := sqlmock.NewRows([]string{"owner", "table_name"})
		for i := 0; i < 129; i++ {
			name := fmt.Sprintf("order%d", i)
			x.Objects = append(x.Objects, Object{Source: "src." + name, TargetSchema: "dst", TargetTable: name})
			if i < 128 {
				rows.AddRow("DST", strings.ToUpper(name))
			}
		}
		catalogErr := errors.New("catalog interrupted")
		m.ExpectQuery("FROM ALL_TABLES.*:129").WillReturnRows(rows).RowsWillBeClosed()
		m.ExpectQuery("FROM ALL_TABLES").WithArgs("dst", "order128").WillReturnRows(
			sqlmock.NewRows([]string{"owner", "table_name"}).AddRow("DST", "ORDER128").RowError(0, catalogErr)).RowsWillBeClosed()
		if r, err := resolveTargetNames(t.Context(), db, x); !errors.Is(err, catalogErr) || len(r.Items) != 0 {
			t.Fatalf("partial catalog: %v vs %v", r, err)
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("first preflight suggests correction and preserves mapping", func(t *testing.T) {
		db, m, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		x := task("postgres", "orders")
		m.ExpectQuery("FROM pg_class").WithArgs("dst", "orders").WillReturnRows(sqlmock.NewRows([]string{"schema", "table"}).AddRow("dst", "Orders"))
		got := mappedTargetTablesCheck(t.Context(), db, x, "")
		if got.OK || !strings.Contains(got.Detail, "大小写") || !strings.Contains(got.Detail, "dst.Orders") || x.Objects[0].TargetTable != "orders" {
			t.Fatalf("unsafe preflight: %+v", got)
		}
		m.ExpectQuery("FROM pg_class").WithArgs("dst", "orders").WillReturnError(errors.New("catalog error passphrase"))
		got = mappedTargetTablesCheck(t.Context(), db, x, "passphrase")
		if got.OK || strings.Contains(got.Detail, "passphrase") {
			t.Fatalf("catalog error: %+v", got)
		}
		for _, modify := range []func(*Task){
			func(t *Task) { t.Incremental = nil },
			func(t *Task) { t.ReverseOf = "forward" },
			func(t *Task) { t.FirstStartedAt = "started" },
			func(t *Task) { t.LastStartedAt = "started" },
			func(t *Task) { t.parentID = "parent" },
		} {
			other := x
			modify(&other)
			m.ExpectQuery("SELECT COUNT.*FROM pg_class").WithArgs("dst", "orders").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
			if got := mappedTargetTablesCheck(t.Context(), db, other, ""); !got.OK {
				t.Fatalf("legacy behavior changed: %+v", got)
			}
		}
		if err := m.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

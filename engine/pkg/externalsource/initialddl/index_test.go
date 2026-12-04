// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestInitialDDLCatalogOrder(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows := sqlmock.NewRows([]string{"name", "col", "ordinary", "prefix", "desc", "unsupported"}).
		AddRow("ix", "b", 1, 3, 1, 0).AddRow("ix", "a", 1, 0, 0, 0).
		AddRow("uk", "a", 0, 0, 0, 0).AddRow("uk", "b", 0, 0, 0, 0).
		AddRow("expr", "a", 0, 0, 0, 0).AddRow("expr", "", 0, 0, 0, 0).AddRow("expr", "b", 0, 0, 0, 0)
	m.ExpectQuery("SELECT INDEX_NAME").WithArgs("s", "t").WillReturnRows(rows)
	keys, err := Read(context.Background(), db, MySQLIndexes, "s", "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || keys[0].Definition() != "KEY `ix` (`b`(3) DESC, `a`)" || keys[1].Definition() != "UNIQUE KEY `uk` (`a`, `b`)" || len(keys[2].Columns) != 0 {
		t.Fatal(keys)
	}
	if err := m.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestInitialDDLCompositePrimary(t *testing.T) {
	catalog := []Index{{Name: "ix", NonUnique: true, Columns: []string{"a", "b"}}, {Name: "PRIMARY", Columns: []string{"b", "a"}}}
	key, secondary, err := MySQLKeys(catalog, false)
	if err != nil || len(key) != 2 || key[0] != "b" || key[1] != "a" || len(secondary) != 1 || secondary[0].Name != "ix" {
		t.Fatal(key, secondary, err)
	}
	catalog[1].Prefix = []int{0, 5}
	if _, _, err = MySQLKeys(catalog, false); err == nil {
		t.Fatal("lost primary key prefix")
	}
	if _, _, err = MySQLKeys(catalog, true); err != nil {
		t.Fatal(err)
	}
}

func TestInitialDDLBatchReportsAllFailuresAndCancellation(t *testing.T) {
	names := []string{"db.bad", "db.ok", "db.missing"}
	var progress []string
	err := Walk(context.Background(), len(names), func(i int) string { return names[i] }, func(i int) error {
		switch i {
		case 0:
			return errors.New("invalid ordered key")
		case 2:
			return errors.New("missing column")
		}
		return nil
	}, func(checked, failed int, current string) {
		progress = append(progress, fmt.Sprintf("%d/%d %s", checked, failed, current))
	})
	if err == nil || err.Error() != `[initial_structure_failed] [{"object":"db.bad","reason":"invalid ordered key"},{"object":"db.missing","reason":"missing column"}]` {
		t.Fatalf("unexpected report: %v", err)
	}
	if !reflect.DeepEqual(progress, []string{"0/0 db.bad", "1/1 db.ok", "2/1 db.missing", "3/2 "}) {
		t.Fatal(progress)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	visits := 0
	err = Walk(ctx, 3, func(i int) string { return names[i] }, func(int) error { visits++; cancel(); return ctx.Err() }, func(int, int, string) {})
	if !errors.Is(err, context.Canceled) || visits != 1 {
		t.Fatalf("canceled walk: %d, %v", visits, err)
	}
}

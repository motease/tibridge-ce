// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

func TestInitialDDLNativeCopyAndReadback(t *testing.T) {
	body := " (`id` bigint NOT NULL AUTO_INCREMENT, `tag` varchar(20) DEFAULT 'orders' COMMENT 'orders', PRIMARY KEY (`id`), KEY `ix` (`tag`) COMMENT 'tag index') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='orders'"
	ddl := "CREATE TABLE `orders`" + body
	if got := copyLocalMySQLDefinition("orders", ddl, "archive", "OrderCopy", ""); got != "CREATE TABLE IF NOT EXISTS `archive`.`OrderCopy`"+body {
		t.Fatal(got)
	}
	withFK := "CREATE TABLE `orders` (`id` bigint, FOREIGN KEY (`id`) REFERENCES customer(`id`))"
	if got := copyLocalMySQLDefinition("orders", withFK, "archive", "OrderCopy", ""); got != "" {
		t.Fatal("copied an external dependency")
	}
	want, err := mysqlInitialShape(ddl, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{" AUTO_INCREMENT", ""}, {"DEFAULT 'orders'", "DEFAULT 'x'"}, {"COMMENT 'tag index'", "COMMENT 'other'"}, {"COMMENT='orders'", "COMMENT='other'"}, {"KEY `ix` (`tag`)", "KEY `ix` (`id`)"}} {
		got, err := mysqlInitialShape(strings.Replace(ddl, pair[0], pair[1], 1), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		if compareMySQLOptions(want, got, false) == nil {
			t.Fatalf("missed %v", pair)
		}
	}
	q := "CREATE TABLE t (id int primary key, v varchar(30) DEFAULT 'a\\b')"
	a, err := mysqlInitialShape(q, mysql.ModeNoBackslashEscapes, false)
	if err != nil {
		t.Fatal(err)
	}
	if a.options["v"].defaultValue != `a\b` {
		t.Fatalf("literal changed to %q", a.options["v"].defaultValue)
	}
}

func TestInitialDDLAllocatorUsesTableOption(t *testing.T) {
	const def = "CREATE TABLE t (id bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY, v varchar(24) COMMENT 'AUTO_INCREMENT=999')"
	for _, tc := range []struct {
		option string
		next   uint64
	}{{"", 1}, {" AUTO_INCREMENT=102", 102}, {" AUTO_INCREMENT=9223372036854775808", 1 << 63}} {
		got, err := mysqlInitialShape(def+tc.option, 0, false)
		if err != nil || got.nextAllocation != tc.next {
			t.Fatalf("%s: got %d, expected %d: %v", tc.option, got.nextAllocation, tc.next, err)
		}
	}
}

func TestInitialDDLSourceAllocatorFallback(t *testing.T) {
	db, m, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		options string
		want    uint64
	}{{" COMMENT='AUTO_INCREMENT=99'", 1}, {" AUTO_INCREMENT=123", 123}} {
		m.ExpectQuery("SELECT @@SESSION.sql_mode").WillReturnRows(sqlmock.NewRows([]string{"mode"}).AddRow(""))
		m.ExpectQuery("SHOW CREATE TABLE").WillReturnRows(sqlmock.NewRows([]string{"name", "ddl"}).AddRow("t", "CREATE TABLE t(id BIGINT AUTO_INCREMENT PRIMARY KEY)"+tc.options))
		n, err := sourceMySQLAllocation(context.Background(), db, &mysqlbinlog.Table{Schema: "s", Name: "t"})
		if err != nil || n != tc.want {
			t.Fatal(n, err)
		}
	}
}

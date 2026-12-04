// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"slices"
	"strings"
	"testing"
)

func TestManagedTargetDDLQuoting(t *testing.T) {
	createSchema := "CREATE DATABASE `body--cam`"
	createTable := "CREATE TABLE `body--cam`.`market-info` (`a``b` INT, note VARCHAR(100) DEFAULT 'it''s; -- /* text */ #')"
	ddl := createSchema + ";\n" + createTable + ";"
	task := newTestTask("managed_target")
	task.Objects = []Object{{Kind: "table", Source: "body--cam.market-info", TargetSchema: "body--cam", TargetTable: "market-info"}}
	task.TargetTableMode, task.TargetTableDDL = TargetTableModeManaged, ddl
	if err := validateTask(&task); err != nil {
		t.Fatalf("valid task with preconfigured target DDL rejected: %v", err)
	}

	escaped := "CREATE TABLE t (s VARCHAR(30) DEFAULT 'x\\'; --x', z VARCHAR(30) DEFAULT \"x\"\";/*y*/\")"
	got, err := splitTargetDDL(ddl + escaped)
	if err != nil || !slices.Equal(got, []string{createSchema, createTable, escaped}) {
		t.Fatalf("splitTargetDDL = %q, %v", got, err)
	}

	for _, comment := range []string{"-- note", "/* note */", "/*! option */", "# note", "*/"} {
		if err := validateTargetTableConfig(TargetTableModeManaged, ddl+comment); err == nil || !strings.Contains(err.Error(), "不支持注释") {
			t.Errorf("unexpected result for comment %q: %v", comment, err)
		}
	}
	for _, invalid := range []string{
		"CREATE TABLE `body--cam",
		"CREATE TABLE t (s VARCHAR(30) DEFAULT 'x",
		ddl + "SELECT 1",
	} {
		if err := validateTargetTableConfig(TargetTableModeManaged, invalid); err == nil {
			t.Errorf("accepted invalid DDL %q", invalid)
		}
	}
	const statement = "CREATE TABLE t (id INT)"
	limit := strings.Repeat(statement+";", 256)
	if err := validateTargetTableConfig(TargetTableModeManaged, limit); err != nil {
		t.Errorf("256 statements rejected: %v", err)
	}
	if err := validateTargetTableConfig(TargetTableModeManaged, limit+statement); err == nil {
		t.Error("accepted 257 statements without a final semicolon")
	}
}

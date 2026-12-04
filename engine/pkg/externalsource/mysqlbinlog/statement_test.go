// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"testing"

	tmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

func TestHyphenatedBinlogTable(t *testing.T) {
	table := &Table{Schema: "body-cam", Name: "market-info"}
	captured := newCapturedTables([]*Table{table}, false)
	qualified := "`body-cam`.`market-info`"
	require.Equal(t, qualified, table.quoted())
	require.Same(t, table, captured.get("body-cam", "market-info"))

	// Both parsed DDL and the fallback for unknown server syntax must stop
	// capture when a statement can change the table without row events.
	for _, query := range []string{
		"TRUNCATE TABLE " + qualified,
		"TRUNCATE TABLE " + qualified + " UNKNOWN SYNTAX",
	} {
		_, err := captured.checkStatement("", query, 0)
		require.ErrorContains(t, err, table.String())
	}
	_, err := captured.track("", "ALTER TABLE "+qualified+" UNKNOWN SYNTAX", 0, nil)
	require.ErrorContains(t, err, table.String())
	_, err = captured.checkStatement("", "TRUNCATE TABLE `body-cam`.`market-info-old` UNKNOWN SYNTAX", 0)
	require.NoError(t, err)

	views := []*Table{table, {Schema: "body-cam", Name: "market"}}
	require.Equal(t, []*Table{table}, namedViews(views, `ALTER VIEW "body-cam"."MARKET-INFO" AS SELECT 1`))
}

func TestUnparsedAlterScope(t *testing.T) {
	table := &Table{Schema: "body-cam", Name: "market-info"}
	captured := newCapturedTables([]*Table{table}, false)
	renameColumn := " ALTER COLUMN note SET INVISIBLE, RENAME COLUMN id TO pk"
	changeColumn := " ALTER COLUMN note SET INVISIBLE, CHANGE COLUMN id pk INT NOT NULL"
	for _, test := range []struct {
		name, db, query string
		mode            tmysql.SQLMode
		affected        bool
	}{
		{"captured qualified", "archive", "ALTER TABLE `body-cam`.`market-info`" + renameColumn, 0, true},
		{"other qualified", "body-cam", "ALTER TABLE archive.`market-info`" + renameColumn, 0, false},
		{"captured default", "body-cam", "ALTER /* maintenance */ TABLE `market-info`" + changeColumn, 0, true},
		{"other default", "archive", "ALTER TABLE `market-info`" + changeColumn, 0, false},
		{"no event database", "", "ALTER TABLE `market-info`" + changeColumn, 0, true},
		{"case sensitive schema", "archive", "ALTER TABLE `Body-cam`.`market-info`" + renameColumn, 0, false},
		{"table name in string", "body-cam", `ALTER TABLE archive.other` + renameColumn + `, COMMENT="market-info"`, 0, false},
		{"table name in comment", "body-cam", "ALTER TABLE archive.other" + changeColumn + " /* RENAME TO `market-info` */", 0, false},
		{"unrelated column rename", "body-cam", "ALTER TABLE other ALTER COLUMN note SET INVISIBLE, RENAME COLUMN id TO `market-info`", 0, false},
		{"ansi identifiers", "archive", `ALTER TABLE "body-cam"."market-info"` + changeColumn, tmysql.ModeANSIQuotes, true},
		{"no backslash escapes", "body-cam", `ALTER TABLE other` + renameColumn + `, COMMENT='path\', RENAME TO ` + "`market-info`", tmysql.ModeNoBackslashEscapes, true},
		{"rename destination", "body-cam", "ALTER TABLE archive.other ALTER COLUMN note SET INVISIBLE, RENAME TO `body-cam`.`market-info`", 0, true},
		{"rename unrelated destination", "body-cam", "ALTER TABLE archive.other ALTER COLUMN note SET INVISIBLE, RENAME TO archive.`market-info`", 0, false},
		{"exchange participant", "archive", "ALTER TABLE other ALTER COLUMN note SET INVISIBLE, EXCHANGE PARTITION p WITH TABLE `body-cam`.`market-info`", 0, true},
		{"executable comments", "archive", "/*!80000 ALTER TABLE */ `body-cam`.`market-info`" + changeColumn, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := captured.checkStatement(test.db, test.query, test.mode)
			_, trackErr := captured.track(test.db, test.query, test.mode, nil)
			if test.affected {
				require.ErrorContains(t, err, table.String())
				require.ErrorContains(t, trackErr, table.String())
			} else {
				require.NoError(t, err)
				require.NoError(t, trackErr)
			}
		})
	}

	folded := newCapturedTables([]*Table{table}, true)
	_, err := folded.checkUnparsed("BODY-CAM", "ALTER TABLE `Market-Info`"+changeColumn, 0)
	require.ErrorContains(t, err, table.String())
}

func TestUnparsedOtherTableStatements(t *testing.T) {
	table := &Table{Schema: "body-cam", Name: "market-info"}
	captured := newCapturedTables([]*Table{table}, false)
	for _, test := range []struct {
		query    string
		affected bool
	}{
		{"DROP DATABASE IF EXISTS `body-cam`", true},
		{"DROP DATABASE archive", false},
		{"DROP TABLE IF EXISTS archive.`market-info`, `body-cam`.`market-info`", true},
		{"TRUNCATE TABLE archive.`market-info`", false},
		{"RENAME TABLE archive.t TO archive.t2, archive.u TO `body-cam`.`market-info`", true},
		{"UPDATE archive.`market-info` SET x='`body-cam`.`market-info`'", false},
		{"DELETE other FROM archive.`market-info` AS x JOIN `body-cam`.`market-info` AS other USING (id)", true},
	} {
		_, err := captured.checkUnparsed("body-cam", test.query, 0)
		if test.affected {
			require.ErrorContains(t, err, table.String(), test.query)
		} else {
			require.NoError(t, err, test.query)
		}
	}
}

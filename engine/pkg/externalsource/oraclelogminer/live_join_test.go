// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

func TestLiveJoinSCN(t *testing.T) {
	end, _ := CommitSeq(110, heartbeatOrder)
	r := externalsource.JoinReceipt{End: end, Position: restartPosition(91)}
	h := &miningJoin{warm: map[string]uint64{"S.B": 90}, through: map[string]uint64{"P.S.B": end}}
	if !completeWindow(r) || h.observe(minedRow{Owner: "S", Table: "A", SCN: 99}) || !h.observe(minedRow{Owner: "S", Table: "B", SCN: 99}) {
		t.Fatal("warm-up filter")
	}
	if h.warm["S.B"] < r.Position.Offset {
		t.Fatal("old transaction still requires redo")
	}
	r.End--
	if completeWindow(r) {
		t.Fatal("partial commit group accepted")
	}
	for _, seq := range []uint64{end - 1, end + 1} {
		tx := &externalsource.Txn{CommitSeq: seq, Rows: []externalsource.RowChange{{SourceTable: "P.S.A"}, {SourceTable: "P.S.B"}}}
		if err := h.beforeApply(tx); err != nil {
			t.Fatal(err)
		}
		if tx.Rows[0].SourceTable != "P.S.A" || seq < end && len(tx.Rows) != 1 || seq > end && len(tx.Rows) != 2 {
			t.Fatal("mixed transaction filtering")
		}
	}
}

// A transaction can write its first row before warm-up and commit after
// several other windows. Its original redo must hold back the handoff.
func TestLiveJoinOpenRedoAndMixedCommit(t *testing.T) {
	worker := newAssembler([]string{"APP.NEW_T"}, nil, "PDB.", 100)
	parent := newAssembler([]string{"APP.OLD_T", "APP.NEW_T"}, nil, "PDB.", 100)
	defer worker.close()
	defer parent.close()
	row := func(name string, scn uint64) minedRow {
		return minedRow{SCN: scn, Thread: 1, Op: opInsert, XID: "0100020003000000", Owner: "APP", Table: name,
			Redo: `insert into "APP"."` + name + `"("ID") values ('10');`}
	}
	add := func(a *assembler, r minedRow) {
		if _, err := a.add(r); err != nil {
			t.Fatal(err)
		}
	}
	add(worker, row("NEW_T", 10))
	first, err := worker.heartbeat(17)
	if err != nil {
		t.Fatal(err)
	}
	if first.Position.Offset > 10 {
		t.Fatal("restart would miss the uncommitted insert")
	}
	commit := minedRow{SCN: 21, Thread: 1, Op: opCommit, XID: "0100020003000000"}
	add(worker, commit)
	txns, err := worker.flush()
	if err != nil || len(txns) != 1 || len(txns[0].Rows) != 1 {
		t.Fatalf("lost temporary worker transaction: %v", err)
	}
	last, err := worker.heartbeat(21)
	if err != nil || last.Position.Offset != 22 {
		t.Fatal("unreleased restart point", err)
	}
	h := &miningJoin{through: map[string]uint64{"PDB.APP.NEW_T": last.CommitSeq}}
	for _, scn := range []uint64{21, 30} {
		add(parent, row("NEW_T", scn-2))
		add(parent, row("OLD_T", scn-1))
		commit.SCN = scn
		add(parent, commit)
		txns, err = parent.flush()
		if err != nil || len(txns) != 1 {
			t.Fatalf("bad mixed commit: %v", err)
		}
		if err = h.beforeApply(txns[0]); err != nil {
			t.Fatal(err)
		}
		rows := txns[0].Rows
		if scn == 21 && (len(rows) != 1 || rows[0].SourceTable != "PDB.APP.OLD_T") || scn == 30 && len(rows) != 2 {
			t.Fatalf("bad replay at %d: %+v", scn, rows)
		}
	}
}

func TestLiveJoinFusionReplayKeepsOriginalJournal(t *testing.T) {
	cfg := Config{WindowStateKey: "key", FusionID: "generation", Tables: []string{"APP.A"}, PDB: "P", Views: []string{"APP.V"}}
	key := fusionBufferKey(cfg)
	cfg.Tables = append(cfg.Tables, "APP.B")
	if fusionBufferKey(cfg) == key {
		t.Fatal("unproven mapping change")
	}
	cfg.LiveJoin = &externalsource.TableJoin{Replay: []externalsource.JoinReceipt{{Rule: externalsource.TableRule{Source: "P.APP.B"}}}}
	if fusionBufferKey(cfg) != key {
		t.Fatal("restart lost original fusion buffer")
	}
	cfg.Tables[0] = "APP.C"
	if fusionBufferKey(cfg) == key {
		t.Fatal("original mapping change bypassed journal identity")
	}
}

func TestLiveJoinPrecisionReaders(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	reader := &lobReader{tables: map[string]*lobTable{"S.OLD": {name: "S.OLD"}}}
	j := joinReaders{reader: reader}
	defer j.close()
	prepare := func(table, version, typ string) func() {
		t.Helper()
		for i := 0; i < 4; i++ {
			mock.ExpectExec("ALTER SESSION SET NLS_").WillReturnResult(sqlmock.NewResult(0, 0))
		}
		mock.ExpectQuery("SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE").WithArgs("S").WillReturnRows(sqlmock.NewRows([]string{"T", "C", "D"}))
		mock.ExpectQuery("SELECT VERSION").WillReturnRows(sqlmock.NewRows([]string{"VERSION"}).AddRow(version))
		describe := func() {
			mock.ExpectQuery("SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH").WithArgs("S", table).WillReturnRows(sqlmock.NewRows([]string{"N", "T", "L", "P", "S", "C", "NULLABLE"}).AddRow("ID", "NUMBER", 22, 9, 0, 0, "N").AddRow("VAL", typ, 22, 38, 6, 0, "Y"))
			mock.ExpectQuery("SELECT c.CONSTRAINT_NAME").WithArgs("S", table).WillReturnRows(sqlmock.NewRows([]string{"KEY", "NAME"}).AddRow("PK", "ID"))
		}
		if version == "10.2" {
			mock.ExpectQuery("DATA_TYPE LIKE 'TIMESTAMP%").WithArgs("S").WillReturnRows(sqlmock.NewRows([]string{"T", "C"}).AddRow(table, "VAL"))
			describe()
		}
		rows := sqlmock.NewRows([]string{"T", "C"})
		if typ == "NUMBER" {
			rows.AddRow(table, "VAL")
		}
		mock.ExpectQuery("DATA_PRECISION > 35").WithArgs("S").WillReturnRows(rows)
		if typ == "NUMBER" {
			describe()
		}
		install, err := j.prepare(context.Background(), Config{DB: db, Tables: []string{"S." + table}})
		if err != nil {
			t.Fatal(err)
		}
		return install
	}
	num := prepare("NUM", "11.2", "NUMBER")
	ts := prepare("TS", "10.2", "TIMESTAMP(6)")
	if len(reader.tables) != 1 || reader.conn != nil {
		t.Fatal("metadata installed before claim")
	}
	ts()
	num()
	if reader.conn == nil || reader.tables["S.OLD"] == nil || len(reader.tables) != 3 {
		t.Fatal("missing read session or mapping")
	}
	if lt := reader.tables["S.NUM"]; lt == nil || lt.mode != numberRead || !lt.numbers["VAL"] || lt.reader == nil {
		t.Fatal("missing precision reader")
	}
	if lt := reader.tables["S.TS"]; lt == nil || lt.mode != lobRead || lt.reader == nil {
		t.Fatal("missing fractional timestamp reader")
	}
	const exactNumber = "12345678901234567890123456789012345678"
	const exactTime = "2026-01-01 01:02:03.123456"
	mock.ExpectQuery(`FROM "S"\."NUM" AS OF SCN`).WillReturnRows(sqlmock.NewRows([]string{"ID", "VAL"}).AddRow("1", exactNumber))
	mock.ExpectQuery(`FROM "S"\."TS" AS OF SCN`).WillReturnRows(sqlmock.NewRows([]string{"ID", "VAL"}).AddRow("1", exactTime))
	row := func(table, value string) externalsource.RowChange {
		return externalsource.RowChange{SourceTable: table, Op: externalsource.OpInsert, After: []externalsource.Column{{Name: "ID", Value: "1"}, {Name: "VAL", Value: value}}}
	}
	tx := &externalsource.Txn{CommitSeq: 120 << ordinalBits, Rows: []externalsource.RowChange{row("S.OLD", "unchanged"), row("S.NUM", "1.2345678901234567890123456789012346E+37"), row("S.TS", "2026-01-01 01:02:03")}}
	if err := reader.complete(context.Background(), tx); err != nil {
		t.Fatal(err)
	}
	if len(tx.Rows) != 3 || tx.Rows[0].After[1].Value != "unchanged" || tx.Rows[1].After[1].Value != exactNumber || tx.Rows[2].After[1].Value != exactTime {
		t.Fatalf("precision read did not restore committed values: %+v", tx.Rows)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().InUse != 1 {
		t.Fatal("extra sessions retained")
	}
}

func TestLiveJoinFusionLOB(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	asm := newAssembler([]string{"S.OLD"}, nil, "", 100)
	defer asm.close()
	reader := &lobReader{tables: map[string]*lobTable{}}
	j := joinReaders{reader: reader, assembler: asm}
	defer j.close()
	for _, fusion := range []bool{false, true} {
		for i := 0; i < 4; i++ {
			mock.ExpectExec("ALTER SESSION SET NLS_").WillReturnResult(sqlmock.NewResult(0, 0))
		}
		mock.ExpectQuery("SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE").WithArgs("S").WillReturnRows(sqlmock.NewRows([]string{"T", "C", "D"}).AddRow("NEW", "VAL", "BLOB"))
		mock.ExpectQuery("SELECT COLUMN_NAME, DATA_TYPE, DATA_LENGTH").WithArgs("S", "NEW").WillReturnRows(sqlmock.NewRows([]string{"N", "T", "L", "P", "S", "C", "NULLABLE"}).AddRow("ID", "NUMBER", 22, 9, 0, 0, "N").AddRow("VAL", "BLOB", 4000, 0, -1, 0, "Y"))
		mock.ExpectQuery("SELECT c.CONSTRAINT_NAME").WithArgs("S", "NEW").WillReturnRows(sqlmock.NewRows([]string{"KEY", "NAME"}).AddRow("PK", "ID"))
		mock.ExpectQuery("SELECT VERSION").WillReturnRows(sqlmock.NewRows([]string{"VERSION"}).AddRow("19.0"))
		install, err := j.prepare(context.Background(), Config{DB: db, Tables: []string{"S.NEW"}, ReadLOB: true, LOBMaxBytes: 1 << 20, Fusion: fusion})
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		if reader.conn != nil || asm.lobs["S.NEW"] != nil {
			t.Fatal("installed before claim")
		}
		if !fusion {
			if err == nil || db.Stats().InUse != 0 {
				t.Fatal("unsafe LOB join or leaked session")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		install()
		if reader.conn == nil || asm.lobs["S.NEW"] == nil || asm.lobs["S.NEW"] != reader.tables["S.NEW"] || asm.lobs["S.NEW"].mode != lobRead {
			t.Fatal("incomplete LOB installation")
		}
	}
}

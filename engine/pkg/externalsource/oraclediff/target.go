// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// TenSafe modified this file for TiBridge Community Edition.

package oraclediff

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"github.com/pingcap/ticdc/pkg/externalsource/tablediff"
	"github.com/pingcap/tidb/pkg/types"
)

// executeTarget compares the mapping with a target that is not TiDB, named
// by --target-uri, through the comparison of the other sources (tablediff).
// The Oracle values are read as the applier writes them, by the snapshot
// reader of the LogMiner capture.
func (c *Command) executeTarget(ctx context.Context, stdout, stderr io.Writer) int {
	tc := tablediff.Command{
		Mapping: c.Mapping, Tables: c.Tables, CompareFilters: c.CompareFilters, TargetURI: c.TargetURI, TargetPasswordFile: c.TargetPasswordFile,
		RefuseViewDefinitions: c.BaseTablesOnly,
		TimeZone:              c.TimeZone, OutputDir: c.OutputDir, Threads: c.Threads, ChunkRows: c.ChunkRows,
		Recheck: c.Recheck, RecheckInterval: c.RecheckInterval, MaxDiffs: c.MaxDiffs, Fix: c.Fix, SkipRepairVerification: c.SkipRepairVerification,
		LOBValues: c.LOBValues, LogFile: c.LogFile, LogLevel: c.LogLevel, KeepLogger: c.KeepLogger,
		Scope: c.Scope, Keys: c.Keys, Whole: c.Whole, Rolling: c.Rolling, Fingerprint: c.Fingerprint, Ranges: c.Ranges,
	}
	return tc.Execute(ctx, "oracle-diff", func() (tablediff.Source, error) {
		db, err := c.openOracle(c.Threads+1, prefetchRows, false)
		if err != nil {
			return nil, err
		}
		lobsAfterRows, err := oraclelogminer.LOBsAfterRows(ctx, db)
		if err != nil {
			db.Close()
			return nil, oracleError(err, "read the server version")
		}
		db.Close()
		// LOB columns are read with the rows, as the applier reads them.
		if db, err = c.openOracle(c.Threads+1, oraclelogminer.LOBFetchRows(c.LOBMaxBytes, prefetchRows), lobsAfterRows); err != nil {
			return nil, err
		}
		return &targetSource{db: db, pdb: c.OraclePDB, maxLOB: c.LOBMaxBytes, baseTablesOnly: c.BaseTablesOnly}, nil
	}, stdout, stderr)
}

// targetSource is the Oracle source of a comparison with a target that is
// not TiDB.
type targetSource struct {
	db             *sql.DB
	pdb            string
	maxLOB         int64
	baseTablesOnly bool
}

func (s *targetSource) Name() string { return "Oracle" }

func (s *targetSource) BinaryEncoding() externalsource.BinaryEncoding {
	return externalsource.BinaryHex
}

// CheckKey accepts the key types whose order the session and the targets
// share: numbers and times, and RAW and text by their bytes (NLS_SORT
// BINARY, in a database of the AL32UTF8 character set; Describe compares
// the text keys of another one unordered).
func (s *targetSource) CheckKey(c tablediff.Column) error {
	t := strings.ToUpper(c.Info.(oracleschema.Column).DataType)
	switch {
	case t == "NUMBER", t == "FLOAT", t == "INTEGER", t == "DATE", strings.HasPrefix(t, "TIMESTAMP") && !strings.Contains(t, "ZONE"),
		t == "RAW", t == "VARCHAR2", t == "CHAR":
		return nil
	}
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
		fmt.Sprintf("Oracle key column %s has type %s, whose order against the target is not verified", c.Name, c.Type))
}

func (s *targetSource) Open(ctx context.Context) (tablediff.Session, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, oracleError(err, "connect to Oracle")
	}
	if err := prepareSession(ctx, conn, s.pdb); err != nil {
		conn.Close()
		return nil, err
	}
	return &targetSession{conn: conn, maxLOB: s.maxLOB, baseTablesOnly: s.baseTablesOnly}, nil
}

func (s *targetSource) Permanent(err error) bool { return false }

type targetSession struct {
	conn           *sql.Conn
	maxLOB         int64
	baseTablesOnly bool
}

func (s *targetSession) Close() { _ = s.conn.Close() }

type relation struct {
	owner, name string
	view        bool
}

func (r relation) quoted() string { return quoteOracle(r.owner) + "." + quoteOracle(r.name) }

func (s *targetSession) Describe(ctx context.Context, name string) (*tablediff.Table, error) {
	owner, table, err := oraclelogminer.SplitTable(name)
	if err != nil {
		return nil, err
	}
	if s.baseTablesOnly {
		if err := oracleschema.RequireBaseTable(ctx, s.conn, owner, table); err != nil {
			return nil, err
		}
	}
	cols, key, err := oracleschema.Describe(ctx, s.conn, owner, table)
	if err != nil {
		return nil, oracleError(err, "describe Oracle object "+name)
	}
	var view bool
	if !s.baseTablesOnly {
		view, err = oracleView(ctx, s.conn, owner, table)
		if err != nil {
			return nil, err
		}
	}
	t := &tablediff.Table{Source: name, Info: relation{owner: owner, name: table, view: view}, Unordered: view}
	src := &targetSource{}
	for _, c := range cols {
		col := tablediff.Column{Name: c.Name, Type: c.DataType, Info: c, UTC: oracleschema.UTCZonedTimestamp(c.DataType)}
		// TIMESTAMP(7..9) values lose the digits below a microsecond in
		// the applier.
		if strings.HasPrefix(c.DataType, "TIMESTAMP") && c.Scale > 6 {
			col.CutsTime = true
		}
		t.Columns = append(t.Columns, col)
	}
	utf8Order, err := textOrder(ctx, s.conn)
	if err != nil {
		return nil, err
	}
	for _, k := range key {
		for _, c := range t.Columns {
			if c.Name != k {
				continue
			}
			typ := strings.ToUpper(c.Info.(oracleschema.Column).DataType)
			// such as NVARCHAR2, whose UTF-16 order is not that of UTF-8,
			// and text of a database whose character set is not UTF-8
			if src.CheckKey(c) != nil || utf8Order && (typ == "VARCHAR2" || typ == "CHAR") {
				t.Unordered = true
			}
		}
	}
	return t, nil
}

// Split returns the bounds of chunks of rows on the leading key; a View is
// one chunk, since each read computes it whole.
func (s *targetSession) Split(ctx context.Context, t *tablediff.Table, rows int) ([]sql.NullString, error) {
	if t.Info.(relation).view {
		return nil, nil
	}
	lead := t.Columns[t.Key[0]]
	expr, err := oraclelogminer.SelectExpr(lead.Name, lead.Info.(oracleschema.Column).DataType)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "split "+t.Source)
	}
	q := quoteOracle(lead.Name)
	stmt := fmt.Sprintf("SELECT %s FROM (SELECT %s, ROW_NUMBER() OVER (ORDER BY %s) RN FROM %s) WHERE MOD(RN, %d) = 0 ORDER BY RN",
		expr, q, q, t.Info.(relation).quoted(), rows)
	rr, err := s.conn.QueryContext(ctx, stmt)
	if err != nil {
		return nil, oracleError(err, "split "+t.Source)
	}
	defer rr.Close()
	var bounds []sql.NullString
	for rr.Next() {
		var v sql.NullString
		if err := rr.Scan(&v); err != nil {
			return nil, oracleError(err, "split "+t.Source)
		}
		bounds = append(bounds, v)
	}
	return bounds, rr.Err()
}

func (s *targetSession) reader(t *tablediff.Table) (*oraclelogminer.RowReader, error) {
	names := make([]string, len(t.Columns))
	dataTypes := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		names[i], dataTypes[i] = c.Name, c.Info.(oracleschema.Column).DataType
	}
	r, err := oraclelogminer.NewRowReader(names, dataTypes, s.maxLOB)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read "+t.Source)
	}
	return r, nil
}

// targetSelect reads the rows of a query in key order.
func targetSelect(t *tablediff.Table, r *oraclelogminer.RowReader, q tablediff.Query) (string, []any, error) {
	var conds []string
	var args []any
	bind := func(c tablediff.Column, d types.Datum) (string, error) {
		var v string
		if strings.EqualFold(c.Info.(oracleschema.Column).DataType, "RAW") {
			// the hex of the bytes, for HEXTORAW (bindAs)
			v = hex.EncodeToString(d.GetBytes())
		} else {
			var err error
			if v, err = d.ToString(); err != nil {
				return "", errors.WrapError(errors.ErrExternalSourceDiff, err, "format Oracle key")
			}
		}
		args = append(args, v)
		return ":" + strconv.Itoa(len(args)), nil
	}
	keyExpr := func(k int) string {
		c := t.Columns[k]
		// keys bind as text: times compare by the session formats
		return quoteOracle(c.Name)
	}
	if q.Keys != nil {
		if len(q.Keys) == 0 {
			conds = append(conds, "1 = 0")
		}
		var alternatives []string
		for _, key := range q.Keys {
			parts := make([]string, len(t.Key))
			for i, k := range t.Key {
				b, err := bind(t.Columns[k], key[i])
				if err != nil {
					return "", nil, err
				}
				parts[i] = keyExpr(k) + " = " + bindAs(t.Columns[k], b)
			}
			alternatives = append(alternatives, "("+strings.Join(parts, " AND ")+")")
		}
		if len(alternatives) != 0 {
			conds = append(conds, "("+strings.Join(alternatives, " OR ")+")")
		}
	} else {
		lead := t.Columns[t.Key[0]]
		for _, bound := range []struct {
			value *types.Datum
			op    string
		}{{q.Lo, " >= "}, {q.Hi, " < "}} {
			if bound.value == nil {
				continue
			}
			b, err := bind(lead, *bound.value)
			if err != nil {
				return "", nil, err
			}
			conds = append(conds, quoteOracle(lead.Name)+bound.op+bindAs(lead, b))
		}
	}
	for _, f := range q.Filters {
		cond, err := f.SQL(quoteOracle(f.Col.Name), func(d types.Datum) (string, error) {
			v, err := bind(f.Col, d)
			if err != nil {
				return "", err
			}
			return bindAs(f.Col, v), nil
		})
		if err != nil {
			return "", nil, err
		}
		conds = append(conds, cond)
	}
	stmt := "SELECT " + r.SelectList() + " FROM " + t.Info.(relation).quoted()
	if len(conds) != 0 {
		stmt += " WHERE " + strings.Join(conds, " AND ")
	}
	order := make([]string, len(t.Key))
	for i, k := range t.Key {
		order[i] = quoteOracle(t.Columns[k].Name)
	}
	return stmt + " ORDER BY " + strings.Join(order, ", "), args, nil
}

// bindAs converts a key bound as text to the type of its column.
func bindAs(c tablediff.Column, bind string) string {
	switch t := strings.ToUpper(c.Info.(oracleschema.Column).DataType); {
	case t == "RAW":
		return "HEXTORAW(" + bind + ")"
	case t == "DATE":
		return "TO_DATE(" + bind + ", 'YYYY-MM-DD HH24:MI:SS')"
	case strings.HasPrefix(t, "TIMESTAMP"):
		return "TO_TIMESTAMP(" + bind + ", 'YYYY-MM-DD HH24:MI:SS.FF')"
	}
	return bind
}

func (s *targetSession) Read(ctx context.Context, t *tablediff.Table, q tablediff.Query, fn func([]sql.NullString) error) error {
	r, err := s.reader(t)
	if err != nil {
		return err
	}
	stmt, args, err := targetSelect(t, r, q)
	if err != nil {
		return err
	}
	from := strings.TrimPrefix(stmt, "SELECT "+r.SelectList()+" FROM ")
	rr, closeRows, err := r.QueryRows(ctx, s.conn, stmt, from, false, args...)
	if err != nil {
		return oracleError(err, "read "+t.Source)
	}
	defer closeRows()
	for rr.Next() {
		cols, err := r.Scan(rr)
		if err != nil {
			return oracleError(err, "scan "+t.Source)
		}
		values := make([]sql.NullString, len(cols))
		for i, c := range cols {
			value := c.Value
			if c.Raw {
				value = hex.EncodeToString([]byte(value))
			}
			values[i] = sql.NullString{String: value, Valid: !c.Null}
		}
		if err := fn(values); err != nil {
			return err
		}
	}
	return oracleError(rr.Err(), "read "+t.Source)
}

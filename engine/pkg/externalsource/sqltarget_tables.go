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

package externalsource

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// SQLTargetTables is the TableSource of a target that is not MySQL
// compatible, such as PostgreSQL. It reads a target table from its catalog
// and describes it to the Builder as a TiDB table, the carrier of the rows
// in a DMLEvent: a column whose values TiDB holds exactly gets the TiDB type,
// so that the Converter checks values as it does for a TiDB target; any
// other column, such as an interval or an unconstrained numeric, carries its
// value as text, which the target parses itself.
//
// The SQL target sink writes such tables with the target types; see
// sqltarget.Options.CarrierIsTarget.
type SQLTargetTables struct {
	// Validate checks source constraints before target types become row carriers.
	Validate   func(*sqltarget.TargetTable) error
	UTCColumns map[string]map[string]bool
	dialect    sqltarget.Dialect
	db         *sql.DB

	mu     sync.Mutex
	nextID int64
	tables map[string]*TargetTable
}

// NewSQLTargetTables creates a TableSource over a target connection.
func NewSQLTargetTables(d sqltarget.Dialect, db *sql.DB) *SQLTargetTables {
	return &SQLTargetTables{dialect: d, db: db, nextID: 1, tables: make(map[string]*TargetTable)}
}

var _ TableSource = (*SQLTargetTables)(nil)

// Get implements TableSource.
func (s *SQLTargetTables) Get(ctx context.Context, schema, table string) (*TargetTable, error) {
	key := strings.ToLower(schema) + "." + strings.ToLower(table)
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.tables[key]; ok {
		return t, nil
	}
	t, err := s.dialect.LoadTable(ctx, s.db, schema, table)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, errors.ErrExternalSourceTargetTable.GenWithStackByArgs(schema+"."+table,
			"the target table does not exist in "+s.dialect.Name())
	}
	if s.Validate != nil {
		if err := s.Validate(t); err != nil {
			return nil, err
		}
	}
	utc := s.UTCColumns[key]
	info := carrierTableInfo(t, s.nextID, utc)
	target, err := NewTargetTable(t.Schema, info)
	if err != nil {
		return nil, err
	}
	target.Target = t
	target.UTCText = utc
	s.nextID++
	s.tables[key] = target
	return target, nil
}

// Invalidate implements TableSource.
func (s *SQLTargetTables) Invalidate(schema, table string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tables, strings.ToLower(schema)+"."+strings.ToLower(table))
}

// CarrierTableInfo describes a target table as a TiDB table. Generated
// columns are left out, since nothing writes them; the unique keys of the
// target become unique indexes, so that the first one on NOT NULL columns
// is the handle key.
func CarrierTableInfo(t *sqltarget.TargetTable, id int64) *model.TableInfo {
	return carrierTableInfo(t, id, nil)
}

func carrierTableInfo(t *sqltarget.TargetTable, id int64, utc map[string]bool) *model.TableInfo {
	info := &model.TableInfo{
		ID:      id,
		Name:    ast.NewCIStr(t.Name),
		Charset: charset.CharsetUTF8MB4,
		Collate: charset.CollationUTF8MB4,
		State:   model.StatePublic,
	}
	offsets := make(map[int]int, len(t.Columns))
	for i, c := range t.Columns {
		if c.Generated {
			continue
		}
		typ := c.Type
		if utc[strings.ToUpper(c.Name)] {
			typ = ir.Type{Kind: ir.KindString}
		}
		ft := carrierType(typ)
		if !c.Nullable {
			ft.AddFlag(mysql.NotNullFlag)
		}
		offsets[i] = len(info.Columns)
		info.Columns = append(info.Columns, &model.ColumnInfo{
			ID:        int64(len(info.Columns) + 1),
			Name:      ast.NewCIStr(c.Name),
			Offset:    len(info.Columns),
			FieldType: *ft,
			State:     model.StatePublic,
		})
	}
	info.MaxColumnID = int64(len(info.Columns))
	for n, uk := range t.UniqueKeys {
		idx := &model.IndexInfo{
			ID:     int64(n + 1),
			Name:   ast.NewCIStr(fmt.Sprintf("uk_%d", n+1)),
			Unique: true,
			State:  model.StatePublic,
		}
		for _, c := range uk {
			off, ok := offsets[c]
			if !ok {
				idx = nil
				break
			}
			col := info.Columns[off]
			idx.Columns = append(idx.Columns, &model.IndexColumn{Name: col.Name, Offset: off, Length: types.UnspecifiedLength})
		}
		if idx != nil {
			info.Indices = append(info.Indices, idx)
		}
	}
	info.MaxIndexID = int64(len(info.Indices))
	return info
}

// carrierType returns the TiDB type that carries values of a target type.
func carrierType(t ir.Type) *types.FieldType {
	switch t.Kind {
	case ir.KindInt:
		switch {
		case t.Bits <= 16:
			return numberType(mysql.TypeShort, 6, 0)
		case t.Bits <= 32:
			return numberType(mysql.TypeLong, 11, 0)
		default:
			return numberType(mysql.TypeLonglong, 20, 0)
		}
	case ir.KindBool:
		return numberType(mysql.TypeTiny, 1, 0)
	case ir.KindDecimal:
		if t.Precision > 0 && t.Precision <= mysql.MaxDecimalWidth && t.Scale >= 0 &&
			t.Scale <= mysql.MaxDecimalScale && t.Scale <= t.Precision {
			return numberType(mysql.TypeNewDecimal, t.Precision, t.Scale)
		}
	case ir.KindFloat32:
		return numberType(mysql.TypeFloat, 12, types.UnspecifiedLength)
	case ir.KindFloat64:
		return numberType(mysql.TypeDouble, 22, types.UnspecifiedLength)
	case ir.KindString:
		if t.Length > 0 {
			tp := mysql.TypeVarchar
			if t.Fixed && t.Length <= 255 {
				tp = mysql.TypeString
			}
			ft := types.NewFieldType(tp)
			ft.SetFlen(t.Length)
			ft.SetCharset(charset.CharsetUTF8MB4)
			ft.SetCollate(charset.CollationUTF8MB4)
			return ft
		}
	case ir.KindBytes:
		ft := types.NewFieldType(mysql.TypeLongBlob)
		ft.SetFlen(types.UnspecifiedLength)
		ft.SetCharset(charset.CharsetBin)
		ft.SetCollate(charset.CollationBin)
		ft.AddFlag(mysql.BinaryFlag)
		return ft
	case ir.KindDate:
		return types.NewFieldType(mysql.TypeDate)
	case ir.KindBit:
		if t.Length > 0 && t.Length <= 64 {
			ft := numberType(mysql.TypeBit, t.Length, 0)
			ft.AddFlag(mysql.UnsignedFlag)
			return ft
		}
	case ir.KindTimestamp, ir.KindTimestampTZ:
		// An instant is written and read as the wall clock of the session
		// time zone, the time-zone of the sink URI.
		ft := types.NewFieldType(mysql.TypeDatetime)
		ft.SetDecimal(min(t.FracDigits, types.MaxFsp))
		return ft
	}
	// Text that the target parses: time, interval, json, uuid,
	// enum, unconstrained numeric and types TiDB has no name for.
	ft := types.NewFieldType(mysql.TypeLongBlob)
	ft.SetFlen(types.UnspecifiedLength)
	ft.SetCharset(charset.CharsetUTF8MB4)
	ft.SetCollate(charset.CollationUTF8MB4)
	return ft
}

func numberType(tp byte, flen, decimal int) *types.FieldType {
	ft := types.NewFieldType(tp)
	ft.SetFlen(flen)
	ft.SetDecimal(decimal)
	ft.SetCharset(charset.CharsetBin)
	ft.SetCollate(charset.CollationBin)
	ft.AddFlag(mysql.BinaryFlag)
	return ft
}

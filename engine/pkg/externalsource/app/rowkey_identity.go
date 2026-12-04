// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
)

const rowKeyIdentityBatch = 200

type targetRowKeyIdentities struct {
	*externalsource.SQLRowKeyIdentityStore
	db        *sql.DB
	o         *Options
	t         TargetSQL
	target    *externalsource.TargetTable
	rule      *externalsource.ResolvedRule
	object    string
	key       string
	signature string
}

func rowKeyIdentityName(schema, table string) string {
	return strings.ToLower(schema) + "\x00" + strings.ToLower(table)
}

func prepareRowKeyIdentities(ctx context.Context, o *Options, db *sql.DB, mapping *externalsource.MappingConfig,
	router *externalsource.Router, tables externalsource.TableSource,
) error {
	o.rowKeyIdentities = make(map[string]*targetRowKeyIdentities)
	for _, item := range mapping.Tables {
		if item.ExchangeType == nil {
			continue
		}
		rule, ok, err := router.Resolve(item.Source)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		target, err := tables.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		if _, ok := externalsource.RowKeyOffset(target); !ok {
			continue
		}
		name := rowKeyIdentityName(target.Info.TableName.Schema, target.Info.TableName.Table)
		if store := o.rowKeyIdentities[name]; store != nil {
			target.Identities = store
			continue
		}
		store, err := newTargetRowKeyIdentities(o, db, target, rule)
		if err != nil {
			return err
		}
		if err := store.initializeContentKeys(ctx, router, tables); err != nil {
			return err
		}
		target.Identities = store
		o.rowKeyIdentities[name] = store
		o.rowKeyIdentities[rowKeyIdentityName(rule.TargetSchema, rule.TargetTable)] = store
	}
	return nil
}

func newTargetRowKeyIdentities(o *Options, db *sql.DB, target *externalsource.TargetTable,
	rule *externalsource.ResolvedRule,
) (*targetRowKeyIdentities, error) {
	t := o.TargetSQL()
	sum := sha256.Sum256([]byte(o.ApplierName + "\x00" + target.Info.TableName.Schema + "\x00" + target.Info.TableName.Table))
	off, _ := externalsource.RowKeyOffset(target)
	s := &targetRowKeyIdentities{
		db: db, o: o, t: t, target: target, rule: rule,
		object: hex.EncodeToString(sum[:]), key: target.Info.GetColumns()[off].Name.O,
	}
	config := externalsource.RowKeyIdentitySQLConfig{DB: db, SQL: t, TargetTable: s.targetName(), KeyColumn: s.quoteTarget(s.key)}
	signature := sha256.New()
	var length [8]byte
	for i, col := range target.Info.GetColumns() {
		if i == off || col.IsGenerated() || rule.TargetManaged(col.Name.O) {
			continue
		}
		for _, value := range []string{col.Name.O, col.FieldType.String(), col.GetCharset(), col.GetCollate()} {
			binary.BigEndian.PutUint64(length[:], uint64(len(value)))
			signature.Write(length[:])
			signature.Write([]byte(value))
		}
	}
	s.signature = hex.EncodeToString(signature.Sum(nil))
	if rule.ExchangeType.DeletesSoftly() {
		config.DeleteColumn = strings.TrimPrefix(s.marker(), "t.")
		config.DeleteValue = rule.ExchangeType.Values.Delete
	}
	var err error
	s.SQLRowKeyIdentityStore, err = externalsource.NewSQLRowKeyIdentityStore(config)
	return s, err
}

func (s *targetRowKeyIdentities) wrap(err error, operation string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, operation+" row identities of "+s.target.Info.TableName.String())
}

func (s *targetRowKeyIdentities) targetName() string {
	return s.o.target().quote(s.target.Info.TableName.Schema, s.target.Info.TableName.Table)
}

func (s *targetRowKeyIdentities) quoteTarget(name string) string {
	if t, ok := s.o.target().(sqlTarget); ok {
		return t.dialect.QuoteIdent(name)
	}
	return s.t.QuoteName(name)
}

func (s *targetRowKeyIdentities) col(alias, name string) string {
	return alias + "." + s.t.QuoteName(name)
}

func (s *targetRowKeyIdentities) targetCol(name string) string {
	return "t." + s.quoteTarget(name)
}

func (s *targetRowKeyIdentities) marker() string {
	off, _ := s.target.ColumnOffset(strings.ToUpper(strings.TrimSpace(s.rule.ExchangeType.Column)))
	return s.targetCol(s.target.Info.GetColumns()[off].Name.O)
}

func rowKeyTargetColumn(col *model.ColumnInfo, value any, mysqlTarget bool) (externalsource.Column, error) {
	out := externalsource.Column{Name: col.Name.O, Raw: true, Bits: col.GetType() == mysql.TypeBit, Null: value == nil}
	if value == nil {
		return out, nil
	}
	switch v := value.(type) {
	case []byte:
		out.Value = string(v)
	case string:
		out.Value = v
	case time.Time:
		if col.GetType() == mysql.TypeDate {
			out.Value = v.Format("2006-01-02")
		} else {
			out.Value = v.Format("2006-01-02 15:04:05.999999999")
		}
	case bool:
		out.Value = "0"
		if v {
			out.Value = "1"
		}
	case float64:
		bits := 64
		if col.GetType() == mysql.TypeFloat {
			bits = 32
		}
		out.Value = strconv.FormatFloat(v, 'g', -1, bits)
	default:
		out.Value = fmt.Sprint(value)
	}
	if !mysqlTarget && col.GetType() == mysql.TypeBit {
		n, err := strconv.ParseUint(out.Value, 2, 64)
		if err != nil {
			return out, errors.WrapError(errors.ErrExternalSourceConvertValue, err, "read target BIT column "+col.Name.O)
		}
		var bytes [8]byte
		binary.BigEndian.PutUint64(bytes[:], n)
		out.Value = string(bytes[:])
	}
	return out, nil
}

func (o *Options) RowKeyReadTable(schema, table string) string {
	store := o.rowKeyIdentities[rowKeyIdentityName(schema, table)]
	if store == nil {
		return o.TargetSQL().Quote(schema, table)
	}
	return store.ReadTable()
}

type identityTableSource struct {
	o      *Options
	source externalsource.TableSource
}

func (s *identityTableSource) Get(ctx context.Context, schema, table string) (*externalsource.TargetTable, error) {
	target, err := s.source.Get(ctx, schema, table)
	if err != nil {
		return nil, err
	}
	if identity := s.o.rowKeyIdentities[rowKeyIdentityName(schema, table)]; identity != nil {
		target.Identities = identity
	}
	return target, nil
}

func (s *identityTableSource) Invalidate(schema, table string) {
	s.source.Invalidate(schema, table)
}

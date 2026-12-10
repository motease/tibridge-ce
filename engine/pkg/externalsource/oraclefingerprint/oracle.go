// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oraclefingerprint

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
)

type object struct {
	Source     string
	Owner      string
	Name       string
	Columns    []oracleschema.Column
	Keys       []int
	DDL        string
	Algorithm  hashAlgorithm
	ContentKey bool
	reader     *oraclelogminer.RowReader
	keyReader  *oraclelogminer.RowReader
	hash       string
}

func quote(s string) string    { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func (o *object) name() string { return quote(o.Owner) + "." + quote(o.Name) }

func sourceError(err error) error {
	if err == nil {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "Oracle fingerprint read")
}

func connect(ctx context.Context, db *sql.DB, pdb string) (*sql.Conn, error) {
	c, err := db.Conn(ctx)
	if err != nil {
		return nil, sourceError(err)
	}
	statements := []string{
		"ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'",
		"ALTER SESSION SET NLS_CALENDAR = 'GREGORIAN'",
		"ALTER SESSION SET TIME_ZONE = '+00:00'",
		"ALTER SESSION SET NLS_COMP = BINARY",
		"ALTER SESSION SET NLS_SORT = BINARY",
	}
	if pdb != "" {
		statements = append([]string{"ALTER SESSION SET CONTAINER = " + quote(pdb)}, statements...)
	}
	for _, stmt := range statements {
		if _, err := c.ExecContext(ctx, stmt); err != nil {
			c.Close()
			return nil, sourceError(err)
		}
	}
	return c, nil
}

func keyOperand(c oracleschema.Column, n int) (string, error) {
	p := ":" + strconv.Itoa(n)
	switch t := strings.ToUpper(c.DataType); {
	case t == "NUMBER" || t == "FLOAT":
		return "TO_NUMBER(" + p + ")", nil
	case t == "VARCHAR2" || t == "NVARCHAR2":
		return p, nil
	case t == "CHAR":
		return fmt.Sprintf("CAST(%s AS CHAR(%d CHAR))", p, c.CharLength), nil
	case t == "NCHAR":
		return fmt.Sprintf("CAST(%s AS NCHAR(%d))", p, c.CharLength), nil
	case t == "RAW":
		return "HEXTORAW(" + p + ")", nil
	case t == "DATE":
		return "TO_DATE(" + p + ", 'YYYY-MM-DD HH24:MI:SS')", nil
	case strings.HasPrefix(t, "TIMESTAMP") && !strings.Contains(t, "TIME ZONE"):
		return "TO_TIMESTAMP(" + p + ", 'YYYY-MM-DD HH24:MI:SS.FF9')", nil
	default:
		return "", invalid("unsupported fingerprint key type " + c.DataType)
	}
}

// ValidateMapping checks repair capabilities without opening either database.
// Admission and execution must enforce the same key and conversion rules.
func ValidateMapping(mapping *externalsource.MappingConfig) error {
	if mapping.BinaryEncoding != "" && mapping.BinaryEncoding != externalsource.BinaryHex ||
		mapping.SchemaDrift != "" && mapping.SchemaDrift != externalsource.SchemaDriftBlock || !mapping.ExactNumbersOr(true) || mapping.RoundNumbers {
		return invalid("fingerprint sync requires hex binary encoding, block schema drift and exact numbers without rounding")
	}
	if mapping.AutoMap || len(mapping.Tables) == 0 {
		return invalid("fingerprint sync requires explicit nonempty mappings")
	}
	for _, rule := range mapping.Tables {
		if rule.ExchangeType != nil || len(rule.IgnoreTargetColumns) != 0 && !externalsource.IsRowKey(rule.Key) {
			return invalid("fingerprint sync requires keys without exchange; target-owned columns require content row identity: " + rule.Source)
		}
	}
	return nil
}

func describe(ctx context.Context, conn *sql.Conn, mapping *externalsource.MappingConfig, algorithm hashAlgorithm) ([]*object, error) {
	if err := ValidateMapping(mapping); err != nil {
		return nil, err
	}
	var out []*object
	for _, rule := range mapping.Tables {
		owner, name, err := oraclelogminer.SplitTable(rule.Source)
		if err != nil {
			return nil, err
		}
		cols, keys, err := oracleschema.Describe(ctx, conn, owner, name)
		if err != nil {
			return nil, sourceError(err)
		}
		if len(rule.Key) != 0 {
			keys = rule.Key
		}
		o := &object{Source: rule.Source, Owner: owner, Name: name, Algorithm: algorithm, ContentKey: externalsource.IsRowKey(rule.Key)}
		if o.ContentKey {
			if !algorithm.portable() {
				return nil, invalid("content row identity requires SCN fingerprint repair")
			}
			keys = nil
		}
		var names, types, keyNames, keyTypes []string
		for _, c := range cols {
			if o.ContentKey && strings.EqualFold(c.Name, externalsource.RowKeyColumn) {
				return nil, invalid("source column conflicts with synthetic row identity: " + rule.Source)
			}
			ignored := false
			for _, n := range rule.IgnoreColumns {
				ignored = ignored || strings.EqualFold(n, c.Name)
			}
			if ignored {
				continue
			}
			o.Columns = append(o.Columns, c)
			names, types = append(names, c.Name), append(types, c.DataType)
		}
		for _, key := range keys {
			index := -1
			for i, c := range o.Columns {
				if strings.EqualFold(c.Name, key) {
					index = i
				}
			}
			if index < 0 {
				return nil, invalid("fingerprint key is missing or ignored: " + rule.Source + "." + key)
			}
			for _, prev := range o.Keys {
				if prev == index {
					return nil, invalid("duplicate fingerprint key column: " + key)
				}
			}
			if _, err := keyOperand(o.Columns[index], 1); err != nil {
				return nil, err
			}
			o.Keys = append(o.Keys, index)
			keyNames, keyTypes = append(keyNames, names[index]), append(keyTypes, types[index])
		}
		if len(o.Keys) == 0 && !o.ContentKey {
			return nil, invalid("fingerprint sync needs a primary/unique key or explicit mapping key: " + rule.Source)
		}
		if o.hash, err = hashExpression(o.Columns, algorithm); err != nil {
			return nil, err
		}
		if o.reader, err = oraclelogminer.NewRowReader(names, types, 0); err != nil {
			return nil, sourceError(err)
		}
		if !o.ContentKey {
			if o.keyReader, err = oraclelogminer.NewRowReader(keyNames, keyTypes, 0); err != nil {
				return nil, sourceError(err)
			}
		}
		if err := conn.QueryRowContext(ctx, "SELECT TO_CHAR(LAST_DDL_TIME, 'YYYY-MM-DD HH24:MI:SS') FROM ALL_OBJECTS WHERE OWNER = :1 AND OBJECT_NAME = :2 AND OBJECT_TYPE IN ('TABLE', 'VIEW')", owner, name).Scan(&o.DDL); err != nil {
			return nil, sourceError(err)
		}
		out = append(out, o)
	}
	return out, nil
}

func layoutIdentity(objects []*object, identity string) string {
	raw, _ := json.Marshal(struct {
		Version  int
		Identity string
		Objects  []*object
	}{1, identity, objects})
	d := sha256.Sum256(raw)
	return hex.EncodeToString(d[:])
}

func validHash(hash string, algorithm hashAlgorithm) bool {
	_, err := hex.DecodeString(hash)
	return len(hash) == algorithm.hexLength() && err == nil
}

func (o *object) scan(ctx context.Context, conn *sql.Conn, scn uint64, batch int, emit func([]record) error) error {
	query := "SELECT " + o.keyReader.SelectList() + ", " + o.hash + " FROM " + o.name() + " AS OF SCN :1"
	rows, err := conn.QueryContext(ctx, query, scn)
	if err != nil {
		return sourceError(err)
	}
	defer rows.Close()
	var records []record
	for rows.Next() {
		var hash string
		key, err := o.keyReader.Scan(rows, &hash)
		if err != nil {
			return sourceError(err)
		}
		if !validHash(hash, o.Algorithm) {
			return invalid("Oracle returned an invalid fingerprint")
		}
		for i := range key {
			if o.Algorithm.portable() && !key[i].Null {
				key[i].Value, err = portableValue(key[i].Value, o.Columns[o.Keys[i]])
				if err != nil {
					return err
				}
			}
			key[i].Key = true
			markText(&key[i], o.Columns[o.Keys[i]].DataType)
		}
		records = append(records, record{Source: o.Source, Key: key, Hash: hash})
		if len(records) == batch {
			if err := emit(records); err != nil {
				return err
			}
			records = nil
		}
	}
	if err := rows.Err(); err != nil {
		return sourceError(err)
	}
	if len(records) != 0 {
		return emit(records)
	}
	return nil
}

// fetch reads only changed keys at exactly the scan SCN. It rechecks the
// fingerprint and one-to-one identity: nondeterministic results fail closed.
func (o *object) fetch(ctx context.Context, conn *sql.Conn, scn uint64, records []record) ([]externalsource.RowChange, error) {
	if len(records) == 0 {
		return nil, nil
	}
	args := []any{scn}
	var predicates []string
	wanted := make(map[string]string, len(records))
	for _, r := range records {
		var terms []string
		for i, k := range r.Key {
			args = append(args, k.Value)
			op, err := keyOperand(o.Columns[o.Keys[i]], len(args))
			if err != nil {
				return nil, err
			}
			terms = append(terms, quote(k.Name)+" = "+op)
		}
		predicates = append(predicates, "("+strings.Join(terms, " AND ")+")")
		wanted[string(recordKey(r))] = r.Hash
	}
	from := o.name() + " AS OF SCN :1 WHERE " + strings.Join(predicates, " OR ")
	query := "SELECT " + o.reader.SelectList() + ", " + o.hash + " FROM " + from
	rows, closeRows, err := o.reader.QueryRows(ctx, conn, query, from, true, args...)
	if err != nil {
		return nil, sourceError(err)
	}
	defer closeRows()
	var out []externalsource.RowChange
	for rows.Next() {
		var hash string
		cols, err := o.reader.Scan(rows, &hash)
		if err != nil {
			return nil, sourceError(err)
		}
		var key []externalsource.Column
		for i := range cols {
			markText(&cols[i], o.Columns[i].DataType)
		}
		if o.Algorithm.portable() {
			portable, err := portableHash(o.Columns, cols, o.Algorithm)
			if err != nil {
				return nil, err
			}
			if portable != hash {
				return nil, invalid("fingerprint repair source value has no exact target representation: " + o.Source)
			}
		}
		for _, k := range o.Keys {
			if o.Algorithm.portable() && !cols[k].Null {
				cols[k].Value, err = portableValue(cols[k].Value, o.Columns[k])
				if err != nil {
					return nil, err
				}
			}
			cols[k].Key = true
			key = append(key, cols[k])
		}
		id := string(recordKey(record{Source: o.Source, Key: key}))
		if expected, ok := wanted[id]; !ok || expected != hash {
			return nil, invalid("fingerprint reread changed or duplicated a key at the fixed SCN: " + o.Source)
		}
		delete(wanted, id)
		out = append(out, externalsource.RowChange{SourceTable: o.Source, Op: externalsource.OpInsert, After: cols, Upsert: true})
	}
	if err := rows.Err(); err != nil {
		return nil, sourceError(err)
	}
	if len(wanted) != 0 {
		return nil, invalid("fingerprint reread lost a key at the fixed SCN: " + o.Source)
	}
	return out, nil
}

// Character values are literal bytes when mapped to VARBINARY. Only Oracle
// RAW values use the hex transport encoding understood by the converter.
func markText(c *externalsource.Column, typ string) {
	switch strings.ToUpper(typ) {
	case "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR":
		c.Raw = true
	}
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TenSafe modified this file for TiBridge Community Edition.

package oraclebidir

import (
	"encoding/json"
	"strings"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/sijms/go-ora/v2/network"
)

// Conflict describes a failed business operation, not a successful origin marker.
// Images and keys are hashed; driver messages and raw business values are omitted.
type Conflict struct {
	Kind         string
	Table        string
	Row          int
	KeyHash      string
	ExpectedHash string
	ObservedHash string `json:",omitempty"`
	ObservedAt   string `json:",omitempty"`
	Observation  string `json:",omitempty"`
}

func (c *Conflict) Error() string { return "bidirectional conflict: " + c.Kind + " at " + c.Table }
func (c *Conflict) Unwrap() error { return feed(c.Error()) }

func uniqueViolation(err error) bool {
	var ora *network.OracleError
	var my *dmysql.MySQLError
	return errors.As(err, &ora) && ora.ErrCode == 1 ||
		errors.As(err, &my) && my.Number == 1062 ||
		strings.HasPrefix(strings.TrimSpace(err.Error()), "ORA-00001:")
}

func rowConflict(kind string, index int, row externalsource.RowChange) *Conflict {
	if row.Op == externalsource.OpInsert {
		kind = "insert conflict: " + kind
	}
	image := row.Before
	if row.Op == externalsource.OpInsert {
		image = row.After
	}
	c := &Conflict{Kind: kind, Table: row.SourceTable, Row: index}
	var keys []externalsource.Column
	for _, col := range image {
		if col.Key {
			keys = append(keys, col)
		}
	}
	c.KeyHash = imageHash(keys)
	c.ExpectedHash = imageHash(image)
	return c
}

func imageHash(cols []externalsource.Column) string {
	b, _ := json.Marshal(canonicalColumns(cols))
	return sum(string(b))
}

func (w *Writer) rowPlan(spec TableSpec, row externalsource.RowChange) (statement, error) {
	return planScalar(spec, row, w.mysql)
}

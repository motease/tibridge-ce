// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// postgresRowKeyDDL adds the byte-order lookup index to newly created content
// key targets. Their ordinary primary key may use the database's locale, which
// cannot serve the COLLATE "C" hash ranges used by targetRowKeys. Keep this
// external-source convention out of the general SQL sink and source columns.
type postgresRowKeyDDL struct{ sqltarget.Dialect }

func (d postgresRowKeyDDL) SchemaChangeSQL(change ir.SchemaChange) []string {
	statements := d.Dialect.SchemaChangeSQL(change)
	if change.Kind != ir.CreateTable {
		return statements
	}
	for _, index := range change.Indexes {
		if !index.Primary || len(index.Columns) != 1 || !strings.EqualFold(index.Columns[0], externalsource.RowKeyColumn) {
			continue
		}
		for _, column := range change.Columns {
			if column.Name != index.Columns[0] || column.Type.Kind != ir.KindString {
				continue
			}
			// PostgreSQL index names share their schema's namespace. Use a
			// fixed-length table-derived name even for long target names.
			sum := sha256.Sum256([]byte(change.Schema + "\x00" + change.Table))
			name := fmt.Sprintf("_cdc_row_key_c_%x", sum[:12])
			return append(statements, "CREATE INDEX "+d.QuoteIdent(name)+" ON "+
				d.QuoteIdent(change.Schema)+"."+d.QuoteIdent(change.Table)+
				" ("+d.QuoteIdent(column.Name)+` COLLATE "C")`)
		}
	}
	return statements
}

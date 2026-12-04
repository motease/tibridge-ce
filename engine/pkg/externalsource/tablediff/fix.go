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

package tablediff

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ir"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
)

// literal renders a value of a target column as a MySQL literal. Strings
// are escaped with backslashes, so the fix file needs a session without
// NO_BACKSLASH_ESCAPES; binary values are hex literals.
func literal(col *model.ColumnInfo, d types.Datum) (string, error) {
	switch d.Kind() {
	case types.KindNull:
		return "NULL", nil
	case types.KindInt64:
		return strconv.FormatInt(d.GetInt64(), 10), nil
	case types.KindUint64:
		return strconv.FormatUint(d.GetUint64(), 10), nil
	case types.KindFloat32:
		// The double of a float reads back as that float; its shortest text
		// can read as a double above the largest float, which TiDB rejects.
		return strconv.FormatFloat(float64(d.GetFloat32()), 'g', -1, 64), nil
	case types.KindFloat64:
		return strconv.FormatFloat(d.GetFloat64(), 'g', -1, 64), nil
	case types.KindMysqlDecimal:
		return d.GetMysqlDecimal().String(), nil
	case types.KindBinaryLiteral, types.KindMysqlBit:
		return "x'" + hex.EncodeToString(d.GetBinaryLiteral()) + "'", nil
	case types.KindString, types.KindBytes:
		if col.GetCharset() == charset.CharsetBin {
			return "x'" + hex.EncodeToString(d.GetBytes()) + "'", nil
		}
		return quoteString(d.GetString()), nil
	}
	s, err := d.ToString()
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceDiff, err, "format column "+col.Name.O)
	}
	return quoteString(s), nil
}

func quoteString(s string) string {
	return "'" + sqlescape.EscapeString(s) + "'"
}

// value renders a value of the column i for a fix file or a repair log. The
// content of a large object, unless asked for, is left out: redacted reports
// that it shows only its size and SHA-256.
func (t *table) value(i int, d types.Datum) (lit string, redacted bool, err error) {
	c := t.cols[i]
	if t.is(targetOracle) && c.pg != nil && c.pg.Type.Kind == ir.KindBytes && !d.IsNull() &&
		len(d.GetBytes()) > oracleRawBytes {
		// no literal holds it; --fix writes it
		b := d.GetBytes()
		return fmt.Sprintf("/* large object of %d bytes, SHA-256 %x */", len(b), sha256.Sum256(b)), true, nil
	}
	if !c.source.LargeObject || t.lobValues || d.IsNull() {
		lit, err = t.literal(c, d)
		return lit, false, err
	}
	b := d.GetBytes()
	return fmt.Sprintf("/* large object of %d bytes, SHA-256 %x */", len(b), sha256.Sum256(b)), true, nil
}

// replaceSQL writes a source row into the target table; redacted reports
// that the contents of large objects are left out of it.
func (t *table) replaceSQL(row []types.Datum, operation ...kind) (stmt string, redacted bool, err error) {
	names := make([]string, len(t.cols))
	values := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = t.quote(c.target.Name.O)
		lit, r, err := t.value(i, row[i])
		if err != nil {
			return "", false, err
		}
		values[i], redacted = lit, redacted || r
	}
	if t.exchange != nil {
		label := t.exchange.Values.Insert
		if len(operation) > 0 && operation[0] == changed {
			label = t.exchange.Values.Update
		}
		names, values = append(names, t.quote(t.exchange.Column)), append(values, t.exchangeLiteral(label))
	}
	return t.upsertSQL(names, values), redacted, nil
}

// deleteSQL deletes the target row of a key.
func (t *table) deleteSQL(key []types.Datum) (string, error) {
	conds := make([]string, len(t.keys))
	for i, k := range t.keys {
		lit, err := t.literal(t.cols[k], key[i])
		if err != nil {
			return "", err
		}
		conds[i] = t.quote(t.cols[k].target.Name.O) + " = " + lit
	}
	prefix := "DELETE FROM " + t.targetName()
	if t.exchange.DeletesSoftly() {
		prefix = "UPDATE " + t.targetName() + " SET " + t.quote(t.exchange.Column) + " = " + t.exchangeLiteral(t.exchange.Values.Delete)
	}
	return prefix + " WHERE " + strings.Join(conds, " AND "), nil
}

// tidbValues lists the target values of a changed row that differ from the
// source.
func (t *table) tidbValues(d *difference) (string, error) {
	var parts []string
	for i, c := range t.cols {
		cmp, err := compareDatums(&d.source[i], &d.tidb[i])
		if err != nil {
			return "", err
		}
		if cmp == 0 {
			continue
		}
		lit, _, err := t.value(i, d.tidb[i])
		if err != nil {
			return "", err
		}
		parts = append(parts, t.quote(c.target.Name.O)+" = "+lit)
	}
	return strings.Join(parts, ", "), nil
}

// fixSQL returns the file of statements that make the target rows of diffs
// equal to the source; tool names the command that wrote it.
func (t *table) fixSQL(diffs []*difference, tool, timeZone string) (string, error) {
	missingRows, extraRows, changedRows := count(diffs)
	var sb strings.Builder
	fmt.Fprintf(&sb, "-- %s: makes %s equal to %s %s\n", tool, t.targetName(), t.sourceName, t.source)
	fmt.Fprintf(&sb, "-- %d rows missing in %s, %d rows only in %s, %d rows different\n",
		missingRows, t.targetLabel(), extraRows, t.targetLabel(), changedRows)
	fmt.Fprintf(&sb, "-- %s may change these rows again: apply this file while the applier is\n", t.sourceName)
	fmt.Fprintf(&sb, "-- stopped or the rows are idle, then run %s again.\n", tool)
	t.writeSession(&sb, timeZone)
	if err := t.statements(&sb, diffs); err != nil {
		return "", err
	}
	return sb.String(), nil
}

// repairLogHeader heads the log of the statements that a repair ran.
func (t *table) repairLogHeader(tool string, start time.Time, timeZone string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "-- %s --fix: statements run on %s to make it equal to %s %s\n", tool, t.targetName(), t.sourceName, t.source)
	fmt.Fprintf(&sb, "-- started %s\n", start.Format(time.RFC3339))
	t.writeSession(&sb, timeZone)
	return sb.String()
}

func writeSession(sb *strings.Builder, timeZone string) {
	sb.WriteString("SET NAMES utf8mb4;\n")
	fmt.Fprintf(sb, "SET time_zone = %s;\n", quoteString(timeZone))
}

// statements writes one statement per difference: REPLACE with the source
// values for rows that are missing or different, the latter preceded by the
// target values that differ, and DELETE for rows that only TiDB has. A
// REPLACE whose large objects are left out is written commented out.
func (t *table) statements(sb *strings.Builder, diffs []*difference) error {
	for _, d := range diffs {
		var (
			stmt     string
			redacted bool
			err      error
		)
		switch d.kind {
		case missing:
			stmt, redacted, err = t.replaceSQL(d.source, d.kind)
		case changed:
			var old string
			if old, err = t.tidbValues(d); err == nil {
				fmt.Fprintf(sb, "-- %s has %s\n", t.targetLabel(), old)
				stmt, redacted, err = t.replaceSQL(d.source, d.kind)
			}
		case extra:
			stmt, err = t.deleteSQL(d.key)
		}
		if err != nil {
			return err
		}
		if redacted {
			sb.WriteString("-- large objects left out (--include-lob-values writes them; --fix repairs the row): ")
		}
		sb.WriteString(stmt)
		sb.WriteString(";\n")
	}
	return nil
}

// fixFileName names the fix file of a target table.
func fixFileName(schema, table string) string {
	return cleanName(schema) + "." + cleanName(table) + ".sql"
}

// repairLogName names the log of the repairs of a target table by one run.
func repairLogName(schema, table string, start time.Time) string {
	return cleanName(schema) + "." + cleanName(table) + ".repair-" + start.Format("20060102-150405") + ".sql"
}

// cleanName keeps a name from reaching outside the output directory.
func cleanName(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '_' || r == '-' || unicode.IsLetter(r) || unicode.IsDigit(r) {
			return r
		}
		return '_'
	}, s)
}

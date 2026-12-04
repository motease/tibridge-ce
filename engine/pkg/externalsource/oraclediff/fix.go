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

package oraclediff

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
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

// value renders a value of the column i for a fix file or a repair log. A LOB
// value, unless asked for, is left out: redacted reports that it shows only its
// size and SHA-256.
func (t *table) value(i int, d types.Datum) (lit string, redacted bool, err error) {
	c := t.cols[i]
	if !c.lob || t.lobValues || d.IsNull() {
		lit, err = literal(c.target, d)
		return lit, false, err
	}
	kind := "CLOB"
	if c.target.GetCharset() == charset.CharsetBin {
		kind = "BLOB"
	}
	b := d.GetBytes()
	return fmt.Sprintf("/* %s of %d bytes, SHA-256 %x */", kind, len(b), sha256.Sum256(b)), true, nil
}

// replaceSQL writes an Oracle row into the target table; redacted reports
// that LOB values are left out of it.
func (t *table) replaceSQL(row []types.Datum, operation ...kind) (stmt string, redacted bool, err error) {
	names := make([]string, len(t.cols))
	values := make([]string, len(t.cols))
	for i, c := range t.cols {
		names[i] = common.QuoteName(c.target.Name.O)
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
		names, values = append(names, common.QuoteName(t.exchange.Column)), append(values, t.exchangeLiteral(label))
	}
	return t.upsertSQL(names, values), redacted, nil
}

// deleteSQL deletes the target row of a key.
func (t *table) deleteSQL(key []types.Datum) (string, error) {
	conds := make([]string, len(t.keys))
	for i, k := range t.keys {
		lit, err := literal(t.cols[k].target, key[i])
		if err != nil {
			return "", err
		}
		conds[i] = common.QuoteName(t.cols[k].target.Name.O) + " = " + lit
	}
	prefix := "DELETE FROM " + t.targetName()
	if t.exchange.DeletesSoftly() {
		prefix = "UPDATE " + t.targetName() + " SET " + common.QuoteName(t.exchange.Column) + " = " + t.exchangeLiteral(t.exchange.Values.Delete)
	}
	return prefix + " WHERE " + strings.Join(conds, " AND "), nil
}

// tidbValues lists the target values of a changed row that differ from
// Oracle.
func (t *table) tidbValues(d *difference) (string, error) {
	var parts []string
	for i, c := range t.cols {
		cmp, err := compareDatums(&d.oracle[i], &d.tidb[i])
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
		parts = append(parts, common.QuoteName(c.target.Name.O)+" = "+lit)
	}
	return strings.Join(parts, ", "), nil
}

// fixSQL returns the file of statements that make the target rows of diffs
// equal to Oracle.
func (t *table) fixSQL(diffs []*difference, timeZone string) (string, error) {
	missingRows, extraRows, changedRows := count(diffs)
	var sb strings.Builder
	if t.copies != "" {
		fmt.Fprintf(&sb, "-- oracle-diff: makes %s equal to %s as the datafile copies of %s hold it\n", t.targetName(), t.source, t.copies)
	} else {
		fmt.Fprintf(&sb, "-- oracle-diff: makes %s equal to Oracle %s\n", t.targetName(), t.source)
	}
	fmt.Fprintf(&sb, "-- %d rows missing in TiDB, %d rows only in TiDB, %d rows different\n",
		missingRows, extraRows, changedRows)
	lossy := 0
	for _, d := range diffs {
		if t.lossyRow(d.oracle) {
			lossy++
		}
	}
	if lossy > 0 {
		fmt.Fprintf(&sb, "-- %d of them hold Oracle values that their target columns cannot hold exactly:\n", lossy)
		sb.WriteString("-- they are listed without statements, no repair makes them equal.\n")
	}
	if t.copies != "" {
		sb.WriteString("-- The copies hold the table as of their export: apply this file, then compare\n")
		sb.WriteString("-- with --datafile-dir again.\n")
	} else {
		sb.WriteString("-- Oracle may change these rows again: apply this file while the applier is\n")
		sb.WriteString("-- stopped or the rows are idle, then run oracle-diff again.\n")
	}
	writeSession(&sb, timeZone)
	if err := t.statements(&sb, diffs); err != nil {
		return "", err
	}
	return sb.String(), nil
}

// repairLogHeader heads the log of the statements that a repair ran.
func (t *table) repairLogHeader(start time.Time, timeZone string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "-- oracle-diff --fix: statements run on %s to make it equal to Oracle %s\n", t.targetName(), t.source)
	fmt.Fprintf(&sb, "-- started %s\n", start.Format(time.RFC3339))
	writeSession(&sb, timeZone)
	return sb.String()
}

func writeSession(sb *strings.Builder, timeZone string) {
	sb.WriteString("SET NAMES utf8mb4;\n")
	fmt.Fprintf(sb, "SET time_zone = %s;\n", quoteString(timeZone))
}

// statements writes one statement per difference: REPLACE with the Oracle
// values for rows that are missing or different, the latter preceded by the
// target values that differ, and DELETE for rows that only TiDB has. A REPLACE
// whose LOB values are left out is written commented out. A row whose Oracle
// values its target columns cannot hold exactly gets a comment instead, which
// names them, their Oracle types and the target values.
func (t *table) statements(sb *strings.Builder, diffs []*difference) error {
	for _, d := range diffs {
		var (
			stmt     string
			redacted bool
			err      error
		)
		if t.lossyRow(d.oracle) {
			if err := t.lossyComment(sb, d); err != nil {
				return err
			}
			continue
		}
		switch d.kind {
		case missing:
			stmt, redacted, err = t.replaceSQL(d.oracle, d.kind)
		case changed:
			var old string
			if old, err = t.tidbValues(d); err == nil {
				fmt.Fprintf(sb, "-- TiDB has %s\n", old)
				stmt, redacted, err = t.replaceSQL(d.oracle, d.kind)
			}
		case extra:
			stmt, err = t.deleteSQL(d.key)
		}
		if err != nil {
			return err
		}
		if redacted {
			if t.copies != "" {
				sb.WriteString("-- LOB values left out (--include-lob-values writes them): ")
			} else {
				sb.WriteString("-- LOB values left out (--include-lob-values writes them; --fix repairs the row): ")
			}
		}
		sb.WriteString(stmt)
		sb.WriteString(";\n")
	}
	return nil
}

// lossyComment describes a row whose Oracle values its target columns cannot
// hold exactly: for each such column its Oracle type and value, its target
// type, and the target value when TiDB has the row.
func (t *table) lossyComment(sb *strings.Builder, d *difference) error {
	fmt.Fprintf(sb, "-- not repaired: the target cannot hold the Oracle values of key %s exactly\n", t.formatKey(d.key))
	for i, c := range t.cols {
		text, ok := t.lossy(d.oracle, i)
		if !ok {
			continue
		}
		target := "no row"
		if d.tidb != nil {
			lit, _, err := t.value(i, d.tidb[i])
			if err != nil {
				return err
			}
			target = lit
		}
		fmt.Fprintf(sb, "--   %s: Oracle %s %s; TiDB %s %s\n",
			common.QuoteName(c.target.Name.O), c.oracleType, text, c.target.FieldType.String(), target)
	}
	if d.tidb != nil {
		old, err := t.tidbValues(d)
		if err != nil {
			return err
		}
		if old != "" {
			fmt.Fprintf(sb, "--   TiDB also has %s\n", old)
		}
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

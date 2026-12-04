// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

const oracleAttributeColumns = `SELECT c.column_name,t.comments,k.comments,c.data_default
FROM all_tab_cols c LEFT JOIN all_tab_comments t ON t.owner=c.owner AND t.table_name=c.table_name
LEFT JOIN all_col_comments k ON k.owner=c.owner AND k.table_name=c.table_name AND k.column_name=c.column_name
WHERE c.owner=:1 AND c.table_name=:2 AND c.hidden_column='NO' AND c.virtual_column='NO' ORDER BY c.column_id`

// Trigger bodies are LONG. Read them on the source session and require the
// whole PL/SQL block to describe a null-only assignment from one sequence.
const oraIdent = `(?:"(?:[^"]|"")+"|[A-Za-z][A-Za-z0-9_$#]*)`
const oraSeq = `(` + oraIdent + `(?:\s*\.\s*` + oraIdent + `)?)\s*\.\s*NEXTVAL`
const oraNew = `:NEW\s*\.\s*(` + oraIdent + `)`

var (
	oraIf              = regexp.MustCompile(`(?is)^BEGIN\s+IF\s+` + oraNew + `\s+IS\s+NULL\s+THEN\s+(.+?)\s+END\s+IF\s*;\s*END\s*;?$`)
	oraWhen            = regexp.MustCompile(`(?is)^\s*\(?\s*NEW\s*\.\s*(` + oraIdent + `)\s+IS\s+NULL\s*\)?\s*$`)
	oraBlock           = regexp.MustCompile(`(?is)^BEGIN\s+(.+?)\s*END\s*;?$`)
	oraAssign          = regexp.MustCompile(`(?is)^` + oraNew + `\s*:=\s*` + oraSeq + `\s*;\s*$`)
	oraSelect          = regexp.MustCompile(`(?is)^SELECT\s+` + oraSeq + `\s+INTO\s+` + oraNew + `\s+FROM\s+(?:SYS\.)?DUAL\s*;\s*$`)
	oraPart            = regexp.MustCompile(oraIdent)
	oraIdentityDefault = regexp.MustCompile(`(?i)^\s*` + oraSeq + `\s*$`)
)

func oracleIdent(name string) string {
	if strings.HasPrefix(name, "\"") {
		return strings.ReplaceAll(name[1:len(name)-1], "\"\"", "\"")
	}
	return strings.ToUpper(name)
}

func oracleTriggerGenerator(when, body string) (col, owner, sequence string, ok bool) {
	body = strings.TrimSpace(body)
	var guard, stmt string
	if strings.TrimSpace(when) == "" {
		m := oraIf.FindStringSubmatch(body)
		if m == nil {
			return
		}
		guard, stmt = oracleIdent(m[1]), m[2]
	} else {
		w := oraWhen.FindStringSubmatch(when)
		b := oraBlock.FindStringSubmatch(body)
		if w == nil || b == nil {
			return
		}
		guard, stmt = oracleIdent(w[1]), b[1]
	}
	var seq string
	if m := oraAssign.FindStringSubmatch(stmt); m != nil {
		col, seq = oracleIdent(m[1]), m[2]
	} else if m := oraSelect.FindStringSubmatch(stmt); m != nil {
		col, seq = oracleIdent(m[2]), m[1]
	} else {
		return
	}
	parts := oraPart.FindAllString(seq, -1)
	if len(parts) == 2 {
		owner = oracleIdent(parts[0])
	}
	sequence = oracleIdent(parts[len(parts)-1])
	ok = col == guard
	return
}

func oracleGeneratorBounds(g *Generator, minVal, maxVal string) {
	lo, hi := "1", "9999999999999999999999999999"
	if strings.HasPrefix(g.Increment, "-") {
		lo, hi = "-999999999999999999999999999", "-1"
	}
	if minVal != lo {
		g.Min = minVal
	}
	if maxVal != hi {
		g.Max = maxVal
	}
}

func ReadOracleAttributes(ctx context.Context, conn *sql.Conn, owner, table string, major int, include func(string) bool) (Attributes, error) {
	a := Attributes{Columns: map[string]ColumnAttributes{}}
	query := oracleAttributeColumns
	if major >= 12 {
		query = strings.Replace(query, "c.data_default", "c.default_on_null,c.data_default", 1)
	}
	rows, err := conn.QueryContext(ctx, query, owner, table)
	if err != nil {
		return a, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var tbl, comment, def sql.NullString
		var onNull sql.NullString
		dest := []any{&name, &tbl, &comment}
		if major >= 12 {
			dest = append(dest, &onNull)
		}
		if err := rows.Scan(append(dest, &def)...); err != nil {
			return a, err
		}
		a.Comment = tbl.String
		if !include(name) {
			continue
		}
		col := ColumnAttributes{Comment: comment.String, DefaultOnNull: onNull.String == "YES"}
		if def.Valid {
			col.Default = ParseScalar(def.String)
			if col.Default.Kind == NativeExpression {
				col.Default = SourceFunction("Oracle", def.String)
			}
		}
		a.Columns[name] = col
	}
	if err := rows.Err(); err != nil {
		return a, err
	}
	if major >= 12 {
		type identitySequence struct{ column, owner, name string }
		var sequences []identitySequence
		ids, err := conn.QueryContext(ctx, "SELECT COLUMN_NAME,IDENTITY_OPTIONS FROM ALL_TAB_IDENTITY_COLS WHERE OWNER=:1 AND TABLE_NAME=:2", owner, table)
		if err != nil {
			return a, err
		}
		defer ids.Close()
		for ids.Next() {
			var name, options string
			if err := ids.Scan(&name, &options); err != nil {
				return a, err
			}
			if !include(name) {
				continue
			}
			values := map[string]string{}
			for _, entry := range strings.Split(options, ",") {
				k, v, found := strings.Cut(entry, ":")
				if found {
					values[strings.ToUpper(strings.TrimSpace(k))] = strings.TrimSpace(v)
				}
			}
			if !integerOption.MatchString(values["START WITH"]) || !integerOption.MatchString(values["INCREMENT BY"]) || (values["CYCLE_FLAG"] != "N" && values["CYCLE_FLAG"] != "Y") {
				return a, fmt.Errorf("unrecognized Oracle identity options for %s: %s", name, options)
			}
			col := a.Columns[name]
			match := oraIdentityDefault.FindStringSubmatch(col.Default.Value)
			if match == nil {
				return a, fmt.Errorf("cannot resolve Oracle identity sequence for %s.%s.%s", owner, table, name)
			}
			parts := oraPart.FindAllString(match[1], -1)
			seqOwner := owner
			if len(parts) == 2 {
				seqOwner = oracleIdent(parts[0])
			}
			sequences = append(sequences, identitySequence{name, seqOwner, oracleIdent(parts[len(parts)-1])})
			col.DefaultOnNull = false
			col.Default = Default{}
			col.Generator = &Generator{Source: "Oracle identity", Start: values["START WITH"], Increment: values["INCREMENT BY"], Cycle: values["CYCLE_FLAG"] == "Y"}
			oracleGeneratorBounds(col.Generator, values["MIN_VALUE"], values["MAX_VALUE"])
			a.Columns[name] = col
		}
		if err := ids.Err(); err != nil {
			return a, err
		}
		for _, seq := range sequences {
			g := a.Columns[seq.column].Generator
			if err := conn.QueryRowContext(ctx, "SELECT LAST_NUMBER FROM ALL_SEQUENCES WHERE SEQUENCE_OWNER=:1 AND SEQUENCE_NAME=:2", seq.owner, seq.name).Scan(&g.Next); err != nil {
				return a, fmt.Errorf("read Oracle identity sequence %s.%s: %w", seq.owner, seq.name, err)
			}
		}
	}
	trigs, err := conn.QueryContext(ctx, `SELECT g.owner,g.trigger_name,g.trigger_type,g.triggering_event,g.when_clause,g.trigger_body,
 d.referenced_owner,d.referenced_name,s.increment_by,s.cycle_flag,s.last_number,s.min_value,s.max_value,
 (SELECT COUNT(*) FROM all_dependencies x WHERE x.referenced_type='SEQUENCE' AND x.referenced_owner=d.referenced_owner AND x.referenced_name=d.referenced_name AND (x.owner<>g.owner OR x.name<>g.trigger_name OR x.type<>'TRIGGER'))
 FROM all_triggers g JOIN all_dependencies d ON d.owner=g.owner AND d.name=g.trigger_name AND d.type='TRIGGER' AND d.referenced_type='SEQUENCE'
 LEFT JOIN all_sequences s ON s.sequence_owner=d.referenced_owner AND s.sequence_name=d.referenced_name
 WHERE g.table_owner=:1 AND g.table_name=:2 AND g.status='ENABLED' AND g.triggering_event LIKE '%INSERT%'`, owner, table)
	if err != nil {
		return a, err
	}
	defer trigs.Close()
	for trigs.Next() {
		var trigOwner, trig, typ, event, body, seqOwner, seq string
		var when, step, cycle, next, minVal, maxVal sql.NullString
		var other int
		if err := trigs.Scan(&trigOwner, &trig, &typ, &event, &when, &body, &seqOwner, &seq, &step, &cycle, &next, &minVal, &maxVal, &other); err != nil {
			return a, err
		}
		colName, declOwner, declSeq, ok := oracleTriggerGenerator(when.String, body)
		if !ok || typ != "BEFORE EACH ROW" || event != "INSERT" {
			return a, fmt.Errorf("cannot translate sequence-dependent trigger %s.%s", trigOwner, trig)
		}
		if !include(colName) {
			continue
		}
		col, found := a.Columns[colName]
		if !found {
			return a, fmt.Errorf("trigger %s references unavailable column %s", trig, colName)
		}
		if other != 0 || declSeq != seq || declOwner != "" && declOwner != seqOwner || !step.Valid || !next.Valid || !cycle.Valid || col.Generator != nil || col.Default.Kind != NoDefault && col.Default.Kind != NullDefault {
			col.Generator = nil
			col.Default = Default{Kind: NativeExpression, Value: "shared, conflicting or unresolved sequence in trigger " + trig}
		} else {
			col.Default = Default{}
			// LAST_NUMBER is the next persisted allocation boundary, which
			// can lie beyond the cached values and all existing rows.
			col.Generator = &Generator{Source: seqOwner + "." + seq, Next: next.String, Increment: step.String, Cycle: cycle.String == "Y"}
			oracleGeneratorBounds(col.Generator, minVal.String, maxVal.String)
		}
		a.Columns[colName] = col
	}
	return a, trigs.Err()
}

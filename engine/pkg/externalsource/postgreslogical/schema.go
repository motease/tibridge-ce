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

package postgreslogical

import (
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// Column is a column of a PostgreSQL table, described for the target table
// the applier creates.
type Column struct {
	Name string
	// OID is the type of the column, or the base type of its domain.
	OID uint32
	// Mod is the type modifier (atttypmod), -1 when there is none.
	Mod int32
	// Type is the type as format_type renders it, for messages.
	Type string
	// Kind is pg_type.typtype, 'e' for an enum; Category is
	// pg_type.typcategory, 'A' for an array.
	Kind     byte
	Category byte
	Nullable bool
	// LargeObject marks the OID of a large object, whose content is
	// replicated: a column of the type lo of the lo extension, or an oid
	// column that the mapping names in large_objects.
	LargeObject               bool
	nonDeterministicCollation bool
}

// BytewiseTextEquality reports whether comparing UTF-8 text bytes preserves
// this column's PostgreSQL equality (varchar/text, deterministic collation).
func (c Column) BytewiseTextEquality() bool {
	return (c.OID == oidText || c.OID == oidVarchar) && !c.nonDeterministicCollation
}

// Describe returns the columns of a table and its key: the primary key, or
// the first unique index over NOT NULL columns.
func Describe(ctx context.Context, conn *pgconn.PgConn, t Table) ([]Column, []string, error) {
	rows, err := query(ctx, conn, `SELECT a.attname,
       CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE a.atttypid END,
       CASE WHEN t.typtype = 'd' THEN t.typtypmod ELSE a.atttypmod END,
       format_type(a.atttypid, a.atttypmod), bt.typtype, bt.typcategory, NOT a.attnotnull,
       EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
                WHERE d.classid = 'pg_type'::regclass AND d.objid = a.atttypid AND d.deptype = 'e' AND e.extname = 'lo'),
       NOT COALESCE((to_jsonb(coll)->>'collisdeterministic')::boolean,true)
  FROM pg_attribute a
  JOIN pg_type t ON t.oid = a.atttypid
  JOIN pg_type bt ON bt.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE a.atttypid END
  LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
 WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped AND `+NotGenerated(conn)+`
 ORDER BY a.attnum`, t.quoted())
	if err != nil {
		return nil, nil, err
	}
	cols := make([]Column, 0, len(rows))
	notNull := make(map[string]bool, len(rows))
	for _, r := range rows {
		oid, err1 := strconv.ParseUint(r[1], 10, 32)
		mod, err2 := strconv.ParseInt(r[2], 10, 32)
		if err1 != nil || err2 != nil || len(r[4]) != 1 || len(r[5]) != 1 {
			return nil, nil, fmt.Errorf("describe %s: row %v", t, r)
		}
		c := Column{
			Name: r[0], OID: uint32(oid), Mod: int32(mod), Type: r[3], Kind: r[4][0], Category: r[5][0], Nullable: r[6] == "t",
			LargeObject: r[7] == "t", nonDeterministicCollation: r[8] == "t",
		}
		cols = append(cols, c)
		notNull[c.Name] = !c.Nullable
	}
	// The primary key first, then unique indexes; partial and expression
	// indexes do not identify rows.
	idx, err := query(ctx, conn, `SELECT i.indisprimary, array_to_string(ARRAY(
         SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum WHERE k.ord <= COALESCE((to_jsonb(i)->>'indnkeyatts')::int,i.indnatts) ORDER BY k.ord), chr(1))
  FROM pg_index i
 WHERE i.indrelid = $1::regclass AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL
 ORDER BY i.indisprimary DESC, i.indexrelid`, t.quoted())
	if err != nil {
		return nil, nil, err
	}
	for _, r := range idx {
		key := splitNames(r[1])
		usable := len(key) > 0
		for _, k := range key {
			usable = usable && notNull[k]
		}
		if usable {
			return cols, key, nil
		}
	}
	return cols, nil, nil
}

// WarnOmittedDDL covers source features filtered out by SecondaryIndexes.
func WarnOmittedDDL(ctx context.Context, conn *pgconn.PgConn, t Table, source string, mapPartial bool) {
	rows, err := query(ctx, conn, `SELECT CASE contype WHEN 'f' THEN 'FOREIGN KEY' WHEN 'x' THEN 'EXCLUDE' ELSE 'CHECK' END,conname
FROM pg_constraint WHERE conrelid=$1::regclass AND contype IN ('c','f','x')
UNION ALL SELECT 'GENERATED COLUMN',attname FROM pg_attribute WHERE attrelid=$1::regclass AND NOT attisdropped AND COALESCE(to_jsonb(pg_attribute)->>'attgenerated','')<>''
UNION ALL SELECT 'PARTITION',relname FROM pg_class WHERE oid=$1::regclass AND relkind='p'
UNION ALL SELECT 'RULE',rulename FROM pg_rewrite WHERE ev_class=$1::regclass AND rulename<>'_RETURN'
UNION ALL SELECT 'TRIGGER',tgname FROM pg_trigger WHERE tgrelid=$1::regclass AND NOT tgisinternal
UNION ALL SELECT 'INDEX',x.relname FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam
WHERE i.indrelid=$1::regclass AND NOT i.indisprimary AND (NOT i.indisvalid OR NOT i.indisready OR am.amname<>'btree' OR i.indexprs IS NOT NULL OR (i.indpred IS NOT NULL AND NOT $2::boolean) OR COALESCE((to_jsonb(i)->>'indnullsnotdistinct')::bool,false))
UNION ALL SELECT 'INDEX INCLUDE',x.relname FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid WHERE i.indrelid=$1::regclass AND i.indnatts>COALESCE((to_jsonb(i)->>'indnkeyatts')::int,i.indnatts)`, t.quoted(), strconv.FormatBool(mapPartial))
	if err != nil {
		if ctx.Err() == nil {
			initialddl.Warn(source, "未能完整检查源库的 DDL 对象："+err.Error())
		}
		return
	}
	for _, r := range rows {
		initialddl.Warn(source, fmt.Sprintf("跳过 %s %s：初始结构转换未复制此定义", r[0], r[1]))
	}
}

// SecondaryIndexes reads whole B-tree keys with default column semantics.
func SecondaryIndexes(ctx context.Context, conn *pgconn.PgConn, t Table, mapPartial bool) ([]initialddl.Index, error) {
	rows, err := query(ctx, conn, `SELECT x.relname,i.indisunique,a.attname,(i.indoption[k.ord::int-1]&1)<>0,
 op.opcdefault AND i.indcollation[k.ord::int-1]=a.attcollation AND NOT a.attisdropped,
 COALESCE(pg_get_expr(i.indpred,i.indrelid),'')
 FROM pg_index i JOIN pg_class x ON x.oid=i.indexrelid JOIN pg_am am ON am.oid=x.relam
 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
 JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum
 JOIN pg_opclass op ON op.oid=i.indclass[k.ord::int-1]
 WHERE i.indrelid=$1::regclass AND NOT i.indisprimary AND i.indisvalid AND i.indisready
 AND am.amname='btree' AND i.indexprs IS NULL AND (i.indpred IS NULL OR $2::boolean)
 AND COALESCE((to_jsonb(i)->>'indnullsnotdistinct')::bool,false)=false
 AND k.ord <= COALESCE((to_jsonb(i)->>'indnkeyatts')::int,i.indnatts)
 ORDER BY x.relname,k.ord`, t.quoted(), strconv.FormatBool(mapPartial))
	if err != nil {
		return nil, err
	}
	var out []initialddl.Index
	var valid bool
	for _, r := range rows {
		if len(out) == 0 || out[len(out)-1].Name != r[0] {
			out = append(out, initialddl.Index{Name: r[0], NonUnique: r[1] != "t", Predicate: r[5]})
			valid = true
		}
		idx := &out[len(out)-1]
		valid = valid && r[4] == "t"
		if !valid {
			idx.Columns = nil
			continue
		}
		idx.Columns = append(idx.Columns, r[2])
		idx.Desc = append(idx.Desc, r[3] == "t")
	}
	return out, nil
}

func splitNames(s string) []string {
	var names []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == 1 {
			names = append(names, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		names = append(names, s[start:])
	}
	return names
}

// PostgreSQL type OIDs of the types with a TiDB mapping.
const (
	oidName     = 19
	oidInt8     = 20
	oidInt2     = 21
	oidInt4     = 23
	oidText     = 25
	oidOID      = 26
	oidJSON     = 114
	oidXML      = 142
	oidCidr     = 650
	oidFloat4   = 700
	oidFloat8   = 701
	oidMacaddr8 = 774
	oidMoney    = 790
	oidMacaddr  = 829
	oidInet     = 869
	oidBpchar   = 1042
	oidVarchar  = 1043
	oidTime     = 1083
	oidInterval = 1186
	oidTimetz   = 1266
	oidBit      = 1560
	oidVarbit   = 1562
	oidNumeric  = 1700
	oidUUID     = 2950
	oidJSONB    = 3802
)

// TiDBType returns the TiDB type of a column. key marks a column of the
// target primary key, which TiDB cannot build on a TEXT, BLOB or JSON
// column: a key column without a length limit takes the whole key length
// limit (KeyType). Time values keep their precision; timestamptz becomes
// DATETIME, holding the time in the time zone the target writes in, since
// TIMESTAMP ends in 2038.
func TiDBType(c Column, key bool) (string, bool) {
	if c.LargeObject {
		if key {
			return "", false
		}
		return "LONGBLOB", true
	}
	if typ, ok := KeyType(c, 3072); ok && key {
		return typ, true
	}
	precision := func() int32 {
		if c.Mod < 0 || c.Mod > 6 {
			return 6
		}
		return c.Mod
	}
	switch {
	case c.Category == 'A':
		return "LONGTEXT", true
	case c.Kind == 'e':
		return "VARCHAR(255)", true
	}
	switch c.OID {
	case oidBool:
		return "TINYINT(1)", true
	case oidInt2:
		return "SMALLINT", true
	case oidInt4:
		return "INT", true
	case oidInt8:
		return "BIGINT", true
	case oidOID:
		return "INT UNSIGNED", true
	case oidNumeric:
		if c.Mod < 4 {
			return "DECIMAL(65,30)", true
		}
		p, s := (c.Mod-4)>>16&0xffff, (c.Mod-4)&0xffff
		if p > 65 || s > 30 || s > p {
			return "", false
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, s), true
	case oidFloat4:
		return "FLOAT", true
	case oidFloat8:
		return "DOUBLE", true
	case oidBpchar:
		switch n := c.Mod - 4; {
		case c.Mod < 0:
			return "LONGTEXT", true
		case n <= 255:
			return fmt.Sprintf("CHAR(%d)", n), true
		case n <= 16383:
			return fmt.Sprintf("VARCHAR(%d)", n), true
		}
		return "LONGTEXT", true
	case oidVarchar:
		if n := c.Mod - 4; c.Mod >= 0 && n <= 16383 {
			return fmt.Sprintf("VARCHAR(%d)", n), true
		}
		return "LONGTEXT", true
	case oidText, oidXML:
		return "LONGTEXT", true
	case oidName:
		return "VARCHAR(64)", true
	case oidBytea:
		return "LONGBLOB", true
	case oidDate:
		return "DATE", true
	case oidTimestamp, oidTimestamptz:
		return fmt.Sprintf("DATETIME(%d)", precision()), true
	case oidTime:
		return fmt.Sprintf("TIME(%d)", precision()), true
	case oidTimetz:
		return "VARCHAR(32)", true
	case oidInterval:
		return "VARCHAR(64)", true
	case oidUUID:
		return "CHAR(36)", true
	case oidJSON, oidJSONB:
		if key {
			return "", false
		}
		return "JSON", true
	case oidInet, oidCidr:
		return "VARCHAR(43)", true
	case oidMacaddr:
		return "VARCHAR(17)", true
	case oidMacaddr8:
		return "VARCHAR(23)", true
	case oidMoney:
		return "VARCHAR(32)", true
	case oidBit, oidVarbit:
		if c.Mod > 0 && c.Mod <= 16383 {
			return fmt.Sprintf("VARCHAR(%d)", c.Mod), true
		}
		return "LONGTEXT", true
	}
	return "", false
}

// KeyType returns the TiDB type of a key column whose values have no length
// limit, such as text, bytea or an array, when it takes n bytes of the key;
// false for other columns.
func KeyType(c Column, n int) (string, bool) {
	unlimited := c.Category == 'A'
	switch c.OID {
	case oidText, oidXML:
		unlimited = true
	case oidBpchar, oidVarchar:
		unlimited = unlimited || c.Mod < 0 || c.Mod-4 > 16383
	case oidBit, oidVarbit:
		unlimited = unlimited || c.Mod <= 0 || c.Mod > 16383
	case oidBytea:
		return fmt.Sprintf("VARBINARY(%d)", n), true
	}
	if !unlimited {
		return "", false
	}
	return fmt.Sprintf("VARCHAR(%d)", n/4), true
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// Resolve the sequence by object dependency, including a hand-written nextval
// whose sequence has no OWNED BY link. Examine references outside the task too.
const initialAttributesSQL = `SELECT a.attname,COALESCE(obj_description(a.attrelid,'pg_class'),''),
 COALESCE(col_description(a.attrelid,a.attnum),''), COALESCE(pg_get_expr(d.adbin,d.adrelid),''),
 COALESCE(to_jsonb(a)->>'attidentity',''),COALESCE(seq.oid::text,''),
 COALESCE(seq.oid::regclass::text,''), COALESCE(refs.n,0)::text,
 COALESCE(seq.nspname,''),COALESCE(seq.relname,''),
 COALESCE((SELECT f.oid::regprocedure::text
 FROM pg_depend dep JOIN pg_proc f ON f.oid=dep.refobjid
 JOIN pg_depend member ON member.classid='pg_proc'::regclass AND member.objid=f.oid
 JOIN pg_extension ext ON member.refclassid='pg_extension'::regclass AND ext.oid=member.refobjid
 WHERE dep.classid='pg_attrdef'::regclass AND dep.objid=d.oid AND dep.refclassid='pg_proc'::regclass
 AND member.deptype='e' AND ext.extname='uuid-ossp' AND f.proname='uuid_generate_v4' AND f.pronargs=0),'')
 FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 LEFT JOIN LATERAL (
 SELECT s.oid,ns.nspname,s.relname FROM pg_class s JOIN pg_namespace ns ON ns.oid=s.relnamespace WHERE s.relkind='S' AND (
 EXISTS (SELECT 1 FROM pg_depend p WHERE p.classid='pg_attrdef'::regclass AND p.objid=d.oid
 AND p.refclassid='pg_class'::regclass AND p.refobjid=s.oid)
 OR EXISTS (SELECT 1 FROM pg_depend p WHERE p.classid='pg_class'::regclass AND p.objid=s.oid
 AND p.refclassid='pg_class'::regclass AND p.refobjid=a.attrelid AND p.refobjsubid=a.attnum AND p.deptype='i'))
 ) seq ON true
 LEFT JOIN LATERAL (SELECT count(*) AS n FROM (
 SELECT ad.adrelid AS relid,ad.adnum AS attnum FROM pg_depend p JOIN pg_attrdef ad ON ad.oid=p.objid
 WHERE p.classid='pg_attrdef'::regclass AND p.refclassid='pg_class'::regclass AND p.refobjid=seq.oid
 UNION
 SELECT p.refobjid,p.refobjsubid FROM pg_depend p WHERE p.classid='pg_class'::regclass AND p.objid=seq.oid
 AND p.refclassid='pg_class'::regclass AND p.deptype IN ('i','a') AND p.refobjsubid>0
 ) users WHERE (users.relid,users.attnum)<>(a.attrelid,a.attnum)) refs ON seq.oid IS NOT NULL
 WHERE a.attrelid=$1::regclass AND a.attnum>0 AND NOT a.attisdropped AND COALESCE(to_jsonb(a)->>'attgenerated','')=''
 ORDER BY a.attnum`

func InitialAttributes(ctx context.Context, conn *pgconn.PgConn, t Table, include func(string) bool) (initialddl.Attributes, error) {
	return readInitialAttributes(t, include, func(sql string, args ...string) ([][]string, error) { return query(ctx, conn, sql, args...) })
}

func readInitialAttributes(t Table, include func(string) bool, read func(string, ...string) ([][]string, error)) (initialddl.Attributes, error) {
	rows, err := read(initialAttributesSQL, t.quoted())
	if err != nil {
		return initialddl.Attributes{}, err
	}
	a := initialddl.Attributes{Columns: map[string]initialddl.ColumnAttributes{}, IndexComments: map[string]string{}}
	for _, r := range rows {
		name := r[0]
		col := initialddl.ColumnAttributes{Comment: r[2]}
		a.Comment = r[1]
		if !include(name) {
			continue
		}
		if _, duplicate := a.Columns[name]; duplicate {
			col.Default = initialddl.Default{Kind: initialddl.NativeExpression, Value: r[3] + " (depends on multiple sequences)"}
			a.Columns[name] = col
			continue
		}
		if r[3] != "" {
			col.Default = initialddl.PostgresCatalogDefault(r[3], r[10])
		}
		if r[5] != "" {
			expected := "nextval('" + strings.ReplaceAll(r[6], "'", "''") + "'::regclass)"
			if r[4] != "" || r[3] == expected {
				// pg_sequence was introduced with identity columns (PostgreSQL 10).
				opts, err := read(`SELECT seqstart::text,seqincrement::text,seqcycle::text,
 CASE WHEN seqmin=CASE WHEN seqincrement>0 THEN 1 WHEN seqtypid='int2'::regtype THEN -32768 WHEN seqtypid='int4'::regtype THEN -2147483648 ELSE '-9223372036854775808'::bigint END THEN '' ELSE seqmin::text END,
 CASE WHEN seqmax=CASE WHEN seqincrement<0 THEN -1 WHEN seqtypid='int2'::regtype THEN 32767 WHEN seqtypid='int4'::regtype THEN 2147483647 ELSE '9223372036854775807'::bigint END THEN '' ELSE seqmax::text END
 FROM pg_sequence WHERE seqrelid=$1::oid`, r[5])
				if err != nil {
					return a, fmt.Errorf("read options of sequence %s for %s: %w", r[6], name, err)
				}
				if len(opts) != 1 {
					return a, fmt.Errorf("missing sequence %s for %s", r[6], name)
				}
				cycle, err := strconv.ParseBool(opts[0][2])
				if err != nil {
					return a, err
				}
				col.Default = initialddl.Default{}
				positions, err := read("SELECT last_value::text,is_called::text FROM " + quoteIdent(r[8]) + "." + quoteIdent(r[9]))
				if err != nil {
					return a, fmt.Errorf("read allocation boundary of sequence %s for %s: %w", r[6], name, err)
				}
				if len(positions) != 1 {
					return a, fmt.Errorf("missing allocation boundary of %s", r[6])
				}
				called, err := strconv.ParseBool(positions[0][1])
				if err != nil {
					return a, err
				}
				g := &initialddl.Generator{Source: r[6], Start: opts[0][0], Increment: opts[0][1], Min: opts[0][3], Max: opts[0][4], Cycle: cycle}
				g.Next, err = initialddl.NextAllocation(positions[0][0], g.Increment, called)
				if err != nil {
					return a, err
				}
				g.SequenceDefault = r[3] == expected
				g.Shared = r[7] != "0"
				col.Generator = g
			} else {
				col.Default = initialddl.Default{Kind: initialddl.NativeExpression, Value: fmt.Sprintf("%s (expression-dependent sequence %s)", r[3], r[6])}
			}
		}
		a.Columns[name] = col
	}
	rows, err = read(`SELECT c.relname, obj_description(c.oid,'pg_class'),i.indisprimary::text FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
 WHERE i.indrelid=$1::regclass AND obj_description(c.oid,'pg_class') IS NOT NULL`, t.quoted())
	if err != nil {
		return a, err
	}
	for _, r := range rows {
		if r[2] == "true" || r[2] == "t" {
			a.PrimaryComment = r[1]
		} else {
			a.IndexComments[r[0]] = r[1]
		}
	}
	return a, nil
}

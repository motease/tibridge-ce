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

// TiBridge CE contributions by TenSafe.

package postgreslogical

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

var validName = regexp.MustCompile(`^[a-z0-9_]{1,63}$`)

// ValidName reports whether name can name a replication slot or a
// publication: PostgreSQL allows only lower case letters, digits and
// underscores in slot names, and publications follow the same rule here.
func ValidName(name string) bool { return validName.MatchString(name) }

// Table is a captured table, or another relation, as the catalog names it.
// Its OID stays when it is renamed, and changes when it is dropped and
// created again.
type Table struct {
	Schema string
	Name   string
	OID    uint32
}

// View is a View whose definition must not change while it is materialized.
// Definition is the one ViewDefinition returns.
type View struct {
	Table      Table
	Definition string
}

// ViewDefinition returns the definition of the View of oid as
// pg_get_viewdef prints it pretty with every table qualified, without the
// final semicolon; empty when the View does not exist.
func ViewDefinition(ctx context.Context, conn *pgconn.PgConn, oid uint32) (string, error) {
	results, err := conn.Exec(ctx, fmt.Sprintf(`BEGIN; SET LOCAL search_path = ''; SELECT pg_get_viewdef(%d::oid, true); COMMIT`, oid)).ReadAll()
	if err != nil {
		return "", err
	}
	for _, r := range results {
		if len(r.Rows) == 1 && len(r.Rows[0]) == 1 {
			return definition(r), nil
		}
	}
	return "", nil
}

// LockViews locks views until the transaction in progress on conn ends, and
// fails when one of them no longer has its Definition. A View is replaced
// or dropped under an exclusive lock, so the queries that follow in the
// transaction read the Views as they are defined, and rows of another
// definition never reach the target.
func LockViews(ctx context.Context, conn *pgconn.PgConn, views []View) error {
	if len(views) == 0 {
		return nil
	}
	names := make([]string, len(views))
	for i, v := range views {
		names[i] = v.Table.quoted()
	}
	// PostgreSQL locks Views with LOCK TABLE since 11; before, a query of
	// a View locks it, and its tables, as well.
	lock, locks := "LOCK TABLE "+strings.Join(names, ", ")+" IN ACCESS SHARE MODE", 1
	if serverMajor(conn.ParameterStatus("server_version")) < 11 {
		for i, name := range names {
			names[i] = "SELECT FROM " + name + " LIMIT 0"
		}
		lock, locks = strings.Join(names, "; "), len(names)
	}
	// The rollback to the savepoint restores the search path of the
	// transaction, and keeps the locks taken before the savepoint.
	query := lock + "; SAVEPOINT view_definitions; SET LOCAL search_path = ''"
	for _, v := range views {
		query += fmt.Sprintf("; SELECT pg_get_viewdef(%d::oid, true)", v.Table.OID)
	}
	results, err := conn.Exec(ctx, query+"; ROLLBACK TO SAVEPOINT view_definitions").ReadAll()
	if err != nil {
		return err
	}
	if len(results) != len(views)+locks+3 {
		return errUnsupported(fmt.Sprintf("the definitions of %d Views came back as %d results", len(views), len(results)))
	}
	for i, v := range views {
		if definition(results[locks+2+i]) != v.Definition {
			return errViewReplaced(v.Table)
		}
	}
	return nil
}

// definition returns the definition of a View that a pg_get_viewdef query
// printed, without the final semicolon; empty when the View does not exist.
func definition(r *pgconn.Result) string {
	if len(r.Rows) != 1 || len(r.Rows[0]) != 1 {
		return ""
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(string(r.Rows[0][0])), ";"))
}

func errViewReplaced(v Table) error {
	return errSchema(fmt.Sprintf("View %s was replaced or dropped, and its target rows follow the old definition; "+
		"delete the checkpoint and restart to take a new snapshot", v))
}

// TableFiles returns the files (relfilenode) of the tables by OID when the
// server does not publish TRUNCATE, which PostgreSQL does since 11, and nil
// otherwise. A TRUNCATE gives a table a new file, and so does a rewrite by
// VACUUM FULL, CLUSTER or ALTER TABLE, which cannot be told from it.
func TableFiles(ctx context.Context, cfg *pgconn.Config, tables []Table) (_ map[uint32]uint32, err error) {
	defer func() { err = ClassifyError(err) }()
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if serverMajor(conn.ParameterStatus("server_version")) >= 11 {
		return nil, nil
	}
	return tableFiles(ctx, conn, tables)
}

func tableFiles(ctx context.Context, conn *pgconn.PgConn, tables []Table) (map[uint32]uint32, error) {
	oids := make([]string, len(tables))
	for i, t := range tables {
		oids[i] = strconv.FormatUint(uint64(t.OID), 10)
	}
	rows, err := query(ctx, conn, "SELECT oid, relfilenode FROM pg_class WHERE oid IN ("+strings.Join(oids, ", ")+")")
	if err != nil {
		return nil, err
	}
	files := make(map[uint32]uint32, len(rows))
	for _, r := range rows {
		oid, err1 := strconv.ParseUint(r[0], 10, 32)
		file, err2 := strconv.ParseUint(r[1], 10, 32)
		if err1 != nil || err2 != nil {
			return nil, errUnsupported(fmt.Sprintf("pg_class row %v", r))
		}
		files[uint32(oid)] = uint32(file)
	}
	return files, nil
}

// CheckFiles fails when a table has another file than recorded at the
// snapshot: PostgreSQL 10 does not publish TRUNCATE, and the target rows
// of a truncated table are stale. A table that is gone is left to the
// check of the publication.
func CheckFiles(tables []Table, recorded, current map[uint32]uint32) error {
	for _, t := range tables {
		was, ok := recorded[t.OID]
		if !ok {
			return errSchema(fmt.Sprintf("table %s is not in the snapshot of the capture; "+
				"delete the checkpoint and restart to take a new snapshot", t))
		}
		if now, ok := current[t.OID]; ok && now != was {
			return errSchema(fmt.Sprintf("table %s was truncated, or rewritten by VACUUM FULL, CLUSTER or ALTER TABLE, "+
				"since the snapshot (file %d, now %d): PostgreSQL 10 does not publish TRUNCATE, and its target rows may be stale; "+
				"delete the checkpoint and restart to take a new snapshot", t, was, now))
		}
	}
	return nil
}

// ResolveRelation resolves a mapping source, SCHEMA.NAME or
// DATABASE.SCHEMA.NAME in any case, to a table or View of database, and
// returns its relkind.
func ResolveRelation(ctx context.Context, conn *pgconn.PgConn, database, source string) (Table, string, error) {
	return resolveRelation(ctx, conn, database, source, false)
}

// ResolveBaseRelation rejects non-table relations after resolving the source
// name, so an exact match cannot fall through to a differently cased table.
func ResolveBaseRelation(ctx context.Context, conn *pgconn.PgConn, database, source string) (Table, error) {
	table, _, err := resolveRelation(ctx, conn, database, source, true)
	return table, err
}

func resolveRelation(ctx context.Context, conn *pgconn.PgConn, database, source string, baseTablesOnly bool) (Table, string, error) {
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}
	schema, name, err := SplitTable(source)
	if err != nil {
		return Table{}, "", err
	}
	if parts := strings.Split(strings.TrimSpace(source), "."); len(parts) == 3 && !strings.EqualFold(parts[0], database) {
		return Table{}, "", invalid("%s is not in database %s, which the capture reads", source, database)
	}
	kinds := " AND c.relkind IN ('r', 'p', 'v')"
	if baseTablesOnly {
		kinds = ""
	}
	rows, err := query(ctx, conn, `SELECT n.nspname, c.relname, c.oid, c.relkind::text
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE lower(n.nspname) = lower($1) AND lower(c.relname) = lower($2)`+kinds+`
 ORDER BY n.nspname = $1 AND c.relname = $2 DESC`, schema, name)
	if err != nil {
		return Table{}, "", err
	}
	switch {
	case len(rows) == 0:
		return Table{}, "", errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(
			fmt.Sprintf("table or View %s does not exist", source))
	case len(rows) > 1 && (rows[0][0] != schema || rows[0][1] != name):
		return Table{}, "", invalid("%s names several relations that differ in case; name one exactly", source)
	}
	if baseTablesOnly && !baseRelationKind(rows[0][3]) {
		return Table{}, "", invalid("%s is not an ordinary PostgreSQL table", source)
	}
	oid, err := strconv.ParseUint(rows[0][2], 10, 32)
	if err != nil {
		return Table{}, "", fmt.Errorf("pg_class row %v", rows[0])
	}
	return Table{Schema: rows[0][0], Name: rows[0][1], OID: uint32(oid)}, rows[0][3], nil
}

func baseRelationKind(kind string) bool {
	return kind == "r" || kind == "p"
}

func (t Table) String() string { return t.Schema + "." + t.Name }

func (t Table) quoted() string { return quoteIdent(t.Schema) + "." + quoteIdent(t.Name) }

// SplitTable splits SCHEMA.TABLE or DATABASE.SCHEMA.TABLE, as a mapping rule
// names a table, into schema and table.
func SplitTable(source string) (string, string, error) {
	parts := strings.Split(strings.TrimSpace(source), ".")
	if len(parts) < 2 || len(parts) > 3 || parts[len(parts)-2] == "" || parts[len(parts)-1] == "" {
		return "", "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("PostgreSQL source table %q must be SCHEMA.TABLE or DATABASE.SCHEMA.TABLE", source))
	}
	return parts[len(parts)-2], parts[len(parts)-1], nil
}

// query runs a statement with text parameters and returns the rows as text.
func query(ctx context.Context, conn *pgconn.PgConn, sql string, args ...string) ([][]string, error) {
	params := make([][]byte, len(args))
	for i, a := range args {
		params[i] = []byte(a)
	}
	result := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
	if result.Err != nil {
		return nil, result.Err
	}
	rows := make([][]string, len(result.Rows))
	for i, r := range result.Rows {
		rows[i] = make([]string, len(r))
		for j, v := range r {
			rows[i][j] = string(v)
		}
	}
	return rows, nil
}

// Setup checks the prerequisites of the capture, resolves the tables of the
// mapping in the catalog, and checks the publication. For a new capture it
// creates the publication, or adds the tables it misses. The user needs
// REPLICATION, SELECT on the tables, and, to create or change the
// publication, CREATE on the database and ownership of the tables.
func Setup(ctx context.Context, cfg *pgconn.Config, publication string, sources []string, newCapture bool) ([]Table, error) {
	return setup(ctx, cfg, publication, sources, newCapture, false)
}

// SetupBaseTables checks the bound object type before making publication changes.
func SetupBaseTables(ctx context.Context, cfg *pgconn.Config, publication string, sources []string, newCapture bool) ([]Table, error) {
	return setup(ctx, cfg, publication, sources, newCapture, true)
}

func setup(ctx context.Context, cfg *pgconn.Config, publication string, sources []string, newCapture, baseTablesOnly bool) (_ []Table, err error) {
	defer func() { err = ClassifyError(err) }()
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}

	rows, err := query(ctx, conn, `SELECT current_setting('wal_level'), current_setting('server_version_num')::int >= 130000,
       current_setting('server_version_num')::int >= 100000, current_setting('server_version'),
       current_setting('server_version_num')::int >= 150000, current_setting('server_version_num')::int >= 110000`)
	if err != nil {
		return nil, err
	}
	if rows[0][2] != "t" {
		return nil, invalid("PostgreSQL %s is not supported; the capture needs PostgreSQL 10 or later, whose logical replication has pgoutput", rows[0][3])
	}
	if rows[0][0] != "logical" {
		return nil, invalid("wal_level is %s; logical replication needs wal_level = logical (ALTER SYSTEM SET wal_level = logical and restart PostgreSQL)", rows[0][0])
	}
	viaRoot, filters := rows[0][1] == "t", rows[0][4] == "t"
	// PostgreSQL publishes TRUNCATE since 11.
	truncates := rows[0][5] == "t"
	if rows, err = query(ctx, conn, "SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user"); err != nil {
		return nil, err
	}
	if len(rows) == 0 || rows[0][0] != "t" {
		// Amazon RDS and Aurora grant replication through a role.
		rds, _ := query(ctx, conn, "SELECT pg_has_role(current_user, 'rds_replication', 'member')")
		if len(rds) == 0 || rds[0][0] != "t" {
			return nil, invalid("the PostgreSQL user needs the REPLICATION attribute (ALTER ROLE <user> REPLICATION)")
		}
	}

	tables := make([]Table, 0, len(sources))
	anyPartitioned := false
	kinds := " AND c.relkind IN ('r', 'p')"
	if baseTablesOnly {
		kinds = ""
	}
	// The mapping resolves source names in any case.
	folded := make(map[string]Table, len(sources))
	for _, source := range sources {
		schema, name, err := SplitTable(source)
		if err != nil {
			return nil, err
		}
		if parts := strings.Split(strings.TrimSpace(source), "."); len(parts) == 3 && !strings.EqualFold(parts[0], cfg.Database) {
			return nil, invalid("table %s is not in database %s, which the capture reads", source, cfg.Database)
		}
		// Unquoted names are lower case in PostgreSQL; a mapping may name
		// a table in any case, as long as that finds a single table.
		rows, err := query(ctx, conn, `SELECT n.nspname, c.relname, c.relreplident::text, c.relkind::text, c.relispartition, c.oid
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE lower(n.nspname) = lower($1) AND lower(c.relname) = lower($2)`+kinds+`
 ORDER BY n.nspname = $1 AND c.relname = $2 DESC`, schema, name)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, invalid("table %s does not exist", source)
		}
		if len(rows) > 1 && (rows[0][0] != schema || rows[0][1] != name) {
			return nil, invalid("%s names several tables that differ in case; name one exactly", source)
		}
		if baseTablesOnly && !baseRelationKind(rows[0][3]) {
			return nil, invalid("%s is not an ordinary PostgreSQL table", source)
		}
		oid, err := strconv.ParseUint(rows[0][5], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("pg_class row %v", rows[0])
		}
		t := Table{Schema: rows[0][0], Name: rows[0][1], OID: uint32(oid)}
		if other, ok := folded[strings.ToUpper(t.String())]; ok && other != t {
			return nil, invalid("tables %s and %s differ only in case, which the mapping does not tell apart", other, t)
		}
		folded[strings.ToUpper(t.String())] = t
		partitioned := rows[0][3] == "p"
		anyPartitioned = anyPartitioned || partitioned
		switch {
		case rows[0][4] == "t":
			// A publication of its partitioned table via the root would
			// publish its changes under that table, unnoticed.
			return nil, invalid("table %s is a partition; map its partitioned table instead", t)
		case partitioned && !viaRoot:
			return nil, invalid("partitioned table %s needs PostgreSQL 13 or later, which publishes it", t)
		}
		// Without a whole old row, an update that leaves a TOASTed value
		// unchanged does not carry it, and the target row cannot be
		// written. The partitions of a table log their own old rows.
		ident := [][]string{{t.quoted(), rows[0][2]}}
		if partitioned {
			parts, err := query(ctx, conn, `SELECT p.relid::regclass::text, c.relreplident::text
  FROM pg_partition_tree($1::regclass) p JOIN pg_class c ON c.oid = p.relid WHERE p.isleaf`, t.quoted())
			if err != nil {
				return nil, err
			}
			ident = append(ident, parts...)
		}
		for _, r := range ident {
			if r[1] != "f" {
				return nil, invalid("table %s has REPLICA IDENTITY %s; set ALTER TABLE %s REPLICA IDENTITY FULL",
					r[0], replicaIdentity(r[1]), r[0])
			}
		}
		if _, err := query(ctx, conn, "SELECT * FROM "+t.quoted()+" LIMIT 0"); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}

	if err := setupPublication(ctx, conn, publication, tables, viaRoot, anyPartitioned, filters, truncates, newCapture); err != nil {
		return nil, err
	}
	return tables, nil
}

func replicaIdentity(code string) string {
	switch code {
	case "d":
		return "DEFAULT"
	case "n":
		return "NOTHING"
	case "i":
		return "USING INDEX"
	}
	return code
}

// setupPublication creates the publication for the tables of a new capture
// when it is missing, adds the tables it misses, and checks that it
// publishes every change of them: a TRUNCATE, a row or a partition left out
// of it would leave the target rows behind unnoticed. viaRoot tells that
// PostgreSQL can publish partitions under their partitioned table (13 and
// later), which partitioned tables need, and filters that it has row
// filters, column lists and schemas in publications (15 and later).
//
// Logical replication sends no DDL, but a dropped table leaves a publication
// FOR TABLE, and a table created again is not in it. The publication of a
// capture that has a checkpoint must therefore hold every table already: a
// table that is not in it was added to the mapping, dropped, or removed from
// the publication since the snapshot, and its target rows are stale.
func setupPublication(ctx context.Context, conn *pgconn.PgConn, publication string, tables []Table,
	viaRoot, partitioned, filters, truncates, newCapture bool,
) error {
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.quoted()
	}
	viaRootColumn, truncateColumn, publish := "true", "true", "insert, update, delete"
	if viaRoot {
		viaRootColumn = "pubviaroot"
	}
	if truncates {
		truncateColumn, publish = "pubtruncate", publish+", truncate"
	}
	rows, err := query(ctx, conn, `SELECT puballtables, pubinsert, pubupdate, pubdelete, `+truncateColumn+`, `+viaRootColumn+`
  FROM pg_publication WHERE pubname = $1`, publication)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		if !newCapture {
			return invalid("publication %s of the capture does not exist; delete the checkpoint and restart to take a new snapshot", publication)
		}
		// Partitions publish their changes under the partitioned table.
		stmt := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", publication, strings.Join(names, ", "))
		if viaRoot {
			stmt += " WITH (publish_via_partition_root = true)"
		}
		if _, err := query(ctx, conn, stmt); err != nil {
			return invalid("create publication %s (%v); create it as a user who owns the tables: %s", publication, err, stmt)
		}
		log.Info("postgres created a publication", zap.String("publication", publication), zap.Strings("tables", names))
		return nil
	}
	switch {
	case rows[0][0] == "t":
		return invalid("publication %s is FOR ALL TABLES, which a table dropped and created again stays in; "+
			"the capture needs a publication FOR TABLE", publication)
	case rows[0][1] != "t" || rows[0][2] != "t" || rows[0][3] != "t" || rows[0][4] != "t":
		return invalid("publication %s does not publish every change (%s); ALTER PUBLICATION %s SET (publish = '%s')",
			publication, publish, publication, publish)
	case partitioned && rows[0][5] != "t":
		return invalid("publication %s publishes the changes of partitions under their own names; "+
			"ALTER PUBLICATION %s SET (publish_via_partition_root = true)", publication, publication)
	}
	if filters {
		schemas, err := query(ctx, conn, `SELECT n.nspname FROM pg_publication_namespace pn
  JOIN pg_publication p ON p.oid = pn.pnpubid JOIN pg_namespace n ON n.oid = pn.pnnspid WHERE p.pubname = $1`, publication)
		if err != nil {
			return err
		}
		if len(schemas) > 0 {
			return invalid("publication %s is FOR TABLES IN SCHEMA %s, which a table dropped and created again stays in; "+
				"the capture needs a publication FOR TABLE", publication, schemas[0][0])
		}
	}
	members, err := publicationMembers(ctx, conn, publication, filters)
	if err != nil {
		return err
	}
	for i, t := range tables {
		filtered, in := members[t.OID]
		switch {
		case in && filtered:
			return invalid("publication %s has a row filter or a column list for table %s; publish all of its rows and columns",
				publication, t)
		case in:
			continue
		case !newCapture:
			return invalid("table %s is not in publication %s: it was added to the mapping, dropped, or removed from the "+
				"publication since the snapshot, and its target rows are stale; delete the checkpoint and restart to take a new snapshot",
				t, publication)
		}
		stmt := fmt.Sprintf("ALTER PUBLICATION %s ADD TABLE %s", publication, names[i])
		if _, err := query(ctx, conn, stmt); err != nil {
			return invalid("table %s is not in publication %s, and adding it failed (%v); run as a user who owns the table: %s",
				t, publication, err, stmt)
		}
		log.Info("postgres added a table to the publication", zap.String("publication", publication), zap.Stringer("table", t))
	}
	return nil
}

// publicationMembers returns the OIDs of the tables of a publication FOR
// TABLE, and whether it filters their rows or columns (filters, PostgreSQL
// 15 and later).
func publicationMembers(ctx context.Context, conn *pgconn.PgConn, publication string, filters bool) (map[uint32]bool, error) {
	filtered := "false"
	if filters {
		filtered = "r.prqual IS NOT NULL OR r.prattrs IS NOT NULL"
	}
	rows, err := query(ctx, conn, `SELECT r.prrelid, `+filtered+` FROM pg_publication_rel r
  JOIN pg_publication p ON p.oid = r.prpubid WHERE p.pubname = $1`, publication)
	if err != nil {
		return nil, err
	}
	members := make(map[uint32]bool, len(rows))
	for _, r := range rows {
		oid, err := strconv.ParseUint(r[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("pg_publication_rel row %v", r)
		}
		members[uint32(oid)] = r[1] == "t"
	}
	return members, nil
}

var startLSNPattern = regexp.MustCompile("^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$")

func ParseStartLSN(value string) (pglogrepl.LSN, error) {
	if startLSNPattern.MatchString(value) {
		if lsn, err := pglogrepl.ParseLSN(value); err == nil && lsn != 0 {
			return lsn, nil
		}
	}
	return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--pg-start-lsn must be a positive PostgreSQL LSN such as 0/16B6C50")
}

// ExistingSlotStart never creates, advances or drops a slot. Repeat the
// retained-WAL checks in stream() just before START_REPLICATION.
func ExistingSlotStart(ctx context.Context, cfg *pgconn.Config, slot, value string) (pglogrepl.LSN, error) {
	lsn, err := ParseStartLSN(value)
	if err != nil {
		return 0, err
	}
	conn, err := pgconn.ConnectConfig(ctx, cfg.Copy())
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if err := checkSlot(ctx, conn, slot, lsn); err != nil {
		return 0, err
	}
	rows, err := query(ctx, conn, `SELECT 1 FROM pg_replication_slots s
 WHERE slot_name=$1 AND database=current_database() AND plugin='pgoutput'
 AND NOT active AND NOT temporary AND restart_lsn IS NOT NULL
 AND COALESCE(to_jsonb(s)->>'wal_status','') NOT IN ('lost','unreserved')
 AND $2::pg_lsn BETWEEN confirmed_flush_lsn AND pg_current_wal_flush_lsn()`, slot, value)
	if err != nil {
		return 0, err
	}
	if len(rows) != 1 {
		return 0, errPositionLost("PostgreSQL start LSN requires an idle retained pgoutput slot covering that position")
	}
	return lsn, nil
}

// PrepareSlot creates the slot of a new capture and returns its consistent
// point, which the capture streams from. A slot left by an earlier capture of
// the applier, whose checkpoint was deleted or not saved yet, is dropped
// first: its confirmed position can precede a change that stopped that
// capture, such as a TRUNCATE, and streaming from it would stop again.
func PrepareSlot(ctx context.Context, cfg *pgconn.Config, slot string) (_ pglogrepl.LSN, err error) {
	defer func() { err = ClassifyError(err) }()
	replCfg := cfg.Copy()
	replCfg.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, replCfg)
	if err != nil {
		return 0, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := conn.Exec(ctx, fmt.Sprintf(`SELECT COALESCE(plugin, ''), COALESCE(database, ''), current_database()
  FROM pg_replication_slots WHERE slot_name = %s`, quoteLiteral(slot))).ReadAll()
	if err != nil {
		return 0, err
	}
	if len(rows) > 0 && len(rows[0].Rows) > 0 {
		row := rows[0].Rows[0]
		if plugin, database := string(row[0]), string(row[1]); plugin != "pgoutput" || database != string(row[2]) {
			return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"replication slot %s of plugin %q in database %q is not a slot of this applier: choose another --pg-slot", slot, plugin, database))
		}
		// An applier that still streams from the slot keeps it active,
		// and dropping it fails until that applier has stopped.
		if err := pglogrepl.DropReplicationSlot(ctx, conn, slot, pglogrepl.DropReplicationSlotOptions{}); err != nil {
			return 0, err
		}
		log.Warn("postgres applier dropped the replication slot of an earlier capture to start a new one", zap.String("slot", slot))
	}
	// The slot keeps the WAL from its consistent point, which it finds
	// once the transactions open at its creation have ended.
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Mode: pglogrepl.LogicalReplication, SnapshotAction: "NOEXPORT_SNAPSHOT",
	})
	if err != nil {
		return 0, err
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return 0, err
	}
	log.Info("postgres created a replication slot", zap.String("slot", slot), zap.Stringer("consistentPoint", lsn))
	return lsn, nil
}

// DomainBaseTypes maps every domain to the base type under its domains,
// whose text output the values of the domain share.
func DomainBaseTypes(ctx context.Context, conn *pgconn.PgConn) (map[uint32]uint32, error) {
	rows, err := query(ctx, conn, "SELECT oid, typbasetype FROM pg_type WHERE typtype = 'd'")
	if err != nil {
		return nil, err
	}
	direct := make(map[uint32]uint32, len(rows))
	for _, r := range rows {
		oid, err1 := strconv.ParseUint(r[0], 10, 32)
		base, err2 := strconv.ParseUint(r[1], 10, 32)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("pg_type row %v", r)
		}
		direct[uint32(oid)] = uint32(base)
	}
	resolved := make(map[uint32]uint32, len(direct))
	for oid, base := range direct {
		for i := 0; i < 32; i++ {
			next, ok := direct[base]
			if !ok {
				break
			}
			base = next
		}
		resolved[oid] = base
	}
	return resolved, nil
}

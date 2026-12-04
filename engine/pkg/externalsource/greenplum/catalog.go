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

package greenplum

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/postgreslogical"
	"go.uber.org/zap"
)

// Mode is how the source captures the changes after the snapshot.
type Mode string

const (
	// ModeWAL decodes the WAL of every primary segment through a logical
	// replication slot of the segment, with the test_decoding plugin.
	ModeWAL Mode = "wal"
	// ModeQuery reads the rows whose incremental column, such as an update
	// time, grew since the last poll. It needs nothing of the cluster but
	// SELECT, and captures no deletes.
	ModeQuery Mode = "query"
)

// Storage kinds of a table.
const (
	storageHeap     = "heap"
	storageAO       = "append-optimized"
	storageExternal = "external"
)

// TableSpec is a mapped table as the source reads it.
type TableSpec struct {
	// Source is SCHEMA.TABLE or DATABASE.SCHEMA.TABLE, as the mapping
	// names it.
	Source string
	// Key, when not empty, replaces the primary key of the table.
	Key []string
	// PollColumn is the incremental column of ModeQuery.
	PollColumn string
}

// Leaf is a table that holds rows: a leaf partition, or a table without
// partitions. Logical decoding names the leaves of the changes.
type Leaf struct {
	postgreslogical.Table
	// File is the relfilenode, which TRUNCATE and rewrites change.
	File    uint32
	Storage string
}

// Table is a captured table.
type Table struct {
	postgreslogical.Table
	// Source is DB.SCHEMA.TABLE, the name of its rows the mapping resolves.
	Source  string
	Columns []postgreslogical.Column
	Key     []string
	// Replicated marks a table DISTRIBUTED REPLICATED, of which every
	// segment holds every row.
	Replicated bool
	// DistKey are the distribution key columns, empty for a table
	// DISTRIBUTED RANDOMLY.
	DistKey []string
	// Leaves are the tables that hold the rows, by OID.
	Leaves map[uint32]Leaf
	// PollColumn is the incremental column of ModeQuery, and PollType its
	// type as format_type renders it.
	PollColumn string
	PollType   string
	// View marks a View, of ModeQuery: polled by PollColumn, or else
	// refreshed as a whole (Whole). Definition is the definition it must
	// keep.
	View       bool
	Whole      bool
	Definition string

	columnOIDs map[string]uint32
	// keyTypes are the types of the key columns, of the base type of a
	// domain, of which PostgreSQL 9.4 has no arrays.
	keyTypes []string
}

// isKey reports whether a column is a key column.
func (t *Table) isKey(name string) bool { return slices.Contains(t.Key, name) }

// quoted is the quoted name of the table.
func (t *Table) quoted() string { return quoteIdent(t.Schema) + "." + quoteIdent(t.Name) }

// Resolve resolves the mapped tables in the catalog of the coordinator and
// checks that mode can capture them. Every table needs a key, the primary
// key or Key of its spec. ModeWAL decodes heap tables only, whose rows of
// one key stay on one segment: the changes of a key are decoded in order
// from the WAL of that segment, while the segments stream independently.
func Resolve(ctx context.Context, conn *pgconn.PgConn, version Version, database string, specs []TableSpec, mode Mode,
) (_ []*Table, err error) {
	defer func() { err = postgreslogical.ClassifyError(err) }()
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}
	tables := make([]*Table, 0, len(specs))
	for _, spec := range specs {
		rel, kind, err := postgreslogical.ResolveRelation(ctx, conn, database, spec.Source)
		if err != nil {
			return nil, err
		}
		view := kind == "v"
		if view && mode != ModeQuery {
			return nil, invalid("%s is a View, whose rows have no WAL; Views are synchronized in --gp-cdc-mode=query", spec.Source)
		}
		cols, key, err := postgreslogical.Describe(ctx, conn, rel)
		if err != nil {
			return nil, err
		}
		t := &Table{
			Table: rel, Source: postgreslogical.SourceName(database, rel), Columns: cols, Key: key,
			columnOIDs: make(map[string]uint32, len(cols)),
		}
		for _, c := range cols {
			t.columnOIDs[c.Name] = c.OID
		}
		if len(spec.Key) > 0 {
			t.Key = nil
			for _, k := range spec.Key {
				name, ok := columnName(cols, k)
				if !ok {
					return nil, invalid("key column %s is not a column of %s", k, spec.Source)
				}
				t.Key = append(t.Key, name)
			}
		}
		if view {
			// a View has no key of its own: the mapping gives it
			if len(spec.Key) == 0 {
				return nil, invalid("View %s needs the key of its rows in its mapping rule (key)", spec.Source)
			}
			t.View = true
			if t.Definition, err = postgreslogical.ViewDefinition(ctx, conn, rel.OID); err != nil {
				return nil, err
			}
		}
		if len(t.Key) == 0 {
			return nil, invalid("%s has no primary key or unique key over NOT NULL columns; give the key in the mapping rule", spec.Source)
		}
		if t.keyTypes, err = keyTypes(ctx, conn, cols, t.Key); err != nil {
			return nil, err
		}
		if !view {
			if t.Replicated, t.DistKey, err = distribution(ctx, conn, rel.OID); err != nil {
				return nil, err
			}
			if t.Leaves, err = leaves(ctx, conn, version, rel); err != nil {
				return nil, err
			}
		}
		for _, l := range t.Leaves {
			if l.Storage == storageExternal {
				return nil, invalid("%s is an external table, whose rows are not in the cluster", l.Table)
			}
		}
		switch mode {
		case ModeWAL:
			if err := checkWALTable(t); err != nil {
				return nil, err
			}
		case ModeQuery:
			if view && spec.PollColumn == "" {
				// refreshed as a whole, by difference
				t.Whole = true
				break
			}
			if spec.PollColumn == "" {
				return nil, invalid("%s has no incremental column; name one in --gp-poll-columns", spec.Source)
			}
			name, ok := columnName(cols, spec.PollColumn)
			if !ok {
				return nil, invalid("incremental column %s is not a column of %s", spec.PollColumn, spec.Source)
			}
			for _, c := range cols {
				if c.Name == name {
					if c.Category == 'A' || c.OID == oidJSON || c.Category == 'U' {
						return nil, invalid("incremental column %s of %s has type %s, which does not order rows", name, spec.Source, c.Type)
					}
					t.PollColumn, t.PollType = name, c.Type
				}
			}
			if !view {
				if err := warnUnindexed(ctx, conn, t); err != nil {
					return nil, err
				}
			}
		}
		tables = append(tables, t)
	}
	return tables, nil
}

// keyTypes returns the types of the key columns: of the base type of a
// domain.
func keyTypes(ctx context.Context, conn *pgconn.PgConn, cols []postgreslogical.Column, key []string) ([]string, error) {
	types := make([]string, len(key))
	for i, k := range key {
		for _, c := range cols {
			if c.Name != k {
				continue
			}
			rows, err := query(ctx, conn, "SELECT format_type($1::oid, $2::int)",
				strconv.FormatUint(uint64(c.OID), 10), strconv.Itoa(int(c.Mod)))
			if err != nil {
				return nil, err
			}
			types[i] = rows[0][0]
		}
	}
	return types, nil
}

// warnUnindexed warns when no index of a table starts with its incremental
// column: every poll then reads the whole table on every segment.
func warnUnindexed(ctx context.Context, conn *pgconn.PgConn, t *Table) error {
	rows, err := query(ctx, conn, `SELECT EXISTS (SELECT 1 FROM pg_index i
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
 WHERE i.indrelid = $1::oid AND a.attname = $2)`, strconv.FormatUint(uint64(t.OID), 10), t.PollColumn)
	if err != nil {
		return err
	}
	if rows[0][0] != "t" {
		log.Warn("greenplum: no index starts with the incremental column of a table, so every poll reads the whole table "+
			"on every segment; create one, such as CREATE INDEX ON <table> (<column>)",
			zap.String("table", t.Source), zap.String("column", t.PollColumn))
	}
	return nil
}

// checkWALTable checks that the changes of a table can be decoded, and that
// those of one key are on one segment.
func checkWALTable(t *Table) error {
	invalid := func(format string, args ...any) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(format, args...))
	}
	for _, l := range t.Leaves {
		if l.Storage != storageHeap {
			return invalid("%s is %s; logical decoding reads the changes of heap tables only, capture it with --gp-cdc-mode=query",
				l.Table, l.Storage)
		}
	}
	if t.Replicated {
		return nil
	}
	if len(t.DistKey) == 0 {
		return invalid("%s is DISTRIBUTED RANDOMLY: a row deleted on one segment and inserted again on another streams "+
			"in no defined order; distribute it by its key, or capture it with --gp-cdc-mode=query", t.Table)
	}
	for _, c := range t.DistKey {
		if !t.isKey(c) {
			return invalid("distribution key column %s of %s is not a key column: the changes of a key would move between "+
				"segments, which stream in no defined order", c, t.Table)
		}
	}
	return nil
}

// columnName returns the column of cols that name names, exactly or else in
// any case.
func columnName(cols []postgreslogical.Column, name string) (string, bool) {
	name = strings.TrimSpace(name)
	for _, c := range cols {
		if c.Name == name {
			return c.Name, true
		}
	}
	for _, c := range cols {
		if strings.EqualFold(c.Name, name) {
			return c.Name, true
		}
	}
	return "", false
}

// oidJSON is the type json, which has no ordering.
const oidJSON = 114

// distribution reads the distribution policy of a table.
func distribution(ctx context.Context, conn *pgconn.PgConn, oid uint32) (replicated bool, key []string, err error) {
	rows, err := query(ctx, conn, `SELECT p.policytype::text, array_to_string(ARRAY(
         SELECT a.attname FROM unnest(p.distkey) WITH ORDINALITY k(attnum, ord)
           JOIN pg_attribute a ON a.attrelid = p.localoid AND a.attnum = k.attnum ORDER BY k.ord), chr(1))
  FROM gp_distribution_policy p WHERE p.localoid = $1::oid`, strconv.FormatUint(uint64(oid), 10))
	if err != nil {
		return false, nil, err
	}
	if len(rows) == 0 {
		return false, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("table %d has no distribution policy; it is not a Greenplum table", oid))
	}
	return rows[0][0] == "r", splitNames(rows[0][1]), nil
}

// splitNames splits names joined by chr(1).
func splitNames(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, "\x01")
}

// relationColumns is the select list of relationsWhere.
func relationColumns(version Version) (string, string) {
	if version.Major >= 7 {
		return "COALESCE(am.amname, '')", " LEFT JOIN pg_am am ON am.oid = c.relam"
	}
	return "c.relstorage::text", ""
}

// storageKind names the storage of a relation, as relstorage of Greenplum
// 6 or the access method of 7 tells it.
func storageKind(code string) string {
	switch code {
	case "h", "heap":
		return storageHeap
	case "a", "c", "ao_row", "ao_column":
		return storageAO
	case "x":
		return storageExternal
	}
	return code
}

type relationRow struct {
	leaf     Leaf
	children bool
}

// relationsWhere reads the relations that cond selects, with $1 an oid[].
func relationsWhere(ctx context.Context, conn *pgconn.PgConn, version Version, cond string, oids []uint32) ([]relationRow, error) {
	storage, join := relationColumns(version)
	list := make([]string, len(oids))
	for i, oid := range oids {
		list[i] = strconv.FormatUint(uint64(oid), 10)
	}
	rows, err := query(ctx, conn, `SELECT c.oid, n.nspname, c.relname, c.relfilenode, `+storage+`,
       EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid)
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace`+join+`
 WHERE `+cond+` ORDER BY c.oid`, "{"+strings.Join(list, ",")+"}")
	if err != nil {
		return nil, err
	}
	result := make([]relationRow, 0, len(rows))
	for _, r := range rows {
		oid, err1 := strconv.ParseUint(r[0], 10, 32)
		file, err2 := strconv.ParseUint(r[3], 10, 32)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("pg_class row %v", r)
		}
		result = append(result, relationRow{
			leaf: Leaf{
				Table: postgreslogical.Table{Schema: r[1], Name: r[2], OID: uint32(oid)},
				File:  uint32(file), Storage: storageKind(r[4]),
			},
			children: r[5] == "t",
		})
	}
	return result, nil
}

// leaves returns the leaf partitions of a table, or the table itself when
// it has none.
func leaves(ctx context.Context, conn *pgconn.PgConn, version Version, t postgreslogical.Table) (map[uint32]Leaf, error) {
	pending, err := relationsWhere(ctx, conn, version, "c.oid = ANY($1::oid[])", []uint32{t.OID})
	if err != nil {
		return nil, err
	}
	if len(pending) == 0 {
		return nil, errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(fmt.Sprintf("table %s does not exist", t))
	}
	result := make(map[uint32]Leaf)
	for depth := 0; len(pending) > 0; depth++ {
		if depth > 32 {
			return nil, fmt.Errorf("the partitions of %s nest deeper than 32 levels", t)
		}
		var parents []uint32
		for _, r := range pending {
			if r.children {
				parents = append(parents, r.leaf.OID)
			} else {
				result[r.leaf.OID] = r.leaf
			}
		}
		if len(parents) == 0 {
			break
		}
		if pending, err = relationsWhere(ctx, conn, version,
			"c.oid IN (SELECT i.inhrelid FROM pg_inherits i WHERE i.inhparent = ANY($1::oid[]))", parents); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// Segment is a primary segment.
type Segment struct {
	Content int
	Host    string
	Port    uint16
}

func (s Segment) String() string { return fmt.Sprintf("segment %d (%s:%d)", s.Content, s.Host, s.Port) }

// Segments returns the primary segments, with the addresses the cluster
// knows them by unless addresses (by content) gives another.
func Segments(ctx context.Context, conn *pgconn.PgConn, addresses map[int]string) ([]Segment, error) {
	rows, err := query(ctx, conn, `SELECT content, address, port FROM gp_segment_configuration
 WHERE role = 'p' AND content >= 0 ORDER BY content`)
	if err != nil {
		return nil, postgreslogical.ClassifyError(err)
	}
	segments := make([]Segment, 0, len(rows))
	for _, r := range rows {
		content, err1 := strconv.Atoi(r[0])
		port, err2 := strconv.ParseUint(r[2], 10, 16)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("gp_segment_configuration row %v", r)
		}
		s := Segment{Content: content, Host: r[1], Port: uint16(port)}
		if a, ok := addresses[content]; ok {
			host, p, err := splitHostPort(a)
			if err != nil {
				return nil, err
			}
			s.Host, s.Port = host, p
		}
		segments = append(segments, s)
	}
	if len(segments) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("the cluster has no primary segments")
	}
	return segments, nil
}

// splitHostPort splits host:port.
func splitHostPort(address string) (string, uint16, error) {
	i := strings.LastIndexByte(address, ':')
	if i <= 0 {
		return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("segment address %q must be host:port", address))
	}
	port, err := strconv.ParseUint(address[i+1:], 10, 16)
	if err != nil {
		return "", 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("segment address %q must be host:port", address))
	}
	return strings.Trim(address[:i], "[]"), uint16(port), nil
}

// catalog resolves the relations that logical decoding names to captured
// tables while the segments stream, and checks the captured tables. Its
// coordinator connection serves every segment, one at a time.
type catalog struct {
	mu      sync.Mutex
	conn    *pgconn.PgConn
	version Version
	tables  []*Table
	roots   map[uint32]*Table
	// leaves maps leaf OIDs to their tables.
	leaves map[uint32]*Table
}

func newCatalog(conn *pgconn.PgConn, version Version, tables []*Table) *catalog {
	c := &catalog{
		conn: conn, version: version, tables: tables,
		roots: make(map[uint32]*Table, len(tables)), leaves: make(map[uint32]*Table),
	}
	for _, t := range tables {
		c.roots[t.OID] = t
		for oid := range t.Leaves {
			c.leaves[oid] = t
		}
	}
	return c
}

// lookup returns the captured table of the relation schema.name, nil for
// one that is not captured. A relation is known by its OID, which a rename
// keeps: a leaf partition added after the capture started is found through
// its parents.
func (c *catalog) lookup(ctx context.Context, schema, name string) (*Table, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rows, err := query(ctx, c.conn, `SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = $1 AND c.relname = $2`, schema, name)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		// dropped since: a captured leaf that was dropped fails check
		return nil, nil
	}
	oid64, err := strconv.ParseUint(rows[0][0], 10, 32)
	if err != nil {
		return nil, fmt.Errorf("pg_class oid %q", rows[0][0])
	}
	oid := uint32(oid64)
	if t := c.leaves[oid]; t != nil {
		return t, nil
	}
	parent := oid
	for depth := 0; depth < 32; depth++ {
		rows, err := query(ctx, c.conn, "SELECT inhparent FROM pg_inherits WHERE inhrelid = $1::oid",
			strconv.FormatUint(uint64(parent), 10))
		if err != nil || len(rows) == 0 {
			return nil, err
		}
		p, err := strconv.ParseUint(rows[0][0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("pg_inherits parent %q", rows[0][0])
		}
		parent = uint32(p)
		if t := c.roots[parent]; t != nil {
			return t, c.addLeaf(ctx, t, oid)
		}
	}
	return nil, nil
}

// addLeaf adds a new leaf partition of t.
func (c *catalog) addLeaf(ctx context.Context, t *Table, oid uint32) error {
	rows, err := relationsWhere(ctx, c.conn, c.version, "c.oid = ANY($1::oid[])", []uint32{oid})
	if err != nil || len(rows) == 0 {
		return err
	}
	leaf := rows[0].leaf
	if leaf.Storage != storageHeap {
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
			"new partition %s of %s is %s, whose changes logical decoding cannot read", leaf.Table, t.Table, leaf.Storage))
	}
	t.Leaves[oid] = leaf
	c.leaves[oid] = t
	log.Info("greenplum capture found a new partition", zap.Stringer("table", t.Table), zap.Stringer("partition", leaf.Table))
	return nil
}

// check fails when a captured table was dropped, renamed or redistributed,
// or lost rows without changes that logical decoding sends: a leaf was
// dropped, exchanged or truncated, or rewritten (its relfilenode changed),
// none of which Greenplum 6 decodes. Its target rows are stale then, and
// a new snapshot replaces them. New leaves are added.
func (c *catalog) check(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	stale := func(format string, args ...any) error {
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(format, args...) +
			"; its target rows are stale, delete the checkpoint and restart to take a new snapshot")
	}
	for _, t := range c.tables {
		current, err := leaves(ctx, c.conn, c.version, t.Table)
		if errors.Is(err, errors.ErrExternalSourceObjectMissing) {
			return stale("table %s was dropped", t.Table)
		}
		if err != nil {
			return err
		}
		rows, err := query(ctx, c.conn, `SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE c.oid = $1::oid`, strconv.FormatUint(uint64(t.OID), 10))
		if err != nil {
			return err
		}
		if len(rows) == 1 && (rows[0][0] != t.Schema || rows[0][1] != t.Name) {
			return stale("table %s was renamed to %s.%s", t.Table, rows[0][0], rows[0][1])
		}
		for oid, known := range t.Leaves {
			now, ok := current[oid]
			switch {
			case !ok:
				return stale("partition %s of %s was dropped or exchanged", known.Table, t.Table)
			case now.File != known.File:
				return stale("%s was truncated or rewritten (relfilenode %d, now %d)", known.Table, known.File, now.File)
			}
		}
		for oid, leaf := range current {
			if _, ok := t.Leaves[oid]; ok {
				continue
			}
			if leaf.Storage != storageHeap {
				return stale("new partition %s of %s is %s, whose changes logical decoding cannot read", leaf.Table, t.Table, leaf.Storage)
			}
			t.Leaves[oid] = leaf
			c.leaves[oid] = t
			log.Info("greenplum capture found a new partition", zap.Stringer("table", t.Table), zap.Stringer("partition", leaf.Table))
		}
		replicated, distKey, err := distribution(ctx, c.conn, t.OID)
		if err != nil {
			return err
		}
		if replicated != t.Replicated || !slices.Equal(distKey, t.DistKey) {
			return stale("the distribution policy of %s changed", t.Table)
		}
	}
	return nil
}

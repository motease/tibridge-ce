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

// Package oracleexport reads an export directory of the DBA export script
// (oradul_export.sql): the datafile copies RMAN made, manifest.json that lists
// them, handoff.json with the SCN they hold the tables at, and dict.json with
// the structure of the tables, which the copies are read by without the
// database (datafile-load, sync-cmp --datafile-dir).
// TenSafe modified this file for TiBridge Community Edition.

package oracleexport

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oracledatafile"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
)

// Dict is dict.json of an export directory (section 2 of oradul_export.sql):
// what a read of the copies without the database needs of each table, as the
// dictionary gave it when the copies were made.
type Dict struct {
	Charset  string   `json:"charset"`
	NCharset string   `json:"ncharset"`
	Tables   []*Table `json:"tables"`
	byName   map[string]*Table
}

type Table struct {
	Owner string   `json:"owner"`
	Name  string   `json:"name"`
	Objds []uint32 `json:"objds"`
	// Stored are the columns the rows store, hidden ones too, in their
	// place in the rows (SEGMENT_COLUMN_ID).
	Stored []StoredColumn `json:"stored_columns"`
	// Columns are the columns the reader reads (not hidden, not virtual),
	// by COLUMN_ID, as ALL_TAB_COLS describes them.
	Columns    []Column   `json:"table_columns"`
	Keys       []Key      `json:"keys"`
	Properties Properties `json:"properties"`
}

type StoredColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Default is the value, in the snapshot text format, of a NOT NULL
	// column with a default; DefaultError tells why it was not evaluated.
	Default      *string `json:"default"`
	DefaultError string  `json:"default_error"`
}

type Column struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Length     *int64 `json:"length"`
	Precision  *int64 `json:"precision"`
	Scale      *int64 `json:"scale"`
	CharLength *int64 `json:"char_length"`
	Nullable   bool   `json:"nullable"`
}

type Key struct {
	Name    string   `json:"name"`
	Primary bool     `json:"primary"`
	Columns []string `json:"columns"`
}

type Properties struct {
	IOT        *string `json:"iot"`
	Cluster    *string `json:"cluster"`
	Temporary  *string `json:"temporary"`
	Compressed *string `json:"compressed"`
	Bigfile    *string `json:"bigfile"`
	Encrypted  *string `json:"encrypted"`
	LOBs       []LOB   `json:"lobs"`
}

type LOB struct {
	Column     string  `json:"column"`
	Chunk      int     `json:"chunk"`
	Securefile *string `json:"securefile"`
}

// ReadDict reads dict.json of dir. A dict.json of an older export
// script holds no table structure: such an export loads only with the
// database (--snapshot datafile of sync).
func ReadDict(dir string) (*Dict, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "dict.json"))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read the dictionary of the export")
	}
	d := &Dict{}
	if err := json.Unmarshal(raw, d); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse "+filepath.Join(dir, "dict.json"))
	}
	if d.Charset == "" {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(dir + "/dict.json holds no character set")
	}
	d.byName = make(map[string]*Table, len(d.Tables))
	for _, t := range d.Tables {
		d.byName[t.Owner+"."+t.Name] = t
	}
	return d, nil
}

// table returns the table OWNER.NAME, or why the export cannot load it.
func (d *Dict) Table(owner, name string) (*Table, error) {
	t := d.byName[owner+"."+name]
	if t == nil {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("the export does not hold table %s.%s: export it with this table", owner, name))
	}
	if len(t.Columns) == 0 || len(t.Stored) == 0 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"the dictionary of the export has no structure of %s.%s: it was made by an older export script; "+
				"export again with oradul_export.sql, or load it with the database (sync --snapshot datafile)", owner, name))
	}
	return t, nil
}

// unreadable tells why the copies cannot give the rows of t, as the
// datafile snapshot of sync tells it from the database (describeDatafile).
func (t *Table) Unreadable(blockSize int) string {
	p := t.Properties
	set := func(s *string) bool { return s != nil && *s != "" }
	switch {
	case set(p.IOT):
		return "index-organized table"
	case set(p.Cluster):
		return "clustered table"
	case p.Temporary != nil && *p.Temporary == "Y":
		return "temporary table"
	case set(p.Compressed):
		return "compressed table"
	case p.Bigfile != nil && *p.Bigfile == "YES":
		return "the table is in a bigfile tablespace"
	case p.Encrypted != nil && *p.Encrypted == "YES":
		return "the table is in an encrypted tablespace"
	case len(t.Objds) == 0:
		return "no segment"
	}
	for _, l := range p.LOBs {
		switch {
		case l.Securefile != nil && *l.Securefile == "YES":
			return fmt.Sprintf("LOB column %s is a SecureFile", l.Column)
		case blockSize > 0 && l.Chunk != blockSize:
			return fmt.Sprintf("LOB column %s has chunks of %d bytes, the blocks %d", l.Column, l.Chunk, blockSize)
		}
	}
	for _, c := range t.Stored {
		if !oracledatafile.Supported(c.Type) {
			return fmt.Sprintf("column %s has type %s", c.Name, c.Type)
		}
		if c.DefaultError != "" {
			return fmt.Sprintf("default of column %s cannot be evaluated: %s", c.Name, c.DefaultError)
		}
	}
	return ""
}

// layout is the table as the rows store it, for the parser, and the index
// in it of each column the reader reads.
func (t *Table) Layout() (*oracledatafile.Table, []int, error) {
	l := &oracledatafile.Table{Owner: t.Owner, Name: t.Name, Objds: append([]uint32(nil), t.Objds...)}
	index := map[string]int{}
	for i, c := range t.Stored {
		oc := oracledatafile.Column{Name: c.Name, Type: c.Type}
		if c.Default != nil {
			v := *c.Default
			oc.Default = &v
		}
		index[c.Name] = i
		l.Columns = append(l.Columns, oc)
	}
	visible := make([]int, 0, len(t.Columns))
	for _, c := range t.Columns {
		i, ok := index[c.Name]
		if !ok {
			return nil, nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("%s.%s: column %s is not stored in the rows", t.Owner, t.Name, c.Name))
		}
		visible = append(visible, i)
	}
	return l, visible, nil
}

// names and types of the columns the reader reads.
func (t *Table) ReaderColumns() (names, types []string) {
	for _, c := range t.Columns {
		names = append(names, c.Name)
		types = append(types, c.Type)
	}
	return names, types
}

// schema is the table as oracleschema.Describe reads it from the database:
// its columns, and the first key whose columns are all NOT NULL.
func (t *Table) Schema() ([]oracleschema.Column, []string) {
	or := func(v *int64, d int64) int64 {
		if v == nil {
			return d
		}
		return *v
	}
	cols := make([]oracleschema.Column, 0, len(t.Columns))
	notNull := map[string]bool{}
	for _, c := range t.Columns {
		cols = append(cols, oracleschema.Column{
			Name: c.Name, DataType: c.Type, DataLength: or(c.Length, 0),
			Precision: or(c.Precision, -1), Scale: or(c.Scale, -1), CharLength: or(c.CharLength, 0), Nullable: c.Nullable,
		})
		notNull[c.Name] = !c.Nullable
	}
	for _, k := range t.Keys {
		usable := len(k.Columns) > 0
		for _, c := range k.Columns {
			usable = usable && notNull[c]
		}
		if usable {
			return cols, append([]string(nil), k.Columns...)
		}
	}
	return cols, nil
}

// uniqueKeys are the unique keys other than the one schema returns, which
// the target table gets as unique indexes.
func (t *Table) UniqueKeys(key []string) []oracleschema.UniqueKey {
	var out []oracleschema.UniqueKey
	for _, k := range t.Keys {
		if k.Primary || strings.Join(k.Columns, ",") == strings.Join(key, ",") {
			continue
		}
		out = append(out, oracleschema.UniqueKey{Name: k.Name, Columns: append([]string(nil), k.Columns...)})
	}
	return out
}

// Handoff is handoff.json of the export: SCN is the SCN of the rows, Restart
// where mining takes over, before every transaction open at SCN.
type Handoff struct {
	SCN       uint64 `json:"scn"`
	Restart   uint64 `json:"restart"`
	Database  string `json:"database"`
	DBID      uint64 `json:"dbid"`
	Resetlogs uint64 `json:"resetlogs"`
	Time      string `json:"time"`
}

func ReadHandoff(dir string) (Handoff, error) {
	var h Handoff
	raw, err := os.ReadFile(filepath.Join(dir, "handoff.json"))
	if err != nil {
		return h, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read the handoff of the export")
	}
	if err := json.Unmarshal(raw, &h); err != nil || h.SCN == 0 {
		return h, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("%s/handoff.json holds no scn: %v", dir, err))
	}
	return h, nil
}

// Copies lists the copies of the export, those manifest.json names, and
// whether every one is of a read-only tablespace.
func Copies(dir string) ([]string, bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return nil, false, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read the manifest of the export")
	}
	var m struct {
		Files []struct {
			Name     string `json:"name"`
			ReadOnly bool   `json:"read_only"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse "+filepath.Join(dir, "manifest.json"))
	}
	if len(m.Files) == 0 {
		return nil, false, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(dir + "/manifest.json lists no copies")
	}
	files := make([]string, 0, len(m.Files))
	readOnly := true
	for _, f := range m.Files {
		files = append(files, filepath.Join(dir, filepath.Base(f.Name)))
		readOnly = readOnly && f.ReadOnly
	}
	return files, readOnly, nil
}

// PendingCounts tells the rows the copies cannot give without the database,
// by table and kind, as "OWNER.TABLE Kind: n, ...".
func PendingCounts(pending []oracledatafile.Pending) string {
	counts := map[string]int{}
	for _, p := range pending {
		counts[p.Table.Owner+"."+p.Table.Name+" "+p.Kind.String()]++
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s: %d", k, counts[k]))
	}
	return strings.Join(parts, ", ")
}

// CheckBlockSCN fails when a block of the copies is newer than the file
// headers allow: the files changed after RMAN copied them.
func CheckBlockSCN(set *oracledatafile.Set, maxBlockSCN uint64) error {
	limit := uint64(0)
	for _, f := range set.Files {
		limit = max(limit, f.CheckpointSCN, f.FuzzySCN)
	}
	if maxBlockSCN > limit {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
			"a block of the copies has SCN %d, after the highest SCN the file headers allow (%d): "+
				"the files changed after they were copied, or are not RMAN copies", maxBlockSCN, limit))
	}
	return nil
}

// RefuseViewExport checks the marker of a legacy materialized-view export
// before its files could be interpreted as an ordinary table baseline.
func RefuseViewExport(dir string) error {
	_, err := os.Lstat(filepath.Join(dir, "view.json"))
	switch {
	case err == nil:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("view datafile exports are outside table sync scope")
	case os.IsNotExist(err):
		return nil
	default:
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "inspect datafile export for view.json")
	}
}

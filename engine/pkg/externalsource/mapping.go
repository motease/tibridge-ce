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
//
// TenSafe modified this file for TiBridge Community Edition.

package externalsource

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/pingcap/ticdc/pkg/errors"
)

// SchemaDriftPolicy decides what happens when a source image carries a column
// that does not exist in the target table.
type SchemaDriftPolicy string

const (
	// SchemaDriftBlock fails the transaction. Nothing after it is applied and
	// the checkpoint does not move. This is the default.
	SchemaDriftBlock SchemaDriftPolicy = "block"
	// SchemaDriftIgnoreAdditive drops source columns that are absent from the
	// target table. Key columns are never ignored.
	SchemaDriftIgnoreAdditive SchemaDriftPolicy = "ignore-additive"
)

// UnmappedTablePolicy decides what happens to mutations of source tables that
// have no mapping.
type UnmappedTablePolicy string

const (
	// UnmappedTableFail fails the transaction. This is the default.
	UnmappedTableFail UnmappedTablePolicy = "fail"
	// UnmappedTableSkip silently drops mutations of unmapped tables.
	UnmappedTableSkip UnmappedTablePolicy = "skip"
)

// BinaryEncoding is how the source encodes binary column values as text.
type BinaryEncoding string

const (
	// BinaryBase64 is standard base64 (GoldenGate FORMATXML default).
	BinaryBase64 BinaryEncoding = "base64"
	// BinaryHex is hexadecimal text.
	BinaryHex BinaryEncoding = "hex"
	// BinaryRaw passes the text bytes through unchanged.
	BinaryRaw BinaryEncoding = "raw"
)

// TableRule maps one source table to one target table.
type TableRule struct {
	// Source is SCHEMA.TABLE or CATALOG.SCHEMA.TABLE, case-insensitive.
	Source       string `json:"source"`
	TargetSchema string `json:"target_schema"`
	TargetTable  string `json:"target_table"`
	// Columns maps source column names to target column names when they
	// differ by more than case.
	Columns map[string]string `json:"columns,omitempty"`
	// IgnoreColumns lists source columns that are never replicated.
	IgnoreColumns []string `json:"ignore_columns,omitempty"`
	// IgnoreTargetColumns are platform-owned columns never written or compared.
	// Names absent from the target are skipped; this list does not create columns.
	IgnoreTargetColumns []string      `json:"ignore_target_columns,omitempty"`
	ExchangeType        *ExchangeType `json:"exchange_type,omitempty"`
	// Key lists the source columns of the target primary key when the
	// applier creates the target table. It defaults to the Oracle primary
	// key, or the first unique key over NOT NULL columns; a View needs it.
	Key []string `json:"key,omitempty"`
	// SnapshotKey orders the copy of an object keyed by RowKeyColumn, so
	// that a copy that stopped resumes after the last rows it wrote instead
	// of reading the object again: replicated source columns, which need
	// not be unique, and whose NULLs are copied first. It defaults to the
	// key the rule names, which the row key replaced for its NULLs or
	// duplicates.
	SnapshotKey []string `json:"snapshot_key,omitempty"`
	// namedKey is the key the rule named before the row key replaced it,
	// the default SnapshotKey.
	namedKey []string
	// ColumnTypes overrides the TiDB type of created target columns by
	// source column, for example BIGINT for a COUNT column of a View, whose
	// NUMBER has no precision.
	ColumnTypes map[string]string `json:"column_types,omitempty"`
	// LargeObjects lists PostgreSQL oid columns that refer to large
	// objects: the contents of the objects are replicated instead of the
	// OIDs, into binary columns. Columns of the type lo of the lo extension
	// are large objects without it.
	LargeObjects []string `json:"large_objects,omitempty"`
	// Refresh is how the View appliers refresh a View they cannot follow by
	// key: "" or "auto" lets the applier choose, "whole" rereads the View
	// on every change of its base tables, and "slice" requires the applier
	// to reread only the slices of rows a change reaches, or the rows of a
	// query it computes the View from, and refuses the View otherwise.
	Refresh string `json:"refresh,omitempty"`
	// Watermark names the column whose growth the watermark source reads
	// as the changes of the table: a last-modified time catches inserts and
	// updates, an increasing number inserts only. Empty lets the source
	// choose one by its name and type.
	Watermark string `json:"watermark,omitempty"`
	// SnapshotFrom and SnapshotTo bound, by the watermark, the rows the
	// first copy of the watermark source takes; they replace --wm-snapshot-
	// from and --wm-snapshot-to for the table (watermark.Captured).
	SnapshotFrom string `json:"snapshot_from,omitempty"`
	SnapshotTo   string `json:"snapshot_to,omitempty"`
	// SliceColumns are the View columns to slice its rows by, tried before
	// the columns the applier finds itself; it warns when it cannot slice
	// by them. They need refresh "" or "slice".
	SliceColumns []string `json:"slice_columns,omitempty"`
	// Definition is the definition of a View, a CREATE VIEW statement or its
	// query, for a capture user who cannot read it: MySQL shows it only with
	// the SHOW VIEW privilege, SQL Server only with VIEW DEFINITION. The
	// MySQL and SQL Server View appliers use it only then, and first
	// require the rows of its query to be those of the View.
	Definition string `json:"definition,omitempty"`
	// DefinitionFile names a file that holds Definition, relative to the
	// mapping file.
	DefinitionFile string `json:"definition_file,omitempty"`
}

// The values of TableRule.Refresh.
const (
	RefreshAuto  = ""
	RefreshWhole = "whole"
	RefreshSlice = "slice"
)

// RefreshPolicy is Refresh with "auto" spelled as RefreshAuto.
func (t TableRule) RefreshPolicy() string {
	if strings.EqualFold(strings.TrimSpace(t.Refresh), "auto") {
		return RefreshAuto
	}
	return strings.ToLower(strings.TrimSpace(t.Refresh))
}

// columnTypeRE admits column types such as DECIMAL(16,2) or BIGINT UNSIGNED;
// they are written into CREATE TABLE as they are.
var columnTypeRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_ ]*(\([0-9]+( *, *[0-9]+)?\))?( [A-Za-z ]+)?$`)

// MappingConfig is the table routing configuration of an applier.
type MappingConfig struct {
	Tables []TableRule `json:"tables"`
	// AutoMap routes any unlisted source table SCHEMA.TABLE to the target
	// table lower(SCHEMA).lower(TABLE), or DefaultTargetSchema.lower(TABLE)
	// when DefaultTargetSchema is set.
	AutoMap             bool                `json:"auto_map"`
	DefaultTargetSchema string              `json:"default_target_schema,omitempty"`
	UnmappedTables      UnmappedTablePolicy `json:"unmapped_tables,omitempty"`
	SchemaDrift         SchemaDriftPolicy   `json:"schema_drift,omitempty"`
	// BinaryEncoding overrides the source default: base64 for GoldenGate
	// FORMATXML, hex for LogMiner.
	BinaryEncoding BinaryEncoding `json:"binary_encoding,omitempty"`
	// ExactNumbers overrides whether a number that TiDB would round stops
	// the applier and fails the comparison of its row
	// (Converter.ExactNumbers). Unset, numbers are exact, but those of
	// GoldenGate sources and of captures with Views round.
	ExactNumbers *bool `json:"exact_numbers,omitempty"`
	// RoundNumbers rounds an exact number with more fractional digits than
	// its target column keeps to the scale of that column, and counts it
	// (Converter.Rounded), instead of stopping the applier: the values of an
	// unconstrained Oracle NUMBER or FLOAT can hold more fractional digits
	// than any TiDB DECIMAL. Integer digits beyond the target column still
	// stop it.
	RoundNumbers bool `json:"round_numbers,omitempty"`
	// BaseWatermarks names, by base table as SCHEMA.TABLE, the watermark
	// columns of the base tables a View pipeline of the watermark source
	// polls; a base table it leaves out is resolved as a mapped table is.
	BaseWatermarks map[string]string `json:"base_watermarks,omitempty"`
	// BaseKeys names, by base table as SCHEMA.TABLE, the key columns of a
	// base table of a View pipeline that has no primary key or unique key
	// over NOT NULL columns: the columns that identify its rows, which the
	// pipeline binds the rows of the Views to. A base table has no target
	// of its own, so the row key (RowKeyColumn) cannot stand for its key.
	BaseKeys map[string][]string `json:"base_keys,omitempty"`
}

// ExactNumbersOr returns ExactNumbers, or def when it is unset.
func (c *MappingConfig) ExactNumbersOr(def bool) bool {
	if c.ExactNumbers != nil {
		return *c.ExactNumbers
	}
	return def
}

// LoadMappingConfig reads a JSON mapping file using the build's field policy.
func LoadMappingConfig(path string) (*MappingConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read mapping file "+path)
	}
	cfg := &MappingConfig{}
	if strictMappingFields {
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&cfg); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse mapping file "+path)
		}
		if cfg == nil || len(bytes.Trim(data[decoder.InputOffset():], " \t\r\n")) != 0 {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("parse mapping file " + path + ": expected one JSON object")
		}
	} else if err := json.Unmarshal(data, cfg); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse mapping file "+path)
	}
	for i := range cfg.Tables {
		t := &cfg.Tables[i]
		if t.DefinitionFile == "" {
			continue
		}
		if strings.TrimSpace(t.Definition) != "" {
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("tables[%d]: definition and definition_file are exclusive", i))
		}
		file := t.DefinitionFile
		if !filepath.IsAbs(file) {
			file = filepath.Join(filepath.Dir(path), file)
		}
		definition, err := os.ReadFile(file)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, fmt.Sprintf("tables[%d]: read definition_file", i))
		}
		t.Definition = string(definition)
	}
	return cfg, cfg.Validate()
}

// RefuseDefinitions fails when a rule supplies the definition of a View,
// which the MySQL and SQL Server View appliers alone take: pipeline names
// the applier that would ignore it.
func (c *MappingConfig) RefuseDefinitions(pipeline string) error {
	for i, t := range c.Tables {
		if strings.TrimSpace(t.Definition) != "" || t.DefinitionFile != "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"tables[%d]: the %s does not take a View definition; only the MySQL and SQL Server View appliers do", i, pipeline))
		}
	}
	return nil
}

// Validate fills defaults and checks the configuration.
func (c *MappingConfig) Validate() error {
	if c.UnmappedTables == "" {
		c.UnmappedTables = UnmappedTableFail
	}
	if c.SchemaDrift == "" {
		c.SchemaDrift = SchemaDriftBlock
	}
	switch c.UnmappedTables {
	case UnmappedTableFail, UnmappedTableSkip:
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("unknown unmapped_tables policy %q", c.UnmappedTables))
	}
	switch c.SchemaDrift {
	case SchemaDriftBlock, SchemaDriftIgnoreAdditive:
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("unknown schema_drift policy %q", c.SchemaDrift))
	}
	switch c.BinaryEncoding {
	case "", BinaryBase64, BinaryHex, BinaryRaw:
	default:
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("unknown binary_encoding %q", c.BinaryEncoding))
	}
	if len(c.Tables) == 0 && !c.AutoMap {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("mapping has no tables and auto_map is disabled")
	}
	seen := make(map[string]struct{}, len(c.Tables))
	for i, t := range c.Tables {
		if err := t.validateExchange(); err != nil {
			return err
		}
		key := normalizeIdent(t.Source)
		if len(strings.Split(key, ".")) < 2 || len(strings.Split(key, ".")) > 3 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("tables[%d]: source %q must be SCHEMA.TABLE or CATALOG.SCHEMA.TABLE", i, t.Source))
		}
		if strings.TrimSpace(t.TargetTable) == "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("tables[%d]: target_table is required", i))
		}
		if strings.TrimSpace(t.TargetSchema) == "" && strings.TrimSpace(c.DefaultTargetSchema) == "" {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("tables[%d]: target_schema is required when default_target_schema is empty", i))
		}
		if _, ok := seen[key]; ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("tables[%d]: duplicate source %q", i, t.Source))
		}
		seen[key] = struct{}{}
		for _, c := range t.LargeObjects {
			if strings.TrimSpace(c) == "" {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("tables[%d]: large_objects has an empty column", i))
			}
		}
		for _, k := range t.Key {
			if strings.TrimSpace(k) == "" {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("tables[%d]: key has an empty column", i))
			}
		}
		switch t.RefreshPolicy() {
		case RefreshAuto, RefreshWhole, RefreshSlice:
		default:
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("tables[%d]: unknown refresh %q; auto, whole or slice", i, t.Refresh))
		}
		for _, k := range t.SliceColumns {
			if strings.TrimSpace(k) == "" {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("tables[%d]: slice_columns has an empty column", i))
			}
		}
		if len(t.SliceColumns) != 0 && t.RefreshPolicy() == RefreshWhole {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("tables[%d]: slice_columns need refresh auto or slice, not whole", i))
		}
		for col, typ := range t.ColumnTypes {
			if strings.TrimSpace(col) == "" || !columnTypeRE.MatchString(strings.TrimSpace(typ)) {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("tables[%d]: invalid column_types entry %q: %q", i, col, typ))
			}
		}
	}
	for table, key := range c.BaseKeys {
		norm := normalizeIdent(table)
		if len(strings.Split(norm, ".")) < 2 || len(strings.Split(norm, ".")) > 3 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("base_keys: table %q must be SCHEMA.TABLE or CATALOG.SCHEMA.TABLE", table))
		}
		if len(key) == 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("base_keys: %s has no key columns", table))
		}
		if IsRowKey(key) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"base_keys: %s cannot be keyed by %s: a base table has no target of its own, so its changes would not be seen; name its real key columns", table, RowKeyColumn))
		}
		for _, k := range key {
			if strings.TrimSpace(k) == "" {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("base_keys: %s has an empty key column", table))
			}
		}
	}
	return nil
}

// ResolvedRule is a table rule with every name normalized.
type ResolvedRule struct {
	ExchangeType        *ExchangeType
	IgnoreTargetColumns []string
	Source              string
	TargetSchema        string
	TargetTable         string
	// Refresh and SliceColumns are those of the TableRule (RefreshPolicy).
	Refresh      string
	SliceColumns []string
	// Definition is that of the TableRule, its definition_file read.
	Definition string
	// columns maps normalized source column name -> normalized target name.
	columns map[string]string
	ignore  map[string]struct{}
	large   map[string]struct{}
}

// LargeObject reports whether a source column refers to a large object whose
// content is replicated (TableRule.LargeObjects).
func (r *ResolvedRule) LargeObject(sourceColumn string) bool {
	_, ok := r.large[normalizeIdent(sourceColumn)]
	return ok
}

// LargeObjectCount returns how many columns the rule names in large_objects.
func (r *ResolvedRule) LargeObjectCount() int { return len(r.large) }

// TargetColumn returns the normalized target column name for a source column
// and whether the column must be ignored.
func (r *ResolvedRule) TargetColumn(sourceColumn string) (string, bool) {
	name := normalizeIdent(sourceColumn)
	if _, ok := r.ignore[name]; ok {
		return "", true
	}
	if target, ok := r.columns[name]; ok {
		return normalizeIdent(target), false
	}
	return name, false
}

// DDLColumn returns the physical spelling of a mapped column. Folding applies
// only to implicit names. DML continues to use case-insensitive lookup keys.
func (r *ResolvedRule) DDLColumn(source string, fold func(string) string) (string, bool) {
	name, ignored := r.TargetColumn(source)
	if ignored || r.TargetManaged(name) {
		return "", false
	}
	if explicit, ok := r.columns[normalizeIdent(source)]; ok {
		return explicit, true
	}
	if fold != nil {
		return fold(source), true
	}
	return source, true
}

// IncludesDDLColumn reports whether initial DDL needs this source column's
// definition, including any sequence that requires additional privileges.
func (r *ResolvedRule) IncludesDDLColumn(source string) bool {
	_, included := r.DDLColumn(source, nil)
	return included
}

// Router resolves source table names to target tables.
type Router struct {
	mu    sync.RWMutex
	cfg   *MappingConfig
	exact map[string]*ResolvedRule
	// short maps SCHEMA.TABLE of three-part rules for sources that omit the
	// catalog (and vice versa).
	short map[string]*ResolvedRule
}

// NewRouter builds a router from a validated configuration.
func NewRouter(cfg *MappingConfig) (*Router, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := &Router{
		cfg:   cfg,
		exact: make(map[string]*ResolvedRule, len(cfg.Tables)),
		short: make(map[string]*ResolvedRule, len(cfg.Tables)),
	}
	for _, t := range cfg.Tables {
		rule := &ResolvedRule{
			ExchangeType:        t.ExchangeType,
			IgnoreTargetColumns: append([]string(nil), t.IgnoreTargetColumns...),
			Source:              normalizeIdent(t.Source),
			TargetSchema:        strings.TrimSpace(t.TargetSchema),
			TargetTable:         strings.TrimSpace(t.TargetTable),
			Refresh:             t.RefreshPolicy(),
			SliceColumns:        append([]string(nil), t.SliceColumns...),
			Definition:          t.Definition,
			columns:             make(map[string]string, len(t.Columns)),
			ignore:              make(map[string]struct{}, len(t.IgnoreColumns)),
			large:               make(map[string]struct{}, len(t.LargeObjects)),
		}
		for _, c := range t.LargeObjects {
			rule.large[normalizeIdent(c)] = struct{}{}
		}
		if rule.TargetSchema == "" {
			rule.TargetSchema = strings.TrimSpace(cfg.DefaultTargetSchema)
		}
		for src, dst := range t.Columns {
			rule.columns[normalizeIdent(src)] = strings.TrimSpace(dst)
		}
		for _, c := range t.IgnoreColumns {
			rule.ignore[normalizeIdent(c)] = struct{}{}
		}
		r.exact[rule.Source] = rule
		r.short[lastTwoParts(rule.Source)] = rule
	}
	return r, nil
}

// InstallRoute is called only by the serial capture owner, between commits.
// All validation, including destination metadata, has already completed.
func (r *Router) InstallRoute(rule *ResolvedRule) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.exact[rule.Source] = rule
	r.short[lastTwoParts(rule.Source)] = rule
}

// Resolve returns the rule of a source table. ok is false when the table is
// unmapped and the policy is skip.
func (r *Router) Resolve(sourceTable string) (*ResolvedRule, bool, error) {
	key := normalizeIdent(sourceTable)
	r.mu.RLock()
	rule, ok := r.exact[key]
	if !ok {
		rule, ok = r.short[lastTwoParts(key)]
	}
	r.mu.RUnlock()
	if ok {
		return rule, true, nil
	}
	if r.cfg.AutoMap {
		parts := strings.Split(lastTwoParts(key), ".")
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			schema := strings.ToLower(parts[0])
			if r.cfg.DefaultTargetSchema != "" {
				schema = r.cfg.DefaultTargetSchema
			}
			rule := &ResolvedRule{
				Source:       key,
				TargetSchema: schema,
				TargetTable:  strings.ToLower(parts[1]),
				columns:      map[string]string{},
				ignore:       map[string]struct{}{},
			}
			r.mu.Lock()
			r.exact[key] = rule
			r.mu.Unlock()
			return rule, true, nil
		}
	}
	if r.cfg.UnmappedTables == UnmappedTableSkip {
		return nil, false, nil
	}
	return nil, false, errors.ErrExternalSourceUnmappedTable.GenWithStackByArgs(sourceTable)
}

func lastTwoParts(name string) string {
	parts := strings.Split(name, ".")
	if len(parts) <= 2 {
		return name
	}
	return strings.Join(parts[len(parts)-2:], ".")
}

// SetNamedKey records the key a rule named before the row key replaced it,
// which orders the copy of the object unless SnapshotKey names columns.
func (t *TableRule) SetNamedKey(key []string) {
	if !IsRowKey(key) {
		t.namedKey = key
	}
}

// NamedKey returns the key SetNamedKey recorded.
func (t TableRule) NamedKey() []string { return t.namedKey }

// Copyright 2026 TenSafe, Inc.
// Licensed under Apache License, Version 2.0.

package postgreslogical

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

var ddlScalarLiteral = regexp.MustCompile(`^('(?:[^']|'')*'|-?[0-9]+(?:\.[0-9]+)?|NULL)(?:::(smallint|integer|bigint|numeric(?:\([0-9]+,[0-9]+\))?|character varying(?:\([0-9]+\))?|text))?$`)

// commonDDLDefault accepts only pg_get_expr scalar constants. Expressions,
// functions, sequences and binary/datetime defaults have no common adapter.
func commonDDLDefault(expr string, column txnfile.ColumnSchema) (*string, error) {
	if expr == "" {
		return nil, nil
	}
	// pg_get_expr parenthesizes negative numeric constants.
	if strings.HasPrefix(expr, "(") && strings.HasSuffix(expr, ")") {
		expr = expr[1 : len(expr)-1]
	}
	parts := ddlScalarLiteral.FindStringSubmatch(expr)
	if parts == nil {
		return nil, errSchema("PostgreSQL DDL default must be an exact scalar constant")
	}
	if parts[1] == "NULL" {
		return nil, nil
	}
	if column.Kind != "decimal" && column.Kind != "text" {
		return nil, errSchema("PostgreSQL DDL binary/datetime defaults are unsupported")
	}
	if parts[2] != "" {
		textCast := strings.HasPrefix(parts[2], "character varying") || parts[2] == "text"
		if textCast != (column.Kind == "text") {
			return nil, errSchema("PostgreSQL DDL default cast changes scalar family")
		}
	}
	value := parts[1]
	if strings.HasPrefix(value, "'") {
		value = strings.ReplaceAll(value[1:len(value)-1], "''", "'")
	} else if column.Kind == "text" {
		return nil, errSchema("PostgreSQL text default requires a quoted scalar constant")
	}
	return &value, nil
}

func commonDDLColumn(column DDLColumn, binaryLimit int64) (txnfile.ColumnSchema, error) {
	out := txnfile.ColumnSchema{Name: column.Name, Nullable: column.Nullable}
	if !oraclebidir.CommonIdentifier(column.Name) || column.Number <= 0 || column.Kind != 'b' || column.Category == 'A' || column.LargeObject || column.Generated != "" || column.Identity != "" {
		return out, errSchema("PostgreSQL DDL requires ordinary base scalar columns without identity/generated/LOB recovery")
	}
	switch column.OID {
	case 21, 23, 20:
		out.Kind, out.NativeType = "decimal", "NUMERIC"
		out.IntegerBits = map[uint32]uint8{21: 16, 23: 32, 20: 64}[column.OID]
		out.Precision = map[uint32]int64{21: 5, 23: 10, 20: 19}[column.OID]
	case 1700:
		if column.Mod < 4 {
			return out, errSchema("PostgreSQL DDL numeric requires explicit precision and scale")
		}
		mod := column.Mod - 4
		out.Kind, out.NativeType, out.Precision, out.Scale = "decimal", "NUMERIC", int64((mod>>16)&0xffff), int64(mod&0x7ff)
		if out.Scale >= 1024 {
			out.Scale -= 2048
		}
		if out.Precision < 1 || out.Precision > 65 || out.Scale < 0 || out.Scale > 30 || out.Scale > out.Precision {
			return out, errSchema("unsupported PostgreSQL DDL numeric precision or scale")
		}
	case 1043:
		if column.Mod <= 4 || column.Collation != "C" {
			return out, errSchema("PostgreSQL DDL text requires bounded VARCHAR COLLATE C")
		}
		out.Kind, out.NativeType, out.Length, out.Charset, out.Collation = "text", "VARCHAR", int64(column.Mod-4), "UTF8", "C"
	case 17:
		out.Kind, out.NativeType, out.Length = "binary", "BYTEA", binaryLimit
	case 1114:
		precision := column.Mod
		if precision < 0 {
			precision = 6
		}
		if precision > 6 {
			return out, errSchema("invalid PostgreSQL DDL timestamp precision")
		}
		out.Kind, out.NativeType, out.Scale = "datetime", fmt.Sprintf("TIMESTAMP(%d)", precision), int64(precision)
	default:
		return out, errSchema("unsupported PostgreSQL DDL scalar type")
	}
	if column.OID != 1043 && column.Collation != "" {
		return out, errSchema("unexpected PostgreSQL nontext collation")
	}
	var err error
	out.Default, err = commonDDLDefault(column.Default, out)
	return out, err
}

// A fast ADD COLUMN records its existing-row value in attmissingval, which
// may differ from the final default after other actions in the SAME statement.
// Preserve the fill as an explicit intermediate definition before finalizing it.
func commonDDLAddition(column DDLColumn, final txnfile.ColumnSchema) (txnfile.ColumnSchema, error) {
	if !column.HasMissing {
		// Without attmissingval, existing rows read NULL even if a later
		// subcommand installed a default for future inserts.
		initial := final
		initial.Default = nil
		return initial, nil
	}
	var missing []json.RawMessage
	if err := json.Unmarshal(column.Missing, &missing); err != nil {
		return final, errors.WrapError(errors.ErrExternalSourceSchemaDrift, err, "decode PostgreSQL ADD COLUMN backfill")
	}
	if len(missing) != 1 {
		return final, errSchema("PostgreSQL ADD COLUMN requires one frozen backfill value")
	}
	decoder := json.NewDecoder(bytes.NewReader(missing[0]))
	decoder.UseNumber()
	var scalar any
	if err := decoder.Decode(&scalar); err != nil {
		return final, errors.WrapError(errors.ErrExternalSourceSchemaDrift, err, "decode PostgreSQL backfill scalar")
	}
	initial := final
	if scalar == nil {
		initial.Default = nil
		return initial, nil
	}
	var value string
	switch v := scalar.(type) {
	case string:
		if final.Kind != "text" {
			return final, errSchema("unsupported PostgreSQL backfill scalar family")
		}
		value = v
	case json.Number:
		if final.Kind != "decimal" {
			return final, errSchema("unsupported PostgreSQL backfill scalar family")
		}
		value = v.String()
	default:
		return final, errSchema("unsupported PostgreSQL backfill scalar")
	}
	if final.Default != nil && final.Kind == "decimal" {
		a, okA := new(big.Rat).SetString(value)
		b, okB := new(big.Rat).SetString(*final.Default)
		if okA && okB && a.Cmp(b) == 0 {
			return final, nil
		}
	}
	initial.Default = &value
	return initial, nil
}

func commonDDLIndex(table DDLTable, index DDLIndex) (txnfile.IndexSchema, error) {
	out := txnfile.IndexSchema{Name: index.Name, Unique: index.Unique}
	if index.OID == 0 || !oraclebidir.CommonIdentifier(index.Name) || !index.Valid || !index.Ready || !index.Live || index.Method != "btree" || index.Predicate != "" || index.Expressions != "" || index.KeyCount < 1 || index.KeyCount != len(index.Keys) || len(index.Options) != index.KeyCount || len(index.Collations) != index.KeyCount || len(index.OperatorClasses) != index.KeyCount || len(index.DefaultOperators) != index.KeyCount || index.Unique && !index.Primary {
		return out, errSchema("PostgreSQL DDL requires complete ordinary btree indexes without extra unique, expression, partial or included columns")
	}
	columns := map[int16]DDLColumn{}
	for _, column := range table.Columns {
		columns[column.Number] = column
	}
	for n, key := range index.Keys {
		column, ok := columns[key]
		operator := map[uint32]string{21: "int2_ops", 23: "int4_ops", 20: "int8_ops", 1700: "numeric_ops", 1043: "text_ops", 17: "bytea_ops", 1114: "timestamp_ops"}[column.OID]
		if !ok || slices.Contains(out.Columns, column.Name) || index.Options[n] != 0 || index.Collations[n] != column.Collation || !index.DefaultOperators[n] || operator == "" || index.OperatorClasses[n] != "pg_catalog."+operator {
			return out, errSchema("PostgreSQL DDL index uses unsupported columns, sort options, collation or operator class")
		}
		out.Columns = append(out.Columns, column.Name)
	}
	return out, nil
}

// CommonDDLSchema converts ONLY a frozen source catalog to the public scalar
// schema. It performs no SQL queries and does not mutate caller-owned metadata.
func CommonDDLSchema(catalog DDLCatalog, sourceID string, binaryLimit int64) (txnfile.Schema, error) {
	schema := txnfile.Schema{Version: 2, SourceKind: "postgres", SourceID: sourceID}
	if len(catalog.Namespaces) == 0 || binaryLimit <= 0 {
		return schema, errSchema("PostgreSQL DDL requires bound namespaces and a positive binary limit")
	}
	namespaces := map[string]bool{}
	namespaceOIDs := map[uint32]bool{}
	for _, namespace := range catalog.Namespaces {
		if namespace.OID == 0 || !oraclebidir.CommonIdentifier(namespace.Name) || namespaces[namespace.Name] || namespaceOIDs[namespace.OID] {
			return schema, errSchema("invalid PostgreSQL DDL namespace identity")
		}
		namespaces[namespace.Name] = true
		namespaceOIDs[namespace.OID] = true
		schema.Namespaces = append(schema.Namespaces, txnfile.NamespaceSchema{Name: namespace.Name})
	}
	tableOIDs := map[uint32]bool{}
	indexOIDs := map[uint32]bool{}
	constraintOIDs := map[uint32]bool{}
	for _, table := range catalog.Tables {
		if table.OID == 0 || tableOIDs[table.OID] || !namespaces[table.Schema] || !oraclebidir.CommonIdentifier(table.Name) || table.Kind != "r" || table.Persistence != "p" || table.Identity != "f" || table.Partition || table.RLS || table.ForcedRLS || table.Inherits != 0 || table.Triggers != 0 || table.Rules != 0 {
			return schema, errSchema("PostgreSQL DDL requires unique ordinary permanent complete-image tables without partition, RLS, inheritance, triggers or rules")
		}
		tableOIDs[table.OID] = true
		out := txnfile.TableSchema{Name: table.String()}
		var previous int16
		for _, column := range table.Columns {
			if column.Number <= previous {
				return schema, errSchema("PostgreSQL DDL attribute numbers must remain strictly ordered")
			}
			previous = column.Number
			def, err := commonDDLColumn(column, binaryLimit)
			if err != nil {
				return schema, err
			}
			out.Columns = append(out.Columns, def)
		}
		primary := 0
		for _, index := range table.Indexes {
			if indexOIDs[index.OID] {
				return schema, errSchema("duplicate PostgreSQL DDL index OID")
			}
			indexOIDs[index.OID] = true
			def, err := commonDDLIndex(table, index)
			if err != nil {
				return schema, err
			}
			if index.Primary {
				if !index.Unique {
					return schema, errSchema("PostgreSQL DDL primary index must be unique")
				}
				primary++
				out.PrimaryKey = def.Columns
			} else {
				out.Indexes = append(out.Indexes, def)
			}
		}
		constraints := 0
		for _, constraint := range table.Constraints {
			if constraint.OID == 0 || constraintOIDs[constraint.OID] || constraint.Deferred || constraint.Kind != "p" && constraint.Kind != "n" {
				return schema, errSchema("unsupported PostgreSQL DDL constraint")
			}
			constraintOIDs[constraint.OID] = true
			if constraint.Kind == "p" {
				constraints++
			}
		}
		if primary != 1 || constraints != 1 {
			return schema, errSchema("PostgreSQL DDL requires one ordinary nondeferrable primary key")
		}
		schema.Tables = append(schema.Tables, out)
	}
	encoded, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return schema, err
	}
	return txnfile.DecodeSchema(encoded)
}

func sameCommonDDLSchema(left, right txnfile.Schema) bool {
	a, err := txnfile.EncodeSchema(left)
	if err != nil {
		return false
	}
	b, err := txnfile.EncodeSchema(right)
	return err == nil && bytes.Equal(a, b)
}

// PlanCommonDDL interprets committed WAL events against the last durable native
// catalog. Stable native identities preserve rename/drop/add intent, including
// several source DDL commands in one transaction. A no-op may return zero public
// operations; callers must still journal its native catalog and checkpoint.
func PlanCommonDDL(before txnfile.Schema, prior DDLCatalog, events [][]byte, binding string, binaryLimit int64) (txnfile.Schema, DDLCatalog, []txnfile.SchemaOperation, error) {
	fail := func(detail string) (txnfile.Schema, DDLCatalog, []txnfile.SchemaOperation, error) {
		return before, prior, nil, errSchema("ordered PostgreSQL DDL: " + detail)
	}
	if before.Version != 2 || before.SourceKind != "postgres" || len(binding) != 64 || len(events) == 0 || len(events) > 128 {
		return fail("requires a bound version two catalog and bounded committed messages")
	}
	if _, err := hex.DecodeString(binding); err != nil {
		return fail("invalid producer binding")
	}
	derived, err := CommonDDLSchema(prior, before.SourceID, binaryLimit)
	if err != nil {
		return before, prior, nil, err
	}
	if !sameCommonDDLSchema(before, derived) {
		return fail("durable native catalog differs from the public schema")
	}
	current, catalog := before, prior
	var operations []txnfile.SchemaOperation
	for _, data := range events {
		var event DDLMessage
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&event); err != nil {
			return before, prior, nil, errors.WrapError(errors.ErrExternalSourceSchemaDrift, err, "decode frozen PostgreSQL DDL event")
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			return fail("trailing DDL message content")
		}
		if event.Rewrite {
			return fail("table rewrite may transform existing rows without captured DML")
		}
		if event.Version != 1 || event.Binding != binding {
			return fail("producer identity changed")
		}
		switch event.Tag {
		case "CREATE TABLE", "ALTER TABLE", "DROP TABLE", "CREATE INDEX", "ALTER INDEX", "DROP INDEX":
		default:
			return fail("unsupported source DDL command tag")
		}
		namespaces := map[string]uint32{}
		for _, ns := range catalog.Namespaces {
			namespaces[ns.Name] = ns.OID
		}
		if len(namespaces) != len(event.Catalog.Namespaces) {
			return fail("source namespace membership changed")
		}
		for _, ns := range event.Catalog.Namespaces {
			if namespaces[ns.Name] != ns.OID {
				return fail("source namespace identity changed")
			}
		}
		after, err := CommonDDLSchema(event.Catalog, before.SourceID, binaryLimit)
		if err != nil {
			return before, prior, nil, err
		}
		next, ops, err := planCommonDDLEvent(current, catalog, after, event, binaryLimit)
		if err != nil {
			return before, prior, nil, err
		}
		operations = append(operations, ops...)
		if len(operations) > 128 {
			return fail("too many logical operations in one committed DDL transaction")
		}
		current, catalog = next, event.Catalog
	}
	if len(operations) > 0 {
		if err := txnfile.ValidateSchemaChange(before, current, txnfile.SchemaChange{Operations: operations}); err != nil {
			return before, prior, nil, err
		}
	}
	return current, catalog, operations, nil
}

func planCommonDDLEvent(before txnfile.Schema, prior DDLCatalog, after txnfile.Schema, event DDLMessage, binaryLimit int64) (txnfile.Schema, []txnfile.SchemaOperation, error) {
	current := before
	var ops []txnfile.SchemaOperation
	apply := func(op txnfile.SchemaOperation) error {
		next, err := txnfile.EvolveSchema(current, []txnfile.SchemaOperation{op})
		if err != nil {
			return err
		}
		current = next
		ops = append(ops, op)
		if len(ops) > 128 {
			return errSchema("too many PostgreSQL DDL operations")
		}
		return nil
	}
	oldTables, newTables := map[uint32]DDLTable{}, map[uint32]DDLTable{}
	for _, table := range prior.Tables {
		oldTables[table.OID] = table
	}
	for _, table := range event.Catalog.Tables {
		newTables[table.OID] = table
	}
	oldIDs := make([]uint32, 0, len(oldTables))
	newIDs := make([]uint32, 0, len(newTables))
	for oid := range oldTables {
		oldIDs = append(oldIDs, oid)
	}
	for oid := range newTables {
		newIDs = append(newIDs, oid)
	}
	slices.Sort(oldIDs)
	slices.Sort(newIDs)
	// Remove tables before adding/renaming into their former names.
	for _, oid := range oldIDs {
		old := oldTables[oid]
		if _, exists := newTables[oid]; !exists {
			if event.Tag != "DROP TABLE" {
				return before, nil, errSchema("PostgreSQL table left its bound namespaces without DROP TABLE")
			}
			if err := apply(txnfile.SchemaOperation{Kind: "drop-table", Table: old.String()}); err != nil {
				return before, nil, err
			}
		}
	}
	publicTables := map[string]txnfile.TableSchema{}
	for _, table := range after.Tables {
		publicTables[table.Name] = table
	}
	for _, oid := range newIDs {
		table := newTables[oid]
		next := publicTables[table.String()]
		old, exists := oldTables[oid]
		if !exists {
			if event.Tag != "CREATE TABLE" {
				return before, nil, errSchema("PostgreSQL table entered bound namespaces without an empty CREATE TABLE")
			}
			if err := apply(txnfile.SchemaOperation{Kind: "create-table", Table: table.String(), TableDefinition: &next}); err != nil {
				return before, nil, err
			}
			for _, index := range next.Indexes {
				def := index
				if err := apply(txnfile.SchemaOperation{Kind: "add-index", Table: table.String(), Index: def.Name, IndexDefinition: &def}); err != nil {
					return before, nil, err
				}
			}
			continue
		}
		if old.String() != table.String() {
			if err := apply(txnfile.SchemaOperation{Kind: "rename-table", Table: old.String(), NewTable: table.String()}); err != nil {
				return before, nil, err
			}
		}
		oldColumns, newColumns := map[int16]DDLColumn{}, map[int16]DDLColumn{}
		maxOld := int16(0)
		for _, col := range old.Columns {
			oldColumns[col.Number] = col
			if col.Number > maxOld {
				maxOld = col.Number
			}
		}
		for _, col := range table.Columns {
			newColumns[col.Number] = col
		}
		oldIndexes, newIndexes := map[uint32]DDLIndex{}, map[uint32]DDLIndex{}
		var oldPrimary, newPrimary []int16
		for _, index := range old.Indexes {
			if index.Primary {
				oldPrimary = index.Keys
			} else {
				oldIndexes[index.OID] = index
			}
		}
		for _, index := range table.Indexes {
			if index.Primary {
				newPrimary = index.Keys
			} else {
				newIndexes[index.OID] = index
			}
		}
		if !slices.Equal(oldPrimary, newPrimary) {
			return before, nil, errSchema("PostgreSQL DDL cannot replace the replay key")
		}
		// Drop affected indexes before dropping their columns; same-name re-created
		// indexes retain distinct source OIDs and must not collapse into a no-op.
		dropped := map[uint32]bool{}
		for _, index := range old.Indexes {
			if index.Primary {
				continue
			}
			next, ok := newIndexes[index.OID]
			if !ok || !slices.Equal(index.Keys, next.Keys) {
				dropped[index.OID] = true
				if err := apply(txnfile.SchemaOperation{Kind: "drop-index", Table: table.String(), Index: index.Name}); err != nil {
					return before, nil, err
				}
			}
		}
		for _, col := range old.Columns {
			if _, ok := newColumns[col.Number]; !ok {
				if err := apply(txnfile.SchemaOperation{Kind: "drop-column", Table: table.String(), Column: col.Name}); err != nil {
					return before, nil, err
				}
			}
		}
		for _, col := range table.Columns {
			previous, exists := oldColumns[col.Number]
			if !exists {
				continue
			}
			if previous.Name != col.Name {
				if err := apply(txnfile.SchemaOperation{Kind: "rename-column", Table: table.String(), Column: previous.Name, NewColumn: col.Name}); err != nil {
					return before, nil, err
				}
			}
			a, err := commonDDLColumn(previous, binaryLimit)
			if err != nil {
				return before, nil, err
			}
			b, err := commonDDLColumn(col, binaryLimit)
			if err != nil {
				return before, nil, err
			}
			a.Name = b.Name
			if !reflect.DeepEqual(a, b) {
				def := next.Columns[slices.IndexFunc(table.Columns, func(c DDLColumn) bool { return c.Number == col.Number })]
				if err := apply(txnfile.SchemaOperation{Kind: "alter-column", Table: table.String(), Column: col.Name, Definition: &def}); err != nil {
					return before, nil, err
				}
			}
		}
		for i, col := range table.Columns {
			if _, ok := oldColumns[col.Number]; !ok {
				if col.Number <= maxOld {
					return before, nil, errSchema("PostgreSQL DDL reused an old native attribute number")
				}
				def := next.Columns[i]
				initial, err := commonDDLAddition(col, def)
				if err != nil {
					return before, nil, err
				}
				if err := apply(txnfile.SchemaOperation{Kind: "add-column", Table: table.String(), Column: col.Name, Definition: &initial}); err != nil {
					return before, nil, err
				}
				if !reflect.DeepEqual(initial, def) {
					if err := apply(txnfile.SchemaOperation{Kind: "alter-column", Table: table.String(), Column: col.Name, Definition: &def}); err != nil {
						return before, nil, err
					}
				}
			}
		}
		for _, index := range table.Indexes {
			if index.Primary {
				continue
			}
			def := next.Indexes[slices.IndexFunc(next.Indexes, func(i txnfile.IndexSchema) bool { return i.Name == index.Name })]
			previous, ok := oldIndexes[index.OID]
			if !ok || dropped[index.OID] {
				if err := apply(txnfile.SchemaOperation{Kind: "add-index", Table: table.String(), Index: def.Name, IndexDefinition: &def}); err != nil {
					return before, nil, err
				}
			} else if previous.Name != index.Name {
				if err := apply(txnfile.SchemaOperation{Kind: "rename-index", Table: table.String(), Index: previous.Name, NewIndex: index.Name}); err != nil {
					return before, nil, err
				}
			}
		}
	}
	if !sameCommonDDLSchema(current, after) {
		return before, nil, errSchema("PostgreSQL DDL intent does not explain the complete frozen schema transition")
	}
	return after, ops, nil
}

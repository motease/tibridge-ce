// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"io"
	"reflect"
	"regexp"
	"sort"
	"strings"
)

// ddlTableCatalogSQL is evaluated inside the original DDL transaction. The
// producer supplies @object_id; publication never queries today's metadata.
const ddlTableCatalogSQL = `SELECT 1 AS Version,t.object_id AS ObjectID,SCHEMA_NAME(t.schema_id) AS SchemaName,t.name AS TableName,
 t.is_memory_optimized AS MemoryOptimized,t.temporal_type AS TemporalType,
 (SELECT COUNT(*) FROM sys.check_constraints WHERE parent_object_id=t.object_id) AS CheckConstraints,
 (SELECT COUNT(*) FROM sys.foreign_keys WHERE parent_object_id=t.object_id) AS ForeignKeys,
 JSON_QUERY((SELECT c.column_id AS Ordinal,c.name AS Name,c.system_type_id AS TypeID,c.user_type_id AS UserTypeID,
 c.max_length AS MaxLength,c.precision AS Precision,c.scale AS Scale,c.is_nullable AS Nullable,
 c.is_identity AS IdentityColumn,c.is_computed AS Computed,c.generated_always_type AS Generated,c.is_sparse AS Sparse,c.is_filestream AS FileStream,c.is_column_set AS ColumnSet,
 c.collation_name AS Collation,dc.definition AS DefaultSQL,
 COALESCE((SELECT ic.key_ordinal FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id=i.object_id AND ic.index_id=i.index_id WHERE i.object_id=t.object_id AND i.is_primary_key=1 AND ic.column_id=c.column_id),0) AS KeyOrdinal
 FROM sys.columns c LEFT JOIN sys.default_constraints dc ON dc.object_id=c.default_object_id WHERE c.object_id=t.object_id ORDER BY c.column_id FOR JSON PATH,INCLUDE_NULL_VALUES)) AS Columns,
 JSON_QUERY((SELECT i.index_id AS ID,i.name AS Name,i.type AS Type,i.is_unique AS IsUnique,i.has_filter AS HasFilter,i.is_disabled AS Disabled,i.is_hypothetical AS Hypothetical,
 JSON_QUERY((SELECT c.name AS Name,ic.key_ordinal AS Ordinal,ic.is_included_column AS Included,ic.is_descending_key AS Descending FROM sys.index_columns ic JOIN sys.columns c ON c.object_id=ic.object_id AND c.column_id=ic.column_id WHERE ic.object_id=i.object_id AND ic.index_id=i.index_id ORDER BY ic.key_ordinal,ic.index_column_id FOR JSON PATH)) AS Columns
 FROM sys.indexes i WHERE i.object_id=t.object_id AND i.index_id>0 AND i.is_primary_key=0 ORDER BY i.index_id FOR JSON PATH)) AS Indexes
 FROM sys.tables t WHERE t.object_id=@object_id FOR JSON PATH,WITHOUT_ARRAY_WRAPPER`

type ddlCatalogColumn struct {
	Ordinal                                                           int
	Name                                                              string
	TypeID, UserTypeID                                                int
	MaxLength, Precision, Scale                                       int64
	Nullable, IdentityColumn, Computed, Sparse, FileStream, ColumnSet bool
	Generated, KeyOrdinal                                             int
	Collation                                                         *string
	DefaultSQL                                                        *string
}
type ddlCatalogIndexColumn struct {
	Name                 string
	Ordinal              int
	Included, Descending bool
}
type ddlCatalogIndex struct {
	ID                                          int
	Name                                        string
	Type                                        int
	IsUnique, HasFilter, Disabled, Hypothetical bool
	Columns                                     []ddlCatalogIndexColumn
}
type ddlTableCatalog struct {
	Version                                     int
	ObjectID                                    int64
	SchemaName, TableName                       string
	MemoryOptimized                             bool
	TemporalType, CheckConstraints, ForeignKeys int
	Columns                                     []ddlCatalogColumn
	Indexes                                     []ddlCatalogIndex
}

func decodeDDLTableCatalog(raw []byte) (ddlTableCatalog, error) {
	var catalog ddlTableCatalog
	if len(raw) == 0 || len(raw) > 1<<20 {
		return catalog, errSchema("native SQL Server catalog exceeds its frozen byte budget")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&catalog); err != nil {
		return catalog, errors.WrapError(errors.ErrExternalSourceSchemaDrift, err, "decode frozen SQL Server DDL catalog")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return catalog, errSchema("native SQL Server catalog has trailing data")
	}
	if _, err := catalog.commonTable(); err != nil {
		return catalog, err
	}
	return catalog, nil
}

var ddlNumericConstant = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?$`)

func ddlColumnDefault(expression *string, column txnfile.ColumnSchema) (*string, error) {
	if expression == nil {
		return nil, nil
	}
	value := strings.TrimSpace(*expression)
	// SQL Server surrounds scalar defaults with one or two parentheses.
	for strings.HasPrefix(value, "(") && strings.HasSuffix(value, ")") {
		value = strings.TrimSpace(value[1 : len(value)-1])
	}
	if strings.EqualFold(value, "NULL") {
		return nil, nil
	}
	switch column.Kind {
	case "text":
		if strings.HasPrefix(value, "N'") {
			value = value[1:]
		}
		if len(value) < 2 || value[0] != '\'' || value[len(value)-1] != '\'' {
			return nil, errSchema("native SQL Server text default must be a scalar literal")
		}
		inner := value[1 : len(value)-1]
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\'' {
				if i+1 >= len(inner) || inner[i+1] != '\'' {
					return nil, errSchema("native SQL Server default expression is not a scalar literal")
				}
				i++
			}
		}
		value = strings.ReplaceAll(inner, "''", "'")
	case "decimal":
		if !ddlNumericConstant.MatchString(value) {
			return nil, errSchema("native SQL Server numeric default must be an exact scalar")
		}
	default:
		return nil, errSchema("native SQL Server default type has no exact common adapter")
	}
	return &value, nil
}
func (catalog ddlTableCatalog) commonTable() (txnfile.TableSchema, error) {
	var table txnfile.TableSchema
	if catalog.Version != 1 || catalog.ObjectID <= 0 || !oraclebidir.CommonIdentifier(catalog.SchemaName) || !oraclebidir.CommonIdentifier(catalog.TableName) || catalog.MemoryOptimized || catalog.TemporalType != 0 || catalog.CheckConstraints != 0 || catalog.ForeignKeys != 0 || len(catalog.Columns) == 0 || len(catalog.Columns) > 1024 || len(catalog.Indexes) > 128 {
		return table, errSchema("native SQL Server catalog requires bounded ordinary scalar tables")
	}
	table.Name = catalog.SchemaName + "." + catalog.TableName
	keys := map[int]string{}
	names := map[string]bool{}
	previous := 0
	for _, c := range catalog.Columns {
		if c.Ordinal <= previous || !oraclebidir.CommonIdentifier(c.Name) || names[c.Name] || c.TypeID != c.UserTypeID || c.IdentityColumn || c.Computed || c.Generated != 0 || c.Sparse || c.FileStream || c.ColumnSet || c.KeyOrdinal < 0 {
			return table, errSchema("native SQL Server column identity or storage is unsupported")
		}
		previous = c.Ordinal
		names[c.Name] = true
		out := txnfile.ColumnSchema{Name: c.Name, Nullable: c.Nullable}
		switch c.TypeID {
		case 48, 52, 56, 127:
			out.Kind = "decimal"
			out.NativeType = map[int]string{48: "TINYINT", 52: "SMALLINT", 56: "INT", 127: "BIGINT"}[c.TypeID]
			out.IntegerBits = map[int]uint8{48: 8, 52: 16, 56: 32, 127: 64}[c.TypeID]
			out.Precision = map[int]int64{48: 3, 52: 5, 56: 10, 127: 19}[c.TypeID]
			out.Unsigned = c.TypeID == 48
		case 106, 108:
			if c.Precision > 38 {
				return table, errSchema("native SQL Server decimal precision exceeds source limits")
			}
			out.Kind, out.NativeType, out.Precision, out.Scale = "decimal", "DECIMAL", c.Precision, c.Scale
		case 231:
			if c.MaxLength <= 0 || c.MaxLength > 8000 || c.MaxLength%2 != 0 || c.Collation == nil || !strings.HasSuffix(*c.Collation, "_BIN2") {
				return table, errSchema("native SQL Server text requires bounded NVARCHAR and BIN2 collation")
			}
			out.Kind, out.NativeType, out.Length, out.Charset, out.Collation = "text", "NVARCHAR", c.MaxLength/2, "UTF16LE", *c.Collation
		case 165:
			if c.MaxLength > 8000 {
				return table, errSchema("native SQL Server binary exceeds source scalar limits")
			}
			out.Kind, out.NativeType, out.Length = "binary", "VARBINARY", c.MaxLength
		case 42:
			if c.Scale > 7 {
				return table, errSchema("native SQL Server datetime precision exceeds source limits")
			}
			out.Kind, out.NativeType, out.Scale = "datetime", fmt.Sprintf("DATETIME2(%d)", c.Scale), c.Scale
		default:
			return table, errSchema("native SQL Server scalar type has no common adapter")
		}
		if c.TypeID != 231 && c.Collation != nil {
			return table, errSchema("native SQL Server nontext column has unexpected collation")
		}
		var err error
		out.Default, err = ddlColumnDefault(c.DefaultSQL, out)
		if err != nil {
			return table, err
		}
		if c.KeyOrdinal > 0 {
			if _, exists := keys[c.KeyOrdinal]; exists || c.Nullable {
				return table, errSchema("native SQL Server primary key is ambiguous")
			}
			keys[c.KeyOrdinal] = c.Name
		}
		table.Columns = append(table.Columns, out)
	}
	for i := 1; i <= len(keys); i++ {
		key, ok := keys[i]
		if !ok {
			return table, errSchema("native SQL Server primary key ordinal is incomplete")
		}
		table.PrimaryKey = append(table.PrimaryKey, key)
	}
	for _, index := range catalog.Indexes {
		if index.ID <= 0 || !oraclebidir.CommonIdentifier(index.Name) || index.Type != 1 && index.Type != 2 || index.HasFilter || index.Disabled || index.Hypothetical || len(index.Columns) == 0 {
			return table, errSchema("native SQL Server index is not an ordinary column index")
		}
		out := txnfile.IndexSchema{Name: index.Name, Unique: index.IsUnique}
		for i, column := range index.Columns {
			if column.Ordinal != i+1 || column.Included || column.Descending || !names[column.Name] {
				return table, errSchema("native SQL Server index column order is unsupported")
			}
			out.Columns = append(out.Columns, column.Name)
		}
		table.Indexes = append(table.Indexes, out)
	}
	sort.Slice(table.Indexes, func(i, j int) bool { return table.Indexes[i].Name < table.Indexes[j].Name })
	if _, err := txnfile.EncodeSchema(txnfile.Schema{Version: 2, SourceKind: "mssql", SourceID: "mssql:catalog-validation", Tables: []txnfile.TableSchema{table}}); err != nil {
		return table, err
	}
	return table, nil
}

// planDDLTableAddition is the first supported native transition. Nullable
// defaults need original WITH VALUES intent and are refused until it is pinned.
func planDDLTableAddition(current txnfile.Schema, before, after ddlTableCatalog) (txnfile.Schema, []txnfile.SchemaOperation, error) {
	if current.Version != 2 || current.SourceKind != "mssql" || before.ObjectID != after.ObjectID || before.SchemaName != after.SchemaName || before.TableName != after.TableName || len(after.Columns) <= len(before.Columns) || len(after.Columns)-len(before.Columns) > 128 {
		return txnfile.Schema{}, nil, errSchema("native SQL Server transition is not a bounded original-table column addition")
	}
	oldTable, err := before.commonTable()
	if err != nil {
		return txnfile.Schema{}, nil, err
	}
	newTable, err := after.commonTable()
	if err != nil {
		return txnfile.Schema{}, nil, err
	}
	index := -1
	for i, table := range current.Tables {
		if table.Name == oldTable.Name {
			index = i
			if !reflect.DeepEqual(table, oldTable) {
				return txnfile.Schema{}, nil, errSchema("native SQL Server before catalog differs from frozen public schema")
			}
		}
	}
	if index < 0 || !reflect.DeepEqual(before.Columns, after.Columns[:len(before.Columns)]) || !reflect.DeepEqual(oldTable.Indexes, newTable.Indexes) || !reflect.DeepEqual(oldTable.PrimaryKey, newTable.PrimaryKey) {
		return txnfile.Schema{}, nil, errSchema("native SQL Server ADD carries unrelated catalog drift")
	}
	var operations []txnfile.SchemaOperation
	for i := len(before.Columns); i < len(after.Columns); i++ {
		column := newTable.Columns[i]
		if column.Nullable && column.Default != nil {
			return txnfile.Schema{}, nil, errSchema("native SQL Server nullable ADD default requires frozen WITH VALUES intent")
		}
		operations = append(operations, txnfile.SchemaOperation{Kind: "add-column", Table: oldTable.Name, Column: column.Name, Definition: &column})
	}
	evolved, err := txnfile.EvolveSchema(current, operations)
	if err != nil {
		return txnfile.Schema{}, nil, err
	}
	expected := current
	expected.Tables = append([]txnfile.TableSchema(nil), current.Tables...)
	expected.Tables[index] = newTable
	want, err := txnfile.EncodeSchema(expected)
	if err != nil {
		return txnfile.Schema{}, nil, err
	}
	got, err := txnfile.EncodeSchema(evolved)
	if err != nil {
		return txnfile.Schema{}, nil, err
	}
	if !bytes.Equal(want, got) {
		return txnfile.Schema{}, nil, errSchema("native SQL Server ADD does not explain complete after catalog")
	}
	return evolved, operations, nil
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
// Modified by TenSafe for TiBridge Community Edition.

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
)

// familyScalar uses the writer's existing exact scalar domain. No Oracle
// connection is involved; MySQL targets preserve empty text and binary values.
func familyScalar(c bidirectionalMySQLColumn) string {
	if strings.Contains(strings.ToLower(c.definition), "unsigned") {
		return ""
	}
	switch c.typ {
	case "decimal":
		if c.precision > 0 && c.precision <= 65 && c.scale >= 0 && c.scale <= 30 && c.scale <= c.precision {
			return "NUMBER"
		}
	case "varchar":
		if c.charset == "utf8mb4" && c.collation == "utf8mb4_bin" && c.length > 0 {
			return "VARCHAR2"
		}
	case "varbinary":
		if c.length > 0 {
			return "RAW"
		}
	case "datetime":
		if c.fsp >= 0 && c.fsp <= 6 {
			return fmt.Sprintf("TIMESTAMP(%d)", c.fsp)
		}
	}
	return ""
}

func checkFamilyLayout(ctx context.Context, db *sql.DB, table string) error {
	p := strings.Split(table, ".")
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 AND INDEX_NAME<>'PRIMARY'", p[0], p[1]).Scan(&n); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check bidirectional secondary uniqueness")
	}
	if n != 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL/TiDB requires primary-key-only uniqueness: " + table)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.PARTITIONS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND PARTITION_NAME IS NOT NULL", p[0], p[1]).Scan(&n); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "check bidirectional partition layout")
	}
	if n != 0 {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional MySQL/TiDB currently requires unpartitioned tables: " + table)
	}
	return nil
}

func familyShape(c bidirectionalMySQLColumn) string {
	return fmt.Sprintf("%s:%s:%s:%d:%d:%d:%d:%s:%s:%t", c.name, c.typ, c.definition, c.length, c.precision, c.scale, c.fsp, c.charset, c.collation, c.nullable)
}

func prepareMySQLFamilyBidirectional(ctx context.Context, o *Options, source, target *sql.DB, mapping *externalsource.MappingConfig, router *externalsource.Router, capture *Capture, store externalsource.CheckpointStore) (*oraclebidir.Writer, error) {
	invalid := func(s string) error { return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(s) }
	b := o.OracleBidirectional
	if capture.Wrap != nil || len(capture.Views) != 0 || capture.SkipUndecoded || mapping.AutoMap || len(mapping.Tables) == 0 || mapping.BinaryEncoding != externalsource.BinaryRaw || mapping.SchemaDrift == externalsource.SchemaDriftIgnoreAdditive {
		return nil, invalid("bidirectional MySQL/TiDB requires explicit ordinary tables, raw binary and complete images with strict schema handling")
	}
	sourceID, err := heterogeneousIdentity(ctx, source, b.PDURL)
	if err != nil {
		return nil, err
	}
	pd := b.TargetPDURL
	if pd == "" {
		pd = b.PDURL
	}
	targetID, err := heterogeneousIdentity(ctx, target, pd)
	if err != nil {
		return nil, err
	}
	if sourceID == targetID {
		return nil, invalid("bidirectional peers must have distinct physical database identities")
	}
	if o.Source == SourceTiDB && !strings.HasPrefix(sourceID, "tidb:") || o.Source == SourceMySQL && !strings.HasPrefix(sourceID, "mysql:") {
		return nil, invalid("source type differs from the physical source identity")
	}
	if strings.HasPrefix(sourceID, "tidb:") != strings.HasPrefix(targetID, "tidb:") {
		return nil, invalid("MySQL and TiDB bidirectional replication is outside TiBridge CE scope")
	}
	if err := checkMySQLOrigin(ctx, source, b.OriginTable); err != nil {
		return nil, err
	}
	if err := checkMySQLOrigin(ctx, target, b.TargetOriginTable); err != nil {
		return nil, err
	}
	var specs []oraclebidir.TableSpec
	var shapes []string
	for _, r := range mapping.Tables {
		if len(r.IgnoreColumns) != 0 || len(r.LargeObjects) != 0 || len(r.ColumnTypes) != 0 || len(r.Key) != 0 || len(r.SnapshotKey) != 0 {
			return nil, invalid("bidirectional mappings cannot omit columns or override keys/types")
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, invalid("unresolved bidirectional route")
		}
		dst := rule.TargetSchema + "." + rule.TargetTable
		if r.Source == b.OriginTable || dst == b.TargetOriginTable {
			return nil, invalid("origin ledger cannot be a business route")
		}
		sc, sk, err := describeBidirectionalMySQL(ctx, source, r.Source)
		if err != nil {
			return nil, err
		}
		dc, dk, err := describeBidirectionalMySQL(ctx, target, dst)
		if err != nil {
			return nil, err
		}
		if len(sc) == 0 || len(sc) != len(dc) || len(sk) == 0 {
			return nil, invalid("bidirectional peers require complete matching columns and primary keys")
		}
		if err := checkFamilyLayout(ctx, source, r.Source); err != nil {
			return nil, err
		}
		if err := checkFamilyLayout(ctx, target, dst); err != nil {
			return nil, err
		}
		dm := map[string]bidirectionalMySQLColumn{}
		for _, c := range dc {
			dm[c.name] = c
		}
		spec := oraclebidir.TableSpec{Source: r.Source, Target: dst}
		for _, c := range sc {
			dn, ignore := rule.TargetColumn(c.name)
			d, exists := dm[dn]
			original := d.name
			d.name = c.name
			if ignore || !exists || !reflect.DeepEqual(c, d) || familyScalar(c) == "" {
				return nil, invalid("incompatible bidirectional MySQL/TiDB scalar: " + r.Source + "." + c.name)
			}
			spec.Columns = append(spec.Columns, oraclebidir.Column{Name: c.name, Target: dn, Type: familyScalar(c)})
			shapes = append(shapes, r.Source+"="+familyShape(c), dst+"="+original+":"+familyShape(d))
		}
		mapped := make([]string, len(sk))
		for i, k := range sk {
			mapped[i], _ = rule.TargetColumn(k)
		}
		if !reflect.DeepEqual(mapped, dk) {
			return nil, invalid("bidirectional primary keys must map exactly")
		}
		specs = append(specs, spec)
	}
	writer, err := oraclebidir.NewMySQL(target, b.LocalSite, sourceID, b.TargetOriginTable, specs)
	if err != nil {
		return nil, err
	}
	writer.UseRawSourceBinary()
	payload, err := json.Marshal(struct {
		Options                                                                                 OracleBidirectionalOptions
		Source, Target, CheckpointSource, Mode, Applier, Schema, Table, Producer, SnapshotState string
		Specs                                                                                   []oraclebidir.TableSpec
		Shapes                                                                                  []string
	}{b, sourceID, targetID, o.SourceID, o.SnapshotMode, o.ApplierName, o.CheckpointSchema, o.CheckpointTable, o.TiDB.producerBinding, o.MySQL.SnapshotStateDir, specs, shapes})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "encode MySQL/TiDB bidirectional binding")
	}
	hash := sha256.Sum256(payload)
	o.oracleOriginBinding = hex.EncodeToString(hash[:])
	if err := bindBidirectional(ctx, o, target, store, o.oracleOriginBinding); err != nil {
		return nil, err
	}
	return writer, nil
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"net/url"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

// inspectTables uses startup admission without opening a state file, recording
// a handoff or creating a writer. The caller owns a previously bound target.
func inspectTables(ctx context.Context, cfg Config, binding Handoff, uri *url.URL, backend snapshotTarget) error {
	if !binding.IncrementalOnly {
		return bootstrapConfigError("table inspection requires incremental-only mode")
	}
	source, backend, closeCatalogs, err := openCatalogs(ctx, cfg, binding, uri, backend)
	if err != nil {
		return err
	}
	defer closeCatalogs()
	_, _, err = preflight(ctx, source, backend, binding, true)
	return err
}

func openCatalogs(ctx context.Context, cfg Config, binding Handoff, uri *url.URL, backend snapshotTarget) (
	*mysqlbinlog.TiDBSnapshot, snapshotTarget, func(), error,
) {
	names := make([]string, 0, len(binding.Routes))
	for _, route := range binding.Routes {
		names = append(names, route.Source)
	}
	source, err := mysqlbinlog.OpenTiDBTableSnapshot(ctx, cfg.SourceAddress, cfg.SourceUser, cfg.SourcePass,
		cfg.SourceTLS, cfg.ReadTimeout, binding.StartTS, names)
	if err != nil {
		return nil, nil, nil, err
	}
	closeSource := func() { _ = source.Close() }
	if backend != nil {
		return source, backend, closeSource, nil
	}
	sqlBackend, err := openSnapshotBackend(ctx, binding, uri)
	if err != nil {
		closeSource()
		return nil, nil, nil, err
	}
	return source, &sqlSnapshotTarget{sqlBackend}, func() {
		sqlBackend.Close()
		closeSource()
	}, nil
}

func checkSourceIndexes(info *common.TableInfo, incremental, guarded bool) error {
	name := info.TableName.Schema + "." + info.TableName.Table
	for _, index := range info.GetIndices() {
		if !index.Unique && !index.Primary {
			continue
		}
		if !index.Primary && !guarded {
			if incremental {
				return bootstrapConfigError("secondary unique keys require a conflict-protected incremental sink: " + name)
			}
			return bootstrapConfigError("secondary unique keys are outside first bootstrap scope: " + name)
		}
		if incremental {
			for _, col := range index.Columns {
				if col.Length > 0 {
					return bootstrapConfigError("incremental keys require full columns, not index prefixes: " + name + "." + index.Name.O)
				}
			}
		}
	}
	return nil
}

func writableColumn(column sqltarget.TargetColumn, guarded bool) bool {
	// Only PostgreSQL BY DEFAULT identity columns accept ordinary explicit
	// values. Never override GENERATED ALWAYS or write a computed column.
	return !column.Generated && (!column.Identity || guarded && column.IdentityByDefault)
}

func checkTargetKeys(info *common.TableInfo, table *mysqlbinlog.Table, catalog *sqltarget.TargetTable, guarded bool) error {
	if !guarded {
		// Full snapshots, their resumes and legacy feeds retain the old policy.
		if len(catalog.UniqueKeys) != 1 {
			return bootstrapConfigError("target must match all source columns and have one usable key: " + table.String())
		}
		for _, index := range catalog.Indexes {
			if index.Unique && !index.Disabled && !slices.Equal(index.Columns, catalog.UniqueKeys[0]) {
				return bootstrapConfigError("secondary unique keys are outside first bootstrap scope: " + table.String())
			}
		}
		return nil
	}

	// AdmitSnapshotTable already checks the row key and all column bindings.
	// Additionally require every enforced unique index to have a matching
	// complete key on both sides. Filtered, functional and deferrable indexes
	// are not usable conflict targets and must not disappear from this check.
	enforced := 0
	for _, index := range catalog.Indexes {
		if index.Unique && !index.Disabled {
			enforced++
		}
	}
	if enforced != len(catalog.UniqueKeys) {
		return bootstrapConfigError("incremental target requires ordinary, non-filtered unique indexes: " + table.String())
	}
	source := []externalsource.SourceUnique{{Name: "PRIMARY", Primary: true}}
	for _, off := range table.Key {
		source[0].Columns = append(source[0].Columns, table.Columns[off].Name)
	}
	for _, index := range info.GetIndices() {
		if index.Unique && !index.Primary {
			key := externalsource.SourceUnique{Name: index.Name.O}
			for _, c := range index.Columns {
				key.Columns = append(key.Columns, c.Name.O)
			}
			source = append(source, key)
		}
	}
	target := make([][]string, len(catalog.UniqueKeys))
	for i, key := range catalog.UniqueKeys {
		for _, off := range key {
			target[i] = append(target[i], catalog.Columns[off].Name)
		}
		// StructureNotes exempts a synthetic row key for platform-managed
		// snapshots. This path always owns an explicit upstream primary key.
		if externalsource.IsRowKey(target[i]) && !slices.ContainsFunc(source, func(u externalsource.SourceUnique) bool {
			return externalsource.IsRowKey(u.Columns)
		}) {
			return bootstrapConfigError("unmatched synthetic unique key in incremental target: " + table.String())
		}
	}
	if notes := externalsource.StructureNotes(source, nil, func(col string) (string, bool) { return col, true }, target); len(notes) != 0 {
		return bootstrapConfigError("incremental unique keys do not match: " + table.String() + ": " + strings.Join(notes, "; "))
	}
	return nil
}

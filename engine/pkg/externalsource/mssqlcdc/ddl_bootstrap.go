// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclebidir"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

func ddlQualified(name string) string {
	parts := strings.Split(name, ".")
	return quoteIdent(parts[0]) + "." + quoteIdent(parts[1])
}
func verifyDDLSource(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, source string) error {
	var database, fork string
	if err := db.QueryRowContext(ctx, "SELECT CONVERT(nvarchar(36),database_guid),CONVERT(nvarchar(36),recovery_fork_guid) FROM sys.database_recovery_status WHERE database_id=DB_ID()").Scan(&database, &fork); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "read original SQL Server bootstrap source")
	}
	if "mssql:"+database+":"+fork != source {
		return errSchema("SQL Server bootstrap physical database incarnation changed")
	}
	return nil
}
func (a *ddlBootstrapArtifact) materialize(ctx context.Context) error {
	if ready, err := a.load(ctx); err != nil || ready {
		return err
	}
	cfg := a.cfg
	ctx, cancel := context.WithTimeout(ctx, cfg.FenceTimeout)
	defer cancel()
	if err := verifyDDLSource(ctx, cfg.DB, cfg.SourceID); err != nil {
		return err
	}
	// Wait for fresh CDC instances without holding catalog locks needed by the
	// capture job. The actual physical identities are read again under locks.
	instances := []string{cfg.ControlInstance, cfg.FenceInstance}
	for _, name := range cfg.Tables {
		instances = append(instances, name)
	}
	sort.Strings(instances)
	for _, name := range instances {
		for {
			var start []byte
			if err := cfg.DB.QueryRowContext(ctx, "SELECT start_lsn FROM cdc.change_tables WHERE capture_instance=@p1", name).Scan(&start); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCapture, err, "wait for original SQL Server bootstrap capture")
			}
			if len(start) > 0 {
				if _, err := LSNFromBytes(start); err != nil {
					return err
				}
				break
			}
			if err := externalsource.Wait(ctx, 100*time.Millisecond); err != nil {
				return err
			}
		}
	}
	lock, err := cfg.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "begin frozen SQL Server full copy")
	}
	defer lock.Rollback()
	if err := verifyDDLSource(ctx, lock, cfg.SourceID); err != nil {
		return err
	}
	control, err := readDDLCaptureIdentity(ctx, lock, cfg.ControlInstance)
	if err != nil {
		return err
	}
	var controlSchema, controlTable string
	if err := lock.QueryRowContext(ctx, "SELECT SCHEMA_NAME(schema_id),name FROM sys.tables WHERE object_id=@p1", control.TableID).Scan(&controlSchema, &controlTable); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "resolve original DDL control table")
	}
	controlName := controlSchema + "." + controlTable
	if _, err := oraclebidir.CommonTable(controlName); err != nil {
		return err
	}
	if _, business := cfg.Tables[controlName]; business || controlName == cfg.FenceTable {
		return errSchema("SQL Server DDL control table aliases selected business or fence")
	}
	names := make([]string, 0, len(cfg.Tables)+1)
	for name := range cfg.Tables {
		names = append(names, name)
	}
	names = append(names, controlName)
	sort.Strings(names)
	for _, name := range names {
		var count int64
		if err := lock.QueryRowContext(ctx, "SELECT COUNT_BIG(*) FROM "+ddlQualified(name)+" WITH (TABLOCK,HOLDLOCK)").Scan(&count); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "lock frozen SQL Server business and control tables")
		}
	}
	// A rename/replacement between discovery and locking must not change which
	// physical control object the frozen boundary protects.
	var actualControl int64
	if err := lock.QueryRowContext(ctx, "SELECT OBJECT_ID(@p1,N'U')", controlName).Scan(&actualControl); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "verify locked original SQL Server control object")
	}
	if actualControl != control.TableID {
		return errSchema("SQL Server original control object changed before bootstrap locks")
	}
	producer, err := readDDLProducerIdentity(ctx, lock, cfg.Producer)
	if err != nil {
		return err
	}
	h := ddlBootstrapHeader{Version: 1, Config: a.config, Identity: ddlJournalIdentity{SourceID: cfg.SourceID, Binding: cfg.Binding, ControlInstance: cfg.ControlInstance, Producer: &producer, Instances: map[int64]string{}, Captures: map[string]ddlCaptureIdentity{cfg.ControlInstance: control}}, Schema: txnfile.Schema{Version: 2, SourceKind: "mssql", SourceID: cfg.SourceID}, Catalogs: map[int64]ddlTableCatalog{}}
	for _, name := range names {
		if name == controlName {
			continue
		}
		pin, err := readDDLCaptureIdentity(ctx, lock, cfg.Tables[name])
		if err != nil {
			return err
		}
		var text string
		if err := lock.QueryRowContext(ctx, ddlTableCatalogSQL, sql.Named("object_id", pin.TableID)).Scan(&text); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "freeze original SQL Server business catalog")
		}
		catalog, err := decodeDDLTableCatalog([]byte(text))
		if err != nil {
			return err
		}
		if catalog.SchemaName+"."+catalog.TableName != name || h.Identity.Instances[pin.TableID] != "" {
			return errSchema("SQL Server locked business table differs from its original capture")
		}
		if err := verifyDDLNativeLayout(ctx, lock, pin, catalog); err != nil {
			return err
		}
		table, err := catalog.commonTable()
		if err != nil {
			return err
		}
		h.Identity.Instances[pin.TableID] = pin.Name
		h.Identity.Captures[pin.Name] = pin
		h.Catalogs[pin.TableID] = catalog
		h.Schema.Tables = append(h.Schema.Tables, table)
	}
	fence, err := readDDLCaptureIdentity(ctx, lock, cfg.FenceInstance)
	if err != nil {
		return err
	}
	h.Fence = fence
	if fence.TableID == control.TableID || h.Identity.Instances[fence.TableID] != "" {
		return errSchema("SQL Server bootstrap fence aliases another original object")
	}
	var fenceText string
	if err := lock.QueryRowContext(ctx, ddlTableCatalogSQL, sql.Named("object_id", fence.TableID)).Scan(&fenceText); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "read original SQL Server fence catalog")
	}
	fenceCatalog, err := decodeDDLTableCatalog([]byte(fenceText))
	if err != nil {
		return err
	}
	if fenceCatalog.SchemaName+"."+fenceCatalog.TableName != cfg.FenceTable || len(fenceCatalog.Columns) != 1 || fenceCatalog.Columns[0].Name != "TOKEN" || fenceCatalog.Columns[0].TypeID != 231 || fenceCatalog.Columns[0].MaxLength != 128 || fenceCatalog.Columns[0].Nullable || fenceCatalog.Columns[0].KeyOrdinal != 1 {
		return errSchema("SQL Server original fence needs a TOKEN NVARCHAR(64) BIN2 primary key")
	}
	if err := verifyDDLNativeLayout(ctx, lock, fence, fenceCatalog); err != nil {
		return err
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "generate SQL Server native bootstrap fence")
	}
	text := hex.EncodeToString(token[:])
	if _, err := cfg.DB.ExecContext(ctx, "INSERT INTO "+ddlQualified(cfg.FenceTable)+" ([TOKEN]) VALUES (@p1)", text); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "commit original SQL Server full-copy fence")
	}
	for {
		var raw []byte
		err := cfg.DB.QueryRowContext(ctx, "SELECT [__$start_lsn] FROM [cdc]."+quoteIdent(fence.Name+"_CT")+" WHERE [TOKEN]=@p1 AND [__$operation]=2", text).Scan(&raw)
		if err == nil {
			h.Identity.Start, err = LSNFromBytes(raw)
			if err != nil {
				return err
			}
			break
		}
		if err != sql.ErrNoRows {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "read original SQL Server full-copy fence")
		}
		if err := externalsource.Wait(ctx, 100*time.Millisecond); err != nil {
			return err
		}
	}
	for _, pin := range h.Identity.Captures {
		if err := verifyDDLCapture(ctx, lock, pin, h.Identity.Start.Next()); err != nil {
			return err
		}
	}
	if err := verifyDDLCapture(ctx, lock, fence, h.Identity.Start); err != nil {
		return err
	}
	source := strings.Split(cfg.SourceID, ":")
	schemaBytes, err := txnfile.EncodeSchema(h.Schema)
	if err != nil {
		return err
	}
	h.Start = txnfile.CaptureStart{Schema: ddlBootstrapHash(schemaBytes), Checkpoint: externalsource.Checkpoint{Position: StreamPosition(source[2], h.Identity.Start)}}
	if cfg.Snapshot {
		h.Start.SnapshotID, err = ddlBootstrapGeneration(h)
		if err != nil {
			return err
		}
	}
	if err := a.begin(h); err != nil {
		return err
	}
	if cfg.Snapshot {
		for _, table := range h.Schema.Tables {
			order := make([]string, len(table.PrimaryKey))
			for i, key := range table.PrimaryKey {
				order[i] = quoteIdent(key)
			}
			rows, err := lock.QueryContext(ctx, "SELECT "+strings.Join(ddlScalarExpressions(table), ",")+" FROM "+ddlQualified(table.Name)+" ORDER BY "+strings.Join(order, ","))
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceCapture, err, "read frozen SQL Server full-copy rows")
			}
			var batch []externalsource.RowChange
			cost := 0
			flush := func() error {
				if len(batch) == 0 {
					return nil
				}
				seq := a.header.Cursor.Sequence + 1
				txn := externalsource.Txn{Snapshot: true, Position: externalsource.Position{File: "mssql-full:" + h.Start.SnapshotID + "/" + strconv.FormatUint(seq, 10)}, Checkpoint: &h.Start.Checkpoint, Rows: batch}
				if err := a.append(txn); err != nil {
					return err
				}
				batch = nil
				cost = 0
				return nil
			}
			for rows.Next() {
				values := make([]any, len(table.Columns))
				dest := make([]any, len(values))
				for i := range values {
					dest[i] = &values[i]
				}
				if err := rows.Scan(dest...); err != nil {
					rows.Close()
					return errors.WrapError(errors.ErrExternalSourceCapture, err, "scan frozen SQL Server full-copy row")
				}
				raw, columns, err := decodeDDLScalars(table, values)
				if err != nil {
					rows.Close()
					return err
				}
				if len(raw) > cfg.MaxBytes {
					rows.Close()
					return errSchema("SQL Server frozen source row exceeds its byte budget")
				}
				if cost+len(raw) > cfg.MaxBytes {
					if err := flush(); err != nil {
						rows.Close()
						return err
					}
				}
				batch = append(batch, externalsource.RowChange{SourceTable: table.Name, Op: externalsource.OpInsert, After: columns})
				cost += len(raw)
				if len(batch) >= cfg.SnapshotChunkRows {
					if err := flush(); err != nil {
						rows.Close()
						return err
					}
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return errors.WrapError(errors.ErrExternalSourceCapture, err, "finish frozen SQL Server full-copy rows")
			}
			if err := rows.Close(); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCapture, err, "close frozen SQL Server full-copy rows")
			}
			if err := flush(); err != nil {
				return err
			}
		}
		if err := a.append(externalsource.Txn{Position: h.Start.Checkpoint.Position}); err != nil {
			return err
		}
	}
	if err := verifyDDLProducer(ctx, lock, h.Identity.Producer); err != nil {
		return err
	}
	// The immutable ready record is synced while business/control table locks
	// still fence all source writes and DDL. Publication never rereads these rows.
	return a.ready(ctx)
}
func (a *ddlBootstrapArtifact) verifySource(ctx context.Context) error {
	tx, err := a.cfg.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "verify frozen SQL Server bootstrap source")
	}
	defer tx.Rollback()
	if err := verifyDDLSource(ctx, tx, a.cfg.SourceID); err != nil {
		return err
	}
	if err := verifyDDLProducer(ctx, tx, a.header.Identity.Producer); err != nil {
		return err
	}
	for _, pin := range a.header.Identity.Captures {
		if err := verifyDDLCapture(ctx, tx, pin, a.header.Identity.Start.Next()); err != nil {
			return err
		}
		if catalog, ok := a.header.Catalogs[pin.TableID]; ok {
			if err := verifyDDLNativeLayout(ctx, tx, pin, catalog); err != nil {
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "finish frozen SQL Server bootstrap source verification")
	}
	return nil
}

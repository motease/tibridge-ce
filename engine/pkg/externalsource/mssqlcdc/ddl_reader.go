// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"database/sql"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
)

// Identity of the original physical CDC table, not just a reusable instance
// name. DDL events pin ObjectID/Created inside the original DDL transaction;
// Start records its observed retention floor, which cleanup may advance.
type ddlCaptureIdentity struct {
	Name              string
	TableID, ObjectID int64
	Created           string
	Start             LSN
}

func (c ddlCaptureIdentity) valid() bool {
	return c.Name != "" && len(c.Name) <= 128 && utf8.ValidString(c.Name) && !strings.ContainsRune(c.Name, 0) && c.TableID > 0 && c.ObjectID > 0 && c.Created != "" && len(c.Created) <= 33 && !c.Start.IsZero()
}

const ddlCaptureIdentitySQL = `SELECT ct.source_object_id,ct.object_id,CONVERT(varchar(33),t.create_date,126),ct.start_lsn
 FROM cdc.change_tables ct JOIN sys.tables t ON t.object_id=ct.object_id
 WHERE ct.capture_instance=@p1 AND t.schema_id=SCHEMA_ID(N'cdc') AND t.name=ct.capture_instance+N'_CT'`

func readDDLCaptureIdentity(ctx context.Context, tx interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, name string) (ddlCaptureIdentity, error) {
	c := ddlCaptureIdentity{Name: name}
	var start []byte
	if err := tx.QueryRowContext(ctx, ddlCaptureIdentitySQL, name).Scan(&c.TableID, &c.ObjectID, &c.Created, &start); err != nil {
		return c, errors.WrapError(errors.ErrExternalSourceCapture, err, "read original native DDL capture identity")
	}
	var err error
	c.Start, err = LSNFromBytes(start)
	if err != nil {
		return c, err
	}
	if !c.valid() {
		return c, errSchema("native DDL capture identity is incomplete")
	}
	return c, nil
}
func validateDDLCaptures(identity ddlJournalIdentity, instances map[int64]string, captures map[string]ddlCaptureIdentity) error {
	if identity.ControlInstance == "" {
		if len(captures) != 0 {
			return errSchema("native DDL captures have no original control binding")
		}
		return nil
	}
	if identity.Producer == nil || !identity.Producer.valid() {
		return errSchema("native DDL capture has no original producer binding")
	}
	if len(captures) != len(instances)+1 {
		return errSchema("native DDL original capture set is incomplete")
	}
	control, ok := captures[identity.ControlInstance]
	if !ok || !control.valid() {
		return errSchema("native DDL original control capture is missing")
	}
	if _, business := instances[control.TableID]; business {
		return errSchema("native DDL control aliases a business table")
	}
	names := map[string]bool{identity.ControlInstance: true}
	objects := map[int64]bool{control.ObjectID: true}
	for id, name := range instances {
		c, ok := captures[name]
		if !ok || !c.valid() || c.Name != name || c.TableID != id || names[name] || objects[c.ObjectID] {
			return errSchema("native DDL capture differs from original physical table")
		}
		names[name] = true
		objects[c.ObjectID] = true
	}
	for name, c := range captures {
		if name != c.Name || !names[name] {
			return errSchema("native DDL capture set contains an unrelated instance")
		}
	}
	return nil
}
func verifyDDLCapture(ctx context.Context, tx *sql.Tx, expected ddlCaptureIdentity, required LSN) error {
	actual, err := readDDLCaptureIdentity(ctx, tx, expected.Name)
	if err != nil {
		return err
	}
	if actual.Name != expected.Name || actual.TableID != expected.TableID || actual.ObjectID != expected.ObjectID || actual.Created != expected.Created || actual.Start.Compare(expected.Start) < 0 {
		return errSchema("native DDL capture table was replaced or rebound")
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_min_lsn(@p1)", expected.Name).Scan(&raw); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL capture retention")
	}
	minimum, err := LSNFromBytes(raw)
	if err != nil {
		return err
	}
	if minimum.IsZero() || minimum.Compare(required) > 0 || actual.Start.Compare(required) > 0 {
		return errPositionLost("native DDL capture history no longer covers the confirmed source boundary")
	}
	return nil
}

type ddlReadCommit struct {
	Commit    LSN
	Rows      []ddlNativeRow
	Events    []ddlNativeBoundary
	NoChanges bool
}

// Read a complete committed group under serializable CDC reads. Cleanup cannot
// remove already checked history while the group is being assembled. No source
// catalog is read: all business layouts come from the frozen bootstrap/events.
func readNextDDLCommit(ctx context.Context, db *sql.DB, state ddlJournalState, maxEntries, maxBytes int) (result *ddlReadCommit, err error) {
	if db == nil || state.Pending != nil || state.Identity.ControlInstance == "" || maxEntries <= 0 || maxEntries > 100000 || maxBytes < 4096 || maxBytes > 64<<20 {
		return nil, errSchema("native DDL reader needs a bound source, recovered pending group and bounded input")
	}
	if err := validateDDLCaptures(state.Identity, state.Instances, state.Captures); err != nil {
		return nil, err
	}
	if len(state.Catalogs) != len(state.Instances) {
		return nil, errSchema("native DDL reader has no original frozen catalogs")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: false})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "begin native DDL read")
	}
	defer tx.Rollback()
	var database, fork string
	if err := tx.QueryRowContext(ctx, "SELECT CONVERT(nvarchar(36),database_guid),CONVERT(nvarchar(36),recovery_fork_guid) FROM sys.database_recovery_status WHERE database_id=DB_ID()").Scan(&database, &fork); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL physical source")
	}
	if "mssql:"+database+":"+fork != state.Identity.SourceID {
		return nil, errSchema("native DDL physical database incarnation changed")
	}
	if err := verifyDDLProducer(ctx, tx, state.Identity.Producer); err != nil {
		return nil, err
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&raw); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL harvest horizon")
	}
	if len(raw) == 0 {
		return nil, errPositionLost("native DDL original CDC harvest horizon disappeared")
	}
	horizon, err := LSNFromBytes(raw)
	if err != nil {
		return nil, err
	}
	if horizon.Compare(state.Confirmed) < 0 {
		return nil, errPositionLost("native DDL harvested source moved behind its confirmed LSN")
	}
	// Even an idle reader validates the original tables and retention. Skipping
	// this check could hide capture replacement indefinitely on an idle source.
	names := []string{state.Identity.ControlInstance}
	ids := make([]int64, 0, len(state.Instances))
	for id := range state.Instances {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		names = append(names, state.Instances[id])
	}
	earliest := horizon
	found := false
	for _, name := range names {
		if err := verifyDDLCapture(ctx, tx, state.Captures[name], state.Confirmed.Next()); err != nil {
			return nil, err
		}
		var next []byte
		query := "SELECT MIN([__$start_lsn]) FROM [cdc]." + quoteIdent(name+"_CT") + " WHERE [__$start_lsn]>@p1 AND [__$start_lsn]<=@p2"
		if err := tx.QueryRowContext(ctx, query, state.Confirmed.Bytes(), horizon.Bytes()).Scan(&next); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "find next native DDL commit")
		}
		if len(next) > 0 {
			lsn, err := LSNFromBytes(next)
			if err != nil {
				return nil, err
			}
			if !found || lsn.Compare(earliest) < 0 {
				earliest = lsn
			}
			found = true
		}
	}
	if horizon == state.Confirmed {
		if err := tx.Commit(); err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "finish idle native DDL read")
		}
		return nil, nil
	}
	result = &ddlReadCommit{Commit: earliest, NoChanges: !found}
	if found {
		events, err := readDDLControlEvents(ctx, tx, state, earliest, maxEntries, maxBytes)
		if err != nil {
			return nil, err
		}
		result.Events = events
		// Epochs sharing a native commit are all read, then the historical selector
		// chooses exactly one projection for every original image.
		layouts := map[string]ddlTableCatalog{}
		captures := map[string]ddlCaptureIdentity{}
		for _, id := range ids {
			catalog := state.Catalogs[id]
			if catalog.ObjectID != id {
				return nil, errSchema("native DDL frozen table identity differs")
			}
			layouts[state.Instances[id]] = catalog
			captures[state.Instances[id]] = state.Captures[state.Instances[id]]
		}
		for _, event := range events {
			catalog, err := decodeDDLTableCatalog(event.Catalog)
			if err != nil {
				return nil, err
			}
			if event.AfterCapture == nil || catalog.ObjectID != event.TableID {
				return nil, errSchema("native DDL event has no original after capture")
			}
			layouts[event.AfterInstance] = catalog
			captures[event.AfterInstance] = *event.AfterCapture
		}
		cost := 0
		for _, event := range events {
			cost += len(event.Catalog)
		}
		instances := make([]string, 0, len(layouts))
		for name := range layouts {
			instances = append(instances, name)
		}
		sort.Strings(instances)
		for _, name := range instances {
			if name != state.Instances[captures[name].TableID] {
				if err := verifyDDLCapture(ctx, tx, captures[name], earliest); err != nil {
					return nil, err
				}
			}
			rows, err := readDDLNativeRows(ctx, tx, captures[name], layouts[name], earliest, maxEntries-len(events)-len(result.Rows), maxBytes-cost)
			if err != nil {
				return nil, err
			}
			for _, row := range rows {
				cost += len(row.Image)
			}
			result.Rows = append(result.Rows, rows...)
		}
		// Repeat physical identity and retention checks after acquiring CDC
		// data locks, closing the name-replacement gap before row reads.
		captures[state.Identity.ControlInstance] = state.Captures[state.Identity.ControlInstance]
		postNames := make([]string, 0, len(captures))
		for name := range captures {
			postNames = append(postNames, name)
		}
		sort.Strings(postNames)
		for _, name := range postNames {
			pin := captures[name]
			required := state.Confirmed.Next()
			if _, old := state.Captures[name]; !old {
				required = earliest
			}
			if err := verifyDDLCapture(ctx, tx, pin, required); err != nil {
				return nil, err
			}
		}
		if _, err := orderDDLCommit(earliest, state.Instances, result.Rows, result.Events, maxEntries, maxBytes); err != nil {
			return nil, err
		}
	}
	if err := verifyDDLHistory(ctx, tx, state, horizon, result.Events, maxEntries); err != nil {
		return nil, err
	}
	if err := verifyDDLProducer(ctx, tx, state.Identity.Producer); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "finish complete native DDL read")
	}
	return result, nil
}

func readDDLControlEvents(ctx context.Context, tx *sql.Tx, state ddlJournalState, commit LSN, maxEntries, maxBytes int) ([]ddlNativeBoundary, error) {
	table := "[cdc]." + quoteIdent(state.Identity.ControlInstance+"_CT")
	query := "SELECT TOP (" + strconv.Itoa(maxEntries+1) + ") [__$seqval],[__$operation],CONVERT(varchar(20),[EVENT_ID]),[TABLE_ID],CONVERT(varbinary(max),[BEFORE_INSTANCE]),CONVERT(varbinary(max),[AFTER_INSTANCE]),[AFTER_CAPTURE_ID],CONVERT(varbinary(max),[AFTER_CAPTURE_CREATED]),DATALENGTH([CATALOG]),CASE WHEN DATALENGTH([CATALOG])<=@p2 THEN CONVERT(varbinary(max),[CATALOG]) END FROM " + table + " WHERE [__$start_lsn]=@p1 ORDER BY [__$seqval],[__$operation]"
	rows, err := tx.QueryContext(ctx, query, commit.Bytes(), maxBytes)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "read original native DDL events")
	}
	var events []ddlNativeBoundary
	cost := 0
	for rows.Next() {
		var seq []byte
		var operation, nativeBytes int
		var id string
		var tableID, captureID int64
		var before, after, created, catalog []byte
		if err := rows.Scan(&seq, &operation, &id, &tableID, &before, &after, &captureID, &created, &nativeBytes, &catalog); err != nil {
			rows.Close()
			return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "scan native DDL event")
		}
		if operation != 2 || nativeBytes <= 0 || nativeBytes > maxBytes || len(events) >= maxEntries {
			rows.Close()
			return nil, errSchema("native DDL events were changed or exceed the complete group budget")
		}
		beforeName, err := CommonNVarChar(before)
		if err != nil {
			rows.Close()
			return nil, err
		}
		afterName, err := CommonNVarChar(after)
		if err != nil {
			rows.Close()
			return nil, err
		}
		creation, err := CommonNVarChar(created)
		if err != nil {
			rows.Close()
			return nil, err
		}
		text, err := CommonNVarChar(catalog)
		if err != nil {
			rows.Close()
			return nil, err
		}
		sequence, err := LSNFromBytes(seq)
		if err != nil {
			rows.Close()
			return nil, err
		}
		event := ddlNativeBoundary{Commit: commit, Sequence: sequence, TableID: tableID, EventID: id, BeforeInstance: beforeName, AfterInstance: afterName, Catalog: []byte(text)}
		event.AfterCapture = &ddlCaptureIdentity{Name: afterName, TableID: tableID, ObjectID: captureID, Created: creation}
		cost += len(text)
		if cost > maxBytes {
			rows.Close()
			return nil, errSchema("native DDL events exceed aggregate byte budget")
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "finish native DDL events")
	}
	if err := rows.Close(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "close native DDL events")
	}
	// Resolve the retained start LSN only for the physical object pinned by the event,
	// never by adopting whatever happens to have that instance name today.
	for i := range events {
		pin := events[i].AfterCapture
		actual, err := readDDLCaptureIdentity(ctx, tx, pin.Name)
		if err != nil {
			return nil, err
		}
		if actual.TableID != pin.TableID || actual.ObjectID != pin.ObjectID || actual.Created != pin.Created || actual.Start.Compare(commit) > 0 || actual.Start.Compare(state.Confirmed) <= 0 {
			return nil, errSchema("native DDL after capture differs from its original event identity or capture interval")
		}
		*pin = actual
	}
	return events, nil
}

func readDDLNativeRows(ctx context.Context, tx *sql.Tx, capture ddlCaptureIdentity, catalog ddlTableCatalog, commit LSN, maxRows, maxBytes int) ([]ddlNativeRow, error) {
	if maxRows < 0 || maxBytes <= 0 {
		return nil, errSchema("native DDL whole commit exceeds its aggregate budget")
	}
	table, err := catalog.commonTable()
	if err != nil {
		return nil, err
	}
	if err := verifyDDLNativeLayout(ctx, tx, capture, catalog); err != nil {
		return nil, err
	}
	expressions := append([]string{"[__$seqval]", "[__$operation]"}, ddlScalarExpressions(table)...)
	query := "SELECT TOP (" + strconv.Itoa(maxRows+1) + ") " + strings.Join(expressions, ",") + " FROM [cdc]." + quoteIdent(capture.Name+"_CT") + " WHERE [__$start_lsn]=@p1 ORDER BY [__$seqval],[__$operation]"
	rows, err := tx.QueryContext(ctx, query, commit.Bytes())
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL historical rows")
	}
	var result []ddlNativeRow
	cost := 0
	for rows.Next() {
		var seq []byte
		var op int
		values := make([]any, len(table.Columns))
		dest := []any{&seq, &op}
		for i := range values {
			dest = append(dest, &values[i])
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "scan native DDL historical row")
		}
		if len(result) >= maxRows {
			rows.Close()
			return nil, errSchema("native DDL whole commit exceeds its original image count budget")
		}
		sequence, err := LSNFromBytes(seq)
		if err != nil {
			rows.Close()
			return nil, err
		}
		encoded, _, err := decodeDDLScalars(table, values)
		if err != nil {
			rows.Close()
			return nil, err
		}
		cost += len(encoded)
		if cost > maxBytes {
			rows.Close()
			return nil, errSchema("native DDL whole commit exceeds its image byte budget")
		}
		result = append(result, ddlNativeRow{Commit: commit, Sequence: sequence, TableID: capture.TableID, Instance: capture.Name, Operation: op, Image: encoded})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "finish native DDL historical rows")
	}
	if err := rows.Close(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "close native DDL historical rows")
	}
	return result, nil
}

// Derive the next physical capture set from the original events. No live
// metadata can substitute a missing historical identity during recovery.
func ddlAfterCaptures(identity ddlJournalIdentity, instances map[int64]string, captures map[string]ddlCaptureIdentity, entries []ddlOrderedEntry) (map[string]ddlCaptureIdentity, error) {
	if identity.ControlInstance == "" {
		if err := validateDDLCaptures(identity, instances, captures); err != nil {
			return nil, err
		}
		return nil, nil
	}
	if err := validateDDLCaptures(identity, instances, captures); err != nil {
		return nil, err
	}
	nextInstances := map[int64]string{}
	for id, name := range instances {
		nextInstances[id] = name
	}
	next := map[string]ddlCaptureIdentity{}
	for name, c := range captures {
		next[name] = c
	}
	for _, entry := range entries {
		if entry.DDL == nil {
			continue
		}
		event := entry.DDL
		pin := event.AfterCapture
		if pin == nil || !pin.valid() || pin.Name != event.AfterInstance || pin.TableID != event.TableID || nextInstances[event.TableID] != event.BeforeInstance || pin.Start.Compare(event.Commit) > 0 {
			return nil, errSchema("native DDL event lost its original capture identity")
		}
		delete(next, event.BeforeInstance)
		next[event.AfterInstance] = *pin
		nextInstances[event.TableID] = event.AfterInstance
	}
	if err := validateDDLCaptures(identity, nextInstances, next); err != nil {
		return nil, err
	}
	return next, nil
}

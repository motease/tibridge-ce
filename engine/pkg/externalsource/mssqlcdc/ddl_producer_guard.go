// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
)

// A database-scoped DDL trigger is part of the original producer, not merely
// an optional optimization of the CDC reader. Pin its exact definition/events.
type ddlProducerIdentity struct {
	Name, Created, Digest string
	ObjectID              int64
	Events                []string
}

func (p ddlProducerIdentity) valid() bool {
	b, err := hex.DecodeString(p.Digest)
	if p.Name == "" || len(p.Name) > 128 || !utf8.ValidString(p.Name) || strings.ContainsRune(p.Name, 0) || p.Created == "" || len(p.Created) > 33 || p.ObjectID <= 0 || err != nil || len(b) != 32 || hex.EncodeToString(b) != p.Digest || len(p.Events) == 0 || len(p.Events) > 512 {
		return false
	}
	alter := false
	for i, event := range p.Events {
		if event == "" || len(event) > 128 || i > 0 && p.Events[i-1] >= event {
			return false
		}
		alter = alter || event == "ALTER_TABLE"
	}
	return alter
}

const ddlProducerIdentitySQL = `SELECT t.object_id,CONVERT(varchar(33),t.create_date,126),t.is_disabled,
 DATALENGTH(m.definition),CASE WHEN DATALENGTH(m.definition)<=1048576 THEN CONVERT(varbinary(max),m.definition) END,
 (SELECT type_desc AS Name FROM sys.trigger_events WHERE object_id=t.object_id ORDER BY type_desc FOR JSON PATH)
 FROM sys.triggers t JOIN sys.sql_modules m ON m.object_id=t.object_id WHERE t.parent_class=0 AND t.name=@p1`

func readDDLProducerIdentity(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, name string) (ddlProducerIdentity, error) {
	p := ddlProducerIdentity{Name: name}
	var disabled bool
	var size sql.NullInt64
	var definition []byte
	var events string
	if err := db.QueryRowContext(ctx, ddlProducerIdentitySQL, name).Scan(&p.ObjectID, &p.Created, &disabled, &size, &definition, &events); err != nil {
		return p, errors.WrapError(errors.ErrExternalSourceCapture, err, "read original native DDL producer identity")
	}
	if disabled || !size.Valid || size.Int64 <= 0 || size.Int64 > 1<<20 || int64(len(definition)) != size.Int64 || len(events) > 65536 {
		return p, errSchema("native DDL producer is disabled, encrypted or exceeds its definition budget")
	}
	var registered []struct{ Name string }
	if err := json.Unmarshal([]byte(events), &registered); err != nil {
		return p, errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL producer events")
	}
	for _, event := range registered {
		p.Events = append(p.Events, event.Name)
	}
	digest := sha256.Sum256(definition)
	p.Digest = hex.EncodeToString(digest[:])
	if !p.valid() {
		return p, errSchema("native DDL producer has no original ALTER_TABLE registration")
	}
	return p, nil
}
func verifyDDLProducer(ctx context.Context, tx *sql.Tx, expected *ddlProducerIdentity) error {
	if expected == nil || !expected.valid() {
		return errSchema("native DDL reader has no original producer identity")
	}
	actual, err := readDDLProducerIdentity(ctx, tx, expected.Name)
	if err != nil {
		return err
	}
	if !ddlEqual(actual, *expected) {
		return errSchema("native DDL producer identity, definition or events changed")
	}
	return nil
}

// CDC's DDL LSN can precede its transaction's commit LSN. Track it separately
// and reconcile all harvested future headers before crossing a missing event.
// Table DDL holds Sch-M through commit, so native/history order agrees per table.
func verifyDDLHistory(ctx context.Context, tx *sql.Tx, state ddlJournalState, horizon LSN, events []ddlNativeBoundary, maxEntries int) error {
	type header struct {
		ID               string
		Table            int64
		Commit, Sequence LSN
	}
	headers := map[int64][]header{}
	seen := map[string]bool{}
	query := "SELECT TOP (" + strconv.Itoa(maxEntries+1) + ") [__$start_lsn],[__$seqval],[__$operation],EVENT_ID,TABLE_ID FROM [cdc]." + quoteIdent(state.Identity.ControlInstance+"_CT") + " WHERE [__$start_lsn]>@p1 AND [__$start_lsn]<=@p2 ORDER BY [__$start_lsn],[__$seqval]"
	rows, err := tx.QueryContext(ctx, query, state.Confirmed.Bytes(), horizon.Bytes())
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL history event headers")
	}
	for rows.Next() {
		var commit, sequence []byte
		var op int
		var id, table int64
		if err := rows.Scan(&commit, &sequence, &op, &id, &table); err != nil {
			rows.Close()
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "scan native DDL history event header")
		}
		c, err := LSNFromBytes(commit)
		if err != nil {
			rows.Close()
			return err
		}
		seq, err := LSNFromBytes(sequence)
		if err != nil {
			rows.Close()
			return err
		}
		key := strconv.FormatInt(id, 10)
		if op != 2 || id <= 0 || seen[key] || len(seen) >= maxEntries || state.Instances[table] == "" || c.Compare(state.Confirmed) <= 0 || c.Compare(horizon) > 0 || seq.IsZero() {
			rows.Close()
			return errSchema("native DDL history event header is incomplete or exceeds its budget")
		}
		seen[key] = true
		headers[table] = append(headers[table], header{ID: key, Table: table, Commit: c, Sequence: seq})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "finish native DDL history headers")
	}
	if err := rows.Close(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "close native DDL history headers")
	}
	matched := map[string]LSN{}
	names := make([]string, 0, len(state.Captures))
	for name := range state.Captures {
		names = append(names, name)
	}
	sort.Strings(names)
	count := 0
	for _, name := range names {
		pin := state.Captures[name]
		from := state.History[pin.TableID]
		if from.IsZero() {
			return errSchema("native DDL history has no original independent boundary")
		}
		query := "SELECT TOP (" + strconv.Itoa(maxEntries+1) + ") source_object_id,ddl_lsn FROM cdc.ddl_history WHERE object_id=@p1 AND ddl_lsn>@p2 AND ddl_lsn<=@p3 ORDER BY ddl_lsn"
		rows, err := tx.QueryContext(ctx, query, pin.ObjectID, from.Bytes(), horizon.Bytes())
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL history coverage")
		}
		index := 0
		last := from
		for rows.Next() {
			var table int64
			var raw []byte
			if err := rows.Scan(&table, &raw); err != nil {
				rows.Close()
				return errors.WrapError(errors.ErrExternalSourceCapture, err, "scan native DDL history coverage")
			}
			position, err := LSNFromBytes(raw)
			if err != nil {
				rows.Close()
				return err
			}
			count++
			expected := headers[pin.TableID]
			if count > maxEntries || table != pin.TableID || index >= len(expected) || position.Compare(last) <= 0 || position.Compare(horizon) > 0 || position.Compare(expected[index].Sequence) >= 0 {
				rows.Close()
				return errSchema("native CDC DDL history is not covered by original ordered producer events")
			}
			matched[expected[index].ID] = position
			last = position
			index++
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "finish native DDL history coverage")
		}
		if err := rows.Close(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "close native DDL history coverage")
		}
		if index != len(headers[pin.TableID]) {
			return errSchema("native ordered DDL event has no original CDC DDL history")
		}
	}
	for i := range events {
		event := &events[i]
		position, ok := matched[event.EventID]
		if !ok {
			return errSchema("native current DDL event has no original history position")
		}
		found := false
		for _, h := range headers[event.TableID] {
			if h.ID == event.EventID && h.Commit == event.Commit && h.Sequence == event.Sequence {
				found = true
				break
			}
		}
		if !found {
			return errSchema("native current DDL event differs from its original header")
		}
		event.NativeLSN = position
	}
	return nil
}
func initialDDLHistory(identity ddlJournalIdentity) map[int64]LSN {
	if identity.ControlInstance == "" {
		return nil
	}
	history := map[int64]LSN{}
	for _, pin := range identity.Captures {
		history[pin.TableID] = identity.Start
	}
	return history
}
func advanceDDLHistory(state ddlJournalState, entries []ddlOrderedEntry) (map[int64]LSN, error) {
	if state.Identity.ControlInstance == "" {
		return nil, nil
	}
	next := map[int64]LSN{}
	for id, position := range state.History {
		next[id] = position
	}
	for _, entry := range entries {
		if entry.DDL != nil {
			event := entry.DDL
			if event.NativeLSN.Compare(next[event.TableID]) <= 0 || event.NativeLSN.Compare(event.Sequence) >= 0 {
				return nil, errSchema("native DDL history position does not follow original independent boundary")
			}
			next[event.TableID] = event.NativeLSN
		}
	}
	return next, nil
}

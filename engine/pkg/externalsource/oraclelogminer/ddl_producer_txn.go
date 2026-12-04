// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"sort"
	"strings"
)

// Each fragment retains its redo boundary so a journal restart can discard
// fragments it is about to mine again, just like ordinary transaction rows.
type ddlProducerRow struct {
	SCN      uint64
	RowID    string `json:",omitempty"`
	UndoneAt uint64 `json:",omitempty"`
	Entry    ddlProducerEntry
}

func producerEvents(rows []ddlProducerRow, binding string, maxBytes, maxRows int) ([]ddlProducerEvent, error) {
	return producerEventsWithCache(rows, binding, maxBytes, maxRows, nil)
}

func producerEventsWithCache(rows []ddlProducerRow, binding string, maxBytes, maxRows int, cache *ddlXMLCache) ([]ddlProducerEvent, error) {
	groups := map[uint64][]ddlProducerEntry{}
	for _, row := range rows {
		if row.SCN == 0 || row.UndoneAt != 0 && row.UndoneAt < row.SCN {
			return nil, errUnsupported("Oracle DDL producer row has no native SCN")
		}
		if row.UndoneAt != 0 {
			continue
		}
		groups[row.Entry.ID] = append(groups[row.Entry.ID], row.Entry)
	}
	var ids []uint64
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	events := make([]ddlProducerEvent, 0, len(ids))
	for _, id := range ids {
		event, err := decodeDDLProducerEventWithCache(groups[id], binding, maxBytes, maxRows, cache)
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(event.Event, "BEFORE:") {
			return nil, errUnsupported("Oracle DDL transaction requires a BEFORE catalog event")
		}
		events = append(events, event)
	}
	return events, nil
}

func (a *assembler) captureDDLProducer(r minedRow) error {
	if r.Op == opDelete && r.Rollback {
		t := a.open[r.XID]
		if t == nil || r.RowID == "" {
			return errUnsupported("Oracle DDL catalog undo lacks its original row identity")
		}
		for i := len(t.ddlCatalogRows) - 1; i >= 0; i-- {
			row := &t.ddlCatalogRows[i]
			if row.RowID == r.RowID && row.UndoneAt == 0 && row.SCN <= r.SCN {
				row.UndoneAt = r.SCN
				return nil
			}
		}
		return errUnsupported("Oracle DDL catalog undo cannot match an active fragment")
	}
	if r.Op != opInsert || r.Rollback {
		return errUnsupported("Oracle DDL catalog producer rows must be immutable inserts")
	}
	entry, err := producerEntry(r)
	if err != nil {
		return err
	}
	t := a.txn(r.XID, r.SCN)
	if r.XID == "" || r.SCN == 0 || t.rows.len() != 0 {
		return errUnsupported("Oracle DDL producer lacks its original schema transaction")
	}
	size := len(entry.Payload) + len(entry.Kind) + len(r.RowID) + 160
	if len(t.ddlCatalogRows) >= a.ddlProducer.MaxRows || size > a.ddlMaxBytes-t.ddlBytes {
		return errUnsupported("Oracle DDL catalog transaction exceeds capture budget")
	}
	t.ddlCatalogRows = append(t.ddlCatalogRows, ddlProducerRow{SCN: r.SCN, RowID: r.RowID, Entry: entry})
	t.ddlBytes += size
	return nil
}

func activeDDLProducerRows(rows []ddlProducerRow) bool {
	for _, row := range rows {
		if row.UndoneAt == 0 {
			return true
		}
	}
	return false
}

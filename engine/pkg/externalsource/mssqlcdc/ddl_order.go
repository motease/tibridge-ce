// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"encoding/json"
	"sort"
)

// ddlNativeRow retains one original CDC image with its capture-instance
// identity. Image belongs to that instance's frozen layout, never today's table.
type ddlNativeRow struct {
	Commit, Sequence LSN
	TableID          int64
	Instance         string
	Operation        int
	Image            []byte
}

type ddlNativeBoundary struct {
	Commit, Sequence              LSN
	NativeLSN                     LSN
	TableID                       int64
	EventID                       string
	BeforeInstance, AfterInstance string
	Catalog                       []byte
	AfterCapture                  *ddlCaptureIdentity `json:",omitempty"`
}

type ddlOrderedEntry struct {
	Row *ddlNativeRow
	DDL *ddlNativeBoundary
}

// orderDDLCommit selects exactly one historical projection per original CDC
// image. Epochs change at the DDL event's seqval, including within one commit.
// It returns no prefix on missing coverage, inconsistent epochs or overflow.
// Publication and durable acknowledgement belong to the later capture layer.
func orderDDLCommit(commit LSN, initial map[int64]string, rows []ddlNativeRow, boundaries []ddlNativeBoundary, maxEntries, maxBytes int) ([]ddlOrderedEntry, error) {
	if commit.IsZero() || len(initial) == 0 || maxEntries <= 0 || maxEntries > 100000 || maxBytes <= 0 || maxBytes > 64<<20 || len(initial) > maxEntries || len(rows) > maxEntries || len(boundaries) > maxEntries-len(rows) {
		return nil, errSchema("native DDL commit exceeds input limits or lacks its original identity")
	}
	cost := 0
	for _, row := range rows {
		if len(row.Instance) > 128 || len(row.Image) > maxBytes-cost {
			return nil, errSchema("native CDC input exceeds bounded identity or byte budget")
		}
		cost += len(row.Image)
	}
	for _, event := range boundaries {
		if len(event.EventID) > 256 || len(event.BeforeInstance) > 128 || len(event.AfterInstance) > 128 || len(event.Catalog) > maxBytes-cost {
			return nil, errSchema("native DDL input exceeds bounded identity or byte budget")
		}
		cost += len(event.Catalog)
	}
	raw, err := json.Marshal(struct {
		Rows []ddlNativeRow
		DDL  []ddlNativeBoundary
	}{rows, boundaries})
	if err != nil {
		return nil, errSchema("cannot encode native DDL commit")
	}
	if len(raw) > maxBytes {
		return nil, errSchema("native DDL commit exceeds encoded byte budget")
	}
	active := make(map[int64]string, len(initial))
	known := make(map[int64]map[string]bool, len(initial))
	for id, instance := range initial {
		if id <= 0 || instance == "" || len(instance) > 128 {
			return nil, errSchema("native DDL initial capture identity missing")
		}
		active[id] = instance
		known[id] = map[string]bool{instance: true}
	}
	events := append([]ddlNativeBoundary(nil), boundaries...)
	sort.Slice(events, func(i, j int) bool { return events[i].Sequence.Compare(events[j].Sequence) < 0 })
	seenEvents := map[string]bool{}
	for i, event := range events {
		if event.Commit != commit || event.Sequence.IsZero() || event.EventID == "" || seenEvents[event.EventID] || event.TableID <= 0 || event.BeforeInstance == "" || event.AfterInstance == "" || event.BeforeInstance == event.AfterInstance || len(event.Catalog) == 0 || i > 0 && events[i-1].Sequence == event.Sequence {
			return nil, errSchema("native DDL boundary identity or ordering is inconsistent")
		}
		seenEvents[event.EventID] = true
		if known[event.TableID] == nil || !known[event.TableID][event.BeforeInstance] || known[event.TableID][event.AfterInstance] {
			return nil, errSchema("native DDL capture identity is absent or reused")
		}
		known[event.TableID][event.AfterInstance] = true
	}
	changes := append([]ddlNativeRow(nil), rows...)
	sort.Slice(changes, func(i, j int) bool {
		a, b := changes[i], changes[j]
		if c := a.Sequence.Compare(b.Sequence); c != 0 {
			return c < 0
		}
		if a.TableID != b.TableID {
			return a.TableID < b.TableID
		}
		if a.Operation != b.Operation {
			return a.Operation < b.Operation
		}
		return a.Instance < b.Instance
	})
	var result []ddlOrderedEntry
	eventIndex := 0
	advance := func() error {
		event := events[eventIndex]
		if active[event.TableID] != event.BeforeInstance {
			return errSchema("native DDL capture-instance chain differs from frozen history")
		}
		active[event.TableID] = event.AfterInstance
		copy := event
		copy.Catalog = append([]byte(nil), event.Catalog...)
		if event.AfterCapture != nil {
			pin := *event.AfterCapture
			copy.AfterCapture = &pin
		}
		result = append(result, ddlOrderedEntry{DDL: &copy})
		eventIndex++
		return nil
	}
	for i := 0; i < len(changes); {
		first := changes[i]
		if first.Commit != commit || first.Sequence.IsZero() || first.TableID <= 0 || first.Instance == "" || first.Operation < 1 || first.Operation > 4 || len(first.Image) == 0 {
			return nil, errSchema("native CDC image identity is incomplete")
		}
		for eventIndex < len(events) && events[eventIndex].Sequence.Compare(first.Sequence) < 0 {
			if err := advance(); err != nil {
				return nil, err
			}
		}
		if eventIndex < len(events) && events[eventIndex].Sequence == first.Sequence {
			return nil, errSchema("native DDL and business image have ambiguous sequence")
		}
		j := i
		var selected *ddlNativeRow
		instances := map[string]bool{}
		for j < len(changes) && changes[j].Sequence == first.Sequence && changes[j].TableID == first.TableID && changes[j].Operation == first.Operation {
			row := changes[j]
			if row.Commit != commit || len(row.Image) == 0 || row.Instance == "" || instances[row.Instance] || !known[row.TableID][row.Instance] {
				return nil, errSchema("duplicate or inconsistent native CDC projection")
			}
			instances[row.Instance] = true
			if row.Instance == active[row.TableID] {
				copy := row
				copy.Image = append([]byte(nil), row.Image...)
				selected = &copy
			}
			j++
		}
		if selected == nil {
			return nil, errSchema("original active capture-instance image missing")
		}
		result = append(result, ddlOrderedEntry{Row: selected})
		i = j
	}
	for eventIndex < len(events) {
		if err := advance(); err != nil {
			return nil, err
		}
	}
	return result, nil
}

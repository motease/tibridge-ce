// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"sort"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
)

// ddlHistoryMaxBytes bounds retained recovery history independently of the
// per-window/per-catalog budget. A long-running stream must not spend that
// window budget again on every previously committed DDL.
const ddlHistoryMaxBytes = 64 << 20

var ddlSchemaSections = []string{"TABLE", "OBJECT", "COLUMN", "INDEX", "KEY", "TRIGGER"}

type ddlSchemaEpoch struct {
	SCN      uint64
	EventIDs []uint64 `json:",omitempty"`
	Sections map[string]string
}

// ddlSchemaState retains both replay metadata and historical segment layouts.
// ThroughSCN is a fenced catalog boundary, not a downstream acknowledgement.
// A caller must mine through it before publishing any prepared schema barrier.
type ddlSchemaState struct {
	Version                              int
	Binding, SourceID, Charset, NCharset string
	Namespaces                           []string
	BaselineHead, Head, ThroughSCN       uint64
	Epochs                               []ddlSchemaEpoch
	maxBytes                             int
}

func (s *ddlSchemaState) event(epoch ddlSchemaEpoch) (ddlProducerEvent, error) {
	return s.eventWithCache(epoch, nil)
}

func (s *ddlSchemaState) eventWithCache(epoch ddlSchemaEpoch, cache *ddlXMLCache) (ddlProducerEvent, error) {
	entries := []ddlProducerEntry{{1, 1, "BINDING", s.Binding}, {1, 2, "EVENT", "TAIL"}, {1, 3, "SQL", "frozen catalog"}}
	for _, kind := range ddlSchemaSections {
		entries = append(entries, ddlProducerEntry{1, len(entries) + 1, kind, epoch.Sections[kind]})
	}
	entries = append(entries, ddlProducerEntry{1, len(entries) + 1, "END", "complete"})
	return decodeDDLProducerEventWithCache(entries, s.Binding, s.maxBytes, len(entries), cache)
}

// A private, unpublished snapshot can restart after business DDL. Its initial
// schema contains that committed prefix; only later native events are replayed.
func newDDLBootstrapState(p ddlCatalogProducer, sourceID, charset, ncharset string, bootstrap ddlCatalogTail, maxBytes int) (*ddlSchemaState, error) {
	if bootstrap.SCN == 0 || bootstrap.Event.Binding != p.Binding || bootstrap.Head == 0 && len(bootstrap.EventIDs) != 0 || bootstrap.Head > 0 && (len(bootstrap.EventIDs) == 0 || bootstrap.EventIDs[len(bootstrap.EventIDs)-1] != bootstrap.Head) {
		return nil, errSchema("Oracle DDL bootstrap requires its complete fenced event head")
	}
	var previous uint64
	for _, id := range bootstrap.EventIDs {
		if id <= previous || id > bootstrap.Head {
			return nil, errSchema("Oracle DDL bootstrap event identities are incomplete or reordered")
		}
		previous = id
	}

	s := &ddlSchemaState{Version: 1, Binding: p.Binding, SourceID: sourceID, Charset: charset, NCharset: ncharset, Namespaces: slices.Clone(p.Schemas), BaselineHead: bootstrap.Head, Head: bootstrap.Head, ThroughSCN: bootstrap.SCN, Epochs: []ddlSchemaEpoch{{SCN: bootstrap.SCN, Sections: maps.Clone(bootstrap.Event.Sections)}}, maxBytes: maxBytes}
	// SQL/event framing is not historical schema metadata.
	for kind := range s.Epochs[0].Sections {
		if !slices.Contains(ddlSchemaSections, kind) {
			delete(s.Epochs[0].Sections, kind)
		}
	}
	data, err := json.Marshal(s)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL bootstrap state")
	}
	return restoreDDLSchemaState(data, p, sourceID, maxBytes)
}

func restoreDDLSchemaState(data []byte, p ddlCatalogProducer, sourceID string, maxBytes int) (*ddlSchemaState, error) {
	if maxBytes <= 0 || len(data) > ddlHistoryMaxBytes {
		return nil, errSchema("Oracle full DDL state exceeds its budget")
	}
	var s ddlSchemaState
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle full DDL state")
	}
	if s.Version != 1 || s.Binding == "" || s.Binding != p.Binding || s.SourceID != sourceID || !slices.Equal(s.Namespaces, p.Schemas) || len(s.Epochs) == 0 || s.ThroughSCN < s.Epochs[len(s.Epochs)-1].SCN || s.Head < s.BaselineHead || s.Head-s.BaselineHead < uint64(len(s.Epochs)-1) || len(s.Epochs) == 1 && s.Head != s.BaselineHead {
		return nil, errSchema("Oracle full DDL state has a different source or boundary")
	}
	s.maxBytes = maxBytes
	h, err := newDDLCatalogHistory(s.Charset, s.NCharset, ddlHistoryMaxBytes)
	if err != nil {
		return nil, err
	}
	head := s.BaselineHead
	cache := newDDLHistoryXMLCache()
	for i, epoch := range s.Epochs {
		if i == 0 && len(epoch.EventIDs) != 0 || i > 0 && (len(epoch.EventIDs) < 1 || len(epoch.EventIDs) > 2) {
			return nil, errSchema("Oracle saved DDL epoch lacks native event identities")
		}
		for _, id := range epoch.EventIDs {
			if id <= head {
				return nil, errSchema("Oracle saved DDL event identities moved backwards")
			}
			head = id
		}
		if len(epoch.Sections) != len(ddlSchemaSections) {
			return nil, errSchema("Oracle DDL epoch requires all frozen catalog sections")
		}
		event, err := s.eventWithCache(epoch, cache)
		if err != nil {
			return nil, err
		}
		if _, err = commonOracleDDLSchema(event, s.SourceID, s.Namespaces, s.Charset, s.NCharset); err != nil {
			return nil, err
		}
		if err = h.append(epoch.SCN, event.Tables); err != nil {
			return nil, err
		}
	}
	if head != s.Head {
		return nil, errSchema("Oracle saved DDL head differs from its epoch identities")
	}
	return &s, nil
}

func sameDDLSchemaCatalog(a, b ddlProducerEvent) bool {
	// Queries order rows deterministically; compare parsed values so XML framing
	// or NULL/empty ROWSET differences do not change the frozen meaning.
	for _, kind := range ddlSchemaSections {
		left, e := a.catalogRows(kind)
		if e != nil {
			return false
		}
		right, e := b.catalogRows(kind)
		if e != nil || !reflect.DeepEqual(left, right) {
			return false
		}
	}
	return true
}

func (s *ddlSchemaState) history() (*ddlCatalogHistory, error) {
	h, err := newDDLCatalogHistory(s.Charset, s.NCharset, ddlHistoryMaxBytes)
	if err != nil {
		return nil, err
	}
	cache := newDDLHistoryXMLCache()
	for _, epoch := range s.Epochs {
		event, err := s.eventWithCache(epoch, cache)
		if err != nil {
			return nil, err
		}
		if err = h.append(epoch.SCN, event.Tables); err != nil {
			return nil, err
		}
	}
	return h, nil
}

// advance closes a complete mined DDL batch against the fenced event head.
// It prepares an immutable decoder before any following DML is translated.
// Failure leaves the original state untouched and publishes nothing.
func (s *ddlSchemaState) advance(p ddlCatalogProducer, groups map[uint64]committedDDL, tail ddlCatalogTail) (*ddlSchemaState, map[uint64][]txnfile.SchemaOperation, error) {
	return s.advanceWithVerifiedPrefix(p, groups, tail, nil)
}

// advanceWithVerifiedPrefix may reuse only an independent, byte-equivalent
// journal-validated prefix. Native fence/catalog closure and encoded history
// budgets are still checked; new DDL or any prefix difference uses full restore.
func (s *ddlSchemaState) advanceWithVerifiedPrefix(p ddlCatalogProducer, groups map[uint64]committedDDL, tail ddlCatalogTail, verified *ddlSchemaState) (*ddlSchemaState, map[uint64][]txnfile.SchemaOperation, error) {
	if tail.SCN < s.ThroughSCN || tail.Head < s.Head || tail.Event.Binding != s.Binding || p.Binding != s.Binding || !slices.Equal(p.Schemas, s.Namespaces) || len(groups) > p.MaxRows {
		return nil, nil, errSchema("Oracle DDL closure moved behind its bound fence")
	}
	var expectedIDs []uint64
	for i, id := range tail.EventIDs {
		if id == 0 || i > 0 && id <= tail.EventIDs[i-1] {
			return nil, nil, errSchema("Oracle fenced event identities are not ordered")
		}
		if id > s.Head {
			expectedIDs = append(expectedIDs, id)
		}
	}
	if tail.Head != 0 && (len(tail.EventIDs) == 0 || tail.EventIDs[len(tail.EventIDs)-1] != tail.Head) || tail.Head == 0 && len(tail.EventIDs) != 0 {
		return nil, nil, errSchema("Oracle fence head differs from its complete event set")
	}
	previous, err := s.event(s.Epochs[len(s.Epochs)-1])
	if err != nil {
		return nil, nil, err
	}
	var sequences []uint64
	events := map[uint64][]ddlProducerEvent{}
	for seq, group := range groups {
		if group.SCN <= s.ThroughSCN || group.SCN > tail.SCN || seq>>16 != group.SCN || group.XID == "" || group.Thread == 0 || group.CatalogBinding != s.Binding {
			return nil, nil, errSchema("Oracle DDL batch lies outside its original fenced commit")
		}
		if _, err := validateDDLRecords(group.Records); err != nil {
			return nil, nil, err
		}
		if len(group.Records) == 0 {
			return nil, nil, errSchema("Oracle DDL closure lacks original native records")
		}
		for _, record := range group.Records {
			if record.XID != group.XID || record.SCN > group.SCN {
				return nil, nil, errSchema("Oracle DDL closure has a record outside its original commit")
			}
		}
		for _, row := range group.CatalogRows {
			if row.SCN > group.SCN || row.UndoneAt > group.SCN {
				return nil, nil, errSchema("Oracle DDL closure has catalog redo after its commit")
			}
		}
		events[seq], err = producerEvents(group.CatalogRows, s.Binding, p.MaxBytes, p.MaxRows)
		if err != nil {
			return nil, nil, err
		}
		if len(events[seq]) == 0 {
			return nil, nil, errSchema("Oracle DDL closure has no committed catalog event")
		}
		sequences = append(sequences, seq)
	}
	sort.Slice(sequences, func(i, j int) bool { return sequences[i] < sequences[j] })
	next := *s
	next.Epochs = slices.Clone(s.Epochs)
	plans := map[uint64][]txnfile.SchemaOperation{}
	head, scn := s.Head, s.ThroughSCN
	var actualIDs []uint64
	for i, seq := range sequences {
		batch := events[seq]
		for _, event := range batch {
			actualIDs = append(actualIDs, event.ID)
		}
		group := groups[seq]
		if group.SCN <= scn || batch[0].ID <= head || !sameDDLSchemaCatalog(previous, batch[0]) {
			return nil, nil, errSchema("Oracle DDL closure omits or rewrites a native catalog boundary")
		}
		after := tail.Event
		if i+1 < len(sequences) {
			after = events[sequences[i+1]][0]
		}
		_, _, plans[seq], err = planOracleCommonDDL(batch, after, s.SourceID, s.Namespaces, s.Charset, s.NCharset)
		if err != nil {
			return nil, nil, err
		}
		sections := map[string]string{}
		for _, kind := range ddlSchemaSections {
			sections[kind] = after.Sections[kind]
		}
		next.Epochs = append(next.Epochs, ddlSchemaEpoch{SCN: group.SCN, EventIDs: slices.Clone(actualIDs[len(actualIDs)-len(batch):]), Sections: sections})
		head, scn = batch[len(batch)-1].ID, group.SCN
		previous = after
	}
	if !slices.Equal(actualIDs, expectedIDs) || head != tail.Head || !sameDDLSchemaCatalog(previous, tail.Event) {
		return nil, nil, errSchema("Oracle fenced event head is not fully covered by native commits")
	}
	next.Head, next.ThroughSCN = tail.Head, tail.SCN
	data, err := json.Marshal(&next)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle closed DDL state")
	}

	// With no new original DDL, all catalog sections are exactly those already
	// validated from the durable paired history. Re-parsing every historical XML
	// section cannot add proof. Keep the full serialization/budget check and
	// return private containers so callers cannot mutate the trusted prefix.
	if len(groups) == 0 && verified != nil && verified != s && reflect.DeepEqual(s, verified) {
		if s.maxBytes <= 0 || len(data) > ddlHistoryMaxBytes {
			return nil, nil, errSchema("Oracle full DDL state exceeds its budget")
		}
		private, _ := cloneDDLPreparation(&next, nil)
		return private, plans, nil
	}
	restored, err := restoreDDLSchemaState(data, p, s.SourceID, s.maxBytes)
	return restored, plans, err
}

func (s *ddlSchemaState) extends(old *ddlSchemaState) bool {
	return s.BaselineHead == old.BaselineHead && s.Binding == old.Binding && s.SourceID == old.SourceID && s.Charset == old.Charset && s.NCharset == old.NCharset && slices.Equal(s.Namespaces, old.Namespaces) && s.Head >= old.Head && (len(s.Epochs) > len(old.Epochs) || s.Head == old.Head) && s.ThroughSCN >= old.ThroughSCN && len(s.Epochs) >= len(old.Epochs) && reflect.DeepEqual(s.Epochs[:len(old.Epochs)], old.Epochs)
}

// replayPlan recreates an unacknowledged DDL from its saved original outbox,
// using the exact after epoch already sealed before the previous process died.
func (s *ddlSchemaState) replayPlan(p ddlCatalogProducer, seq uint64, group committedDDL) (txnfile.Schema, txnfile.Schema, []txnfile.SchemaOperation, error) {
	return s.replayPlanWithCache(p, seq, group, nil)
}

func (s *ddlSchemaState) replayPlanWithCache(p ddlCatalogProducer, seq uint64, group committedDDL, cache *ddlXMLCache) (txnfile.Schema, txnfile.Schema, []txnfile.SchemaOperation, error) {
	var empty txnfile.Schema
	at := sort.Search(len(s.Epochs), func(i int) bool { return s.Epochs[i].SCN >= group.SCN })
	if at <= 0 || at >= len(s.Epochs) || s.Epochs[at].SCN != group.SCN || group.SCN > s.ThroughSCN || seq>>16 != group.SCN || group.CatalogBinding != s.Binding || p.Binding != s.Binding || !slices.Equal(p.Schemas, s.Namespaces) {
		return empty, empty, nil, errSchema("Oracle replay DDL lacks its frozen original commit epoch")
	}
	if _, err := validateDDLRecords(group.Records); err != nil {
		return empty, empty, nil, err
	}
	if len(group.Records) == 0 || group.XID == "" || group.Thread == 0 {
		return empty, empty, nil, errSchema("Oracle replay DDL lacks its original native records")
	}
	for _, record := range group.Records {
		if record.XID != group.XID || record.SCN > group.SCN {
			return empty, empty, nil, errSchema("Oracle replay DDL native record lies outside its commit")
		}
	}
	for _, row := range group.CatalogRows {
		if row.SCN > group.SCN || row.UndoneAt > group.SCN {
			return empty, empty, nil, errSchema("Oracle replay DDL catalog row lies outside its commit")
		}
	}
	events, err := producerEventsWithCache(group.CatalogRows, s.Binding, p.MaxBytes, p.MaxRows, cache)
	if err != nil {
		return empty, empty, nil, err
	}
	ids := make([]uint64, len(events))
	for i, event := range events {
		ids[i] = event.ID
	}
	if len(events) == 0 || !slices.Equal(ids, s.Epochs[at].EventIDs) {
		return empty, empty, nil, errSchema("Oracle replay DDL event set differs from its frozen epoch")
	}
	before, err := s.eventWithCache(s.Epochs[at-1], cache)
	if err != nil {
		return empty, empty, nil, err
	}
	if !sameDDLSchemaCatalog(before, events[0]) {
		return empty, empty, nil, errSchema("Oracle replay DDL rewrites its frozen before catalog")
	}
	after, err := s.eventWithCache(s.Epochs[at], cache)
	if err != nil {
		return empty, empty, nil, err
	}
	return planOracleCommonDDL(events, after, s.SourceID, s.Namespaces, s.Charset, s.NCharset)
}

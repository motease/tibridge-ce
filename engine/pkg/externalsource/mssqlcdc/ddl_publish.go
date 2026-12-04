// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"go.etcd.io/bbolt"
)

// A mixed native commit is assembled in full before publication. The common
// stream needs exclusive schema barriers, so it carries ordered segments with
// the same original SourceCommitID. Only the last segment advances the native
// LSN. This preserves recovery/order; it does not promise target DDL atomicity.
type ddlPublicationPart struct {
	Txn        externalsource.Txn
	After      *txnfile.Schema
	Operations []txnfile.SchemaOperation
}
type ddlPublicationPlan struct {
	Before        txnfile.Schema
	Base          externalsource.Checkpoint
	BaseCursor    txnfile.Cursor
	Parts         []ddlPublicationPart
	AfterCatalogs map[int64]ddlTableCatalog
}

func ddlEqual(a, b any) bool {
	x, e := json.Marshal(a)
	y, f := json.Marshal(b)
	return e == nil && f == nil && bytes.Equal(x, y)
}

func validateDDLCatalogs(schema txnfile.Schema, catalogs map[int64]ddlTableCatalog, instances map[int64]string) error {
	if schema.Version != 2 || schema.SourceKind != "mssql" || len(schema.Tables) != len(catalogs) || len(catalogs) != len(instances) {
		return errSchema("native DDL requires the complete original catalog and capture instances")
	}
	if _, err := txnfile.EncodeSchema(schema); err != nil {
		return err
	}
	names := map[string]bool{}
	for id, c := range catalogs {
		if id != c.ObjectID || instances[id] == "" {
			return errSchema("native DDL catalog physical table differs")
		}
		table, err := c.commonTable()
		if err != nil {
			return err
		}
		if names[table.Name] {
			return errSchema("native DDL catalog repeats a logical table")
		}
		names[table.Name] = true
		found := false
		for _, t := range schema.Tables {
			if t.Name == table.Name {
				found = ddlEqual(t, table)
				break
			}
		}
		if !found {
			return errSchema("native DDL frozen catalog differs from common schema")
		}
	}
	return nil
}

// Images are produced by the Go CDC reader as canonical JSON maps. Requiring
// an exact round trip also rejects duplicate keys and invalid UTF-8/surrogates
// instead of allowing encoding/json to silently replace source bytes.
func decodeDDLImage(raw []byte, table txnfile.TableSchema) ([]externalsource.Column, error) {
	if !utf8.Valid(raw) {
		return nil, errSchema("native DDL row is not valid UTF-8")
	}
	var values map[string]any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&values); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL row")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return nil, errSchema("native DDL row has trailing data")
	}
	if !ddlEqual(values, json.RawMessage(raw)) || len(values) != len(table.Columns) {
		return nil, errSchema("native DDL row requires canonical complete source images")
	}
	keys := map[string]bool{}
	for _, k := range table.PrimaryKey {
		keys[k] = true
	}
	cols := make([]externalsource.Column, 0, len(table.Columns))
	for _, def := range table.Columns {
		value, ok := values[def.Name]
		if !ok {
			return nil, errSchema("native DDL row column is missing")
		}
		col := externalsource.Column{Name: def.Name, Key: keys[def.Name]}
		if value == nil {
			if !def.Nullable {
				return nil, errSchema("native DDL row has NULL in a required column")
			}
			col.Null = true
			col.Raw = def.Kind == "binary"
			cols = append(cols, col)
			continue
		}
		switch def.Kind {
		case "text":
			v, ok := value.(string)
			if !ok || int64(len(utf16.Encode([]rune(v)))) > def.Length {
				return nil, errSchema("native DDL text exceeds frozen UTF-16 column")
			}
			col.Value = v
		case "decimal":
			var v string
			switch n := value.(type) {
			case json.Number:
				v = n.String()
			case string:
				v = n
			default:
				return nil, errSchema("native DDL number requires exact decimal text")
			}
			if !ddlNumericConstant.MatchString(v) {
				return nil, errSchema("native DDL decimal is not an exact scalar")
			}
			parts := strings.Split(strings.TrimPrefix(v, "-"), ".")
			fraction := 0
			if len(parts) == 2 {
				fraction = len(parts[1])
			}
			integerDigits := len(strings.TrimLeft(parts[0], "0"))
			if int64(fraction) > def.Scale || int64(integerDigits) > def.Precision-def.Scale {
				return nil, errSchema("native DDL decimal exceeds frozen precision or scale")
			}
			if def.IntegerBits != 0 {
				n, ok := new(big.Int).SetString(v, 10)
				if !ok {
					return nil, errSchema("native DDL integer contains fractional digits")
				}
				limit := new(big.Int).Lsh(big.NewInt(1), uint(def.IntegerBits))
				lower := new(big.Int)
				if !def.Unsigned {
					limit.Rsh(limit, 1)
					lower.Neg(limit)
				}
				if n.Cmp(lower) < 0 || n.Cmp(limit) >= 0 {
					return nil, errSchema("native DDL integer exceeds frozen range")
				}
			}
			col.Value = v
		case "binary":
			v, ok := value.(string)
			if !ok {
				return nil, errSchema("native DDL binary requires canonical base64")
			}
			b, err := base64.StdEncoding.Strict().DecodeString(v)
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL binary")
			}
			if base64.StdEncoding.EncodeToString(b) != v || int64(len(b)) > def.Length {
				return nil, errSchema("native DDL binary exceeds frozen column")
			}
			col.Value = string(b)
			col.Raw = true
		case "datetime":
			v, ok := value.(string)
			if !ok {
				return nil, errSchema("native DDL datetime requires exact wall clock text")
			}
			layout := "2006-01-02 15:04:05"
			if def.Scale > 0 {
				layout += "." + strings.Repeat("0", int(def.Scale))
			}
			parsed, err := time.Parse(layout, v)
			if err != nil || parsed.Format(layout) != v || parsed.Year() < 1 {
				return nil, errSchema("native DDL datetime differs from frozen fractional precision")
			}
			col.Value = v
		default:
			return nil, errSchema("native DDL row type has no exact decoder")
		}
		cols = append(cols, col)
	}
	return cols, nil
}

func compileDDLPublication(state ddlJournalState, schema txnfile.Schema, base externalsource.Checkpoint, cursor txnfile.Cursor, catalogs map[int64]ddlTableCatalog) (*ddlPublicationPlan, error) {
	p := state.Pending
	source := strings.Split(state.Identity.SourceID, ":")
	if p == nil || len(source) != 3 || source[0] != "mssql" || source[1] == "" || source[2] == "" || schema.SourceID != state.Identity.SourceID || base.Position != StreamPosition(source[2], state.Confirmed) {
		return nil, errSchema("native DDL publication differs from original confirmed source")
	}
	if err := validateDDLCatalogs(schema, catalogs, state.Instances); err != nil {
		return nil, err
	}
	plan := &ddlPublicationPlan{Before: schema, Base: base, BaseCursor: cursor, AfterCatalogs: make(map[int64]ddlTableCatalog, len(catalogs))}
	for id, c := range catalogs {
		plan.AfterCatalogs[id] = c
	}
	current := schema
	var rows []externalsource.RowChange
	flush := func() {
		if len(rows) > 0 {
			plan.Parts = append(plan.Parts, ddlPublicationPart{Txn: externalsource.Txn{Rows: rows}})
			rows = nil
		}
	}
	for i := 0; i < len(p.Entries); i++ {
		entry := p.Entries[i]
		if entry.DDL != nil {
			flush()
			event := entry.DDL
			after, err := decodeDDLTableCatalog(event.Catalog)
			if err != nil {
				return nil, err
			}
			if after.ObjectID != event.TableID {
				return nil, errSchema("native DDL event catalog object differs")
			}
			next, ops, err := planDDLTableAddition(current, plan.AfterCatalogs[event.TableID], after)
			if err != nil {
				return nil, err
			}
			plan.Parts = append(plan.Parts, ddlPublicationPart{After: &next, Operations: ops})
			plan.AfterCatalogs[event.TableID] = after
			current = next
			continue
		}
		row := entry.Row
		if row == nil {
			return nil, errSchema("native DDL publication entry is missing")
		}
		catalog, ok := plan.AfterCatalogs[row.TableID]
		if !ok {
			return nil, errSchema("native DDL row has no historical catalog")
		}
		table, err := catalog.commonTable()
		if err != nil {
			return nil, err
		}
		image, err := decodeDDLImage(row.Image, table)
		if err != nil {
			return nil, err
		}
		change := externalsource.RowChange{SourceTable: table.Name}
		switch row.Operation {
		case 1:
			change.Op = externalsource.OpDelete
			change.Before = image
		case 2:
			change.Op = externalsource.OpInsert
			change.After = image
		case 3:
			if i+1 >= len(p.Entries) || p.Entries[i+1].Row == nil {
				return nil, errSchema("native DDL update is missing its after image")
			}
			after := p.Entries[i+1].Row
			if after.Operation != 4 || after.TableID != row.TableID || after.Sequence != row.Sequence || after.Instance != row.Instance {
				return nil, errSchema("native DDL update images are not an original pair")
			}
			change.After, err = decodeDDLImage(after.Image, table)
			if err != nil {
				return nil, err
			}
			change.Op = externalsource.OpUpdate
			change.Before = image
			i++
		default:
			return nil, errSchema("native DDL row has an unpaired after image")
		}
		rows = append(rows, change)
	}
	flush()
	if len(plan.Parts) == 0 && p.NoChanges {
		plan.Parts = []ddlPublicationPart{{}}
	}
	if len(plan.Parts) == 0 || uint64(len(plan.Parts)) > math.MaxUint64-base.CommitSeq {
		return nil, errSchema("native DDL publication is empty or overflows commit sequence")
	}
	for i := range plan.Parts {
		part := &plan.Parts[i]
		part.Txn.ID = fmt.Sprintf("%s/ddl-part/%d", p.Commit.String(), i+1)
		part.Txn.CommitSeq = base.CommitSeq + uint64(i) + 1
		part.Txn.SourceCommitID = p.Commit.String()
		part.Txn.Position = base.Position
		if i == len(plan.Parts)-1 {
			part.Txn.Position = StreamPosition(source[2], p.Commit)
		}
		if part.After == nil && len(part.Txn.Rows) == 0 {
			part.Txn.ID = "checkpoint:" + part.Txn.Position.String() + ":" + strconv.FormatUint(part.Txn.CommitSeq, 10)
		}
	}
	if err := validateDDLCatalogs(current, plan.AfterCatalogs, p.After); err != nil {
		return nil, err
	}
	return plan, nil
}

// preparePublication atomically pins the complete plan before the first common
// write. Reopening uses these inputs, never the current server catalog.
func (j *ddlCommitJournal) preparePublication(schema txnfile.Schema, base externalsource.Checkpoint, cursor txnfile.Cursor, catalogs map[int64]ddlTableCatalog) error {
	return j.update(func(tx *bbolt.Tx) error {
		state, err := j.read(tx)
		if err != nil {
			return err
		}
		if state.Pending == nil {
			return errSchema("native DDL publication has no pending commit")
		}
		if state.Pending.Publication != nil {
			return nil
		}
		if state.Catalogs != nil {
			catalogs = state.Catalogs
		}
		plan, err := compileDDLPublication(state, schema, base, cursor, catalogs)
		if err != nil {
			return err
		}
		state.Catalogs = catalogs
		state.Pending.Publication = plan
		return j.write(tx, state)
	})
}

func ddlPartCheckpoint(part ddlPublicationPart) externalsource.Checkpoint {
	return externalsource.Checkpoint{Position: part.Txn.Position, CommitSeq: part.Txn.CommitSeq, SourceCommitID: part.Txn.SourceCommitID, CommitTime: part.Txn.CommitTime}
}

func publishPendingDDL(ctx context.Context, j *ddlCommitJournal, p *txnfile.LocalPublisher, streamID string, catalogs map[int64]ddlTableCatalog) error {
	codec, err := txnfile.NewCodec(txnfile.Stream{SourceID: j.identity.SourceID, ID: streamID, Binding: j.identity.Binding, SchemaEvolution: true}, 0)
	if err != nil {
		return err
	}
	if p.Fingerprint() != codec.Fingerprint() {
		return errSchema("native DDL publisher binding differs from journal")
	}
	state, err := j.load()
	if err != nil {
		return err
	}
	if state.Pending == nil {
		return nil
	}
	sink, cp, err := txnfile.NewCaptureSink(ctx, p)
	if err != nil {
		return err
	}
	if state.Pending.Publication == nil {
		_, cursor, _, err := p.Tail(ctx)
		if err != nil {
			return err
		}
		if err := j.preparePublication(sink.ActiveSchema(), cp, cursor, catalogs); err != nil {
			return err
		}
		state, err = j.load()
		if err != nil {
			return err
		}
	}
	plan := state.Pending.Publication
	cursors, err := ddlPublicationCursors(plan, codec)
	if err != nil {
		return err
	}
	_, actualCursor, _, err := p.Tail(ctx)
	if err != nil {
		return err
	}
	prefix := -1
	expectedSchema := plan.Before
	if cp == plan.Base {
		prefix = 0
	}
	for i, part := range plan.Parts {
		if part.After != nil {
			expectedSchema = *part.After
		}
		if cp == ddlPartCheckpoint(part) {
			prefix = i + 1
			break
		}
	}
	if prefix == 0 {
		expectedSchema = plan.Before
	}
	if prefix < 0 || actualCursor != cursors[prefix] || !ddlEqual(sink.ActiveSchema(), expectedSchema) {
		return errSchema("native DDL durable publisher is not an exact pending prefix")
	}
	for i, part := range plan.Parts[prefix:] {
		var accepted bool
		if part.After != nil {
			accepted, err = sink.ApplySchema(ctx, &part.Txn, *part.After, part.Operations)
		} else {
			accepted, err = sink.Apply(ctx, &part.Txn)
		}
		if err != nil {
			return err
		}
		if part.After != nil {
			expectedSchema = *part.After
		}
		_, actualCursor, _, tailErr := p.Tail(ctx)
		if tailErr != nil {
			return tailErr
		}
		if !accepted || actualCursor != cursors[prefix+i+1] || sink.Persisted() != ddlPartCheckpoint(part) || !ddlEqual(sink.ActiveSchema(), expectedSchema) {
			return errSchema("native DDL publisher did not durably confirm exact segment")
		}
	}
	return j.acknowledge(state.Pending.Commit, state.Pending.Digest)
}

// Hash the exact canonical records against the durable base cursor. Matching
// native LSN/sequence alone would also accept an unrelated or altered payload.
func ddlPublicationCursors(plan *ddlPublicationPlan, codec *txnfile.Codec) ([]txnfile.Cursor, error) {
	ref := func(s txnfile.Schema) (string, error) {
		b, err := txnfile.EncodeSchema(s)
		if err != nil {
			return "", err
		}
		sum := sha256.Sum256(b)
		return hex.EncodeToString(sum[:]), nil
	}
	schema, err := ref(plan.Before)
	if err != nil {
		return nil, err
	}
	cursors := []txnfile.Cursor{plan.BaseCursor}
	for _, part := range plan.Parts {
		record := txnfile.Record{Origin: txnfile.Origin{Instance: plan.Before.SourceID, Transaction: part.Txn.ID}, Schema: schema, Txn: part.Txn}
		if part.After != nil {
			next, err := ref(*part.After)
			if err != nil {
				return nil, err
			}
			record.DDL = &txnfile.SchemaChange{After: next, Operations: part.Operations}
			schema = next
		}
		_, cursor, err := codec.Encode(cursors[len(cursors)-1], record)
		if err != nil {
			return nil, err
		}
		cursors = append(cursors, cursor)
	}
	return cursors, nil
}

// Persist all column bytes explicitly. Raw binary values may not be UTF-8;
// encoding/json's string replacement must never change a saved publication.
func (part ddlPublicationPart) MarshalJSON() ([]byte, error) {
	type plain ddlPublicationPart
	frozen := part
	frozen.Txn.Rows = append([]externalsource.RowChange(nil), part.Txn.Rows...)
	for i := range frozen.Txn.Rows {
		row := &frozen.Txn.Rows[i]
		for _, image := range []*[]externalsource.Column{&row.Before, &row.After} {
			*image = append([]externalsource.Column(nil), (*image)...)
			for j := range *image {
				(*image)[j].Value = base64.StdEncoding.EncodeToString([]byte((*image)[j].Value))
			}
		}
	}
	raw, err := json.Marshal(struct {
		Encoding int
		Part     plain
	}{1, plain(frozen)})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "encode native DDL publication bytes")
	}
	return raw, nil
}
func (part *ddlPublicationPart) UnmarshalJSON(raw []byte) error {
	type plain ddlPublicationPart
	var stored struct {
		Encoding int
		Part     plain
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL publication bytes")
	}
	if stored.Encoding != 1 {
		return errSchema("native DDL publication byte encoding differs")
	}
	decoded := ddlPublicationPart(stored.Part)
	for i := range decoded.Txn.Rows {
		row := &decoded.Txn.Rows[i]
		for _, image := range []*[]externalsource.Column{&row.Before, &row.After} {
			for j := range *image {
				value := &(*image)[j].Value
				b, err := base64.StdEncoding.Strict().DecodeString(*value)
				if err != nil {
					return errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL persisted column bytes")
				}
				if base64.StdEncoding.EncodeToString(b) != *value {
					return errSchema("native DDL publication column encoding is not canonical")
				}
				*value = string(b)
			}
		}
	}
	*part = decoded
	return nil
}

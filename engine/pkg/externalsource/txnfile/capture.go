// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strconv"
	"sync"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// CaptureStart is fixed before reading the first source batch. It survives a
// crash even when no transaction file has been written yet. Its checkpoint is
// the source-native full/incremental boundary, not a file or target cursor.
type CaptureStart struct {
	Schema     string
	SnapshotID string
	Checkpoint externalsource.Checkpoint
}

type captureState struct {
	Version int
	Stream  string
	Start   CaptureStart
}

// CaptureStart reads the optional immutable bootstrap state without writes.
func (r *LocalReader) CaptureStart(ctx context.Context) (CaptureStart, bool, error) {
	exists, err := r.storage.FileExists(ctx, "capture.json")
	if err != nil {
		return CaptureStart{}, false, errors.WrapError(errors.ErrExternalSourceFeed, err, "find capture bootstrap")
	}
	if !exists {
		return CaptureStart{}, false, nil
	}
	b, err := r.read(ctx, "capture.json", metadataLimit)
	if err != nil {
		return CaptureStart{}, false, err
	}
	var state captureState
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&state); err != nil {
		return CaptureStart{}, false, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode capture bootstrap")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return CaptureStart{}, false, invalid("trailing capture bootstrap data")
	}
	if state.Version != 1 || state.Stream != r.codec.Fingerprint() || !shaString(state.Start.Schema) || state.Start.Checkpoint.Position.IsZero() || state.Start.SnapshotID != "" && !identity(state.Start.SnapshotID) {
		return CaptureStart{}, false, invalid("capture bootstrap binding, schema or native boundary is invalid")
	}
	return state.Start, true, nil
}

// InitializeCapture publishes the immutable capture boundary. Repeated calls
// must provide identical input; a restart should load CaptureStart first.
func (p *LocalPublisher) InitializeCapture(ctx context.Context, start CaptureStart) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.usable(); err != nil {
		return err
	}
	if start.Checkpoint.Position.IsZero() || !shaString(start.Schema) || start.SnapshotID != "" && !identity(start.SnapshotID) {
		return invalid("capture initialization requires schema and a fixed native boundary")
	}
	b, err := p.Schema(ctx, start.Schema)
	if err != nil {
		return err
	}
	schema, err := DecodeSchema(b)
	if err != nil {
		return err
	}
	if schema.SourceID != p.codec.source || (schema.Version == 2) != p.codec.spec.SchemaEvolution {
		return invalid("capture schema belongs to a different physical source")
	}
	previous, exists, err := p.CaptureStart(ctx)
	if err != nil {
		return err
	}
	if exists {
		if previous != start {
			return invalid("capture bootstrap is immutable; restore the original boundary and schema")
		}
		return nil
	}
	if p.tail.Sequence != 0 {
		return invalid("cannot initialize capture around preexisting transactions")
	}
	b, err = json.Marshal(captureState{Version: 1, Stream: p.codec.Fingerprint(), Start: start})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode capture bootstrap")
	}
	if len(b) > metadataLimit {
		return invalid("capture bootstrap exceeds metadata budget")
	}
	if err := p.room(ctx, int64(len(b))); err != nil {
		return err
	}
	if err := p.durableWrite(ctx, "capture.json", b); err != nil {
		p.poisoned = true
		return err
	}
	return nil
}

// CaptureSink plugs directly into the existing Oracle/MySQL/TiDB TxnSink
// interface. Successful Apply means durable local publication, with no target
// connection or target acknowledgement involved. A source adapter must already
// assemble whole transactions and suppress authorized replicated transactions.
type CaptureSink struct {
	mu        sync.Mutex
	publisher *LocalPublisher
	start     CaptureStart
	schema    Schema
	schemaRef string
	cursor    Cursor
	accepted  uint64
	watermark externalsource.Checkpoint
	snapshot  bool
}

var _ externalsource.TxnSink = (*CaptureSink)(nil)

// NewCaptureSink loads the immutable boundary and returns the safe native
// resume point. A held source checkpoint can precede the last published txn;
// adapters must preserve stable source CommitSeq when replaying that prefix.
func NewCaptureSink(ctx context.Context, p *LocalPublisher) (*CaptureSink, externalsource.Checkpoint, error) {
	start, ok, err := p.CaptureStart(ctx)
	if err != nil {
		return nil, externalsource.Checkpoint{}, err
	}
	if !ok {
		return nil, externalsource.Checkpoint{}, invalid("capture must initialize its durable native boundary first")
	}
	b, err := p.Schema(ctx, start.Schema)
	if err != nil {
		return nil, externalsource.Checkpoint{}, err
	}
	schema, err := DecodeSchema(b)
	if err != nil {
		return nil, externalsource.Checkpoint{}, err
	}
	if schema.SourceID != p.codec.source || (schema.Version == 2) != p.codec.spec.SchemaEvolution {
		return nil, externalsource.Checkpoint{}, invalid("capture schema physical source differs")
	}
	s := &CaptureSink{publisher: p, start: start, schema: schema, schemaRef: start.Schema, watermark: start.Checkpoint, accepted: start.Checkpoint.CommitSeq, snapshot: start.SnapshotID != ""}
	tail, cursor, exists, err := p.Tail(ctx)
	if err != nil {
		return nil, externalsource.Checkpoint{}, err
	}
	if exists {
		if !p.codec.spec.SchemaEvolution && tail.Schema != start.Schema || tail.Origin.Instance != schema.SourceID || tail.Txn.Snapshot && tail.SnapshotID != start.SnapshotID || tail.SnapshotEnd != "" && tail.SnapshotEnd != start.SnapshotID {
			return nil, externalsource.Checkpoint{}, invalid("published capture differs from bootstrap")
		}
		if p.codec.spec.SchemaEvolution {
			s.schemaRef = tail.Schema
			if tail.DDL != nil {
				s.schemaRef = tail.DDL.After
			}
			b, err := p.Schema(ctx, s.schemaRef)
			if err != nil {
				return nil, externalsource.Checkpoint{}, err
			}
			s.schema, err = DecodeSchema(b)
			if err != nil {
				return nil, externalsource.Checkpoint{}, err
			}
			if s.schema.Version != 2 || s.schema.SourceID != p.codec.source || s.schema.SourceKind != schema.SourceKind {
				return nil, externalsource.Checkpoint{}, invalid("active capture schema differs from version two source")
			}
			if tail.DDL != nil {
				priorBytes, err := p.Schema(ctx, tail.Schema)
				if err != nil {
					return nil, externalsource.Checkpoint{}, err
				}
				prior, err := DecodeSchema(priorBytes)
				if err != nil {
					return nil, externalsource.Checkpoint{}, err
				}
				if err := ValidateSchemaChange(prior, s.schema, *tail.DDL); err != nil {
					return nil, externalsource.Checkpoint{}, err
				}
			}

		}
		s.cursor, s.accepted, s.snapshot = cursor, tail.Txn.CommitSeq, tail.Txn.Snapshot
		s.watermark = nativeCheckpoint(tail.Txn)
		if s.watermark.Position.IsZero() || s.watermark.CommitSeq > tail.Txn.CommitSeq || s.watermark.CommitSeq < start.Checkpoint.CommitSeq {
			return nil, externalsource.Checkpoint{}, invalid("invalid captured source safety checkpoint")
		}
	}
	return s, s.watermark, nil
}

func nativeCheckpoint(t externalsource.Txn) externalsource.Checkpoint {
	if t.Checkpoint != nil {
		return *t.Checkpoint
	}
	return externalsource.Checkpoint{Position: t.Position, CommitSeq: t.CommitSeq, SourceCommitID: t.SourceCommitID, CommitTime: t.CommitTime}
}

func (s *CaptureSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if txn == nil {
		return false, invalid("nil source transaction")
	}
	if txn.CommitSeq <= s.accepted {
		return false, nil // same stable source-order contract as Applier.Apply
	}
	cp := nativeCheckpoint(*txn)
	if cp.Position.IsZero() || cp.CommitSeq > txn.CommitSeq || cp.CommitSeq < s.watermark.CommitSeq {
		return false, invalid("source safety checkpoint is invalid or moves backwards")
	}
	if txn.Snapshot && !s.snapshot || s.snapshot && !txn.Snapshot && len(txn.Rows) != 0 {
		return false, invalid("capture snapshot needs its fixed generation and an empty completion barrier")
	}
	normalized, err := s.schema.normalize(*txn, true)
	if err != nil {
		return false, err
	}
	id := txn.ID
	if txn.Snapshot {
		id = "snapshot:" + s.start.SnapshotID + ":" + txn.Position.String() + ":" + strconv.FormatUint(txn.CommitSeq, 10)
	} else if len(txn.Rows) == 0 {
		id = "checkpoint:" + txn.Position.String() + ":" + strconv.FormatUint(txn.CommitSeq, 10)
	}
	if id == "" {
		return false, invalid("source transaction lacks a stable original identity")
	}
	record := Record{Origin: Origin{Instance: s.schema.SourceID, Transaction: id}, Schema: s.schemaRef, Txn: normalized}
	if txn.Snapshot {
		record.SnapshotID = s.start.SnapshotID
	} else if s.snapshot {
		record.SnapshotEnd = s.start.SnapshotID
	}
	if s.schema.SourceKind == "oracle" && !txn.Snapshot && record.SnapshotEnd == "" && len(txn.Rows) == 0 && txn.SourceCommitID != "" {
		if err := validate(record); err != nil {
			return false, err
		}
		// Oracle proves every commit, including writes to the peer's replay
		// checkpoint. Publishing each empty commit creates more checkpoint
		// writes in the other direction. The next mined-window heartbeat
		// (SourceCommitID == "") covers these commits and retains the oldest
		// open transaction's restart position. Until that durable publication,
		// acknowledge nothing: a crash must resume from the previous prefix.
		return false, nil
	}
	cursor, err := s.publisher.Publish(ctx, s.cursor, record)
	if err != nil {
		return false, err
	}
	s.cursor, s.accepted, s.watermark, s.snapshot = cursor, txn.CommitSeq, cp, txn.Snapshot
	return true, nil
}

// Watermark and Persisted are identical: Apply waits for file and watermark
// sync. Oracle's committed outbox and TiDB's spool can use this durable ack.
func (s *CaptureSink) Watermark() externalsource.Checkpoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watermark
}

func (s *CaptureSink) Persisted() externalsource.Checkpoint { return s.Watermark() }

// ActiveSchema is the schema at the durable publication tail, rather than a
// fresh catalog read that could have passed several queued DDL events.
func (s *CaptureSink) ActiveSchema() Schema {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneSchema(s.schema)
}

// ApplySchema publishes the complete after artifact before the ordered DDL
// record. No following DML can use that version until the barrier is durable.
func (s *CaptureSink) ApplySchema(ctx context.Context, txn *externalsource.Txn, after Schema, operations []SchemaOperation) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.publisher.codec.spec.SchemaEvolution || txn == nil || txn.ID == "" || len(txn.Rows) != 0 || txn.Snapshot || txn.Checkpoint != nil || s.snapshot {
		return false, invalid("DDL capture needs a version two stream and an exclusive transaction after the snapshot")
	}
	if txn.CommitSeq <= s.accepted {
		return false, nil
	}
	cp := nativeCheckpoint(*txn)
	if cp.Position.IsZero() || cp.CommitSeq < s.watermark.CommitSeq {
		return false, invalid("DDL source checkpoint is invalid or moves backwards")
	}
	change := SchemaChange{Operations: operations}
	if err := ValidateSchemaChange(s.schema, after, change); err != nil {
		return false, err
	}
	b, err := EncodeSchema(after)
	if err != nil {
		return false, err
	}
	change.After, err = s.publisher.PublishSchema(ctx, b)
	if err != nil {
		return false, err
	}
	record := Record{Origin: Origin{Instance: s.schema.SourceID, Transaction: txn.ID}, Schema: s.schemaRef, DDL: &change, Txn: *txn}
	cursor, err := s.publisher.Publish(ctx, s.cursor, record)
	if err != nil {
		return false, err
	}
	s.cursor, s.accepted, s.watermark = cursor, txn.CommitSeq, cp
	s.schema, s.schemaRef = cloneSchema(after), change.After
	return true, nil
}

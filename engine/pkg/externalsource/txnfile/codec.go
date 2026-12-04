// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"

	"github.com/pingcap/ticdc/pkg/errors"
)

const frameSize = 80
const magic = "CDCTXN01"

// Codec validates one stream and preserves native positions independently
// from transport cursors. It is immutable and may be shared by consumers.
// MaxRecordBytes bounds an encoded frame, not the caller's in-memory txn.
type Codec struct {
	stream  string
	source  string
	spec    Stream
	limit   int64
	version int
}

// NewCodec uses a default 32 MiB frame limit when maxRecordBytes is zero.
// The fingerprint must be bound to both publication and consumer checkpoints.
func NewCodec(stream Stream, maxRecordBytes int64) (*Codec, error) {
	if maxRecordBytes == 0 {
		maxRecordBytes = 32 << 20
	}
	if !identity(stream.SourceID) || !identity(stream.ID) || !shaString(stream.Binding) || maxRecordBytes < frameSize || maxRecordBytes > 1<<30 {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("transaction envelope requires physical source, stream, SHA256 capture binding and bounded frame size")
	}
	version, encoding := 1, "json-base64-column-values-v1"
	if stream.SchemaEvolution {
		version, encoding = 2, "json-base64-column-values-ddl-v2"
	}
	b, err := json.Marshal(manifest{Version: version, Encoding: encoding, SourceID: stream.SourceID, StreamID: stream.ID, Binding: stream.Binding})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode transaction stream identity")
	}
	hash := sha256.Sum256(b)
	return &Codec{stream: hex.EncodeToString(hash[:]), source: stream.SourceID, spec: stream, limit: maxRecordBytes, version: version}, nil
}

// Fingerprint binds cursors to the exact source incarnation/configuration.
func (c *Codec) Fingerprint() string { return c.stream }

func previousDigest(previous Cursor) ([]byte, error) {
	if previous.Sequence == math.MaxUint64 || previous.Sequence == 0 && previous.Digest != "" || previous.Sequence != 0 && !shaString(previous.Digest) {
		return nil, invalid("invalid previous cursor or sequence overflow")
	}
	b := make([]byte, sha256.Size)
	if previous.Sequence != 0 {
		decoded, _ := hex.DecodeString(previous.Digest)
		copy(b, decoded)
	}
	return b, nil
}

// Encode produces exactly one whole source transaction. A file backend must
// durably publish the returned bytes before acknowledging capture; an MQ
// backend must preserve/reassemble this sequence before target application.
func (c *Codec) Encode(previous Cursor, r Record) ([]byte, Cursor, error) {
	prev, err := previousDigest(previous)
	if err != nil {
		return nil, previous, err
	}
	if err := validate(r); err != nil {
		return nil, previous, err
	}
	if r.DDL != nil && !c.spec.SchemaEvolution {
		return nil, previous, invalid("DDL requires a new schema evolution stream")
	}
	payload, err := encodeRecord(r, c.stream, previous.Sequence+1, c.version)
	if err != nil {
		return nil, previous, err
	}
	if int64(len(payload))+frameSize > c.limit {
		return nil, previous, invalid("whole transaction exceeds encoded frame budget; no partial publication")
	}
	b := make([]byte, frameSize+len(payload))
	copy(b, magic)
	binary.BigEndian.PutUint64(b[8:16], uint64(len(payload)))
	copy(b[48:80], prev)
	copy(b[80:], payload)
	hash := sha256.Sum256(b[48:])
	copy(b[16:48], hash[:])
	return b, Cursor{Sequence: previous.Sequence + 1, Digest: hex.EncodeToString(hash[:])}, nil
}

// Decode fails closed on gaps, reorder, corruption, unknown versions and
// incarnation changes. It does not acknowledge the message or target commit.
func (c *Codec) Decode(previous Cursor, b []byte) (Record, Cursor, error) {
	bad := func(s string) (Record, Cursor, error) { return Record{}, previous, invalid(s) }
	prev, err := previousDigest(previous)
	if err != nil {
		return Record{}, previous, err
	}
	if len(b) < frameSize || int64(len(b)) > c.limit || string(b[:8]) != magic || binary.BigEndian.Uint64(b[8:16]) != uint64(len(b)-frameSize) {
		return bad("truncated frame, encoded budget exceeded or unsupported version")
	}
	hash := sha256.Sum256(b[48:])
	if !bytes.Equal(hash[:], b[16:48]) {
		return bad("transaction checksum mismatch")
	}
	if !bytes.Equal(prev, b[48:80]) {
		return bad("previous transaction digest differs; stream gap or reorder")
	}
	var stored storedRecord
	d := json.NewDecoder(bytes.NewReader(b[80:]))
	d.DisallowUnknownFields()
	if err := d.Decode(&stored); err != nil {
		return Record{}, previous, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode transaction envelope")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return bad("transaction envelope has trailing data")
	}
	if stored.Version != c.version || stored.Stream != c.stream || stored.Sequence != previous.Sequence+1 {
		return bad("transaction version, stream or sequence mismatch")
	}
	r, err := transform(stored.Record, false)
	if err != nil {
		return Record{}, previous, err
	}
	if err := validate(r); err != nil {
		return Record{}, previous, err
	}
	if r.DDL != nil && !c.spec.SchemaEvolution {
		return bad("DDL requires a new schema evolution stream")
	}
	return r, Cursor{Sequence: stored.Sequence, Digest: hex.EncodeToString(hash[:])}, nil
}

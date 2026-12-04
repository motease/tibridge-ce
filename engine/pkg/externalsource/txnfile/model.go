// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// Package txnfile defines source-neutral transaction envelopes for the shared
// replication log. Local publication reuses TiCDC's storage API and adds durable
// publication ordering. Target acknowledgement belongs to the replay pipeline.
package txnfile

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Stream binds a log to one physical source incarnation and capture
// configuration. Binding is a SHA256 of the immutable source configuration,
// excluding secrets and all target-specific routing/conversion options.
type Stream struct {
	SourceID, ID, Binding string
	// SchemaEvolution selects the ordered DDL protocol. It changes the stream
	// fingerprint; old consumers reject the new manifest and record version.
	SchemaEvolution bool `json:",omitempty"`
}

type manifest struct {
	Version                     int
	Encoding                    string
	SourceID, StreamID, Binding string
}

// Origin is the original business transaction, preserved across fanout.
// Replicated transactions must not be assigned a new origin at every hop.
type Origin struct{ Instance, Transaction string }

// Record carries source images, never SQL specialized for a target. Schema
// references an immutable schema artifact managed by the storage adapter. SnapshotID
// names the fixed full-copy generation and is required for snapshot batches.
type Record struct {
	Origin     Origin
	Schema     string
	SnapshotID string
	// SnapshotEnd is an explicit empty transaction barrier ending the fixed
	// snapshot generation. It is distinct from a snapshot batch's ID.
	SnapshotEnd string        `json:",omitempty"`
	DDL         *SchemaChange `json:",omitempty"`
	Txn         externalsource.Txn
}

// Cursor is a consumer's position in ONE stream, not a database SCN/TSO.
// Persist it only after the target's transaction is durably acknowledged.
type Cursor struct {
	Sequence uint64
	Digest   string
}

type storedRecord struct {
	Version  int
	Stream   string
	Sequence uint64
	Record   Record
}

func invalid(detail string) error {
	return errors.ErrExternalSourceFeed.GenWithStackByArgs("transaction files: " + detail)
}

func shaString(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && s == strings.ToLower(s)
}

func identity(s string) bool {
	return s != "" && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}

func validate(r Record) error {
	if !identity(r.Origin.Instance) || !identity(r.Origin.Transaction) || !shaString(r.Schema) || r.Txn.CommitSeq == 0 || r.Txn.Position.IsZero() || len(r.Txn.Undecoded) != 0 {
		return invalid("complete transaction, stable origin, schema and native position are required")
	}
	if r.Txn.Snapshot != (r.SnapshotID != "") || r.SnapshotID != "" && !identity(r.SnapshotID) {
		return invalid("snapshot batch requires its immutable generation")
	}
	if r.SnapshotEnd != "" && (!identity(r.SnapshotEnd) || r.Txn.Snapshot || len(r.Txn.Rows) != 0) {
		return invalid("snapshot completion requires an empty non-snapshot barrier")
	}
	if r.DDL != nil {
		if r.Txn.Snapshot || r.SnapshotEnd != "" || len(r.Txn.Rows) != 0 || r.Txn.Checkpoint != nil || !shaString(r.DDL.After) || r.DDL.After == r.Schema || len(r.DDL.Operations) == 0 {
			return invalid("DDL requires an exclusive ordered schema barrier")
		}
	}
	text := []string{r.Txn.ID, r.Txn.Position.File, r.Txn.SourceCommitID, r.Txn.CommitTime}
	if cp := r.Txn.Checkpoint; cp != nil {
		text = append(text, cp.Position.File, cp.SourceCommitID, cp.CommitTime)
	}
	for _, s := range text {
		if !utf8.ValidString(s) {
			return invalid("invalid UTF-8 transaction metadata")
		}
	}
	for _, row := range r.Txn.Rows {
		if !identity(row.SourceTable) || len(row.LOBs) != 0 || row.Op < externalsource.OpInsert || row.Op > externalsource.OpDelete {
			return invalid("incomplete or unsupported row change")
		}
		for _, cols := range [][]externalsource.Column{row.Before, row.After} {
			for _, c := range cols {
				if !identity(c.Name) || c.Null && c.Value != "" {
					return invalid("invalid column name or nonempty NULL value")
				}
			}
		}
	}
	return nil
}

// transform copies caller-owned slices. Encoding EVERY value as base64 keeps
// arbitrary bytes, empty strings, NULL, decimal text and raw/bits flags intact;
// encoding/json must never replace invalid UTF-8 in a binary Value string.
func transform(r Record, encode bool) (Record, error) {
	r.Txn.Rows = append([]externalsource.RowChange(nil), r.Txn.Rows...)
	for i := range r.Txn.Rows {
		row := &r.Txn.Rows[i]
		for _, cols := range []*[]externalsource.Column{&row.Before, &row.After} {
			*cols = append([]externalsource.Column(nil), (*cols)...)
			for j := range *cols {
				c := &(*cols)[j]
				if encode {
					c.Value = base64.StdEncoding.EncodeToString([]byte(c.Value))
				} else {
					b, err := base64.StdEncoding.Strict().DecodeString(c.Value)
					if err != nil {
						return r, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode transaction file column bytes")
					}
					c.Value = string(b)
				}
			}
		}
	}
	return r, nil
}

func encodeRecord(r Record, stream string, sequence uint64, version int) ([]byte, error) {
	r, err := transform(r, true)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(storedRecord{Version: version, Stream: stream, Sequence: sequence, Record: r})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "encode transaction file")
	}
	return b, nil
}

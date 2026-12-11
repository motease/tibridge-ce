// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// Package externalsource replicates committed transactions captured from a
// non-TiDB database (Oracle via GoldenGate, InterSystems Caché journals, ...)
// into TiDB/MySQL through the TiCDC MySQL-class sink.
//
// A source adapter is responsible for redo/journal capture, transaction
// assembly and ordering. It hands this package fully committed transactions
// in commit order, each carrying a monotonically increasing CommitSeq and an
// opaque resumable Position. This package owns target schema discovery, value
// conversion, DMLEvent construction, concurrent sink delivery and a durable
// low-watermark checkpoint that never passes an unflushed transaction.
package externalsource

import (
	"fmt"
	"strings"
)

// OpType is the kind of a source row mutation.
type OpType int

const (
	// OpInsert inserts a new row. Only the after image is present.
	OpInsert OpType = iota + 1
	// OpUpdate updates an existing row. The after image is required, the
	// before image is optional and may contain only key/changed columns.
	OpUpdate
	// OpDelete deletes a row. Only the before image is present; it must
	// contain at least the target handle-key columns.
	OpDelete
)

func (o OpType) String() string {
	switch o {
	case OpInsert:
		return "insert"
	case OpUpdate:
		return "update"
	case OpDelete:
		return "delete"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// Column is one source column value in its textual source encoding.
// Values are converted to the target column type by Converter.
type Column struct {
	Name  string
	Value string
	Null  bool
	// Key marks a source key column. A key column can never be dropped by a
	// schema drift policy.
	Key bool
	// Raw marks a Value that holds the bytes of a binary value, such as an
	// Oracle BLOB, as they are: the converter does not decode it.
	Raw bool
	// Bits marks a Value that holds a BIT value as its big endian bytes,
	// as MySQL gives it; a target column of a number type takes the
	// number.
	Bits bool
}

// RowChange is one row mutation of a source table.
type RowChange struct {
	// OracleLocator is optional physical evidence from ordinary Oracle redo.
	// It never replaces logical row keys; consumers must prove heap/object
	// identity and complete result-key scope before using it for a read.
	OracleLocator *OracleRowLocator `json:"oracle_locator,omitempty"`
	// Quarantined is set only after an explicit NULL failure is durable. A
	// View snapshot must not observe it as a successfully written result.
	Quarantined bool `json:"quarantined,omitempty"`
	// SourceTable is the fully qualified source table name, for example
	// "ORCLPDB1.APP.ORDERS" or "APP.ORDERS".
	SourceTable string
	Op          OpType
	Before      []Column
	After       []Column
	// Upsert marks a materialized View row whose source did not distinguish
	// insert from update. MySQL-compatible targets classify its operation label
	// against the stored row. Snapshot batches keep their snapshot labels.
	Upsert bool
	// LOBs names the LOB columns that the change may have written. Their
	// values are in neither image; a consumer that reads the row again, such
	// as a View stage, learns from them that the row changed.
	LOBs []string
	// RowKeyGroup marks an inserted row that no row before it shares the
	// content of, in a table keyed by RowKeyColumn: a copy that reads the
	// rows alike next to each other starts a group with it, and the rows
	// alike are numbered from 1 again (Builder).
	RowKeyGroup bool
}

type OracleRowLocator struct {
	RowID        string `json:"row_id"`
	DataObjectID uint64 `json:"data_object_id"`
}

// Txn is one committed source transaction.
type Txn struct {
	// CommitSeq is a strictly increasing number in source commit order,
	// used for replay de-duplication. The applier normally also uses it as
	// the target commit ts; derived results have separate target sequences.
	CommitSeq uint64
	// Position is the resumable source position right after this transaction.
	Position Position
	// SourceCommitID is an optional source-native commit identifier (for
	// example an Oracle commit SCN). It is persisted for audit only.
	SourceCommitID string
	// GTIDCoverage is the complete MySQL transaction coverage at Position.
	GTIDCoverage string `json:"GTIDCoverage,omitempty"`
	// CommitTime is the optional source commit timestamp, for audit only.
	CommitTime string
	// SourceXID is the optional transaction ID of the source, the xid of a
	// PostgreSQL transaction: a consumer that reads the source again waits
	// until the transaction is visible.
	SourceXID uint32
	// ID optionally identifies the transaction alike whenever the source
	// gives it, as a replay after a restart does, unlike CommitSeq; without
	// it Position and SourceCommitID do. It keys the rows the transaction
	// inserts into tables keyed by RowKeyColumn.
	ID   string
	Rows []RowChange
	// Undecoded lists the tables, as their rows name them, a change of
	// which the source could not decode (oraclelogminer.Config.SkipUndecoded):
	// Rows leave it out, and a consumer reads those tables again.
	Undecoded []string
	// Checkpoint, when set, is what the applier persists once the
	// transaction is flushed, instead of its own position: a sink that holds
	// back the work of earlier transactions keeps the restart position
	// before them, so that a restart replays them.
	Checkpoint *Checkpoint
	// RetainRowKeysAtCheckpoint is for journaled derived recovery output.
	// Its replay choices survive flush at the retained checkpoint; only a
	// later source checkpoint proves the recovery journal has been retired.
	RetainRowKeysAtCheckpoint bool
	// Snapshot marks a batch of the initial copy. The applier counts its
	// rows apart from the changes: the checkpoint can move past the snapshot
	// while the sink still writes its last batches.
	Snapshot bool
	// InitialSnapshot marks a fresh initial copy, excluding resumed/recovery copies.
	InitialSnapshot bool
}

// Position is a resumable, totally ordered source position.
type Position struct {
	File   string
	Offset uint64
}

func (p Position) String() string {
	return fmt.Sprintf("%s:%d", p.File, p.Offset)
}

// IsZero reports whether the position is unset.
func (p Position) IsZero() bool {
	return p.File == "" && p.Offset == 0
}

// normalizeIdent upper-cases and trims an identifier for case-insensitive
// matching between Oracle (upper-case by default) and TiDB names.
func normalizeIdent(name string) string {
	return strings.ToUpper(strings.TrimSpace(name))
}

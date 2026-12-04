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

package oraclelogminer

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

// journal durably keeps the open transactions and the collection position
// (minedSCN) so a restart resumes from a recent SCN instead of the oldest open
// transaction (restartSCN). The open transactions, their starts, and minedSCN
// are written in one bbolt batch, so they are always consistent.
//
// It is a source-side optimization: the downstream checkpoint (CheckpointStore)
// is untouched, and a capture without a journal falls back to mining from the
// restart position as before.
type journal struct {
	db *bbolt.DB
	// ddlBusinessMaxBytes is fixed before capture starts; zero uses the legacy catalog limit.
	ddlBusinessMaxBytes int
	ddlPreparationProof atomic.Pointer[ddlPreparationProof]
}

var (
	journalBucketTxns      = []byte("txns")
	journalBucketStart     = []byte("start")
	journalBucketLocks     = []byte("locks")
	journalBucketCommitted = []byte("committed")
	journalBucketDDL       = []byte("committed-ddl-v1")
	journalBucketMeta      = []byte("meta")
	journalKeyMined        = []byte("minedSCN")
)

// openJournal opens the journal in dir, creating it if needed. dir must be a
// persistent, source-specific directory: a restart resumes only when the same
// source opens the same dir.
func openJournal(dir string) (*journal, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create txn state dir")
	}
	db, err := bbolt.Open(filepath.Join(dir, "txn-state.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open txn state db")
	}
	j := &journal{db: db}
	if err := db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{journalBucketTxns, journalBucketStart, journalBucketLocks, journalBucketCommitted, journalBucketDDL, journalBucketMeta} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "init txn state db")
	}
	return j, nil
}

func (j *journal) close() error {
	err := j.db.Close()
	j.ddlPreparationProof.Store(nil)
	return err
}

// clear forgets every open transaction and the collection position, so the next
// load reports no state. A fresh snapshot or rebuilt fusion buffer requires
// reconstructing the collector from its own restart position.
func (j *journal) clear() error {
	err := j.db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{journalBucketTxns, journalBucketStart, journalBucketLocks, journalBucketCommitted, journalBucketDDL} {
			if err := tx.DeleteBucket(name); err != nil && err != bbolt.ErrBucketNotFound {
				return err
			}
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		if err := tx.Bucket(journalBucketMeta).Delete(journalKeyDDLCommitAck); err != nil {
			return err
		}
		if err := tx.DeleteBucket(journalBucketDDLPreparationProgress); err != nil && err != bbolt.ErrBucketNotFound {
			return err
		}
		if err := tx.Bucket(journalBucketMeta).Delete(journalKeyDDLPreparation); err != nil {
			return err
		}
		if err := tx.Bucket(journalBucketMeta).Delete(journalKeyDDLSchemaState); err != nil {
			return err
		}
		if err := tx.Bucket(journalBucketMeta).Delete(journalKeyDDLCatalog); err != nil {
			return err
		}
		return tx.Bucket(journalBucketMeta).Put(journalKeyMined, encodeUint64(0))
	})
	if err == nil {
		j.ddlPreparationProof.Store(nil)
	}
	return err
}

// save writes the open transactions, their starts, their locked LOB rows, the
// newly committed transactions, and minedSCN in one batch. Previously saved
// committed images remain on disk until the durable acknowledgement covers
// them; replay and later windows need not decode or rewrite that backlog.
func (j *journal) save(open map[string]*openTxn, starts map[string]txnStart, locks map[string][]lobRowID, committed []*externalsource.Txn, minedSCN, acknowledged uint64, recovery map[uint64]undecodedTxn) error {
	return j.db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket(journalBucketDDL).Stats().KeyN != 0 {
			return errUnsupported("Oracle DDL outbox requires ordered schema replay")
		}
		if tx.Bucket(journalBucketMeta).Get(journalKeyDDLProducerIdentity) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLProducerIdentityRequired) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLCatalog) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLSchemaState) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil {
			return errUnsupported("Oracle DDL catalog requires ordered schema recovery")
		}

		if err := tx.DeleteBucket(journalBucketTxns); err != nil {
			return err
		}
		txns, err := tx.CreateBucket(journalBucketTxns)
		if err != nil {
			return err
		}
		for xid, t := range open {
			data, err := marshalTxn(t)
			if err != nil {
				return err
			}
			if err := txns.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket(journalBucketStart); err != nil {
			return err
		}
		start, err := tx.CreateBucket(journalBucketStart)
		if err != nil {
			return err
		}
		for xid, s := range starts {
			data, err := json.Marshal(persistedTxnStart{SCN: s.scn, At: s.at})
			if err != nil {
				return err
			}
			if err := start.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket(journalBucketLocks); err != nil {
			return err
		}
		locksBucket, err := tx.CreateBucket(journalBucketLocks)
		if err != nil {
			return err
		}
		for xid, ls := range locks {
			data, err := json.Marshal(marshalLocks(ls))
			if err != nil {
				return err
			}
			if err := locksBucket.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		committedBucket := tx.Bucket(journalBucketCommitted)
		cursor := committedBucket.Cursor()
		for k, _ := cursor.First(); k != nil; k, _ = cursor.Next() {
			if len(k) != 8 {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid committed journal sequence key")
			}
			if decodeUint64(k) > acknowledged {
				break
			}
			if err := cursor.Delete(); err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "reclaim acknowledged journal transaction")
			}
		}
		for _, txn := range committed {
			if txn.CommitSeq <= acknowledged {
				continue
			}
			data, err := marshalCommitted(txn, recovery[txn.CommitSeq])
			if err != nil {
				return err
			}
			if err := committedBucket.Put(encodeUint64(txn.CommitSeq), data); err != nil {
				return err
			}
		}
		return tx.Bucket(journalBucketMeta).Put(journalKeyMined, encodeUint64(minedSCN))
	})
}

// load restores open transaction state and the mining boundary. Committed
// images are read separately by replay, one transaction at a time.
func (j *journal) load(ctx context.Context) (open map[string]*openTxn, starts map[string]txnStart, locks map[string][]lobRowID, minedSCN uint64, ok bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		if tx.Bucket(journalBucketDDL).Stats().KeyN != 0 {
			return errUnsupported("Oracle DDL outbox requires ordered schema replay")
		}
		if tx.Bucket(journalBucketMeta).Get(journalKeyDDLProducerIdentity) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLProducerIdentityRequired) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLCatalog) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLSchemaState) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil {
			return errUnsupported("Oracle DDL catalog requires ordered schema recovery")
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		minedSCN = decodeUint64(tx.Bucket(journalBucketMeta).Get(journalKeyMined))
		if minedSCN == 0 {
			return nil
		}
		ok = true
		open = make(map[string]*openTxn)
		if err := tx.Bucket(journalBucketTxns).ForEach(func(k, v []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			t, err := unmarshalTxn(v)
			if err != nil {
				return err
			}
			open[string(k)] = t
			return nil
		}); err != nil {
			return err
		}
		starts = make(map[string]txnStart)
		if err := tx.Bucket(journalBucketStart).ForEach(func(k, v []byte) error {
			var s persistedTxnStart
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			starts[string(k)] = txnStart{scn: s.SCN, at: s.At}
			return nil
		}); err != nil {
			return err
		}
		locks = make(map[string][]lobRowID)
		if err := tx.Bucket(journalBucketLocks).ForEach(func(k, v []byte) error {
			var ls []persistedLobRowID
			if err := json.Unmarshal(v, &ls); err != nil {
				return err
			}
			locks[string(k)] = unmarshalLocks(ls)
			return nil
		}); err != nil {
			return err
		}
		return nil
	})
	return open, starts, locks, minedSCN, ok, err
}

// replay delivers unacknowledged transactions in commit order without
// materializing the entire outbox. The read transaction remains open during
// delivery; the collector is the sole writer and saves its next window only
// after replay finishes. Cancellation or a sink failure leaves every image
// durable for another restart.
func (j *journal) replay(ctx context.Context, covered uint64, apply func(*externalsource.Txn, undecodedTxn) error) error {
	return j.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(journalBucketCommitted).Cursor()
		for k, v := cursor.Seek(encodeUint64(covered)); k != nil; k, v = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(k) != 8 {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid committed journal sequence key")
			}
			seq := decodeUint64(k)
			if seq <= covered {
				continue
			}
			txn, again, err := unmarshalCommitted(v)
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode committed journal transaction")
			}
			if txn.CommitSeq != seq {
				return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("committed journal sequence differs from its key")
			}
			if err := apply(txn, again); err != nil {
				return err
			}
		}
		return ctx.Err()
	})
}

func marshalLocks(ls []lobRowID) []persistedLobRowID {
	out := make([]persistedLobRowID, len(ls))
	for i, l := range ls {
		out[i] = persistedLobRowID{Table: l.table, RowID: l.rowID}
	}
	return out
}

func unmarshalLocks(ls []persistedLobRowID) []lobRowID {
	out := make([]lobRowID, len(ls))
	for i, l := range ls {
		out[i] = lobRowID{table: l.Table, rowID: l.RowID}
	}
	return out
}

// persistedErr is the serialized form of an openTxn err or coveredErr. Only
// their schema-drift kind matters: every other kind is a feed error, and both
// are fatal (supervisor.IsFatal), so reconstructing them keeps the restart
// classification intact.
type persistedErr struct {
	Schema bool   `json:"schema,omitempty"`
	Kind   string `json:"kind,omitempty"`
	Msg    string `json:"msg,omitempty"`
}

type persistedLobRowID struct {
	Table string `json:"table"`
	RowID string `json:"row_id"`
}

type persistedTxnStart struct {
	SCN uint64    `json:"scn"`
	At  time.Time `json:"at"`
}

// persistedTxn is the serialized form of an openTxn. Column values use a
// versioned byte-safe envelope; errors, row IDs and time are converted too.
type persistedTxn struct {
	FirstSCN       uint64              `json:"first_scn"`
	Start          uint64              `json:"start"`
	Rows           journalRows         `json:"rows"`
	RowIDs         []string            `json:"row_ids"`
	SCNs           []uint64            `json:"scns"`
	UndoneAt       []uint64            `json:"undone_at,omitempty"`
	Locator        string              `json:"locator,omitempty"`
	XML            string              `json:"xml,omitempty"`
	XMLStart       uint64              `json:"xml_start,omitempty"`
	Redecode       bool                `json:"redecode,omitempty"`
	CoveredErr     *persistedErr       `json:"covered_err,omitempty"`
	ByRowID        []persistedLobRowID `json:"by_row_id,omitempty"`
	Err            *persistedErr       `json:"err,omitempty"`
	Unlocated      map[string]bool     `json:"unlocated,omitempty"`
	Undecoded      []string            `json:"undecoded,omitempty"`
	RecoveryStart  uint64              `json:"recovery_start,omitempty"`
	DDLCatalogRows []ddlProducerRow    `json:"ddl_catalog_rows,omitempty"`
	DDL            []DDLRecord         `json:"ddl,omitempty"`
	OriginTable    string              `json:"origin_table,omitempty"`
}

func marshalTxn(t *openTxn) ([]byte, error) {
	s, err := t.rows.snapshot()
	if err != nil {
		return nil, err
	}
	rows := make([]externalsource.RowChange, len(s))
	rowIDs := make([]string, len(s))
	scns := make([]uint64, len(s))
	undoneAt := make([]uint64, len(s))
	for i, r := range s {
		rows[i], rowIDs[i], scns[i], undoneAt[i] = r.Row, r.RowID, r.SCN, r.UndoneAt
	}
	p := persistedTxn{
		FirstSCN: t.firstSCN, Start: t.start, Rows: rows, RowIDs: rowIDs, SCNs: scns, UndoneAt: undoneAt,
		Locator: t.locator, XML: t.xml, XMLStart: t.xmlStart, Redecode: t.redecode, Unlocated: t.unlocated, Undecoded: t.undecoded,
		RecoveryStart: t.recoveryStart,
		DDL:           t.ddl, DDLCatalogRows: t.ddlCatalogRows, OriginTable: t.originTable,
	}
	for _, r := range t.byRowID {
		p.ByRowID = append(p.ByRowID, persistedLobRowID{Table: r.table, RowID: r.rowID})
	}
	if t.coveredErr != nil {
		p.CoveredErr = marshalErr(t.coveredErr)
	}
	if t.err != nil {
		p.Err = marshalErr(t.err)
	}
	return json.Marshal(p)
}

func unmarshalTxn(data []byte) (*openTxn, error) {
	var p persistedTxn
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	t := &openTxn{
		firstSCN: p.FirstSCN, start: p.Start,
		locator: p.Locator, xml: p.XML, xmlStart: p.XMLStart, redecode: p.Redecode, unlocated: p.Unlocated, undecoded: p.Undecoded,
		recoveryStart: p.RecoveryStart,
		originTable:   p.OriginTable,
	}
	if len(p.DDL) > 0 {
		size, err := validateDDLRecords(p.DDL)
		if err != nil {
			return nil, err
		}
		t.ddl, t.ddlBytes = append([]DDLRecord(nil), p.DDL...), size
	}
	for _, row := range p.DDLCatalogRows {
		if row.SCN == 0 || row.UndoneAt != 0 && row.UndoneAt < row.SCN || row.Entry.ID == 0 || row.Entry.Ordinal <= 0 || row.Entry.Kind == "" || row.Entry.Payload == "" {
			return nil, errUnsupported("invalid journaled Oracle DDL catalog fragment")
		}
		t.ddlBytes += len(row.Entry.Payload) + len(row.Entry.Kind) + len(row.RowID) + 160
	}
	t.ddlCatalogRows = append([]ddlProducerRow(nil), p.DDLCatalogRows...)
	var err error
	if t.rows, err = newTxnRowsFrom(p.Rows, p.RowIDs, p.SCNs, p.UndoneAt, defaultSpillRows); err != nil {
		return nil, err
	}
	for _, r := range p.ByRowID {
		t.byRowID = append(t.byRowID, lobRowID{table: r.Table, rowID: r.RowID})
	}
	if p.CoveredErr != nil {
		t.coveredErr = unmarshalErr(p.CoveredErr)
	}
	if p.Err != nil {
		t.err = unmarshalErr(p.Err)
	}
	return t, nil
}

// persistedCommittedTxn is the serialized form of a committed transaction the
// downstream has not durably acknowledged, replayed verbatim on restart.
type persistedCommittedTxn struct {
	CommitSeq      uint64                  `json:"commit_seq"`
	Position       externalsource.Position `json:"position"`
	SourceCommitID string                  `json:"source_commit_id,omitempty"`
	CommitTime     string                  `json:"commit_time,omitempty"`
	Rows           journalRows             `json:"rows"`
	Undecoded      []string                `json:"undecoded,omitempty"`
	ID             string                  `json:"id,omitempty"`
	Recovery       *persistedUndecodedTxn  `json:"recovery,omitempty"`
}

type persistedUndecodedTxn struct {
	XID      string `json:"xid"`
	FirstSCN uint64 `json:"first_scn"`
	StartSCN uint64 `json:"start_scn,omitempty"`
}

func marshalCommitted(txn *externalsource.Txn, again undecodedTxn) ([]byte, error) {
	p := persistedCommittedTxn{
		CommitSeq: txn.CommitSeq, Position: txn.Position, SourceCommitID: txn.SourceCommitID,
		CommitTime: txn.CommitTime, Rows: txn.Rows, Undecoded: txn.Undecoded, ID: txn.ID,
	}
	if len(txn.Undecoded) != 0 && again.xid != "" {
		p.Recovery = &persistedUndecodedTxn{XID: again.xid, FirstSCN: again.firstSCN, StartSCN: again.startSCN}
	}
	return json.Marshal(p)
}

func unmarshalCommitted(data []byte) (*externalsource.Txn, undecodedTxn, error) {
	var p persistedCommittedTxn
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, undecodedTxn{}, err
	}
	var again undecodedTxn
	if r := p.Recovery; r != nil {
		again = undecodedTxn{xid: r.XID, firstSCN: r.FirstSCN, startSCN: r.StartSCN}
		if !again.valid(p.CommitSeq >> ordinalBits) {
			return nil, undecodedTxn{}, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid committed recovery identity")
		}
	}
	return &externalsource.Txn{
		CommitSeq: p.CommitSeq, Position: p.Position, SourceCommitID: p.SourceCommitID,
		CommitTime: p.CommitTime, Rows: p.Rows, Undecoded: p.Undecoded, ID: p.ID,
	}, again, nil
}

func marshalErr(err error) *persistedErr {
	return &persistedErr{Schema: errors.Is(err, errors.ErrExternalSourceSchemaDrift), Kind: string(FaultKindOf(err)), Msg: err.Error()}
}

func unmarshalErr(p *persistedErr) error {
	if p == nil || p.Msg == "" {
		return nil
	}
	if p.Schema {
		return errSchema(p.Msg)
	}
	switch FaultKind(p.Kind) {
	case FaultPositionLost:
		return &PositionLost{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(p.Msg)}
	case FaultUndecodable:
		return &Undecodable{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(p.Msg)}
	case FaultMaxTxnRows:
		return &MaxTxnRowsExceeded{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(p.Msg)}
	case FaultSnapshotTooOld:
		return &SnapshotTooOld{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(p.Msg)}
	case FaultRedoUnavailable:
		return &RedoUnavailable{err: errors.ErrExternalSourceFeed.GenWithStackByArgs(p.Msg)}
	case FaultLogOverwritten:
		return &LogOverwritten{err: errors.New(p.Msg)}
	}
	return errUnsupported(p.Msg)
}

func encodeUint64(v uint64) []byte {
	var b [8]byte
	b[0] = byte(v >> 56)
	b[1] = byte(v >> 48)
	b[2] = byte(v >> 40)
	b[3] = byte(v >> 32)
	b[4] = byte(v >> 24)
	b[5] = byte(v >> 16)
	b[6] = byte(v >> 8)
	b[7] = byte(v)
	return b[:]
}

func decodeUint64(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

// truncate drops the rows at or after boundary: a restart resumes at the log
// boundary, which re-reads those rows, while the rows before it stay restored.
// A row undone by a rollback the restart reads again (its undo at or after
// boundary) is restored too, so the re-mined undo matches it; a row undone
// before the boundary stays dropped.
func (t *openTxn) truncate(boundary uint64) error {
	// XML transactions, like LOB transactions, restart from their start.
	// Rebuild BEGIN/END state from redo rather than retaining its future state.
	t.xml = ""
	keptCatalog := t.ddlCatalogRows[:0]
	for _, row := range t.ddlCatalogRows {
		if row.SCN < boundary {
			if row.UndoneAt >= boundary {
				row.UndoneAt = 0
			}
			keptCatalog = append(keptCatalog, row)
		}
	}
	t.ddlCatalogRows = keptCatalog
	// DDL redo at the restart boundary is re-mined just like row redo.
	keptDDL := t.ddl[:0]
	for _, record := range t.ddl {
		if record.SCN < boundary {
			keptDDL = append(keptDDL, record)
		}
	}
	t.ddl = keptDDL
	var ddlErr error
	t.ddlBytes, ddlErr = validateDDLRecords(t.ddl)
	if ddlErr != nil {
		return ddlErr
	}
	for _, row := range t.ddlCatalogRows {
		t.ddlBytes += len(row.Entry.Payload) + len(row.Entry.Kind) + len(row.RowID) + 160
	}

	s, err := t.rows.snapshot()
	if err != nil {
		return err
	}
	out := make([]spilledRow, 0, len(s))
	for _, r := range s {
		if r.SCN >= boundary {
			continue
		}
		if r.UndoneAt != 0 && r.UndoneAt < boundary {
			if t.originTable != "" && r.Row.SourceTable == t.originTable {
				// Keep an origin undo as a tombstone: COMMIT after rollback to
				// savepoint must not reclassify remaining remote rows as local.
				out = append(out, r)
			}
			continue
		}
		// The undo that reversed a kept row is at or past the boundary, so the
		// row stands again until the re-mining reads that undo.
		r.UndoneAt = 0
		out = append(out, r)
	}
	return t.rows.restoreRows(out)
}

// resumeSCN is the SCN a journaled restart mines from: the collection
// position, but never past the start of an open transaction with LOB columns
// (which LogMiner decodes only from its start). Committed transactions below
// it are replayed from the journal's committed bucket, not mined again, so the
// resume point no longer depends on the downstream ack.
func resumeSCN(open map[string]*openTxn, minedSCN uint64) uint64 {
	r := minedSCN
	for _, t := range open {
		if t.xmlStart != 0 {
			r = min(r, t.xmlStart)
		}
		if t.start != 0 {
			r = min(r, t.start)
		}
	}
	return r
}

// bindOrigin refuses reuse of a journal for another bidirectional pipeline,
// and refuses adopting one-way collected state that may have missed markers.
func (j *journal) bindOrigin(binding string) error {
	err := j.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(journalBucketMeta)
		key := []byte("originBinding")
		stored := string(meta.Get(key))
		if stored != "" {
			if stored != binding {
				return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("transaction journal belongs to another bidirectional configuration")
			}
			return nil
		}
		if binding == "" {
			return nil
		}
		if tx.Bucket(journalBucketDDLPreparationProgress) != nil || decodeUint64(meta.Get(journalKeyMined)) != 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("cannot adopt a collected journal without an origin binding; use a new state directory")
		}
		return meta.Put(key, []byte(binding))
	})
	if err != nil && !errors.Is(err, errors.ErrExternalSourceInvalidConfig) {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "bind origin journal")
	}
	return err
}

func (j *journal) saveWithDDL(open map[string]*openTxn, starts map[string]txnStart, locks map[string][]lobRowID, committed []*externalsource.Txn, ddl map[uint64]committedDDL, minedSCN uint64) error {
	return j.saveState(open, starts, locks, committed, ddl, minedSCN, true, nil, 0)
}

func (j *journal) saveState(open map[string]*openTxn, starts map[string]txnStart, locks map[string][]lobRowID, committed []*externalsource.Txn, ddl map[uint64]committedDDL, minedSCN uint64, allowDDL bool, validate func(*bbolt.Tx) error, maxBytes int) error {
	return j.db.Update(func(tx *bbolt.Tx) error {
		encodedBytes := 0
		if (tx.Bucket(journalBucketMeta).Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil) && validate == nil {
			return errSchema("Oracle prepared DDL outbox requires its durable acknowledgement boundary")
		}
		if validate != nil {
			if err := validate(tx); err != nil {
				return err
			}
		}

		if !allowDDL && (tx.Bucket(journalBucketDDL).Stats().KeyN != 0 || tx.Bucket(journalBucketMeta).Get(journalKeyDDLCatalog) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLSchemaState) != nil || tx.Bucket(journalBucketMeta).Get(journalKeyDDLPreparation) != nil || tx.Bucket(journalBucketDDLPreparationProgress) != nil) {
			return errUnsupported("Oracle DDL outbox requires ordered schema acknowledgement")
		}
		if err := tx.DeleteBucket(journalBucketTxns); err != nil {
			return err
		}
		txns, err := tx.CreateBucket(journalBucketTxns)
		if err != nil {
			return err
		}
		for xid, t := range open {
			data, err := marshalTxn(t)
			if err != nil {
				return err
			}
			if maxBytes > 0 && len(data) > maxBytes-encodedBytes {
				return errUnsupported("Oracle ordered window exceeds its aggregate open transaction budget")
			}
			encodedBytes += len(data)
			if err := txns.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket(journalBucketStart); err != nil {
			return err
		}
		start, err := tx.CreateBucket(journalBucketStart)
		if err != nil {
			return err
		}
		for xid, s := range starts {
			data, err := json.Marshal(persistedTxnStart{SCN: s.scn, At: s.at})
			if err != nil {
				return err
			}
			if err := start.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket(journalBucketLocks); err != nil {
			return err
		}
		locksBucket, err := tx.CreateBucket(journalBucketLocks)
		if err != nil {
			return err
		}
		for xid, ls := range locks {
			data, err := json.Marshal(marshalLocks(ls))
			if err != nil {
				return err
			}
			if err := locksBucket.Put([]byte(xid), data); err != nil {
				return err
			}
		}
		if err := tx.DeleteBucket(journalBucketCommitted); err != nil {
			return err
		}
		committedBucket, err := tx.CreateBucket(journalBucketCommitted)
		if err != nil {
			return err
		}
		for _, txn := range committed {
			data, err := marshalCommitted(txn, undecodedTxn{})
			if err != nil {
				return err
			}
			if maxBytes > 0 && len(data) > maxBytes-encodedBytes {
				return errUnsupported("Oracle ordered window exceeds its aggregate transaction budget")
			}
			encodedBytes += len(data)
			if err := committedBucket.Put(encodeUint64(txn.CommitSeq), data); err != nil {
				return err
			}
		}
		envelopes := make(map[uint64]*externalsource.Txn, len(committed))
		for _, txn := range committed {
			envelopes[txn.CommitSeq] = txn
		}
		if err := tx.DeleteBucket(journalBucketDDL); err != nil {
			return err
		}
		bucket, err := tx.CreateBucket(journalBucketDDL)
		if err != nil {
			return err
		}
		for seq, group := range ddl {
			if err := validateCommittedDDL(seq, group, envelopes[seq], minedSCN); err != nil {
				return err
			}
			data, err := json.Marshal(group)
			if err != nil {
				return err
			}
			if err := bucket.Put(encodeUint64(seq), data); err != nil {
				return err
			}
		}
		return writeJournalPosition(tx, journalKeyMined, encodeUint64(minedSCN))
	})
}

func (j *journal) loadWithDDL() (open map[string]*openTxn, starts map[string]txnStart, locks map[string][]lobRowID, committed []*externalsource.Txn, ddl map[uint64]committedDDL, minedSCN uint64, ok bool, err error) {
	err = j.db.View(func(tx *bbolt.Tx) error {
		raw, err := readJournalPosition(tx, journalKeyMined)
		if err != nil {
			return err
		}
		minedSCN = decodeUint64(raw)
		if minedSCN == 0 {
			return nil
		}
		ok = true
		open = make(map[string]*openTxn)
		if err := tx.Bucket(journalBucketTxns).ForEach(func(k, v []byte) error {
			t, err := unmarshalTxn(v)
			if err != nil {
				return err
			}
			open[string(k)] = t
			return nil
		}); err != nil {
			return err
		}
		starts = make(map[string]txnStart)
		if err := tx.Bucket(journalBucketStart).ForEach(func(k, v []byte) error {
			var s persistedTxnStart
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			starts[string(k)] = txnStart{scn: s.SCN, at: s.At}
			return nil
		}); err != nil {
			return err
		}
		locks = make(map[string][]lobRowID)
		if err := tx.Bucket(journalBucketLocks).ForEach(func(k, v []byte) error {
			var ls []persistedLobRowID
			if err := json.Unmarshal(v, &ls); err != nil {
				return err
			}
			locks[string(k)] = unmarshalLocks(ls)
			return nil
		}); err != nil {
			return err
		}
		if err := tx.Bucket(journalBucketCommitted).ForEach(func(k, v []byte) error {
			txn, _, err := unmarshalCommitted(v)
			if err != nil {
				return err
			}
			committed = append(committed, txn)
			return nil
		}); err != nil {
			return err
		}
		ddl = make(map[uint64]committedDDL)
		envelopes := make(map[uint64]*externalsource.Txn, len(committed))
		for _, txn := range committed {
			envelopes[txn.CommitSeq] = txn
		}
		if err := tx.Bucket(journalBucketDDL).ForEach(func(k, v []byte) error {
			if len(k) != 8 {
				return errUnsupported("invalid Oracle DDL outbox sequence")
			}
			seq := decodeUint64(k)
			var group committedDDL
			if err := json.Unmarshal(v, &group); err != nil {
				return err
			}
			if err := validateCommittedDDL(seq, group, envelopes[seq], minedSCN); err != nil {
				return err
			}
			ddl[seq] = group
			return nil
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		for _, entry := range open {
			entry.rows.close()
		}
		return nil, nil, nil, nil, nil, 0, false, err
	}
	return open, starts, locks, committed, ddl, minedSCN, ok, err
}

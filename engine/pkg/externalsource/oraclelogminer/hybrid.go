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
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/parallelsnapshot"
	"github.com/pingcap/ticdc/pkg/externalsource/snapshotstatus"
	"go.uber.org/zap"
)

// A parallel snapshot read object by object as of its SCN streams the
// changes while it copies (hybrid): the mining starts from the snapshot at
// once, as it does after a snapshot, and an object streams as soon as it is
// copied, whatever the others do.
//
//   - The changes of an object copied, and caught up, go to the sink as they
//     come, in the commit sequence of the stream.
//   - The changes of an object being copied, or caught up, are spilled to a
//     file of its own, and given to the sink once it is copied, in their
//     order, until the file is read to its end: then the object streams.
//   - The batches of the copies and the spilled changes go to the sink just
//     before the heartbeats of the stream, in the commit sequences between
//     the last commit at the SCN of the heartbeat and the heartbeat, which
//     no commit of the stream takes: the sequences the sink takes stay
//     increasing, and those of the stream stay theirs.
//
// The checkpoint stays in the snapshot until every object streams: it names
// a progress record of the copies and of the objects that stream, and a
// restart mines again from the snapshot. The sink skips again the changes of
// the objects that streamed up to the checkpoint; the changes of the others
// are spilled again, and given to the sink again, as a replay does, once the
// stream is past the checkpoint: until then the batches and the spilled
// changes would sort below it.

// hybridSpill is how many spilled changes a heartbeat gives to the sink at
// most, so that the mining goes on.
const hybridSpill = 20000

// Phases of an object of a hybrid snapshot.
const (
	phaseCopying = iota
	phaseCatching
	phaseStreaming
)

// hybridRecord is a progress record of a hybrid snapshot.
type hybridRecord struct {
	Hybrid bool `json:"hybrid"`
	// Snapshot is the progress of the copies (parallelsnapshot.State).
	Snapshot json.RawMessage `json:"snapshot"`
	// Streaming holds a bit of each object that streams.
	Streaming []bool `json:"streaming"`
}

// hybridItem is what the copies hand to the stream: a batch of an object,
// an object copied, or their end.
type hybridItem struct {
	object int
	rows   []externalsource.RowChange
	done   bool
	end    bool
	err    error
	// state is the progress of the copies once the item is written.
	state []byte
}

// persistedHybridTxn keeps all source metadata while encoding the row values
// with the same byte-safe envelope as the native transaction journal.
type persistedHybridTxn struct {
	externalsource.Txn
	Rows journalRows
}

// spillFile holds the changes of an object that does not stream yet, each
// a length and the JSON of its transaction.
type spillFile struct {
	path    string
	w       *os.File
	bw      *bufio.Writer
	r       *os.File
	written int
	read    int
}

func (f *spillFile) append(txn *externalsource.Txn) error {
	data, err := json.Marshal(persistedHybridTxn{Txn: *txn, Rows: txn.Rows})
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle hybrid spill transaction")
	}
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(data)))
	if _, err := f.bw.Write(n[:]); err != nil {
		return err
	}
	if _, err := f.bw.Write(data); err != nil {
		return err
	}
	f.written++
	return nil
}

func (f *spillFile) next() (*externalsource.Txn, error) {
	if f.read == f.written {
		return nil, nil
	}
	if f.read == 0 && f.r == nil {
		r, err := os.Open(f.path)
		if err != nil {
			return nil, err
		}
		f.r = r
	}
	if err := f.bw.Flush(); err != nil {
		return nil, err
	}
	var n [4]byte
	if _, err := io.ReadFull(f.r, n[:]); err != nil {
		return nil, err
	}
	data := make([]byte, binary.BigEndian.Uint32(n[:]))
	if _, err := io.ReadFull(f.r, data); err != nil {
		return nil, err
	}
	var record persistedHybridTxn
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle hybrid spill transaction")
	}
	record.Txn.Rows = record.Rows
	f.read++
	return &record.Txn, nil
}

func (f *spillFile) close() {
	if f.r != nil {
		f.r.Close()
	}
	f.w.Close()
	os.Remove(f.path)
}

// hybrid is the sink of the stream of a hybrid snapshot, before the sink of
// the capture.
type hybrid struct {
	sink  externalsource.TxnSink
	scn   uint64
	store externalsource.SnapshotProgressStore
	// file starts the checkpoint position of every transaction.
	file    string
	objects []string
	// index maps the source tables of the objects to them.
	index map[string]int
	phase []int
	spill []*spillFile
	// catching are the objects copied whose spill is given to the sink, in
	// the order they were copied.
	catching []int
	dir      string
	items    chan hybridItem
	// snapshot is the progress of the copies the sink holds.
	snapshot []byte
	copied   bool
	// floor is the commit sequence the capture started from: the sink
	// skips what sorts at or below it.
	floor, last  uint64
	record, next uint64
	dirty        bool
	active       bool
	start        time.Time
	spilled      int
	// stop ends the copies when the stream ends first.
	stop func()
	// watch is the Watch of the copies, which the status of the snapshot
	// tells the objects that stream to.
	watch atomic.Pointer[parallelsnapshot.Watch]
	// streamingAtStart are the objects that streamed before a restart.
	streamingAtStart int
}

// streaming tells the status of the snapshot how many objects stream.
func (h *hybrid) streaming() {
	w := h.watch.Load()
	if w == nil {
		return
	}
	n := 0
	for _, p := range h.phase {
		if p == phaseStreaming {
			n++
		}
	}
	w.Streaming(n)
}

// newHybrid starts a hybrid snapshot of objects as of scn, resumed from
// the record the checkpoint position names, if any.
func newHybrid(ctx context.Context, sink externalsource.TxnSink, store externalsource.SnapshotProgressStore,
	fileBase, digest string, objects []SnapshotTable, catalog string, scn, floor uint64, resumed []byte, keep uint64,
) (*hybrid, *parallelsnapshot.State, error) {
	h := &hybrid{
		sink: sink, scn: scn, store: store, file: fileBase + snapshotObjects + digest + ".",
		objects: make([]string, len(objects)), index: make(map[string]int, len(objects)),
		phase: make([]int, len(objects)), spill: make([]*spillFile, len(objects)),
		items: make(chan hybridItem, 64), floor: floor, last: floor, record: keep, active: true, start: time.Now(),
	}
	for i, o := range objects {
		h.objects[i] = o.Name
		owner, table, err := SplitTable(o.Name)
		if err != nil {
			return nil, nil, err
		}
		h.index[catalog+owner+"."+table] = i
	}
	state := parallelsnapshot.NewState(len(objects))
	if resumed != nil {
		var r hybridRecord
		if err := json.Unmarshal(resumed, &r); err != nil || !r.Hybrid || len(r.Streaming) != len(objects) {
			return nil, nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid hybrid snapshot progress record")
		}
		var err error
		if state, err = parallelsnapshot.DecodeState(r.Snapshot, len(objects)); err != nil {
			return nil, nil, err
		}
		for i, streams := range r.Streaming {
			switch {
			case streams:
				h.phase[i] = phaseStreaming
				h.streamingAtStart++
			case state.Objects[i].Done:
				// its changes from the snapshot on are spilled and given
				// to the sink again
				h.phase[i] = phaseCatching
				h.catching = append(h.catching, i)
			}
		}
		h.snapshot = r.Snapshot
	} else {
		h.snapshot = state.Encode()
		h.dirty = true
	}
	next, err := store.Next(ctx)
	if err != nil {
		return nil, nil, err
	}
	h.next = next
	if h.dir, err = os.MkdirTemp("", "ticdc-logminer-spill-"); err != nil {
		return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "create the spill directory of the hybrid snapshot")
	}
	for i := range objects {
		if h.phase[i] == phaseStreaming {
			continue
		}
		path := filepath.Join(h.dir, strconv.Itoa(i)+".spill")
		w, err := os.Create(path)
		if err != nil {
			h.close()
			return nil, nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "create a spill file")
		}
		h.spill[i] = &spillFile{path: path, w: w, bw: bufio.NewWriterSize(w, 1<<20)}
	}
	return h, state, nil
}

func (h *hybrid) close() {
	for i, f := range h.spill {
		h.spill[i] = nil
		if f != nil {
			f.close()
		}
	}
	if h.dir != "" {
		os.RemoveAll(h.dir)
	}
}

// put hands an item of the copies to the stream, waiting while the stream
// has not taken the ones before.
func (h *hybrid) put(ctx context.Context, item hybridItem) error {
	select {
	case h.items <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// position is the checkpoint of the transactions handed over while the
// snapshot lasts.
func (h *hybrid) position() externalsource.Position {
	return externalsource.Position{File: h.file + strconv.FormatUint(h.record, 10), Offset: h.scn}
}

// save keeps a record of the progress when it changed, before the
// transaction that names it.
func (h *hybrid) save(ctx context.Context) error {
	if !h.dirty {
		return nil
	}
	r := hybridRecord{Hybrid: true, Snapshot: h.snapshot, Streaming: make([]bool, len(h.phase))}
	for i, p := range h.phase {
		r.Streaming[i] = p == phaseStreaming
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err := h.store.Save(ctx, h.next, data); err != nil {
		return err
	}
	h.record, h.dirty = h.next, false
	h.next++
	return nil
}

func (h *hybrid) Watermark() externalsource.Checkpoint {
	w := h.sink.Watermark()
	if h.active {
		// every change after the snapshot is read whole, as an object
		// that does not stream spills it
		if seq, err := CommitSeq(h.scn, heartbeatOrder); err == nil && w.CommitSeq > seq {
			w.CommitSeq = seq
		}
	}
	return w
}

// Persisted is the durable checkpoint the store holds, capped like Watermark
// while the snapshot is active. A sink without a durable checkpoint reports
// its flushed watermark instead.
func (h *hybrid) Persisted() externalsource.Checkpoint {
	p := h.sink.Watermark()
	if ps, ok := h.sink.(interface {
		Persisted() externalsource.Checkpoint
	}); ok {
		p = ps.Persisted()
	}
	if h.active {
		if seq, err := CommitSeq(h.scn, heartbeatOrder); err == nil && p.CommitSeq > seq {
			p.CommitSeq = seq
		}
	}
	return p
}

// Apply hands a transaction of the stream over: the changes of the objects
// that stream, while the others are spilled. Before a heartbeat, the
// batches of the copies and the spilled changes of the objects copied go.
func (h *hybrid) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if !h.active {
		return h.sink.Apply(ctx, txn)
	}
	if len(txn.Rows) == 0 && txn.CommitSeq&maxOrdinal == heartbeatOrder {
		if err := h.drain(ctx, txn.CommitSeq); err != nil {
			return false, err
		}
		if !h.active {
			return h.sink.Apply(ctx, txn)
		}
	}
	if len(txn.Rows) > 0 {
		if txn.ID == "" {
			// the identity of the transaction without the position of the
			// snapshot, as a ledger of row keys knows it
			txn.ID = txn.Position.String() + "|" + txn.SourceCommitID
		}
		var spilled map[int]*externalsource.Txn
		live := txn.Rows[:0:0]
		for _, row := range txn.Rows {
			i, ok := h.index[row.SourceTable]
			if !ok || h.phase[i] == phaseStreaming {
				live = append(live, row)
				continue
			}
			if spilled == nil {
				spilled = map[int]*externalsource.Txn{}
			}
			s := spilled[i]
			if s == nil {
				s = &externalsource.Txn{
					CommitSeq: txn.CommitSeq, Position: txn.Position, SourceCommitID: txn.SourceCommitID,
					CommitTime: txn.CommitTime, SourceXID: txn.SourceXID, ID: txn.ID,
				}
				spilled[i] = s
			}
			s.Rows = append(s.Rows, row)
		}
		for i, s := range spilled {
			if err := h.spill[i].append(s); err != nil {
				return false, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "spill a change of "+h.objects[i])
			}
			h.spilled++
		}
		if len(spilled) > 0 {
			copied := *txn
			copied.Rows = live
			txn = &copied
		}
	}
	if err := h.save(ctx); err != nil {
		return false, err
	}
	txn.Position = h.position()
	if txn.CommitSeq > h.last {
		h.last = txn.CommitSeq
	}
	return h.sink.Apply(ctx, txn)
}

// handOver gives a batch of the copies or a spilled change to the sink at
// the next free commit sequence.
func (h *hybrid) handOver(ctx context.Context, txn *externalsource.Txn) error {
	if err := h.save(ctx); err != nil {
		return err
	}
	h.last++
	txn.CommitSeq, txn.Position = h.last, h.position()
	_, err := h.sink.Apply(ctx, txn)
	return err
}

// drain hands over, before the heartbeat seq, what the copies brought and
// the spilled changes of the objects copied, in the commit sequences below
// the heartbeat, and only once the stream is past the checkpoint the
// capture started from.
func (h *hybrid) drain(ctx context.Context, heartbeat uint64) error {
	if h.last < h.floor || heartbeat <= h.floor {
		return nil
	}
	free := func() bool { return h.last+1 < heartbeat }
	for !h.copied && free() {
		var item hybridItem
		select {
		case item = <-h.items:
		default:
			goto replay
		}
		switch {
		case item.err != nil:
			return item.err
		case item.end:
			h.copied = true
		case item.done:
			h.snapshot, h.dirty = item.state, true
			h.phase[item.object] = phaseCatching
			h.catching = append(h.catching, item.object)
		default:
			if item.state != nil {
				h.snapshot, h.dirty = item.state, true
			}
			if err := h.handOver(ctx, &externalsource.Txn{Rows: item.rows, Snapshot: true}); err != nil {
				return err
			}
		}
	}
replay:
	for budget := hybridSpill; len(h.catching) > 0 && budget > 0 && free(); {
		i := h.catching[0]
		txn, err := h.spill[i].next()
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read a spilled change of "+h.objects[i])
		}
		if txn == nil {
			// read to its end: the object streams from here
			h.phase[i], h.dirty = phaseStreaming, true
			h.catching = h.catching[1:]
			h.spill[i].close()
			h.spill[i] = nil
			log.Info("oracle logminer hybrid snapshot streams an object", zap.String("object", h.objects[i]),
				zap.Uint64("commitSeq", h.last))
			h.streaming()
			continue
		}
		if err := h.handOver(ctx, txn); err != nil {
			return err
		}
		budget--
	}
	if h.copied && len(h.catching) == 0 {
		for _, p := range h.phase {
			if p != phaseStreaming {
				return nil
			}
		}
		// every object streams: the checkpoints are the stream's again
		if err := h.save(ctx); err != nil {
			return err
		}
		h.active = false
		h.close()
		log.Info("oracle logminer hybrid snapshot finished: every object streams",
			zap.Uint64("scn", h.scn), zap.Int("spilledChanges", h.spilled), zap.Duration("duration", time.Since(h.start).Round(time.Second)))
		if w := h.watch.Load(); w != nil {
			h.streaming()
			snapshotstatus.Log(w.Status(snapshotstatus.PhaseDone))
		}
	}
	return nil
}

// hybridEligible reports whether the snapshot of the capture streams while
// it copies: a parallel snapshot of tables as of its SCN into a target that
// keeps its progress.
func (m *miner) hybridEligible(asIs bool) bool {
	if m.cfg.SnapshotOnly {
		return false
	}
	return !asIs && !m.cfg.Dameng && len(m.cfg.Views) == 0 && m.cfg.SnapshotParallel.Progress != nil &&
		m.cfg.Datafile == nil
}

// startHybrid starts the copies of a hybrid snapshot in the background and
// returns the sink the stream hands its transactions to; nil, when the
// snapshot does not stream while it copies.
func (m *miner) startHybrid(ctx context.Context, db *sql.DB, scn uint64, sink externalsource.TxnSink,
	floor uint64,
) (*hybrid, error) {
	objects := m.cfg.Snapshot
	if len(objects) == 0 {
		for _, t := range m.cfg.Tables {
			objects = append(objects, SnapshotTable{Name: t})
		}
	}
	store := m.cfg.SnapshotParallel.Progress
	digest := objectsDigest(objects, scn)
	fileBase, progress, resumed := strings.Cut(m.snapshotFile, snapshotObjects)
	var (
		data []byte
		keep uint64
	)
	if resumed {
		d, idText, _ := strings.Cut(progress, ".")
		id, err := strconv.ParseUint(idText, 10, 64)
		if d != digest || err != nil {
			return nil, nil
		}
		if data, err = store.Load(ctx, id); err != nil {
			return nil, err
		}
		var r hybridRecord
		if data == nil || json.Unmarshal(data, &r) != nil || !r.Hybrid {
			// a snapshot that started without streaming resumes so
			return nil, nil
		}
		keep = id
	} else if m.cfg.SnapshotParallel.Workers <= 1 || m.snapshotSeq&maxOrdinal != 0 ||
		strings.Contains(m.snapshotFile, snapshotSlices) {
		// a new snapshot streams while it copies only in parallel; one
		// that started otherwise resumes as it started
		return nil, nil
	}
	if err := store.Clear(ctx, keep); err != nil {
		return nil, err
	}
	catalog := ""
	if m.cfg.PDB != "" {
		catalog = strings.ToUpper(m.cfg.PDB) + "."
	}
	h, state, err := newHybrid(ctx, sink, store, fileBase, digest, objects, catalog, scn, floor, data, keep)
	if err != nil {
		return nil, err
	}
	done, _ := state.Counts()
	streaming := 0
	for _, p := range h.phase {
		if p == phaseStreaming {
			streaming++
		}
	}
	log.Info("oracle logminer hybrid snapshot starts: the objects stream as soon as they are copied",
		zap.Uint64("scn", scn), zap.Int("objects", len(objects)), zap.Int("objectsCopied", done),
		zap.Int("objectsStreaming", streaming), zap.Bool("resumed", data != nil), zap.String("spillDir", h.dir))
	copyCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := m.copyParallelObjects(copyCtx, db, objects, scn, false, nil, &hybridCopies{h: h, state: state})
		if err == nil {
			_ = h.put(copyCtx, hybridItem{end: true})
		} else if copyCtx.Err() == nil {
			_ = h.put(copyCtx, hybridItem{err: err})
		}
	}()
	h.stop = func() {
		cancel()
		wg.Wait()
		h.close()
	}
	return h, nil
}

// hybridCopies hands the copies of a hybrid snapshot to its stream.
type hybridCopies struct {
	h     *hybrid
	state *parallelsnapshot.State
}

// objectsDigest identifies the objects of a parallel snapshot read object
// by object.
func objectsDigest(objects []SnapshotTable, scn uint64) string {
	keys := []string{strconv.FormatUint(scn, 10)}
	for _, o := range objects {
		keys = append(keys, o.Name, strings.Join(o.SliceColumns, ","), strings.Join(o.OrderBy, ","))
		if o.ClockSCN {
			keys = append(keys, "scn-clock-v1", o.Query)
		}
		if o.SnapshotClockQuery != "" {
			keys = append(keys, "snapshot-clock-v1", o.SnapshotClockQuery, o.ClockMarker)
		}
		if o.BoundMarker != "" {
			keys = append(keys, "snapshot-bound-v1", o.Query, o.BoundColumn, o.BoundExpression, o.BoundMarker)
		}
	}
	return parallelsnapshot.Digest(keys...)
}

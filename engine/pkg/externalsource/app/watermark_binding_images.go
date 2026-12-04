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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"hash"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
	"go.uber.org/zap"
)

// The existing table reserves (seq=0, part=-1) for the published manifest.
// Parts -2,-3,... belong to random generations, not commit sequences. Parts
// >=0 retain the legacy image/journal format. Unpublished generations are
// invisible to both the manifest reader and the legacy fallback.
type bindingManifest struct {
	Version int                     `json:"version"`
	Seq     uint64                  `json:"seq"`
	Tables  map[string]bindingImage `json:"tables"`
}

type bindingImage struct {
	Generation uint64 `json:"generation"`
	Parts      int    `json:"parts"`
	SHA256     string `json:"sha256"`
}

var _ watermark.BindingSnapshotStore = (*viewBindingStore)(nil)

func (s *viewBindingStore) bindingManifest(ctx context.Context) (*bindingManifest, error) {
	var data string
	err := s.db.QueryRowContext(ctx, s.t.rebind("SELECT data FROM "+s.table+
		" WHERE applier_name = ? AND seq = 0 AND part = -1"), s.applier).Scan(&data)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, bindingError(err, "read the manifest of")
	}
	var manifest bindingManifest
	if err := json.Unmarshal([]byte(data), &manifest); err != nil {
		return nil, bindingError(err, "decode the manifest of")
	}
	if manifest.Version != 2 || manifest.Tables == nil {
		return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unsupported binding manifest")
	}
	for _, image := range manifest.Tables {
		if image.Generation == 0 || image.Parts <= 0 || image.Parts > 1<<31-2 || len(image.SHA256) != sha256.Size*2 {
			return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid binding image manifest")
		}
	}
	return &manifest, nil
}

func (s *viewBindingStore) LoadSnapshot(ctx context.Context, upTo uint64,
	image func(string, io.Reader) error, journal func([]byte) error,
) (bool, error) {
	manifest, err := s.bindingManifest(ctx)
	if err != nil {
		return false, err
	}
	if manifest == nil {
		data, seq, records, err := s.Load(ctx, upTo)
		if err != nil || len(data) == 0 || seq > upTo {
			return false, err
		}
		if err := image("", bytes.NewReader(data)); err != nil {
			return false, err
		}
		for _, record := range records {
			if err := journal(record); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	if _, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+
		" WHERE applier_name = ? AND part = 0 AND seq > ?"), s.applier, upTo); err != nil {
		return false, bindingError(err, "discard unacknowledged records of")
	}
	if manifest.Seq > upTo {
		return false, nil
	}
	for _, table := range slices.Sorted(maps.Keys(manifest.Tables)) {
		if err := s.readBindingImage(ctx, table, manifest.Tables[table], image); err != nil {
			return false, err
		}
	}
	rows, err := s.db.QueryContext(ctx, s.t.rebind("SELECT data FROM "+s.table+
		" WHERE applier_name = ? AND part = 0 AND seq > ? AND seq <= ? ORDER BY seq"), s.applier, manifest.Seq, upTo)
	if err != nil {
		return false, bindingError(err, "read the journal of")
	}
	defer rows.Close()
	for rows.Next() {
		var data string
		if err := rows.Scan(&data); err != nil {
			return false, bindingError(err, "read the journal of")
		}
		record, err := base64.StdEncoding.DecodeString(data)
		if err != nil {
			return false, bindingError(err, "decode the journal of")
		}
		if err := journal(record); err != nil {
			return false, err
		}
	}
	if err := rows.Err(); err != nil {
		return false, bindingError(err, "read the journal of")
	}
	return true, nil
}

type bindingImageReader struct {
	rows     *sql.Rows
	image    bindingImage
	hash     hash.Hash
	part     int
	data     []byte
	complete bool
}

func (r *bindingImageReader) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	for len(r.data) == 0 {
		if r.complete {
			return 0, io.EOF
		}
		if !r.rows.Next() {
			if err := r.rows.Err(); err != nil {
				return 0, err
			}
			if r.part != r.image.Parts || hex.EncodeToString(r.hash.Sum(nil)) != r.image.SHA256 {
				return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("incomplete or corrupt binding image")
			}
			r.complete = true
			return 0, io.EOF
		}
		var part int
		var data string
		if err := r.rows.Scan(&part, &data); err != nil {
			return 0, err
		}
		r.part++
		if part != -r.part-1 || r.part > r.image.Parts {
			return 0, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("missing or unexpected binding part")
		}
		var err error
		r.data, err = base64.StdEncoding.DecodeString(data)
		if err != nil {
			return 0, err
		}
		_, _ = r.hash.Write(r.data)
	}
	n := copy(dst, r.data)
	r.data = r.data[n:]
	return n, nil
}

func (s *viewBindingStore) readBindingImage(ctx context.Context, table string, img bindingImage, visit func(string, io.Reader) error) error {
	rows, err := s.db.QueryContext(ctx, s.t.rebind("SELECT part, data FROM "+s.table+
		" WHERE applier_name = ? AND seq = ? AND part < -1 ORDER BY part DESC"), s.applier, img.Generation)
	if err != nil {
		return bindingError(err, "read an image of")
	}
	defer rows.Close()
	reader := &bindingImageReader{rows: rows, image: img, hash: sha256.New()}
	if err := visit(table, reader); err != nil {
		return bindingError(err, "decode an image of")
	}
	// The decoder may buffer the last compressed bytes; still verify every
	// stored part and the digest before accepting this table.
	_, err = io.Copy(io.Discard, reader)
	return bindingError(err, "verify an image of")
}

// Each flush is a bounded autocommit write. The old manifest remains intact
// until all flushes and encoders succeed; failed/cancelled writes are orphans.
type bindingImageWriter struct {
	ctx        context.Context
	store      *viewBindingStore
	table      string
	image      bindingImage
	hash       hash.Hash
	data       []byte
	stats      *watermark.BindingSnapshotStats
	lastReport time.Time
}

func (w *bindingImageWriter) Write(data []byte) (int, error) {
	n := 0
	const bytesPerPart = bindingPartChars / 4 * 3
	for len(data) > 0 {
		if err := w.ctx.Err(); err != nil {
			return n, err
		}
		take := min(len(data), bytesPerPart-len(w.data))
		w.data = append(w.data, data[:take]...)
		data, n = data[take:], n+take
		if len(w.data) == bytesPerPart {
			if err := w.flush(); err != nil {
				return n, err
			}
		}
	}
	return n, nil
}

func (w *bindingImageWriter) flush() error {
	if len(w.data) == 0 {
		return nil
	}
	if w.image.Parts >= 1<<31-2 {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("too many binding image parts")
	}
	start := time.Now()
	part := -w.image.Parts - 2
	_, err := w.store.db.ExecContext(w.ctx, w.store.t.rebind("INSERT INTO "+w.store.table+
		" (applier_name, seq, part, data) VALUES (?, ?, ?, ?)"), w.store.applier, w.image.Generation, part, base64.StdEncoding.EncodeToString(w.data))
	w.stats.WriteDuration += time.Since(start)
	if err != nil {
		return bindingError(err, "write an image part of")
	}
	w.image.Parts++
	w.stats.Parts++
	w.stats.Bytes += int64(len(w.data))
	_, _ = w.hash.Write(w.data)
	w.data = w.data[:0]
	if time.Since(w.lastReport) >= 15*time.Second {
		w.lastReport = time.Now()
		log.Info("watermark View binding image write progress", zap.String("table", w.table),
			zap.Int64("bytes", w.stats.Bytes), zap.Int64("parts", w.stats.Parts), zap.Duration("writeDuration", w.stats.WriteDuration))
	}
	return nil
}

func (s *viewBindingStore) ReplaceSnapshot(ctx context.Context, seq uint64, tables map[string]bool,
	encode func(string, io.Writer) error,
) (stats watermark.BindingSnapshotStats, err error) {
	old, err := s.bindingManifest(ctx)
	if err != nil {
		return stats, err
	}
	next := bindingManifest{Version: 2, Seq: seq, Tables: make(map[string]bindingImage, len(tables))}
	for _, table := range slices.Sorted(maps.Keys(tables)) {
		if old != nil && !tables[table] {
			if image, ok := old.Tables[table]; ok {
				next.Tables[table] = image
				continue
			}
		}
		var random [8]byte
		if _, err := rand.Read(random[:]); err != nil {
			return stats, bindingError(err, "allocate an image of")
		}
		generation := (binary.LittleEndian.Uint64(random[:]) & (1<<63 - 1)) | 1
		writer := &bindingImageWriter{ctx: ctx, store: s, table: table, image: bindingImage{Generation: generation},
			hash: sha256.New(), stats: &stats, lastReport: time.Now()}
		start, written := time.Now(), stats.WriteDuration
		err := encode(table, writer)
		stats.EncodeDuration += time.Since(start) - (stats.WriteDuration - written)
		if err != nil {
			return stats, err
		}
		if err := writer.flush(); err != nil {
			return stats, err
		}
		if writer.image.Parts == 0 {
			return stats, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("empty encoded binding image")
		}
		writer.image.SHA256 = hex.EncodeToString(writer.hash.Sum(nil))
		next.Tables[table] = writer.image
	}
	data, err := json.Marshal(next)
	if err != nil {
		return stats, bindingError(err, "encode the manifest of")
	}
	start := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return stats, bindingError(err, "publish")
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+
		" WHERE applier_name = ? AND seq = 0 AND part = -1"), s.applier); err != nil {
		return stats, bindingError(err, "publish")
	}
	if _, err := tx.ExecContext(ctx, s.t.rebind("INSERT INTO "+s.table+
		" (applier_name, seq, part, data) VALUES (?, 0, -1, ?)"), s.applier, string(data)); err != nil {
		return stats, bindingError(err, "publish")
	}
	if err := tx.Commit(); err != nil {
		return stats, bindingError(err, "publish")
	}
	stats.CommitDuration = time.Since(start)
	// Only published images cover old journal records. Cleanup is separate:
	// a failure here must not roll back or invalidate the new manifest.
	start = time.Now()
	if err := s.cleanBindingImages(ctx, next); err != nil && ctx.Err() == nil {
		log.Warn("watermark View binding image was published but old parts remain", zap.Error(err))
	}
	stats.CleanupDuration = time.Since(start)
	return stats, nil
}

func (s *viewBindingStore) cleanBindingImages(ctx context.Context, manifest bindingManifest) error {
	active := map[uint64]bool{}
	for _, image := range manifest.Tables {
		active[image.Generation] = true
	}
	rows, err := s.db.QueryContext(ctx, s.t.rebind("SELECT seq, MIN(part), MAX(part) FROM "+s.table+
		" WHERE applier_name = ? AND (part > 0 OR part < -1) GROUP BY seq"), s.applier)
	if err != nil {
		return bindingError(err, "list old images of")
	}
	type parts struct {
		seq       uint64
		low, high int
	}
	var old []parts
	for rows.Next() {
		var p parts
		if err := rows.Scan(&p.seq, &p.low, &p.high); err != nil {
			rows.Close()
			return bindingError(err, "list old images of")
		}
		if p.low < -1 && !active[p.seq] {
			old = append(old, parts{p.seq, p.low, min(p.high, -2)})
		}
		if p.high > 0 {
			old = append(old, parts{p.seq, max(1, p.low), p.high})
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return bindingError(err, "list old images of")
	}
	for _, p := range old {
		for low := p.low; low <= p.high; low += 16 {
			if _, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+
				" WHERE applier_name = ? AND seq = ? AND part >= ? AND part <= ?"), s.applier, p.seq, low, min(low+15, p.high)); err != nil {
				return bindingError(err, "remove old images of")
			}
		}
	}
	// Enumerate only journal sequence numbers, not their potentially large
	// payloads. Delete bounded groups outside the publication transaction.
	rows, err = s.db.QueryContext(ctx, s.t.rebind("SELECT seq FROM "+s.table+
		" WHERE applier_name = ? AND part = 0 AND seq <= ? ORDER BY seq"), s.applier, manifest.Seq)
	if err != nil {
		return bindingError(err, "list old records of")
	}
	var seqs []uint64
	for rows.Next() {
		var seq uint64
		if err := rows.Scan(&seq); err != nil {
			rows.Close()
			return bindingError(err, "list old records of")
		}
		seqs = append(seqs, seq)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return bindingError(err, "list old records of")
	}
	for start := 0; start < len(seqs); start += 16 {
		if _, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+
			" WHERE applier_name = ? AND part = 0 AND seq >= ? AND seq <= ?"), s.applier, seqs[start], seqs[min(start+15, len(seqs)-1)]); err != nil {
			return bindingError(err, "remove old records of")
		}
	}
	return nil
}

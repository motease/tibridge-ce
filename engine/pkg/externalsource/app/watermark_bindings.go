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

package app

import (
	"context"
	"database/sql"
	"encoding/base64"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/watermark"
)

// bindingPartChars bounds the text of one row of an image, which a target
// writes as one entry.
const bindingPartChars = 1 << 20

// viewBindingStore keeps the bindings of a View pipeline in the target, next
// to its checkpoint: rows of part 0 are the journal, one per transaction,
// and the rows of parts from 1 the legacy image, in base64. Negative parts
// hold the streamed table images and manifest (watermark_binding_images.go).
type viewBindingStore struct {
	t       targetSQL
	db      *sql.DB
	table   string
	applier string
}

var _ watermark.BindingStore = (*viewBindingStore)(nil)

func newViewBindingStore(ctx context.Context, t targetSQL, db *sql.DB, schema, applier string) (*viewBindingStore, error) {
	s := &viewBindingStore{t: t, db: db, table: t.quote(schema, "external_source_view_bindings"), applier: applier}
	if _, err := db.ExecContext(ctx, t.createSchema(schema)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the binding schema")
	}
	if _, err := db.ExecContext(ctx, t.createTableIfMissing(s.table, ` (
  applier_name VARCHAR(128) NOT NULL,
  seq `+t.uint64Type()+` NOT NULL,
  part INT NOT NULL,
  data `+t.longTextType()+`,
  PRIMARY KEY (applier_name, seq, part))`)); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create the binding table")
	}
	return s, nil
}

func bindingError(err error, what string) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, what+" the bindings of the View pipeline")
}

func (s *viewBindingStore) Load(ctx context.Context, upTo uint64) ([]byte, uint64, [][]byte, error) {
	if _, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ? AND part = 0 AND seq > ?"),
		s.applier, upTo); err != nil {
		return nil, 0, nil, bindingError(err, "load")
	}
	rows, err := s.db.QueryContext(ctx, s.t.rebind("SELECT seq, part, data FROM "+s.table+
		" WHERE applier_name = ? AND part >= 0 ORDER BY seq, part"), s.applier)
	if err != nil {
		return nil, 0, nil, bindingError(err, "load")
	}
	defer rows.Close()
	var (
		image    strings.Builder
		imageSeq uint64
		records  []string
		seqs     []uint64
	)
	for rows.Next() {
		var (
			seq  uint64
			part int
			data sql.NullString
		)
		if err := rows.Scan(&seq, &part, &data); err != nil {
			return nil, 0, nil, bindingError(err, "load")
		}
		if part > 0 {
			imageSeq = seq
			image.WriteString(data.String)
			continue
		}
		records, seqs = append(records, data.String), append(seqs, seq)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, nil, bindingError(err, "load")
	}
	if image.Len() == 0 {
		return nil, 0, nil, nil
	}
	img, err := base64.StdEncoding.DecodeString(image.String())
	if err != nil {
		return nil, 0, nil, bindingError(err, "decode")
	}
	var journal [][]byte
	for i, r := range records {
		if seqs[i] <= imageSeq {
			continue
		}
		b, err := base64.StdEncoding.DecodeString(r)
		if err != nil {
			return nil, 0, nil, bindingError(err, "decode")
		}
		journal = append(journal, b)
	}
	return img, imageSeq, journal, nil
}

func (s *viewBindingStore) Append(ctx context.Context, seq uint64, record []byte) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return bindingError(err, "save")
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ? AND seq = ? AND part = 0"),
		s.applier, seq); err != nil {
		return bindingError(err, "save")
	}
	if _, err := tx.ExecContext(ctx, s.t.rebind("INSERT INTO "+s.table+" (applier_name, seq, part, data) VALUES (?, ?, 0, ?)"),
		s.applier, seq, base64.StdEncoding.EncodeToString(record)); err != nil {
		return bindingError(err, "save")
	}
	return bindingError(tx.Commit(), "save")
}

// Clear removes the bindings of the applier, as a log-based capture that took
// its Views over keeps none.
func (s *viewBindingStore) Clear(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ?"), s.applier)
	return bindingError(err, "clear")
}

func (s *viewBindingStore) Replace(ctx context.Context, seq uint64, image []byte) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return bindingError(err, "save")
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.t.rebind("DELETE FROM "+s.table+" WHERE applier_name = ? AND (part > 0 OR seq <= ?)"),
		s.applier, seq); err != nil {
		return bindingError(err, "save")
	}
	text := base64.StdEncoding.EncodeToString(image)
	for part := 1; len(text) > 0; part++ {
		n := min(len(text), bindingPartChars)
		if _, err := tx.ExecContext(ctx, s.t.rebind("INSERT INTO "+s.table+" (applier_name, seq, part, data) VALUES (?, ?, ?, ?)"),
			s.applier, seq, part, text[:n]); err != nil {
			return bindingError(err, "save")
		}
		text = text[n:]
	}
	return bindingError(tx.Commit(), "save")
}

// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclefingerprint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	"go.etcd.io/bbolt"
)

var contentIndexBucket = []byte("content-index")

func contentKey(value string) externalsource.Column {
	return externalsource.Column{Name: externalsource.RowKeyColumn, Value: value, Key: true}
}

func validContentKey(key, hash string) bool {
	return len(hash) == 32 && strings.HasPrefix(key, hash+"#") && len(key) > 33
}

func contentPrefix(source, hash string) []byte {
	prefix, _ := json.Marshal([]string{source, hash})
	return append(prefix, 0)
}

func contentIndexKey(r record) []byte {
	return append(contentPrefix(r.Source, r.Hash), r.Key[0].Value...)
}

type contentRow struct {
	hash   string
	values []externalsource.Column
}

// Match occurrences, not just distinct hashes. Reusing the actual target key
// avoids changing healthy row identities and lets later CDC delete any matching
// occurrence. Corrupt content/key pairs are deleted, never trusted as a match.
// Both the target index and matched keys live on disk, independent of table size.
func (s *state) stageContent(g *generation, source string, rows []contentRow, ordinal *uint64) ([]externalsource.RowChange, error) {
	var changes []externalsource.RowChange
	err := s.db.Update(func(tx *bbolt.Tx) error {
		old, next := tx.Bucket([]byte(s.active)), tx.Bucket([]byte(g.Bucket))
		index := tx.Bucket(contentIndexBucket)
		for _, row := range rows {
			if len(row.hash) != 32 {
				return invalid("content repair received an invalid builder hash")
			}
			prefix := contentPrefix(source, row.hash)
			cursor := index.Cursor()
			key, encoded := cursor.Seek(prefix)
			r := record{Source: source, Hash: row.hash}
			if bytes.HasPrefix(key, prefix) {
				if err := json.Unmarshal(old.Get(encoded), &r); err != nil {
					return err
				}
				if err := cursor.Delete(); err != nil {
					return err
				}
			} else {
				for {
					*ordinal++
					sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%d", source, g.End.CommitSeq, *ordinal)))
					r.Key = []externalsource.Column{contentKey(row.hash + "#h" + hex.EncodeToString(sum[:14]))}
					// A malformed or externally inserted key may occupy our
					// deterministic name. Never overwrite it before its delete.
					if old.Get(recordKey(r)) == nil && next.Get(recordKey(r)) == nil {
						break
					}
				}
				after := append(append([]externalsource.Column(nil), r.Key...), row.values...)
				changes = append(changes, externalsource.RowChange{SourceTable: source, Op: externalsource.OpInsert, After: after})
			}
			if err := putJSON(next, recordKey(r), r); err != nil {
				return err
			}
		}
		return nil
	})
	return changes, stateError(err)
}

// A content identity cannot address a source row for rereading. Read each full
// image once at H and journal only unmatched occurrences before any target write.
func (e *Engine) repairContent(ctx context.Context, conn *sql.Conn, o *object, g *generation, scn uint64) (int64, error) {
	var count int64
	var ordinal uint64
	var batch []contentRow
	flush := func() error {
		changes, err := e.state.stageContent(g, o.Source, batch, &ordinal)
		if err != nil {
			return err
		}
		batch = nil
		return e.state.appendRows(g, changes)
	}
	emit := func(values []externalsource.Column) error {
		hash, err := e.cfg.Repair.RowHash(o.Source, values)
		if err != nil {
			return err
		}
		count++
		batch = append(batch, contentRow{hash: hash, values: values})
		if len(batch) >= e.cfg.BatchRows {
			return flush()
		}
		return ctx.Err()
	}
	var scan ContentScan
	if e.cfg.Repair.Reads != nil {
		scan = e.cfg.Repair.Reads.Scans[o.Source]
	}
	var err error
	if scan != nil {
		err = scan(ctx, o.Columns, scn, emit)
	} else {
		err = ReadContent(ctx, conn, o.Columns, o.name()+" AS OF SCN :1", []any{scn}, emit)
	}
	if err != nil {
		return count, err
	}
	return count, flush()
}

// ReadContent streams source images with the same transport as ordinary repair.
// relation is trusted compiler SQL, never user-supplied SQL concatenation.
func ReadContent(ctx context.Context, conn *sql.Conn, columns []oracleschema.Column, relation string, args []any, emit func([]externalsource.Column) error) error {
	var names, types []string
	for _, c := range columns {
		names, types = append(names, c.Name), append(types, c.DataType)
	}
	reader, err := oraclelogminer.NewRowReader(names, types, 0)
	if err != nil {
		return sourceError(err)
	}
	rows, closeRows, err := reader.QueryRows(ctx, conn, "SELECT "+reader.SelectList()+" FROM "+relation, relation, true, args...)
	if err != nil {
		return sourceError(err)
	}
	defer closeRows()
	for rows.Next() {
		values, err := reader.Scan(rows)
		if err != nil {
			return sourceError(err)
		}
		for i := range values {
			markText(&values[i], columns[i].DataType)
		}
		if err := emit(values); err != nil {
			return err
		}
	}
	return sourceError(rows.Err())
}

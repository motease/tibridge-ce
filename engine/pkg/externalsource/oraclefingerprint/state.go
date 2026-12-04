// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

// Package oraclefingerprint synchronizes keyed Oracle query results at fixed
// SCNs. A durable journal separates source reads from target writes: an
// interrupted write replays the same rows without needing the old Oracle undo.
package oraclefingerprint

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.etcd.io/bbolt"
)

var (
	metaBucket    = []byte("meta")
	journalBucket = []byte("journal")
)

type record struct {
	Source string
	Key    []externalsource.Column
	Hash   string
}

type generation struct {
	Base    externalsource.Checkpoint
	End     externalsource.Checkpoint
	Bucket  string
	Batches uint64
	Repair  bool
}

type state struct {
	db       *bbolt.DB
	base     externalsource.Checkpoint
	active   string
	pending  *generation
	repaired bool
}

func invalid(message string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(message)
}

func stateError(err error) error {
	if err == nil {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, err, "Oracle fingerprint state")
}

func openStateMode(path, identity string, start externalsource.Checkpoint, repair bool) (*state, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, stateError(err)
	}
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, stateError(err)
	}
	s := &state{db: db, active: "a"}
	err = db.Update(func(tx *bbolt.Tx) error {
		m, err := tx.CreateBucketIfNotExists(metaBucket)
		if err != nil {
			return err
		}
		if old := m.Get([]byte("identity")); old != nil && !bytes.Equal(old, []byte(identity)) {
			return invalid("fingerprint state belongs to a different source, mapping or target")
		}
		if err := m.Put([]byte("identity"), []byte(identity)); err != nil {
			return err
		}
		if a := m.Get([]byte("active")); a != nil {
			s.active = string(a)
		}
		if raw := m.Get([]byte("base")); raw != nil {
			if err := json.Unmarshal(raw, &s.base); err != nil {
				return err
			}
		}
		if raw := m.Get([]byte("pending")); raw != nil {
			if err := json.Unmarshal(raw, &s.pending); err != nil {
				return err
			}
		}
		s.repaired = m.Get([]byte("repaired")) != nil && start == s.base
		// A completed repair is followed by normal CDC, which advances the
		// checkpoint. Its next baseline is read from the quiesced target.
		if repair && s.pending == nil {
			if !s.repaired {
				if err := m.Delete([]byte("repaired")); err != nil {
					return err
				}
			}
			s.base = start
			if err := putJSON(m, []byte("base"), start); err != nil {
				return err
			}
		}
		if start != s.base && (s.pending == nil || start != s.pending.End) {
			return invalid("fingerprint state and target checkpoint disagree; restore the matching state file instead of skipping data")
		}
		_, err = tx.CreateBucketIfNotExists([]byte(s.active))
		return err
	})
	if err != nil {
		db.Close()
		return nil, stateError(err)
	}
	return s, nil
}

func putJSON(b *bbolt.Bucket, key []byte, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.Put(key, raw)
}

func recordKey(r record) []byte {
	// JSON preserves column boundaries, types of metadata and string lengths.
	raw, _ := json.Marshal(struct {
		Source string
		Key    []externalsource.Column
	}{r.Source, r.Key})
	return raw
}

func seqKey(seq uint64) []byte {
	k := make([]byte, 8)
	binary.BigEndian.PutUint64(k, seq)
	return k
}

func (s *state) begin(scn uint64) (*generation, error) {
	g := &generation{Base: s.base, Bucket: "b"}
	if s.active == "b" {
		g.Bucket = "a"
	}
	g.End.Position = externalsource.Position{File: "oracle-fingerprint-v1", Offset: scn}
	err := s.db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{[]byte(g.Bucket), journalBucket} {
			if tx.Bucket(name) != nil {
				if err := tx.DeleteBucket(name); err != nil {
					return err
				}
			}
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		return nil
	})
	return g, stateError(err)
}

// stage stores every new fingerprint, including unchanged rows, and rejects
// duplicate/null identities before any output is submitted to the target.
func (s *state) stage(g *generation, rows []record) ([]record, error) {
	var changed []record
	err := s.db.Update(func(tx *bbolt.Tx) error {
		old, next := tx.Bucket([]byte(s.active)), tx.Bucket([]byte(g.Bucket))
		for _, r := range rows {
			for _, c := range r.Key {
				if c.Null {
					return invalid("fingerprint keys must not contain NULL: " + r.Source)
				}
			}
			key := recordKey(r)
			if next.Get(key) != nil {
				return invalid("fingerprint source returned a duplicate key: " + r.Source)
			}
			var before record
			if raw := old.Get(key); raw != nil {
				if err := json.Unmarshal(raw, &before); err != nil {
					return err
				}
			}
			if before.Hash != r.Hash {
				changed = append(changed, r)
			}
			if err := putJSON(next, key, r); err != nil {
				return err
			}
		}
		return nil
	})
	return changed, stateError(err)
}

func (s *state) appendRows(g *generation, rows []externalsource.RowChange) error {
	if len(rows) == 0 {
		return nil
	}
	if g.Base.CommitSeq == math.MaxUint64 || g.Batches >= math.MaxUint64-g.Base.CommitSeq-1 {
		return invalid("fingerprint sequence exhausted")
	}
	n := g.Batches + 1
	err := s.db.Update(func(tx *bbolt.Tx) error { return putJSON(tx.Bucket(journalBucket), seqKey(n), rows) })
	if err == nil {
		g.Batches = n
	}
	return stateError(err)
}

// deletions runs only after all source scans and rereads succeeded. Bounded
// pages avoid retaining all missing rows or writing under a Bolt read lock.
func (s *state) deletions(ctx context.Context, g *generation, batch int) error {
	var after []byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var rows []externalsource.RowChange
		var last []byte
		err := s.db.View(func(tx *bbolt.Tx) error {
			c := tx.Bucket([]byte(s.active)).Cursor()
			k, v := c.First()
			if after != nil {
				k, v = c.Seek(after)
				if bytes.Equal(k, after) {
					k, v = c.Next()
				}
			}
			for count := 0; k != nil && count < batch; count++ {
				last = bytes.Clone(k)
				if tx.Bucket([]byte(g.Bucket)).Get(k) == nil {
					var r record
					if err := json.Unmarshal(v, &r); err != nil {
						return err
					}
					rows = append(rows, externalsource.RowChange{SourceTable: r.Source, Op: externalsource.OpDelete, Before: r.Key})
				}
				k, v = c.Next()
			}
			return nil
		})
		if err != nil {
			return stateError(err)
		}
		if last == nil {
			return nil
		}
		if err := s.appendRows(g, rows); err != nil {
			return err
		}
		after = last
	}
}

func (s *state) ready(g *generation) error {
	if g.Base.CommitSeq == math.MaxUint64 || g.Batches >= math.MaxUint64-g.Base.CommitSeq {
		return invalid("fingerprint sequence exhausted")
	}
	if !g.Repair {
		g.End.CommitSeq = g.Base.CommitSeq + g.Batches + 1
	}
	err := s.db.Update(func(tx *bbolt.Tx) error { return putJSON(tx.Bucket(metaBucket), []byte("pending"), g) })
	if err == nil {
		s.pending = g
	}
	return stateError(err)
}

// promote is called only after the target persisted End. A crash before it
// leaves pending intact, so startup can finish promotion without an Oracle read.
func (s *state) promote() error {
	g := s.pending
	err := s.db.Update(func(tx *bbolt.Tx) error {
		m := tx.Bucket(metaBucket)
		if err := putJSON(m, []byte("base"), g.End); err != nil {
			return err
		}
		if err := m.Put([]byte("active"), []byte(g.Bucket)); err != nil {
			return err
		}
		if err := m.Delete([]byte("pending")); err != nil {
			return err
		}
		if g.Repair {
			if err := m.Put([]byte("repaired"), []byte{1}); err != nil {
				return err
			}
		}
		return tx.DeleteBucket(journalBucket)
	})
	if err == nil {
		s.base, s.active, s.pending = g.End, g.Bucket, nil
		s.repaired = g.Repair
	}
	return stateError(err)
}

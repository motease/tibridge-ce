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

package externalsource

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// RowKeyColumn is the synthetic target key for objects without a reliable key.
// With exchange_type it is a stable identity; otherwise it identifies content.
const RowKeyColumn = "_cdc_row_key"

// RowKeyType holds both legacy content keys and stable row identities.
const RowKeyType = "VARCHAR(64)"

// IsRowKey reports whether key is RowKeyColumn alone.
func IsRowKey(key []string) bool {
	return len(key) == 1 && strings.EqualFold(strings.TrimSpace(key[0]), RowKeyColumn)
}

// RowKeyOffset returns the offset of RowKeyColumn in a target table it is
// the key of.
func RowKeyOffset(target *TargetTable) (int, bool) {
	ids := target.Info.GetOrderedHandleKeyColumnIDs()
	if len(ids) != 1 {
		return 0, false
	}
	off, ok := target.idOffsets[ids[0]]
	if !ok || !strings.EqualFold(target.Info.GetColumns()[off].Name.O, RowKeyColumn) {
		return 0, false
	}
	return off, true
}

// RowHash hashes a row as the target keeps it, for RowKeyColumn: the values
// of the target columns but the key and the generated ones, present telling
// which the row gives. A writer and a comparison convert the source values
// alike, so they hash a row alike whatever source read it. It returns the
// hash as text and its first bits, which count the rows of the same content.
func RowHash(cols []*model.ColumnInfo, key int, datums []types.Datum, present []bool) (string, uint64, error) {
	return ManagedRowHash(cols, key, datums, present, nil)
}

// ManagedRowHash is RowHash leaving out the columns managed reports, which
// the platform owns (ResolvedRule.TargetManaged): an operation marker that a
// soft delete changes, or a column a table gains for the platform, changes
// no key.
func ManagedRowHash(cols []*model.ColumnInfo, key int, datums []types.Datum, present []bool,
	managed func(name string) bool,
) (string, uint64, error) {
	h := sha256.New()
	var n [8]byte
	for i, col := range cols {
		if i == key || col.IsGenerated() || managed != nil && managed(col.Name.O) {
			continue
		}
		d := &datums[i]
		switch {
		case !present[i]:
			h.Write([]byte{2})
			continue
		case d.IsNull():
			h.Write([]byte{0})
			continue
		}
		v, err := d.ToString()
		if err != nil {
			return "", 0, errors.WrapError(errors.ErrExternalSourceConvertValue, err)
		}
		// TiDB pads CHAR, and gives it back without the trailing spaces
		if col.GetType() == mysql.TypeString && col.GetCharset() != charset.CharsetBin {
			v = strings.TrimRight(v, " ")
		}
		h.Write([]byte{1})
		binary.BigEndian.PutUint64(n[:], uint64(len(v)))
		h.Write(n[:])
		h.Write([]byte(v))
	}
	sum := h.Sum(nil)[:16]
	return hex.EncodeToString(sum), binary.BigEndian.Uint64(sum), nil
}

// RowKey is the value of RowKeyColumn of the n-th row, from 1, of a hash.
func RowKey(hash string, n uint32) string {
	return hash + "#" + strconv.FormatUint(uint64(n), 10)
}

// RowKeyTally compares the rows of a source object with those of its target
// table keyed by RowKeyColumn by their content: the keys of the rows of one
// content tell the hash of it but not which of them a source row is, as a
// log capture keys the rows it inserts by the change. Target is given every
// target row first, then Source every source row.
type RowKeyTally struct {
	// held holds by hash the keys of the target rows whose values hash as
	// their keys tell, wrong the keys of the others.
	held  map[string][]string
	wrong []string
	// deleted holds by hash the keys of the target rows a soft delete
	// marked deleted, which a missing row of their content takes again.
	deleted map[string][]string
	// seen counts the source rows by hash; used the keys of a hash a
	// missing row was given.
	seen     map[string]int
	used     map[string]map[string]struct{}
	stable   bool
	repairID string
	keys     map[string]struct{}
}

// NewRowKeyTally returns an empty tally.
func NewRowKeyTally() *RowKeyTally {
	return &RowKeyTally{
		held: map[string][]string{}, deleted: map[string][]string{},
		seen: map[string]int{}, used: map[string]map[string]struct{}{},
	}
}

func NewStableRowKeyTally() *RowKeyTally {
	t := NewRowKeyTally()
	t.stable, t.repairID, t.keys = true, common.NewDispatcherID().String(), map[string]struct{}{}
	return t
}

// Target counts a target row of key whose values hash to hash.
func (t *RowKeyTally) Target(key, hash string) {
	if t.stable {
		t.keys[key] = struct{}{}
		t.held[hash] = append(t.held[hash], key)
		return
	}
	if prefix, _, _ := strings.Cut(key, "#"); prefix != hash {
		t.wrong = append(t.wrong, key)
		return
	}
	t.held[hash] = append(t.held[hash], key)
}

// Deleted counts a target row of key that a soft delete marked deleted: it
// is not a row of the target, but a missing row of its content is written
// under its key again rather than under a new one. A marked row whose values
// changed since it was keyed is left alone.
func (t *RowKeyTally) Deleted(key, hash string) {
	if t.stable {
		t.keys[key] = struct{}{}
		return
	}
	if prefix, _, _ := strings.Cut(key, "#"); prefix == hash {
		t.deleted[hash] = append(t.deleted[hash], key)
	}
}

// Source counts a source row whose values hash to hash. It returns a key to
// write it under when the target holds fewer rows of its content, and "":
// the first key of a row of the content marked deleted not taken yet, or a
// new one.
func (t *RowKeyTally) Source(hash string) string {
	t.seen[hash]++
	if t.seen[hash] <= len(t.held[hash]) {
		return ""
	}
	used := t.used[hash]
	if used == nil {
		used = make(map[string]struct{}, len(t.held[hash])+1)
		for _, k := range t.held[hash] {
			used[k] = struct{}{}
		}
		t.used[hash] = used
	}
	if t.stable {
		for n := t.seen[hash]; ; n++ {
			key := streamRowKey(hash, "repair|"+t.repairID, n)
			if _, exists := t.keys[key]; exists {
				continue
			}
			if _, exists := used[key]; !exists {
				used[key] = struct{}{}
				return key
			}
		}
	}
	deleted := slices.Clone(t.deleted[hash])
	slices.Sort(deleted)
	for _, key := range deleted {
		if _, ok := used[key]; !ok {
			used[key] = struct{}{}
			return key
		}
	}
	for n := uint32(1); ; n++ {
		key := RowKey(hash, n)
		if _, ok := used[key]; !ok {
			used[key] = struct{}{}
			return key
		}
	}
}

// ResetSource forgets the source rows counted, to count them again.
func (t *RowKeyTally) ResetSource() {
	clear(t.seen)
	clear(t.used)
}

// Wrong returns the keys of the target rows whose values changed since they
// were keyed.
func (t *RowKeyTally) Wrong() []string { return t.wrong }

// Differences compares the source content counts already read by t with a
// fresh target tally. It verifies a repair without reading the source again,
// including duplicate rows and target rows whose values no longer match their
// keys. Target keys themselves need not be the same as before the repair.
func (t *RowKeyTally) Differences(target *RowKeyTally) int {
	n := len(target.wrong)
	for hash, want := range t.seen {
		n += max(want-len(target.held[hash]), 0)
	}
	for hash, keys := range target.held {
		n += max(len(keys)-t.seen[hash], 0)
	}
	return n
}

func (t *RowKeyTally) ExtraIdentities() map[string]RowKeyIdentity {
	rows := map[string]RowKeyIdentity{}
	for hash, keys := range t.held {
		if n := t.seen[hash]; n < len(keys) {
			sorted := slices.Clone(keys)
			slices.Sort(sorted)
			for _, key := range sorted[n:] {
				rows[key] = RowKeyIdentity{Key: key, Token: identityToken(hash, key), Hash: hash, Deleted: true}
			}
		}
	}
	return rows
}

// Extra returns the keys of the target rows beyond the source rows of their
// content: of each hash, those after as many as the source has.
func (t *RowKeyTally) Extra() []string {
	var extra []string
	for hash, keys := range t.held {
		if n := t.seen[hash]; n < len(keys) {
			sorted := slices.Clone(keys)
			slices.Sort(sorted)
			extra = append(extra, sorted[n:]...)
		}
	}
	slices.Sort(extra)
	return extra
}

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

package mysqlbinlog

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Checkpoint positions of the MySQL source are binlog positions of one server,
// identified by its server_uuid, so that a checkpoint is never resumed on
// another server, whose binlog files have other contents.
//
// Streaming: File is "<server_uuid>/<binlog file>" and Offset the binlog
// position after the last applied transaction.
//
// Initial snapshot: File is "snapshot/<server_uuid>/<binlog file>/<tables>/
// <table>/<key>" and Offset the binlog position that streaming starts from
// afterwards. <tables> fingerprints the captured tables, <table> is the index
// of the table being copied and <key> the chunk key of its last copied row as
// a JSON array; an empty key copies the table from its beginning.
const (
	snapshotPrefix           = "snapshot/"
	consistentSnapshotPrefix = "snapshot-consistent/"
	gtidStreamPrefix         = "gtid/"
)

// maxPositionFile is the length of the position_file column of the
// checkpoint table, in characters.
const maxPositionFile = 255

// position is a decoded checkpoint position.
type position struct {
	consistent bool
	gtid       bool
	server     string
	seal       string
	file       string
	pos        uint64
	// snapshot is set while the initial snapshot is in progress.
	snapshot *snapshotProgress
}

type snapshotProgress struct {
	tables string
	table  int
	// key is the encoded chunk key of the last copied row of the table.
	key string
}

// IsSnapshot reports whether a transaction position is one of the initial
// snapshot, whose rows are copied, not streamed.
func IsSnapshot(p externalsource.Position) bool {
	return strings.HasPrefix(p.File, snapshotPrefix) || strings.HasPrefix(p.File, consistentSnapshotPrefix)
}

// StreamPosition is the checkpoint position of streaming from file:pos of the
// server.
func StreamPosition(server, file string, pos uint64) externalsource.Position {
	return position{server: server, file: file, pos: pos}.encode()
}

// SnapshotPosition is the checkpoint position of a new initial snapshot that
// streams from file:pos of the server afterwards.
func SnapshotPosition(server, file string, pos uint64, tables []*Table) externalsource.Position {
	return position{
		server: server, file: file, pos: pos,
		snapshot: &snapshotProgress{tables: Fingerprint(tables)},
	}.encode()
}

// PendingConsistentSnapshotPosition carries no historical read view. Only a
// zero-sequence pending position may establish a fresh consistent snapshot.
func PendingConsistentSnapshotPosition(server string, tables []*Table) externalsource.Position {
	return position{
		server: server, file: "pending", pos: 4, consistent: true,
		snapshot: &snapshotProgress{tables: Fingerprint(tables)},
	}.encode()
}

func (p position) encode() externalsource.Position {
	server := p.server
	if p.seal != "" {
		server += "~s1:" + p.seal
	}
	file := server + "/" + p.file
	if p.gtid {
		file = gtidStreamPrefix + file
	}
	if s := p.snapshot; s != nil {
		kind := snapshotPrefix
		if p.consistent {
			kind = consistentSnapshotPrefix
		}
		prefix := fmt.Sprintf("%s%s/%s/%d/", kind, file, s.tables, s.table)
		file = prefix + s.key
		if utf8.RuneCountInString(file) > maxPositionFile {
			// A resumed snapshot copies the table from its beginning again.
			file = prefix
		}
	}
	return externalsource.Position{File: file, Offset: p.pos}
}

func invalidPosition(p externalsource.Position) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
		fmt.Sprintf("checkpoint position %s was not written by the MySQL source", p))
}

func decodePosition(p externalsource.Position) (position, error) {
	pos, err := decodeProofTarget(p)
	// Unsealed checkpoints require a direct 32-bit COM_BINLOG_DUMP start.
	if err == nil && pos.seal == "" && p.Offset > math.MaxUint32 {
		return position{}, invalidPosition(p)
	}
	return pos, err
}

// A freshly sampled target may exceed 4 GiB before it has a seal. Proof
// readers always start at byte 4 and verify every event up to that target.
func decodeProofTarget(p externalsource.Position) (position, error) {
	file, gtid := strings.CutPrefix(p.File, gtidStreamPrefix)
	rest, inSnapshot := strings.CutPrefix(file, snapshotPrefix)
	consistent := strings.HasPrefix(p.File, consistentSnapshotPrefix)
	if consistent {
		rest, inSnapshot = strings.TrimPrefix(p.File, consistentSnapshotPrefix), true
	}
	parts := strings.SplitN(rest, "/", 5)
	server, seal := parts[0], ""
	if before, after, ok := strings.Cut(server, "~"); ok {
		server = before
		if !strings.HasPrefix(after, "s1:") {
			return position{}, invalidPosition(p)
		}
		seal = strings.TrimPrefix(after, "s1:")
		if !validBinlogSeal(seal) {
			return position{}, invalidPosition(p)
		}
	}
	if server == "" {
		return position{}, invalidPosition(p)
	}
	if !inSnapshot {
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return position{}, invalidPosition(p)
		}
		return position{server: server, seal: seal, file: parts[1], pos: p.Offset, gtid: gtid}, nil
	}
	if gtid {
		return position{}, invalidPosition(p)
	}
	if len(parts) != 5 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return position{}, invalidPosition(p)
	}
	table, err := strconv.Atoi(parts[3])
	if err != nil || table < 0 {
		return position{}, invalidPosition(p)
	}
	return position{
		server: server, seal: seal, file: parts[1], pos: p.Offset, consistent: consistent,
		snapshot: &snapshotProgress{tables: parts[2], table: table, key: parts[4]},
	}, nil
}

// Fingerprint identifies the set of captured tables, so that a snapshot is not
// resumed with other tables.
func Fingerprint(tables []*Table) string {
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.Schema + "." + t.Name
	}
	sort.Strings(names)
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE([]byte(strings.Join(names, "\n"))))
}

// encodeKey encodes the chunk key values of a row; binary values are hex.
func encodeKey(t *Table, values []string) string {
	enc := make([]string, len(values))
	for i, v := range values {
		if t.Columns[t.Key[i]].binary() {
			v = hex.EncodeToString([]byte(v))
		}
		enc[i] = v
	}
	b, err := json.Marshal(enc)
	if err != nil {
		// strings always marshal
		panic(err)
	}
	return string(b)
}

// decodeKey decodes a key of encodeKey; an empty key is nil.
func decodeKey(t *Table, key string) ([]string, error) {
	if key == "" {
		return nil, nil
	}
	var values []string
	if err := json.Unmarshal([]byte(key), &values); err != nil || len(values) != len(t.Key) {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid snapshot key %q of table %s", key, t))
	}
	for i, v := range values {
		if t.Columns[t.Key[i]].binary() {
			b, err := hex.DecodeString(v)
			if err != nil {
				return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
					fmt.Sprintf("invalid snapshot key %q of table %s", key, t))
			}
			values[i] = string(b)
		}
	}
	return values, nil
}

func validBinlogSeal(seal string) bool {
	if len(seal) != 64 || strings.ToLower(seal) != seal {
		return false
	}
	_, err := hex.DecodeString(seal)
	return err == nil
}

func (p position) withSeal(seal string) (externalsource.Position, error) {
	if !validBinlogSeal(seal) {
		return externalsource.Position{}, errPositionLost("invalid Binlog content seal")
	}
	p.seal = seal
	encoded := p.encode()
	if utf8.RuneCountInString(encoded.File) > maxPositionFile {
		return externalsource.Position{}, errUnsupported("sealed MySQL position exceeds checkpoint column length")
	}
	return encoded, nil
}

// ParseStreamPosition exposes the physical position independently of its
// versioned integrity evidence. Snapshot markers are not streaming positions.
func ParseStreamPosition(p externalsource.Position) (server, file string, offset uint64, err error) {
	decoded, err := decodePosition(p)
	if err != nil {
		return "", "", 0, err
	}
	if decoded.snapshot != nil {
		return "", "", 0, invalidPosition(p)
	}
	return decoded.server, decoded.file, decoded.pos, nil
}

// InitialSnapshotBoundary returns only a sealed first consistent-copy marker's
// streaming coordinate. A pending marker, legacy copy or a later chunk cannot
// authorize a new clock initialization policy.
func InitialSnapshotBoundary(marker externalsource.Position) (externalsource.Position, error) {
	p, err := decodePosition(marker)
	if err != nil {
		return externalsource.Position{}, err
	}
	if !p.consistent || p.snapshot == nil || p.snapshot.table != 0 || p.snapshot.key != "" || p.file == "pending" || p.seal == "" || p.pos <= 4 {
		return externalsource.Position{}, errUnsupported("clock initialization requires the first sealed consistent snapshot marker")
	}
	p.snapshot = nil
	return p.encode(), nil
}

// ValidateClockSnapshotResume proves that an incomplete clock copy belongs to
// the same native source and mapped snapshot set. It does not claim the old
// snapshot or old Binlog files can be reopened; reconciliation uses a new cut.
func ValidateClockSnapshotResume(base externalsource.Checkpoint, server string, tables []*Table) error {
	p, err := decodePosition(base.Position)
	if err != nil {
		return err
	}
	if !p.consistent || p.snapshot == nil || p.server != server || p.snapshot.tables != Fingerprint(tables) || base.SourceCommitID != "" || base.CommitTime != "" {
		return errPositionLost("clock snapshot recovery source or mapped objects changed")
	}
	if p.file == "pending" {
		if base.CommitSeq != 0 || p.pos != 4 || p.seal != "" || p.snapshot.table != 0 || p.snapshot.key != "" {
			return errPositionLost("invalid pending clock snapshot")
		}
	} else if base.CommitSeq == 0 || p.pos <= 4 || p.seal == "" {
		return errPositionLost("clock snapshot recovery requires a sealed incomplete boundary")
	}
	return nil
}

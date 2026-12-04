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

package mssqlcdc

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// LSN is a SQL Server log sequence number, 10 bytes compared as a big-endian
// number. The commit LSN of a transaction orders it in the log.
type LSN [10]byte

// ParseLSN parses the 20 hex digits of String.
func ParseLSN(s string) (LSN, error) {
	var l LSN
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(l) {
		return LSN{}, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("invalid LSN %q: an LSN is 20 hex digits", s))
	}
	copy(l[:], b)
	return l, nil
}

// LSNFromBytes converts the binary(10) value SQL Server sends.
func LSNFromBytes(b []byte) (LSN, error) {
	var l LSN
	if len(b) != len(l) {
		return LSN{}, errors.ErrExternalSourceFeed.GenWithStackByArgs(
			fmt.Sprintf("the server sent an LSN of %d bytes, not 10", len(b)))
	}
	copy(l[:], b)
	return l, nil
}

func (l LSN) String() string { return hex.EncodeToString(l[:]) }

// Bytes is the binary(10) form bound to queries.
func (l LSN) Bytes() []byte { return append([]byte(nil), l[:]...) }

// Compare orders LSNs: -1, 0 or 1.
func (l LSN) Compare(other LSN) int { return bytes.Compare(l[:], other[:]) }

// IsZero reports an all-zero LSN, which the server uses for "none".
func (l LSN) IsZero() bool { return l == LSN{} }

// Next is the smallest LSN greater than l, like sys.fn_cdc_increment_lsn.
func (l LSN) Next() LSN {
	for i := len(l) - 1; i >= 0; i-- {
		l[i]++
		if l[i] != 0 {
			break
		}
	}
	return l
}

// Checkpoint positions of the SQL Server source are commit LSNs of one
// database, identified by its recovery fork GUID: LSNs of another database,
// or of the same one restored from a backup, order other changes.
//
// Streaming: File is "<fork_guid>/<lsn>" where <lsn> is the 20 hex digits of
// the commit LSN of the last applied transaction; changes after it are read
// next. Offset is unused. "<fork_guid>/<lsn>/switch" says that the changes up
// to <lsn> were read, and that tables move to the capture instances that start
// there, which a restart completes before it reads on (switchTables).
//
// Initial snapshot: File is "snapshot/<fork_guid>/<lsn>/<tables>/<table>/
// <key>" and streaming starts after <lsn> afterwards. <tables> fingerprints
// the captured tables, <table> is the index of the table being copied and
// <key> the chunk key of its last copied row as a JSON array; an empty key
// copies the table from its beginning.
// A parallel snapshot (parallelSnapshot) writes "slices:<digest>" for
// <table> and the tables copied (parallelsnapshot.Encode) for <key>.
const (
	snapshotPrefix = "snapshot/"
	switchSuffix   = "/switch"
	slicesPrefix   = "slices:"
)

// maxPositionFile is the length of the position_file column of the
// checkpoint table, in characters.
const maxPositionFile = 255

// position is a decoded checkpoint position.
type position struct {
	database string
	lsn      LSN
	// snapshot is set while the initial snapshot is in progress.
	snapshot *snapshotProgress
	// switching is set while tables move to the capture instances that start
	// at lsn.
	switching bool
}

type snapshotProgress struct {
	tables string
	table  int
	// key is the encoded chunk key of the last copied row of the table, or
	// the tables copied by a parallel snapshot.
	key string
	// slices, set by a parallel snapshot, digests its tables.
	slices string
}

// IsSnapshot reports whether a transaction position is one of the initial
// snapshot, whose rows are copied, not streamed.
func IsSnapshot(p externalsource.Position) bool {
	return strings.HasPrefix(p.File, snapshotPrefix)
}

// StreamPosition is the checkpoint position of streaming the changes after
// lsn of the database.
func StreamPosition(database string, lsn LSN) externalsource.Position {
	return position{database: database, lsn: lsn}.encode()
}

// SnapshotPosition is the checkpoint position of a new initial snapshot that
// streams the changes after lsn of the database afterwards.
func SnapshotPosition(database string, lsn LSN, tables []*Table) externalsource.Position {
	return position{
		database: database, lsn: lsn,
		snapshot: &snapshotProgress{tables: Fingerprint(tables)},
	}.encode()
}

// switchPosition is the position of the tables moving to the capture
// instances that start at lsn, the changes up to it read.
func switchPosition(database string, lsn LSN) externalsource.Position {
	return position{database: database, lsn: lsn, switching: true}.encode()
}

func (p position) encode() externalsource.Position {
	file := p.database + "/" + p.lsn.String()
	if p.switching {
		file += switchSuffix
	}
	if s := p.snapshot; s != nil {
		table := strconv.Itoa(s.table)
		if s.slices != "" {
			table = slicesPrefix + s.slices
		}
		prefix := fmt.Sprintf("%s%s/%s/%s/", snapshotPrefix, file, s.tables, table)
		file = prefix + s.key
		if utf8.RuneCountInString(file) > maxPositionFile {
			// A resumed snapshot copies the table from its beginning again.
			file = prefix
		}
	}
	return externalsource.Position{File: file}
}

func invalidPosition(p externalsource.Position) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
		fmt.Sprintf("checkpoint position %s was not written by the SQL Server source", p))
}

func decodePosition(p externalsource.Position) (position, error) {
	rest, inSnapshot := strings.CutPrefix(p.File, snapshotPrefix)
	parts := strings.SplitN(rest, "/", 5)
	if !inSnapshot {
		switching := len(parts) == 3 && "/"+parts[2] == switchSuffix
		if len(parts) != 2 && !switching || parts[0] == "" {
			return position{}, invalidPosition(p)
		}
		lsn, err := ParseLSN(parts[1])
		if err != nil {
			return position{}, invalidPosition(p)
		}
		return position{database: parts[0], lsn: lsn, switching: switching}, nil
	}
	if len(parts) != 5 || parts[0] == "" || parts[2] == "" {
		return position{}, invalidPosition(p)
	}
	lsn, err := ParseLSN(parts[1])
	if err != nil {
		return position{}, invalidPosition(p)
	}
	if slices, ok := strings.CutPrefix(parts[3], slicesPrefix); ok && slices != "" {
		return position{
			database: parts[0], lsn: lsn,
			snapshot: &snapshotProgress{tables: parts[2], slices: slices, key: parts[4]},
		}, nil
	}
	table, err := strconv.Atoi(parts[3])
	if err != nil || table < 0 {
		return position{}, invalidPosition(p)
	}
	return position{
		database: parts[0], lsn: lsn,
		snapshot: &snapshotProgress{tables: parts[2], table: table, key: parts[4]},
	}, nil
}

// Fingerprint identifies the set of captured tables, so that a snapshot is
// not resumed with other tables.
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
		if t.Columns[t.Key[i]].Binary() {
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
		if t.Columns[t.Key[i]].Binary() {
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

// StreamingLSN validates an ordinary native streaming position. Snapshot and
// capture-instance switch positions are not completed transaction boundaries.
func StreamingLSN(p externalsource.Position, database string) (LSN, error) {
	pos, err := decodePosition(p)
	if err != nil {
		return LSN{}, err
	}
	if pos.database != database || pos.snapshot != nil || pos.switching || p.Offset != 0 {
		return LSN{}, invalidPosition(p)
	}
	return pos.lsn, nil
}

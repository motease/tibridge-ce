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

package postgreslogical

import (
	"fmt"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// PostgreSQL type OIDs whose text output the target cannot read as it is.
const (
	oidBool        = 16
	oidBytea       = 17
	oidDate        = 1082
	oidTimestamp   = 1114
	oidTimestamptz = 1184
)

// relation is a published table as its last Relation message describes it.
type relation struct {
	msg *pglogrepl.RelationMessage
	// source is DB.SCHEMA.TABLE, the name the mapping resolves.
	source  string
	tracked bool
}

type openTxn struct {
	ignored      map[uint32]bool
	completeCost int
	finalLSN     pglogrepl.LSN
	xid          uint32
	rows         []externalsource.RowChange
	bytes        int64
	ddl          [][]byte
	ddlLSN       pglogrepl.LSN
}

// assembler turns the pgoutput messages of one replication session into
// committed transactions. pgoutput sends a transaction as a whole when it
// commits, in commit order, so no transaction is ever open across another.
type assembler struct {
	ignored          map[uint32]uint64
	firstChange      func(uint32) error
	ddlPrefix        string
	pendingDDL       [][]byte
	expected         map[uint32][]Column
	maxRows          int
	maxBytes         int64
	database         string
	completeBytes    int
	validateRelation func(*pglogrepl.RelationMessage, map[uint32]uint32) error
	// tracked maps the OIDs of the captured tables to them, and names their
	// names, SCHEMA.TABLE, to them.
	tracked map[uint32]Table
	names   map[string]Table
	// baseTypes maps the OID of a domain to the OID of its base type.
	baseTypes map[uint32]uint32
	relations map[uint32]*relation
	txn       *openTxn
	// lastEnd is the end of the last transaction received, or the position
	// the session started at.
	lastEnd pglogrepl.LSN
}

func newAssembler(database string, tables []Table, baseTypes map[uint32]uint32, start pglogrepl.LSN) *assembler {
	a := &assembler{
		database: database, tracked: make(map[uint32]Table, len(tables)), names: make(map[string]Table, len(tables)),
		baseTypes: baseTypes, relations: make(map[uint32]*relation), lastEnd: start,
	}
	for _, t := range tables {
		a.tracked[t.OID] = t
		a.names[t.String()] = t
	}
	return a
}

// add consumes one pgoutput message and returns the transaction a Commit
// completes, when it changed a captured table.
func (a *assembler) add(msg pglogrepl.Message) (*externalsource.Txn, error) {
	if len(a.pendingDDL) != 0 {
		return nil, errUnsupported("PostgreSQL DDL barrier has not been durably confirmed")
	}
	switch m := msg.(type) {
	case *pglogrepl.LogicalDecodingMessage:
		return nil, a.logicalDDL(m)
	case *pglogrepl.RelationMessage:
		return nil, a.relation(m)
	case *pglogrepl.BeginMessage:
		if a.txn != nil {
			return nil, errUnsupported(fmt.Sprintf("transaction %d begins inside transaction with commit LSN %s", m.Xid, a.txn.finalLSN))
		}
		a.txn = &openTxn{finalLSN: m.FinalLSN, xid: m.Xid}
	case *pglogrepl.InsertMessage:
		rel, err := a.change(m.RelationID)
		if err != nil || rel == nil {
			return nil, err
		}
		after, err := a.tuple(rel, m.Tuple, 'N', nil)
		if err != nil {
			return nil, err
		}
		if err := a.appendRow(externalsource.RowChange{SourceTable: rel.source, Op: externalsource.OpInsert, After: after}); err != nil {
			return nil, err
		}
	case *pglogrepl.UpdateMessage:
		rel, err := a.change(m.RelationID)
		if err != nil || rel == nil {
			return nil, err
		}
		var before []externalsource.Column
		if m.OldTuple != nil {
			if before, err = a.tuple(rel, m.OldTuple, m.OldTupleType, nil); err != nil {
				return nil, err
			}
		}
		after, err := a.tuple(rel, m.NewTuple, 'N', before)
		if err != nil {
			return nil, err
		}
		if err := a.appendRow(externalsource.RowChange{SourceTable: rel.source, Op: externalsource.OpUpdate, Before: before, After: after}); err != nil {
			return nil, err
		}
	case *pglogrepl.DeleteMessage:
		rel, err := a.change(m.RelationID)
		if err != nil || rel == nil {
			return nil, err
		}
		if m.OldTuple == nil {
			return nil, errUnsupported(fmt.Sprintf("a delete on %s carries no old row; set REPLICA IDENTITY FULL", rel.source))
		}
		before, err := a.tuple(rel, m.OldTuple, m.OldTupleType, nil)
		if err != nil {
			return nil, err
		}
		if err := a.appendRow(externalsource.RowChange{SourceTable: rel.source, Op: externalsource.OpDelete, Before: before}); err != nil {
			return nil, err
		}
	case *pglogrepl.TruncateMessage:
		for _, id := range m.RelationIDs {
			if table, tracked := a.tracked[id]; tracked {
				name := SourceName(a.database, table)
				if a.expected != nil {
					name = table.String()
				}
				return nil, errSchema(fmt.Sprintf("TRUNCATE of %s in the transaction with commit LSN %s: its target rows are stale, "+
					"delete the checkpoint and restart to take a new snapshot", name, a.finalLSN()))
			}
			a.ignore(id)
		}
	case *pglogrepl.CommitMessage:
		if a.txn == nil {
			return nil, errUnsupported(fmt.Sprintf("commit at LSN %s outside a transaction", m.CommitLSN))
		}
		if len(a.txn.ddl) != 0 {
			if m.CommitLSN != a.txn.finalLSN || m.CommitLSN <= a.lastEnd || m.TransactionEndLSN <= m.CommitLSN || a.txn.ddlLSN > m.CommitLSN {
				return nil, errUnsupported("PostgreSQL DDL commit does not match its ordered WAL transaction")
			}
			a.pendingDDL = a.txn.ddl
		}
		for id := range a.txn.ignored {
			a.ignored[id] = uint64(m.TransactionEndLSN)
		}
		rows, xid := a.txn.rows, a.txn.xid
		a.txn = nil
		a.lastEnd = m.TransactionEndLSN
		if len(rows) == 0 && len(a.pendingDDL) == 0 {
			return nil, nil
		}
		return &externalsource.Txn{
			// The end of the commit record orders transactions, and every
			// transaction that commits later ends after it.
			CommitSeq:      uint64(m.TransactionEndLSN),
			Position:       lsnPosition(m.TransactionEndLSN),
			SourceCommitID: m.CommitLSN.String(),
			CommitTime:     m.CommitTime.UTC().Format("2006-01-02 15:04:05.000000"),
			SourceXID:      xid,
			Rows:           rows,
		}, nil
	}
	// Type, Origin and unrelated logical messages carry nothing to apply.
	return nil, nil
}

func (a *assembler) finalLSN() pglogrepl.LSN {
	if a.txn == nil {
		return 0
	}
	return a.txn.finalLSN
}

// relation records a Relation message, which pgoutput sends before the
// first change of a table in a session and again after the table changed.
// The captured tables are known by OID, which a rename keeps, so their
// changes keep their mapping. Another table under the name of a captured
// one replaced it after a DROP, which logical replication does not send.
func (a *assembler) relation(m *pglogrepl.RelationMessage) error {
	if a.validateRelation != nil {
		if e := a.validateRelation(m, a.baseTypes); e != nil {
			return e
		}
	}
	name := m.Namespace + "." + m.RelationName
	prev := a.relations[m.RelationID]
	t, tracked := a.tracked[m.RelationID]
	if a.expected != nil {
		cols, ok := a.expected[m.RelationID]
		if !tracked || !ok || t.String() != name || m.ReplicaIdentity != 'f' || len(cols) != len(m.Columns) {
			return errSchema("common PostgreSQL relation identity or complete layout changed")
		}
		for i, c := range cols {
			if c.Name != m.Columns[i].Name || c.OID != m.Columns[i].DataType || c.Mod != m.Columns[i].TypeModifier {
				return errSchema("common PostgreSQL relation column type changed")
			}
		}
	}
	source := name
	switch {
	case tracked:
		source = SourceName(a.database, t)
		if name != t.String() && (prev == nil || prev.msg.Namespace+"."+prev.msg.RelationName != name) {
			log.Info("postgres table renamed, its changes keep their mapping", zap.Stringer("table", t), zap.String("name", name))
		}
	default:
		if t, ok := a.names[name]; ok {
			return errSchema(fmt.Sprintf("table %s has OID %d, not %d as in the snapshot: it was dropped and created again, "+
				"and its target rows are stale; delete the checkpoint and restart to take a new snapshot", t, m.RelationID, t.OID))
		}
	}
	if prev != nil && !sameColumns(prev.msg, m) {
		log.Info("postgres relation changed",
			zap.String("table", prev.source), zap.Strings("before", columnNames(prev.msg)), zap.Strings("after", columnNames(m)))
	}
	a.relations[m.RelationID] = &relation{msg: m, source: source, tracked: tracked}
	if a.expected != nil {
		a.relations[m.RelationID].source = t.String()
	}
	return nil
}

func (a *assembler) appendRow(row externalsource.RowChange) error {
	if len(a.txn.ddl) != 0 {
		return errUnsupported("PostgreSQL DDL and captured DML in one transaction require mixed-transaction replay")
	}
	if a.expected != nil {
		n := int64(len(row.SourceTable) + 128)
		for _, cols := range [][]externalsource.Column{row.Before, row.After} {
			for _, c := range cols {
				n += int64(len(c.Name) + len(c.Value) + 64)
			}
		}
		if a.maxRows <= 0 || a.maxBytes <= 0 || len(a.txn.rows) >= a.maxRows || a.txn.bytes+n > a.maxBytes {
			return errUnsupported("common PostgreSQL whole transaction exceeds row/byte budget; nothing published")
		}
		a.txn.bytes += n
	}
	a.txn.rows = append(a.txn.rows, row)
	return a.limitRow()
}

func (a *assembler) ignore(id uint32) {
	if a.ignored == nil || a.txn == nil {
		return
	}
	if a.txn.ignored == nil {
		a.txn.ignored = make(map[uint32]bool)
	}
	a.txn.ignored[id] = true
}

// change returns the relation of a row change, or nil for a table that is not
// captured.
func (a *assembler) change(id uint32) (*relation, error) {
	if a.txn == nil {
		return nil, errUnsupported(fmt.Sprintf("a change of relation %d outside a transaction", id))
	}
	rel := a.relations[id]
	if rel == nil {
		return nil, errUnsupported(fmt.Sprintf("a change of relation %d before its Relation message", id))
	}
	if !rel.tracked && !a.txn.ignored[id] && a.firstChange != nil {
		if err := a.firstChange(id); err != nil {
			return nil, err
		}
	}
	if !rel.tracked {
		a.ignore(id)
		return nil, nil
	}
	return rel, nil
}

// tuple converts a pgoutput tuple to columns. kind is the tuple kind: 'N'
// for a new row, 'O' for a whole old row (REPLICA IDENTITY FULL) and 'K' for
// the old key only. A new row leaves out the TOASTed values it did not
// change; they are taken from before when it has them, and left out
// otherwise, which fails an update unless its old row is whole.
func (a *assembler) tuple(rel *relation, t *pglogrepl.TupleData, kind uint8, before []externalsource.Column) ([]externalsource.Column, error) {
	if t == nil {
		return nil, nil
	}
	if len(t.Columns) > len(rel.msg.Columns) {
		return nil, errUnsupported(fmt.Sprintf("a row of %s has %d columns, its Relation message %d",
			rel.source, len(t.Columns), len(rel.msg.Columns)))
	}
	cols := make([]externalsource.Column, 0, len(t.Columns))
	for i, c := range t.Columns {
		rc := rel.msg.Columns[i]
		col := externalsource.Column{Name: rc.Name, Key: rc.Flags&1 == 1}
		switch c.DataType {
		case pglogrepl.TupleDataTypeNull:
			if kind == 'K' {
				// a key tuple holds only the key columns; the others are
				// sent as NULL
				continue
			}
			col.Null = true
		case pglogrepl.TupleDataTypeToast:
			v, ok := findColumn(before, rc.Name)
			if !ok {
				continue
			}
			col.Value, col.Null = v.Value, v.Null
		case pglogrepl.TupleDataTypeText:
			v, err := Normalize(a.baseType(rc.DataType), string(c.Data))
			if err != nil {
				return nil, errors.WrapError(errors.ErrExternalSourceConvertValue, err, fmt.Sprintf("%s.%s", rel.source, rc.Name))
			}
			col.Value = v
		default:
			return nil, errUnsupported(fmt.Sprintf("column %s of %s arrives in format %q", rc.Name, rel.source, c.DataType))
		}
		cols = append(cols, col)
	}
	return cols, nil
}

func (a *assembler) baseType(oid uint32) uint32 {
	if base, ok := a.baseTypes[oid]; ok {
		return base
	}
	return oid
}

// Normalize converts the text output of a value of type oid to the text the
// target converter reads: booleans as 1 and 0, bytea as bare hex digits, and
// timestamptz without its offset, since the session time zone is the time
// zone the target writes in. Other types keep their text.
func Normalize(oid uint32, text string) (string, error) {
	switch oid {
	case oidBool:
		switch text {
		case "t":
			return "1", nil
		case "f":
			return "0", nil
		}
		return "", fmt.Errorf("boolean %q", text)
	case oidBytea:
		hexDigits, ok := strings.CutPrefix(text, `\x`)
		if !ok {
			return "", fmt.Errorf("bytea is not in hex format (bytea_output = hex)")
		}
		return hexDigits, nil
	case oidDate, oidTimestamp, oidTimestamptz:
		if text == "infinity" || text == "-infinity" || strings.HasSuffix(text, " BC") {
			return "", fmt.Errorf("time %s has no TiDB value", text)
		}
		// 2026-09-27 08:00:00.123456+00, +05:30 or -08
		if oid == oidTimestamptz && len(text) > 19 {
			if i := strings.LastIndexAny(text[19:], "+-"); i >= 0 {
				return text[:19+i], nil
			}
		}
	}
	return text, nil
}

func findColumn(cols []externalsource.Column, name string) (externalsource.Column, bool) {
	for _, c := range cols {
		if c.Name == name {
			return c, true
		}
	}
	return externalsource.Column{}, false
}

func sameColumns(a, b *pglogrepl.RelationMessage) bool {
	if len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i].Name != b.Columns[i].Name || a.Columns[i].DataType != b.Columns[i].DataType ||
			a.Columns[i].TypeModifier != b.Columns[i].TypeModifier {
			return false
		}
	}
	return true
}

func columnNames(m *pglogrepl.RelationMessage) []string {
	names := make([]string, len(m.Columns))
	for i, c := range m.Columns {
		names[i] = c.Name
	}
	return names
}

// limitRow bounds retained decoded values before another pgoutput row arrives.
func (a *assembler) limitRow() error {
	if a.completeBytes <= 0 {
		return nil
	}
	r := a.txn.rows[len(a.txn.rows)-1]
	a.txn.completeCost += 256
	for _, cols := range [][]externalsource.Column{r.Before, r.After} {
		for _, c := range cols {
			a.txn.completeCost += len(c.Name) + len(c.Value) + 32
		}
	}
	if a.txn.completeCost > a.completeBytes || a.maxRows > 0 && len(a.txn.rows) > a.maxRows {
		return errUnsupported("shared transaction exceeds complete transaction budget; increase producer limits without resetting its WAL")
	}
	return nil
}

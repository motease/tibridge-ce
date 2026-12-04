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
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// A schema change of a tracked table, or of a View, stops the capture with a
// SchemaChangeError that names it. A recovery can then copy again only the
// objects that the change affects, while the capture streams the others on
// from its checkpoint: Config.Resnapshot copies them as of one SCN in the
// stream, where the commits at that SCN end, and leaves out the changes and
// the DDL of the covered objects up to it.

// resnapshotBase is the ordinal after which the batches of a resnapshot sort
// among the commits at its SCN: those of the stream sort first, as the copy
// holds their effect, and its batches stay below the heartbeat ordinal.
const resnapshotBase = heartbeatOrder - 1 - maxSnapshotBatches

// Resnapshot copies objects again inside the stream (see SchemaChangeError).
type Resnapshot struct {
	// SCN is the SCN the objects are copied as of, which is above the
	// checkpoint the capture starts from.
	SCN uint64
	// Objects are the tables or Views copied, in their stable order.
	Objects []SnapshotTable
	// Covered, as OWNER.NAME, are the tracked tables whose changes, and the
	// tables and Views whose DDL, up to SCN the copies hold: the tables of
	// Objects, and the base tables whose change affects the Views of
	// Objects.
	Covered []string
	// AsIs copies the rows as they are, without flashback; the changes after
	// SCN that it holds already are streamed again, in safe mode.
	AsIs bool
}

// ResnapshotCovers reports whether the copies of a resnapshot at scn hold the
// effect of the commit of seq: commits at scn and before.
func ResnapshotCovers(seq, scn uint64) bool {
	end, err := CommitSeq(scn, resnapshotBase)
	return err == nil && seq <= end
}

// ResnapshotDone reports whether a checkpoint at seq is past the copies of a
// resnapshot at scn.
func ResnapshotDone(seq, scn uint64) bool {
	end, err := CommitSeq(scn, heartbeatOrder)
	return err == nil && seq >= end
}

// SchemaChangeError is a schema drift caused by DDL on the objects it names.
type SchemaChangeError struct {
	// Objects are OWNER.NAME of the changed tables and Views.
	Objects []string
	// SCN is the SCN of the DDL.
	SCN uint64
	err error
}

func (e *SchemaChangeError) Error() string { return e.err.Error() }

// Unwrap returns the ErrExternalSourceSchemaDrift error.
func (e *SchemaChangeError) Unwrap() error { return e.err }

// Cause is Unwrap for github.com/pingcap/errors.
func (e *SchemaChangeError) Cause() error { return e.err }

func errSchemaChange(object string, scn uint64, msg string) error {
	return &SchemaChangeError{Objects: []string{object}, SCN: scn, err: errSchema(msg)}
}

// ChangedObjects returns the objects whose DDL stopped the capture, when err
// is a SchemaChangeError.
func ChangedObjects(err error) ([]string, bool) {
	var sc *SchemaChangeError
	if !errors.As(err, &sc) {
		return nil, false
	}
	return sc.Objects, true
}

// ChangeSCN returns the SCN of the change that stopped the capture, when err
// is a SchemaChangeError.
func ChangeSCN(err error) (uint64, bool) {
	var sc *SchemaChangeError
	if !errors.As(err, &sc) {
		return 0, false
	}
	return sc.SCN, true
}

// PickResnapshotSCN picks the SCN a resnapshot copies objects, OWNER.NAME in
// pdb, as of: one above after, the SCN of the checkpoint, at which every
// object can be read. asIs is set where flashback cannot read them
// (PrepareSnapshot).
func PickResnapshotSCN(ctx context.Context, db *sql.DB, pdb string, objects []string, after uint64, flashback Flashback,
) (scn uint64, asIs bool, err error) {
	for {
		ckpt, err := PrepareSnapshot(ctx, db, pdb, objects, 0, flashback)
		if err != nil {
			return 0, false, err
		}
		if ckpt.Position.Offset > after {
			return ckpt.Position.Offset, CurrentSnapshot(ckpt.Position), nil
		}
		if err := sleep(ctx, snapshotProbeDelay); err != nil {
			return 0, false, err
		}
	}
}

// resnapshotCover is what the assembler leaves out for a resnapshot.
type resnapshotCover struct {
	scn     uint64
	covered map[string]struct{}
}

func newResnapshotCover(r *Resnapshot) *resnapshotCover {
	if r == nil {
		return nil
	}
	c := &resnapshotCover{scn: r.SCN, covered: make(map[string]struct{}, len(r.Covered))}
	for _, name := range r.Covered {
		c.covered[strings.ToUpper(name)] = struct{}{}
	}
	return c
}

// covers reports whether the copies hold the effect of a change or DDL of
// the object OWNER.NAME at scn.
func (c *resnapshotCover) covers(object string, scn uint64) bool {
	if c == nil || scn > c.scn {
		return false
	}
	_, ok := c.covered[strings.ToUpper(object)]
	return ok
}

// keep leaves the changes of the covered tables out of a transaction that
// commits at or before the SCN of the copies.
func (c *resnapshotCover) keep(catalog string, t *openTxn) error {
	s, err := t.rows.snapshot()
	if err != nil {
		return err
	}
	n := 0
	for _, r := range s {
		if _, ok := c.covered[strings.TrimPrefix(r.Row.SourceTable, catalog)]; ok {
			continue
		}
		s[n] = r
		n++
	}
	return t.rows.restoreRows(s[:n])
}

// CommitSCN returns the SCN of a commit sequence.
func CommitSCN(seq uint64) uint64 { return seq >> ordinalBits }

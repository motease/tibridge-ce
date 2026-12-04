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
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Logical replication sends the OID a row holds of a large object, never
// the content of the object. The applier reads the objects the new rows of
// a transaction refer to, as the objects are when it applies the
// transaction, once the transaction is visible (WaitVisible), and the
// snapshot as it copies the rows. An OID that refers to no large object
// reads as an empty object: the object was usually dropped after its row
// changed again, which the stream brings later.

// The defaults of --lob-max-bytes and --lob-txn-max-bytes.
const (
	DefaultLOBMaxBytes    = 4 << 20
	DefaultLOBTxnMaxBytes = 256 << 20
)

// LargeObjectExpr reads the large object whose OID column holds, as bytea:
// NULL for a NULL OID and empty for an OID of no object. It reads at most
// one byte more than max, so that a larger object shows without being read
// whole.
func LargeObjectExpr(column string, max int64) string {
	c := quoteIdent(column)
	return "CASE WHEN " + c + " IS NULL THEN NULL ELSE COALESCE((SELECT " + loGet("m.oid", max) +
		" FROM pg_catalog.pg_largeobject_metadata m WHERE m.oid = " + c + "), '\\x'::bytea) END"
}

func loGet(oid string, max int64) string {
	return fmt.Sprintf("pg_catalog.lo_get(%s, 0, %d)", oid, min(max+1, math.MaxInt32))
}

// CheckLargeObject fails when the content of a large object, in the hex of
// bytea, has more than max bytes.
func CheckLargeObject(table, column, hexDigits string, max int64) error {
	if n := int64(len(hexDigits) / 2); n > max {
		return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
			"column %s of %s: a large object has more than %d bytes (--lob-max-bytes)", column, table, max))
	}
	return nil
}

// readLargeObjects replaces the OIDs in the large object columns of the new
// rows of txn with the contents of the objects, in the hex of bytea. Those
// columns of the old rows become empty: rows are found by their keys.
func readLargeObjects(ctx context.Context, conn *pgconn.PgConn, cfg Config, txn *externalsource.Txn) error {
	if len(cfg.LargeObjects) == 0 {
		return nil
	}
	var oids []string
	// refs names the table and a column that refer to each OID, for messages.
	refs := make(map[string][2]string)
	for i := range txn.Rows {
		r := &txn.Rows[i]
		cols := cfg.LargeObjects[r.SourceTable]
		if len(cols) == 0 {
			continue
		}
		for j := range r.Before {
			if cols[r.Before[j].Name] && !r.Before[j].Null {
				r.Before[j].Value = ""
			}
		}
		for _, c := range r.After {
			if _, ok := refs[c.Value]; cols[c.Name] && !c.Null && !ok {
				refs[c.Value] = [2]string{r.SourceTable, c.Name}
				oids = append(oids, c.Value)
			}
		}
	}
	if len(oids) == 0 {
		return nil
	}
	if err := WaitVisible(ctx, conn, cfg.Slot, []uint32{txn.SourceXID}); err != nil {
		return err
	}
	rr := conn.ExecParams(ctx, "SELECT m.oid::text, "+loGet("m.oid", cfg.LOBMaxBytes)+
		" FROM pg_catalog.pg_largeobject_metadata m WHERE m.oid = ANY($1::oid[])",
		[][]byte{[]byte("{" + strings.Join(oids, ",") + "}")}, nil, nil, nil)
	contents := make(map[string]string, len(oids))
	var total int64
	for rr.NextRow() {
		values := rr.Values()
		oid, content := string(values[0]), strings.TrimPrefix(string(values[1]), `\x`)
		if err := CheckLargeObject(refs[oid][0], refs[oid][1], content, cfg.LOBMaxBytes); err != nil {
			rr.Close()
			return err
		}
		if total += int64(len(content) / 2); total > cfg.LOBTxnMaxBytes {
			rr.Close()
			return errors.ErrExternalSourceConvertValue.GenWithStackByArgs(fmt.Sprintf(
				"the large objects of the transaction with commit LSN %s have more than %d bytes (--lob-txn-max-bytes)",
				txn.SourceCommitID, cfg.LOBTxnMaxBytes))
		}
		contents[oid] = content
	}
	if _, err := rr.Close(); err != nil {
		return err
	}
	for i := range txn.Rows {
		r := &txn.Rows[i]
		cols := cfg.LargeObjects[r.SourceTable]
		for j := range r.After {
			if c := &r.After[j]; cols[c.Name] && !c.Null {
				c.Value = contents[c.Value]
			}
		}
	}
	return nil
}

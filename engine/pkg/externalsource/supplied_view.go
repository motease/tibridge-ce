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
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// CheckSuppliedViewRows requires a View to hold the rows of the query of the
// definition a mapping supplies for it (TableRule.Definition): viewSQL reads
// the columns of the View, query those of the definition in the same order,
// both in one transaction that begin opens, and their rows are compared as
// multisets. A transaction that does not see one state of the database may
// see rows change between the reads: attempts reads them again then. It
// returns the number of rows.
func CheckSuppliedViewRows(ctx context.Context, begin func(context.Context) (*sql.Tx, error), view, viewSQL, query string,
	attempts int,
) (int64, error) {
	var viewRows, queryRows int64
	for attempt := 1; ; attempt++ {
		var viewDigest, queryDigest [2]uint64
		err := func() error {
			tx, err := begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			if viewRows, viewDigest, err = rowsDigest(ctx, tx, viewSQL); err != nil {
				return err
			}
			queryRows, queryDigest, err = rowsDigest(ctx, tx, query)
			return err
		}()
		if err != nil {
			return 0, err
		}
		if viewRows == queryRows && viewDigest == queryDigest {
			return viewRows, nil
		}
		if attempt >= attempts {
			break
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return 0, errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
		"View %s does not hold the rows of the definition the mapping supplies for it (%d rows, %d of the View): "+
			"correct the definition; if the View was replaced, supply its new definition and delete the checkpoint "+
			"to take a new snapshot", view, queryRows, viewRows))
}

// rowsDigest reads the rows of a query and returns their number and a digest
// of them that does not depend on their order: the sums of two halves of a
// hash of each row.
func rowsDigest(ctx context.Context, tx *sql.Tx, query string) (int64, [2]uint64, error) {
	var digest [2]uint64
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return 0, digest, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read a View to check its supplied definition")
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return 0, digest, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read a View to check its supplied definition")
	}
	values := make([]any, len(columns))
	ptrs := make([]any, len(columns))
	for i := range values {
		ptrs[i] = &values[i]
	}
	var n int64
	h := sha256.New()
	var length [8]byte
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, digest, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read a View to check its supplied definition")
		}
		h.Reset()
		for _, value := range values {
			var b []byte
			switch v := value.(type) {
			case nil:
				b = []byte{0}
			case []byte:
				b = append([]byte{1}, v...)
			case time.Time:
				b = append([]byte{2}, v.Format(time.RFC3339Nano)...)
			default:
				b = append([]byte{3}, fmt.Sprintf("%T:%v", v, v)...)
			}
			binary.BigEndian.PutUint64(length[:], uint64(len(b)))
			h.Write(length[:])
			h.Write(b)
		}
		sum := h.Sum(nil)
		digest[0] += binary.BigEndian.Uint64(sum[:8])
		digest[1] += binary.BigEndian.Uint64(sum[8:16])
		n++
	}
	if err := rows.Err(); err != nil {
		return 0, digest, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read a View to check its supplied definition")
	}
	return n, digest, nil
}

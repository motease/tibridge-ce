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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclediff

import (
	"context"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/types"
	"golang.org/x/sync/semaphore"
)

const compareBufferBytes = 4 << 20

type comparedRow struct {
	values []types.Datum
	bytes  int64
}

// compareRows bounds both the row count and resident bytes awaiting merge.
// A single oversized row takes the whole budget and is never truncated. The
// reader's current row and the merge's current row are outside this queue.
type compareRows struct {
	rows   chan comparedRow
	budget *semaphore.Weighted
}

func newCompareRows(rows int) *compareRows {
	return &compareRows{rows: make(chan comparedRow, rows), budget: semaphore.NewWeighted(compareBufferBytes)}
}

func (q *compareRows) send(ctx context.Context, row []types.Datum) error {
	size := int64(min(compareBufferBytes, max(1, compareRowMemory(row))))
	wrap := func(err error) error {
		return errors.WrapError(errors.ErrExternalSourceDiff, err, "buffer compared rows")
	}
	if err := q.budget.Acquire(ctx, size); err != nil {
		return wrap(err)
	}
	select {
	case q.rows <- comparedRow{values: row, bytes: size}:
		return nil
	case <-ctx.Done():
		q.budget.Release(size)
		return wrap(ctx.Err())
	}
}

func (q *compareRows) next() ([]types.Datum, bool) {
	row, ok := <-q.rows
	if !ok {
		return nil, false
	}
	q.budget.Release(row.bytes)
	return row.values, true
}

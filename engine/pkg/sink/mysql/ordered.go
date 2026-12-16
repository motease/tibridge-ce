// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"database/sql"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
)

// Each writer is owned by one goroutine. Keep the same barrier on retries.
func (w *Writer) FlushOrdered(ctx context.Context, ev *commonEvent.DMLEvent, beforeCommit func(*sql.Tx) error) error {
	stop := context.AfterFunc(ctx, w.cancel)
	defer stop()
	w.orderedCommit = beforeCommit
	defer func() { w.orderedCommit = nil }()
	return w.Flush([]*commonEvent.DMLEvent{ev})
}

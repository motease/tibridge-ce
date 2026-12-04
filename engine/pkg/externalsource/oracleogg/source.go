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

// Package oracleogg follows the Oracle GoldenGate FORMATXML transaction feed
// and hands its transactions to the externalsource applier.
//
// GoldenGate mines Oracle redo and a Pump (or an Extract with OUTPUTFORMAT
// XML) writes committed transactions in commit order as FORMATXML files
// <prefix><sequence>. The feed is read incrementally from the byte offset of
// the checkpoint, and each transaction gets a strictly increasing CommitSeq
// derived from its {file sequence, byte offset}.
package oracleogg

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

const (
	offsetBits  = 40
	maxOffset   = uint64(1)<<offsetBits - 1
	maxSequence = uint64(1)<<(63-offsetBits) - 1
)

// ParseFeedSequence returns the numeric sequence of a feed file name.
func ParseFeedSequence(prefix, name string) (uint64, error) {
	digits, ok := strings.CutPrefix(name, prefix)
	if !ok || len(digits) < 6 || len(digits) > 12 {
		return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("feed file %q does not match prefix %q", name, prefix))
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("feed file %q does not match prefix %q", name, prefix))
		}
	}
	seq, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "parse feed file sequence "+name)
	}
	return seq, nil
}

// CommitSeq encodes a feed position as a strictly increasing number:
// sequence<<40 | byteOffset. It supports 8M feed files of up to 1 TiB each.
func CommitSeq(prefix string, pos feedPosition) (uint64, error) {
	seq, err := ParseFeedSequence(prefix, pos.File)
	if err != nil {
		return 0, err
	}
	if seq > maxSequence || pos.Offset < 0 || uint64(pos.Offset) > maxOffset {
		return 0, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			fmt.Sprintf("feed position %s:%d exceeds the commit sequence range", pos.File, pos.Offset))
	}
	return seq<<offsetBits | uint64(pos.Offset), nil
}

// ConvertTransaction converts one decoded GoldenGate transaction that ends
// at pos.
func ConvertTransaction(prefix string, tx Transaction, pos feedPosition) (*externalsource.Txn, error) {
	seq, err := CommitSeq(prefix, pos)
	if err != nil {
		return nil, err
	}
	out := &externalsource.Txn{
		CommitSeq:      seq,
		Position:       externalsource.Position{File: pos.File, Offset: uint64(pos.Offset)},
		SourceCommitID: tx.CommitSCN,
		CommitTime:     tx.Timestamp,
		Rows:           make([]externalsource.RowChange, 0, len(tx.Mutations)),
	}
	for _, m := range tx.Mutations {
		row := externalsource.RowChange{
			SourceTable: m.SourceTable,
			Before:      convertColumns(m.Before),
			After:       convertColumns(m.After),
		}
		switch m.Operation {
		case OpInsert:
			row.Op = externalsource.OpInsert
		case OpUpdate:
			row.Op = externalsource.OpUpdate
		case OpDelete:
			row.Op = externalsource.OpDelete
		default:
			return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
				fmt.Sprintf("%s: unsupported GoldenGate operation %q", m.SourceTable, m.Operation))
		}
		out.Rows = append(out.Rows, row)
	}
	return out, nil
}

func convertColumns(cols []Column) []externalsource.Column {
	if len(cols) == 0 {
		return nil
	}
	out := make([]externalsource.Column, len(cols))
	for i, c := range cols {
		out[i] = externalsource.Column{Name: c.Name, Value: c.Value, Null: c.Null, Key: c.Key}
	}
	return out
}

// FeedConfig locates a FORMATXML feed.
type FeedConfig struct {
	Directory    string
	Prefix       string
	PollInterval time.Duration
}

// Run follows the feed from the checkpoint of sink and applies every later
// transaction until ctx is done or an error occurs.
func Run(ctx context.Context, cfg FeedConfig, start externalsource.Checkpoint, sink externalsource.TxnSink) error {
	if err := checkCursorFile(cfg, start.Position); err != nil {
		return err
	}
	var (
		transactions, applied int
		// applyErr keeps target-side failures apart from feed errors: only
		// the latter mean the feed itself is unusable.
		applyErr error
	)
	err := follow(ctx, cfg, feedPosition{File: start.Position.File, Offset: int64(start.Position.Offset)},
		// Retention may remove sealed files behind the reader; the file of
		// the checkpoint must stay readable until the checkpoint moves on.
		func() error { return checkCursorFile(cfg, sink.Watermark().Position) },
		func(ctx context.Context, tx Transaction, end feedPosition) error {
			transactions++
			txn, err := ConvertTransaction(cfg.Prefix, tx, end)
			if err != nil {
				return err
			}
			ok, err := sink.Apply(ctx, txn)
			if err != nil {
				applyErr = err
				return err
			}
			if ok {
				applied++
			}
			return nil
		})
	log.Info("oracle goldengate feed stopped",
		zap.String("directory", cfg.Directory), zap.String("prefix", cfg.Prefix),
		zap.Int("transactions", transactions), zap.Int("applied", applied), zap.Error(err))
	switch {
	case err == nil:
		return nil
	case applyErr != nil:
		return applyErr
	case ctx.Err() != nil:
		return context.Cause(ctx)
	case errors.Is(err, errFeed):
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "follow GoldenGate feed "+cfg.Directory)
	default:
		// I/O errors are retried from the checkpoint.
		return err
	}
}

// checkCursorFile fails when the file of the checkpoint position was purged or
// truncated: the transactions after the checkpoint in that file would
// otherwise be lost silently.
func checkCursorFile(cfg FeedConfig, pos externalsource.Position) error {
	if pos.IsZero() {
		return nil
	}
	if _, err := ParseFeedSequence(cfg.Prefix, pos.File); err != nil {
		return err
	}
	info, err := os.Stat(filepath.Join(cfg.Directory, pos.File))
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err,
			fmt.Sprintf("checkpoint feed file %s is not readable; it may have been purged before replication caught up", pos.File))
	}
	if uint64(info.Size()) < pos.Offset {
		return errors.ErrExternalSourceFeed.GenWithStackByArgs(
			fmt.Sprintf("checkpoint feed file %s has %d bytes, fewer than the checkpoint offset %d; it may have been truncated by retention",
				pos.File, info.Size(), pos.Offset))
	}
	return nil
}

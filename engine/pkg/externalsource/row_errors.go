// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package externalsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// RowError records rejected rows and duplicate insert/result decisions, not successful
// target writes. SQL is a diagnostic template and Executed is deliberately false.
// Keeping the source image and position permits repair from the source without
// replaying stale DML after newer source transactions have committed.
type RowError struct {
	ID             string    `json:"id"`
	At             string    `json:"at"`
	Source         string    `json:"source"`
	Target         string    `json:"target"`
	Position       Position  `json:"position"`
	CommitSeq      uint64    `json:"commit_seq"`
	SourceCommitID string    `json:"source_commit_id"`
	Reason         string    `json:"reason"`
	Columns        []string  `json:"columns"`
	Row            RowChange `json:"row"`
	// JSON strings cannot preserve arbitrary binary source encodings.
	// These base64 values are the lossless originals, indexed by image/column.
	BinaryColumns map[string]map[string][]byte `json:"binary_columns,omitempty"`
	SQL           string                       `json:"sql"`
	Parameters    []any                        `json:"parameters"`
	Executed      bool                         `json:"executed"`
	Conflict      *InsertConflict              `json:"conflict,omitempty"`
	ViewConflict  *ViewResultConflict          `json:"view_conflict,omitempty"`
}

// ViewResultConflict records a result-read decision. PreviousFingerprint is
// not a target image: result state deliberately does not retain full LOB rows.
type ViewResultConflict struct {
	Action              string   `json:"action"`
	Phase               string   `json:"phase"`
	Key                 []Column `json:"key"`
	PreviousFingerprint uint64   `json:"previous_fingerprint"`
	Fingerprint         uint64   `json:"fingerprint"`
	PreviousPart        string   `json:"previous_part"`
	Part                string   `json:"part"`
}

// InsertConflict holds the converted target identity and superseded image.
// RowError.Row is the incoming source image. This decision precedes sink flush;
// it does not claim the retained row has committed, or should be replayed alone.
type InsertConflict struct {
	Action         string   `json:"action"`
	Phase          string   `json:"phase"`
	Key            []Column `json:"key"`
	PreviousTarget []Column `json:"previous_target"`
}

type RowErrorSummary struct {
	Version    int               `json:"journal_version,omitempty"`
	Segment    uint64            `json:"segment,omitempty"`
	Offset     int64             `json:"offset,omitempty"`
	TailSHA256 string            `json:"tail_sha256,omitempty"`
	Count      uint64            `json:"count"`
	Sources    map[string]uint64 `json:"sources"`
	UpdatedAt  string            `json:"updated_at"`
}

// RowErrors is an append-only, fsynced exception journal. Only counters by
// object are resident; rejected payloads are never accumulated in memory.
// It is a durable companion of the checkpoint and must not be removed on
// restart. A failed journal write fails the batch before its checkpoint moves.
type RowErrors struct {
	mu               sync.Mutex
	file             *os.File
	dir              string
	router           *Router
	summary          RowErrorSummary
	lastWarning      time.Time
	failed           error
	pending          int
	pendingBytes     int64
	segmentBytes     int64
	recoveredRecords uint64
}

func OpenRowErrors(dir string, router *Router) (*RowErrors, error) {
	started := time.Now()
	// Sync newly created directory entries too: a durable checkpoint must not
	// outlive the exception directory after a host crash.
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, rowErrorIO(err)
	}
	var created []string
	for path := abs; ; path = filepath.Dir(path) {
		_, err := os.Stat(path)
		if err == nil {
			break
		}
		if !os.IsNotExist(err) || filepath.Dir(path) == path {
			return nil, rowErrorIO(err)
		}
		created = append(created, path)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, rowErrorIO(err)
	}
	if runtime.GOOS != "windows" {
		for _, path := range created {
			parent, err := os.Open(filepath.Dir(path))
			if err != nil {
				return nil, rowErrorIO(err)
			}
			err = parent.Sync()
			parent.Close()
			if err != nil {
				return nil, rowErrorIO(err)
			}
		}
	}
	f, err := os.OpenFile(filepath.Join(dir, "rows.jsonl"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, rowErrorIO(err)
	}
	r := &RowErrors{file: f, dir: dir, router: router, segmentBytes: rowErrorSegmentBytes, summary: RowErrorSummary{Sources: map[string]uint64{}}}
	if err = r.recover(); err != nil {
		f.Close()
		return nil, err
	}
	log.Info("external source row error journal recovered", zap.Uint64("records", r.summary.Count), zap.Uint64("tailRecordsRead", r.recoveredRecords), zap.Uint64("segment", r.summary.Segment), zap.Duration("elapsed", time.Since(started)))
	return r, nil
}

func rowErrorIO(err error) error {
	return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist rejected rows")
}

func (r *RowErrors) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.flushLocked()
	if r.file != nil {
		if closeErr := r.file.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}

func (r *RowErrors) saveSummary() error {
	info, err := r.file.Stat()
	if err != nil {
		return rowErrorIO(err)
	}
	r.summary.Version, r.summary.Offset = 1, info.Size()
	r.summary.TailSHA256, err = rowErrorTail(r.file, info.Size())
	if err != nil {
		return rowErrorIO(err)
	}
	data, err := json.Marshal(r.summary)
	if err != nil {
		return rowErrorIO(err)
	}
	name := filepath.Join(r.dir, "summary.json")
	f, err := os.OpenFile(name+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return rowErrorIO(err)
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(name+".tmp", name)
	}
	if err == nil && runtime.GOOS != "windows" {
		var dir *os.File
		dir, err = os.Open(r.dir)
		if err == nil {
			err = dir.Sync()
			dir.Close()
		}
	}
	if err != nil {
		return rowErrorIO(err)
	}
	return nil
}

func (r *RowErrors) Record(ctx context.Context, txn *Txn, row RowChange, columns []string, reason string) (recordErr error) {
	return r.record(ctx, txn, row, columns, reason, nil, nil)
}

func (r *RowErrors) RecordViewConflict(ctx context.Context, txn *Txn, row RowChange, columns []string, conflict ViewResultConflict) error {
	return r.record(ctx, txn, row, columns, "duplicate_view_result_overwrite", nil, &conflict)
}

func (r *RowErrors) record(ctx context.Context, txn *Txn, row RowChange, columns []string, reason string, conflict *InsertConflict, viewConflict *ViewResultConflict) (recordErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	rule, ok, err := r.router.Resolve(row.SourceTable)
	if err != nil {
		return err
	}
	if !ok {
		return errors.ErrExternalSourceUnmappedTable.GenWithStackByArgs(row.SourceTable)
	}
	row.Quarantined = false
	record := RowError{At: time.Now().UTC().Format(time.RFC3339Nano), Source: row.SourceTable,
		Target: rule.TargetSchema + "." + rule.TargetTable, Reason: reason, Columns: columns, Row: row, Conflict: conflict, ViewConflict: viewConflict}
	images := map[string][]Column{"before": row.Before, "after": row.After}
	if conflict != nil {
		images["previous_target"] = conflict.PreviousTarget
		images["conflict_key"] = conflict.Key
	}
	if viewConflict != nil {
		images["conflict_key"] = viewConflict.Key
	}
	for name, cols := range images {
		for _, col := range cols {
			if !col.Null && (col.Raw || col.Bits) {
				if record.BinaryColumns == nil {
					record.BinaryColumns = map[string]map[string][]byte{}
				}
				if record.BinaryColumns[name] == nil {
					record.BinaryColumns[name] = map[string][]byte{}
				}
				record.BinaryColumns[name][col.Name] = []byte(col.Value)
			}
		}
	}
	if txn != nil {
		record.Position, record.CommitSeq, record.SourceCommitID = txn.Position, txn.CommitSeq, txn.SourceCommitID
	}
	quote := func(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }
	cols := append([]Column(nil), row.After...)
	if row.Op == OpDelete {
		cols = append([]Column(nil), row.Before...)
	}
	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })
	var names, marks []string
	for _, col := range cols {
		name, ignore := rule.TargetColumn(col.Name)
		if ignore || rule.TargetManaged(name) {
			continue
		}
		names, marks = append(names, quote(name)), append(marks, "?")
		var value any
		if !col.Null {
			if col.Raw {
				value = []byte(col.Value)
			} else {
				value = col.Value
			}
		}
		record.Parameters = append(record.Parameters, value)
	}
	record.SQL = "INSERT INTO " + quote(rule.TargetSchema) + "." + quote(rule.TargetTable) + " (" + strings.Join(names, ",") + ") VALUES (" + strings.Join(marks, ",") + ")"
	if row.Op == OpDelete || row.Op == OpUpdate && len(row.Before) != 0 {
		predicate := make([]string, 0, len(row.Before))
		var parameters []any
		before := append([]Column(nil), row.Before...)
		sort.Slice(before, func(i, j int) bool { return before[i].Name < before[j].Name })
		for _, col := range before {
			name, ignore := rule.TargetColumn(col.Name)
			if ignore || rule.TargetManaged(name) {
				continue
			}
			predicate = append(predicate, quote(name)+" <=> ?")
			var value any
			if !col.Null {
				value = col.Value
				if col.Raw || col.Bits {
					value = []byte(col.Value)
				}
			}
			parameters = append(parameters, value)
		}
		where := strings.Join(predicate, " AND ")
		if row.Op == OpDelete {
			record.SQL = "DELETE FROM " + quote(rule.TargetSchema) + "." + quote(rule.TargetTable) + " WHERE " + where
			record.Parameters = parameters
		} else {
			assignments := make([]string, len(names))
			for i, name := range names {
				assignments[i] = name + " = ?"
			}
			record.SQL = "UPDATE " + quote(rule.TargetSchema) + "." + quote(rule.TargetTable) + " SET " + strings.Join(assignments, ",") + " WHERE " + where
			record.Parameters = append(record.Parameters, parameters...)
		}
	}
	// This is the insert payload before conversion and platform-column
	// assignment, not a claim that an invalid statement reached the database.
	identityFields := []any{record.Source, record.Position, record.CommitSeq, record.SourceCommitID, reason, row, record.BinaryColumns}
	if conflict != nil {
		identityFields = append(identityFields, conflict)
	}
	if viewConflict != nil {
		identityFields = append(identityFields, viewConflict)
	}
	identity, _ := json.Marshal(identityFields)
	hash := sha256.Sum256(identity)
	record.ID = hex.EncodeToString(hash[:])
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed != nil {
		return r.failed
	}
	defer func() {
		if recordErr != nil {
			r.failed = recordErr
		}
	}()
	before, err := r.file.Seek(0, 1)
	if err != nil {
		return rowErrorIO(err)
	}
	if err := json.NewEncoder(r.file).Encode(record); err != nil {
		return rowErrorIO(err)
	}
	after, err := r.file.Seek(0, 1)
	if err != nil {
		return rowErrorIO(err)
	}
	r.summary.Count++
	r.summary.Sources[row.SourceTable]++
	r.summary.UpdatedAt = record.At
	r.pending++
	r.pendingBytes += after - before
	batch, _ := ctx.Value(rowErrorBatchKey{}).(*RowErrors)
	if batch != r || r.pending >= 256 || r.pendingBytes >= 1<<20 {
		if err := r.flushLocked(); err != nil {
			return err
		}
	}
	if time.Since(r.lastWarning) >= 5*time.Second {
		message := "external source rows quarantined"
		if conflict != nil {
			message = "external source duplicate inserts overwritten before target write"
		}
		if viewConflict != nil {
			message = "external source duplicate view results overwritten before target write"
		}
		log.Warn(message, zap.String("source", row.SourceTable),
			zap.String("reason", reason), zap.Strings("columns", columns), zap.Uint64("count", r.summary.Count),
			zap.String("rowID", record.ID), zap.String("details", filepath.Join(r.dir, "rows.jsonl")),
			zap.Bool("sqlExecuted", false))
		r.lastWarning = time.Now()
	}
	return nil
}

// NullKeyColumns checks explicit NULL values only. A missing column is a
// schema/image error, not a row that can safely be quarantined.
func NullKeyColumns(row []Column, keys []string) []string {
	var out []string
	for _, key := range keys {
		for _, col := range row {
			if strings.EqualFold(key, col.Name) && col.Null {
				out = append(out, col.Name)
				break
			}
		}
	}
	return out
}

func (r *RowErrors) String() string { return fmt.Sprintf("%s/rows.jsonl", r.dir) }

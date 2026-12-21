// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"context"
	"encoding/json"
	"os"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

// Keep the original rule in the snapshot sequence and the fusion journal.
// Removing it changes batch ordinals and could skip a healthy table on resume.
// A retry uses a different cohort, so the original reader must continue
// filtering this table even after the retry succeeds.
type snapshotExclusion struct {
	Rule   externalsource.TableRule `json:"rule"`
	Reason string                   `json:"reason"`
}

type snapshotExclusions map[string]snapshotExclusion

func readSnapshotExclusions(mapping string) (snapshotExclusions, error) {
	data, err := os.ReadFile(mapping + ".excluded.json")
	excluded := snapshotExclusions{}
	if os.IsNotExist(err) {
		return excluded, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(data, &excluded); err != nil {
		return nil, err
	}
	if len(excluded) == 0 {
		return nil, isolationError("empty snapshot exclusion record")
	}
	for name, e := range excluded {
		if name == "" || name != strings.ToUpper(e.Rule.Source) || e.Reason == "" {
			return nil, isolationError("invalid snapshot exclusion record")
		}
	}
	return excluded, nil
}

func (x snapshotExclusions) report(s *objectIsolationState, cohort string) bool {
	changed := false
	for i := range s.Objects {
		obj := &s.Objects[i]
		if e, ok := x[strings.ToUpper(obj.Source)]; ok && obj.Cohort == cohort && obj.State != "failed" {
			objectFailed(obj, "snapshot", isolationError(e.Reason))
			changed = true
		}
	}
	return changed
}

type isolatedSink interface {
	externalsource.TxnSink
	Persisted() externalsource.Checkpoint
}

type snapshotIsolationSink struct {
	isolatedSink
	path     string
	rules    map[string]externalsource.TableRule
	excluded snapshotExclusions
	detached map[string]bool
}

func newSnapshotIsolationSink(sink isolatedSink, path string, mapping *externalsource.MappingConfig) (*snapshotIsolationSink, error) {
	x, err := readSnapshotExclusions(path)
	if err != nil {
		return nil, err
	}
	s := &snapshotIsolationSink{isolatedSink: sink, path: path, rules: map[string]externalsource.TableRule{}, excluded: x}
	for _, rule := range mapping.Tables {
		name := strings.ToUpper(rule.Source)
		s.rules[name] = rule
	}
	for name, e := range x {
		if rule, ok := s.rules[name]; !ok || isolationHash(rule) != isolationHash(e.Rule) {
			return nil, isolationError("snapshot exclusion does not match the cohort mapping")
		}
	}
	return s, nil
}

// SnapshotExcluded distinguishes a scanned table from a successful copy.
func (s *snapshotIsolationSink) SnapshotExcluded(source string) bool {
	_, excluded := s.excluded[strings.ToUpper(source)]
	return excluded
}

func (s *snapshotIsolationSink) Apply(ctx context.Context, tx *externalsource.Txn) (bool, error) {
	// A durable fusion buffer may still hold rows from before a joined
	// object was isolated. Its independent retry owns all subsequent writes.
	if len(s.excluded) > 0 || len(s.detached) > 0 {
		var keep []externalsource.RowChange
		for i, row := range tx.Rows {
			name := strings.ToUpper(row.SourceTable)
			if _, blocked := s.excluded[name]; blocked || s.detached[name] {
				if keep == nil {
					keep = make([]externalsource.RowChange, 0, len(tx.Rows))
					keep = append(keep, tx.Rows[:i]...)
				}
			} else if keep != nil {
				keep = append(keep, row)
			}
		}
		if keep != nil {
			copyTxn := *tx
			copyTxn.Rows = keep
			tx = &copyTxn
		}
	}
	ok, err := s.isolatedSink.Apply(ctx, tx)
	// Only synchronous conversion errors in a single-table snapshot can
	// be attributed safely. No DML has been submitted for this batch.
	if err == nil || ok || !tx.Snapshot || len(tx.Rows) == 0 || ctx.Err() != nil || !errors.Is(err, errors.ErrExternalSourceConvertValue) {
		return ok, err
	}
	name := strings.ToUpper(tx.Rows[0].SourceTable)
	rule, known := s.rules[name]
	if !known || externalsource.IsRowKey(rule.Key) {
		return false, err
	}
	for _, row := range tx.Rows[1:] {
		if !strings.EqualFold(row.SourceTable, name) {
			return false, err
		}
	}
	s.excluded[name] = snapshotExclusion{Rule: rule, Reason: externalsource.RedactError(err).Error()}
	if saveErr := saveIsolationJSON(s.path+".excluded.json", s.excluded); saveErr != nil {
		delete(s.excluded, name)
		return false, saveErr
	}
	log.Warn("isolated snapshot conversion failure", zap.String("source", name), zap.String("reason", s.excluded[name].Reason))
	// Advance this exact ordinal only after the exclusion is durable.
	empty := *tx
	empty.Rows = nil
	return s.isolatedSink.Apply(ctx, &empty)
}

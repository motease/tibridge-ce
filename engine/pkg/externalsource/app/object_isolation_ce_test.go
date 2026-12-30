// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"os"
	"strconv"
	"testing"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestTableIsolationChildArguments(t *testing.T) {
	const path = "cohort.mapping.json"
	var options Options
	options.Oracle.ViewInlineKeyJoin = true
	options.LogMinerWindowStateDir = "windows"
	args := []string{"oracle", "sync", "--object-failure-policy", "isolate", "--mapping=parent.json"}
	earlier := isolationChildArgs(args, &options, path)
	require.Contains(t, earlier, "--oracle-view-inline-key-join=true")
	options.BaseTablesOnly = true
	child := isolationChildArgs(args, &options, path)
	require.Equal(t, args[:2], child[:2])
	require.Contains(t, child, "--object-failure-policy=stop")
	require.Contains(t, child, "--mapping="+path)
	require.Contains(t, child, "--object-worker-parent="+strconv.Itoa(os.Getpid()))
	require.Contains(t, child, "--object-worker-error-file="+path+".error.json")
	require.Contains(t, child, "--logminer-window-state-dir=windows")
	for _, arg := range child {
		require.NotContains(t, arg, "oracle-view-inline-key-join")
	}
}

func TestTableIsolationJoinOwner(t *testing.T) {
	env := []string{"LANG=C", "TIBRIDGE_JOIN_ROOT=/tmp/joins", "TIBRIDGE_JOIN_WORKER=wrong"}
	require.Equal(t, env[:2], isolationChildEnv(env, "base", "base"))
	require.Equal(t, env[:1], isolationChildEnv(env, "retry", "base"))
	state := &objectIsolationState{JoinCohort: "base", Objects: []isolatedObject{{Cohort: "base", State: "failed"}, {Cohort: "base", State: "initializing"}}}
	repairSnapshotCohorts(state, map[string][]int{"base": {0, 1}}, map[string]bool{"base": true})
	require.NotEqual(t, "base", state.JoinCohort)
	require.Equal(t, state.Objects[1].Cohort, state.JoinCohort)
	require.Equal(t, env[:2], isolationChildEnv(env, state.JoinCohort, state.JoinCohort))
	require.Equal(t, env[:1], isolationChildEnv(env, "base", state.JoinCohort))
}

type snapshotTestSink struct {
	isolatedSink
	applied []string
}

func (s *snapshotTestSink) Apply(ctx context.Context, tx *externalsource.Txn) (bool, error) {
	for _, row := range tx.Rows {
		if row.SourceTable == "APP.BAD" {
			return false, errors.ErrExternalSourceConvertValue.GenWithStackByArgs("precision")
		}
		s.applied = append(s.applied, row.SourceTable)
	}
	return true, nil
}

func TestTableIsolationSnapshotConversion(t *testing.T) {
	path := t.TempDir() + "/mapping"
	mapping := &externalsource.MappingConfig{Tables: []externalsource.TableRule{{Source: "APP.BAD"}, {Source: "APP.OK"}}}
	dst := &snapshotTestSink{}
	sink, err := newSnapshotIsolationSink(dst, path, mapping)
	require.NoError(t, err)
	tx := &externalsource.Txn{Snapshot: true, Rows: []externalsource.RowChange{{SourceTable: "APP.BAD"}}}
	ctx := context.Background()
	_, err = sink.Apply(ctx, tx)
	require.NoError(t, err)
	require.Empty(t, dst.applied)
	sink, err = newSnapshotIsolationSink(dst, path, mapping)
	require.NoError(t, err)
	state := &objectIsolationState{Objects: []isolatedObject{{Source: "APP.BAD", Cohort: "base"}, {Source: "APP.OK", Cohort: "base", State: "running"}}}
	require.True(t, sink.SnapshotExcluded("app.bad"))
	require.False(t, sink.SnapshotExcluded("APP.OK"))
	require.True(t, sink.excluded.report(state, "base"))
	require.Equal(t, "failed", state.Objects[0].State)
	require.Equal(t, "running", state.Objects[1].State)
	state.Objects[0].Cohort = "retry"
	state.Objects[0].State = "running"
	require.False(t, sink.excluded.report(state, "base"))
	tx.Snapshot = false
	tx.Rows = append(tx.Rows, externalsource.RowChange{SourceTable: "APP.OK"}, externalsource.RowChange{SourceTable: "APP.JOINED"})
	_, err = sink.Apply(ctx, tx)
	require.NoError(t, err)
	require.Equal(t, []string{"APP.OK", "APP.JOINED"}, dst.applied)
	require.Len(t, tx.Rows, 3)
	retry, err := newSnapshotIsolationSink(dst, path+".retry", mapping)
	require.NoError(t, err)
	_, err = retry.Apply(ctx, tx)
	require.Error(t, err)
	tx.Snapshot = true
	_, err = retry.Apply(ctx, tx)
	require.Error(t, err)
	require.Empty(t, retry.excluded)
}

func TestTableIsolationJoinedRecovery(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TIBRIDGE_JOIN_ROOT", root)
	t.Setenv("TIBRIDGE_JOIN_WORKER", "")
	original := externalsource.TableRule{Source: "APP.A", TargetSchema: "db", TargetTable: "a"}
	base := func() *externalsource.MappingConfig {
		return &externalsource.MappingConfig{Tables: []externalsource.TableRule{original}}
	}
	o := &Options{Source: SourceLogMiner, BaseTablesOnly: true, ObjectStateFile: root + "/objects.json"}
	identity := isolationIdentity(o, base())
	state, _, err := loadIsolationState(o.ObjectStateFile, identity, base())
	require.NoError(t, err)
	state.Objects[0].State = "running"
	state.Objects[0].Cohort = "base"
	require.NoError(t, state.save(o.ObjectStateFile))
	add := func(id, name string) string {
		path := root + "/add_" + id
		require.NoError(t, os.Mkdir(path, 0700))
		r := externalsource.JoinReceipt{Engine: "oracle", Instance: "APP." + name, Rule: externalsource.TableRule{Source: "APP." + name, TargetSchema: "db", TargetTable: name}, Position: externalsource.Position{File: "scn", Offset: 100}, End: 100<<16 | 65535}
		require.NoError(t, saveIsolationJSON(path+"/joined", r))
		return path + "/joined"
	}
	// The previous version saved only the initial objects.
	path := add("ffffffffffffffffffffffff", "B")
	mapping := base()
	state, _, err = loadIsolationState(o.ObjectStateFile, identity, mapping)
	require.NoError(t, err)
	require.Len(t, state.Objects, 2)
	require.Equal(t, "APP.B", state.Objects[1].Source)
	require.Equal(t, "base", state.Objects[1].Cohort)
	require.Equal(t, identity, state.Identity)
	add("000000000000000000000000", "C")
	changed, err := syncIsolationJoins(state, mapping, 42)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, 42, state.Objects[2].WorkerPID)
	changed, err = syncIsolationJoins(state, mapping, 42)
	require.NoError(t, err)
	require.False(t, changed)
	require.Len(t, state.Objects, 3)
	require.Equal(t, "APP.C", mapping.Tables[2].Source)
	require.Equal(t, "APP.B", mapping.Tables[1].Source)
	objectFailed(&state.Objects[1], "target", isolationError("missing target"))
	require.NoError(t, state.save(o.ObjectStateFile))
	mapping = base()
	state, _, err = loadIsolationState(o.ObjectStateFile, identity, mapping)
	require.NoError(t, err)
	require.Equal(t, "failed", state.Objects[1].State)
	require.Equal(t, "running", state.Objects[0].State)
	require.NoError(t, updateFailedRules(state, mapping))
	// Both the failed and the independently retried object must be absent
	// from primary replay, including rows buffered before the failure.
	for _, retry := range []bool{false, true} {
		if retry {
			state.Objects[1].Cohort = "0123456789abcdef01234567"
			state.Objects[1].State = "initializing"
			state.Objects[1].Resnapshot = true
		}
		frozen := base()
		child := isolationOptions(o, "base")
		child.ObjectWorkerParent = 123
		require.NoError(t, state.save(o.ObjectStateFile))
		require.Contains(t, isolationChildArgs(nil, &child, "base.mapping.json"), "--object-state-file="+o.ObjectStateFile)
		child.detachedJoins, err = readDetachedJoins(o.ObjectStateFile)
		require.NoError(t, err)
		join, err := openTableJoin(&child, frozen)
		require.NoError(t, err)
		require.Len(t, join.Replay, 1)
		require.Equal(t, "APP.C", join.Replay[0].Rule.Source)
		require.Len(t, frozen.Tables, 2)
		require.Equal(t, original, frozen.Tables[0])
		dst := &snapshotTestSink{}
		sink, err := newSnapshotIsolationSink(dst, root+"/base", base())
		require.NoError(t, err)
		sink.detached = child.detachedJoins
		_, err = sink.Apply(context.Background(), &externalsource.Txn{Rows: []externalsource.RowChange{{SourceTable: "APP.A"}, {SourceTable: "APP.B"}, {SourceTable: "APP.C"}}})
		require.NoError(t, err)
		require.Equal(t, []string{"APP.A", "APP.C"}, dst.applied)
	}
	require.NoError(t, state.save(o.ObjectStateFile))
	resumed := base()
	state, _, err = loadIsolationState(o.ObjectStateFile, identity, resumed)
	require.NoError(t, err)
	require.Equal(t, "0123456789abcdef01234567", state.Objects[1].Cohort)
	require.Equal(t, mapping.Tables, resumed.Tables)
	require.NoError(t, os.Remove(path))
	_, _, err = loadIsolationState(o.ObjectStateFile, identity, base())
	require.Error(t, err)
}

func TestTableIsolationRetireRetry(t *testing.T) {
	s := &objectIsolationState{JoinCohort: "base", Objects: []isolatedObject{{Source: "APP.A", Cohort: "base", State: "running"}, {Source: "APP.BAD", Cohort: "retry", State: "initializing"}}}
	x := snapshotExclusions{"APP.BAD": {Reason: "precision"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &isolationWorker{cancel: cancel}
	require.False(t, w.retireIfEmpty(s, "retry"))
	require.True(t, x.report(s, "retry"))
	require.True(t, w.retireIfEmpty(s, "retry"))
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, w.retiring)
	require.Equal(t, "running", s.Objects[0].State)
	require.False(t, w.retireIfEmpty(s, "retry"))
	require.False(t, (&isolationWorker{}).retireIfEmpty(s, "base"))
}

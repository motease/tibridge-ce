// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIncrementalHandoffRequiresNoSnapshot(t *testing.T) {
	db, err := openState(filepath.Join(t.TempDir(), "incremental.db"))
	require.NoError(t, err)
	defer db.Close()
	binding := Handoff{IncrementalOnly: true, StartTS: 1024, Routes: []Route{{Source: "src.t", TargetSchema: "APP", TargetTable: "T"}}}
	s := &state{Version: 1, Handoff: binding, Shape: "schema-only", Ready: true}
	require.NoError(t, s.save(db))
	got, err := loadState(db, binding)
	require.NoError(t, err)
	require.Empty(t, got.Progress)
	full := binding
	full.IncrementalOnly = false
	_, err = loadState(db, full)
	require.Error(t, err)
	s.Ready = false
	require.NoError(t, s.save(db))
	_, err = loadState(db, binding)
	require.Error(t, err)
	s.Ready = true
	s.Progress = []tableProgress{{Done: true}}
	require.NoError(t, s.save(db))
	_, err = loadState(db, binding)
	require.Error(t, err)
}

func TestConcurrentSnapshotProgress(t *testing.T) {
	db, err := openState(filepath.Join(t.TempDir(), "bootstrap.db"))
	require.NoError(t, err)
	defer db.Close()
	s := &state{Version: 1, Shape: "shape", Progress: make([]tableProgress, 4)}
	for i := range s.Progress {
		s.Handoff.Routes = append(s.Handoff.Routes, Route{Source: fmt.Sprintf("app.t%d", i)})
	}
	var group sync.WaitGroup
	for i := range s.Progress {
		group.Add(1)
		go func() {
			defer group.Done()
			for page := 1; page <= 3; page++ {
				err := s.recordPage(db, i, fmt.Sprint(page), func() error { return nil })
				if err != nil {
					t.Error(err)
					return
				}
			}
			if i != 0 {
				if err := s.completeTable(db, i); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	group.Wait()
	require.Error(t, s.finish(db))
	saved, err := loadState(db, s.Handoff)
	require.NoError(t, err)
	for i, p := range saved.Progress {
		require.Equal(t, tableProgress{Key: "3", Done: i != 0}, p)
	}
	require.NoError(t, saved.completeTable(db, 0))
	require.NoError(t, saved.finish(db))
}

func TestStateDoesNotAdvanceAfterAmbiguousCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bootstrap.db")
	binding := Handoff{SourceClusterID: 10, Keyspace: "default", StartTS: 1024, Changefeed: "test",
		FeedDigest: "feed", TargetDigest: "target", Routes: []Route{{Source: "src.t", TargetSchema: "public", TargetTable: "t"}}}
	db, err := openState(path)
	require.NoError(t, err)
	s := &state{Version: 1, Handoff: binding, Shape: "shape", Progress: make([]tableProgress, 1)}
	require.NoError(t, s.save(db))
	require.ErrorContains(t, s.finish(db), "requires all tables to be complete")
	ambiguous := errors.New("commit result unavailable")
	err = s.recordPage(db, 0, `["20"]`, func() error { return ambiguous })
	require.ErrorIs(t, err, ambiguous)
	require.NoError(t, db.Close())

	db, err = openState(path)
	require.NoError(t, err)
	s, err = loadState(db, binding)
	require.NoError(t, err)
	require.Empty(t, s.Progress[0].Key)
	require.False(t, s.Ready)
	require.NoError(t, s.recordPage(db, 0, `["20"]`, func() error {
		before, err := loadState(db, binding)
		require.NoError(t, err)
		require.Empty(t, before.Progress[0].Key)
		return nil
	}))
	s.Progress[0].Done = true
	require.NoError(t, s.finish(db))
	require.NoError(t, db.Close())

	db, err = openState(path)
	require.NoError(t, err)
	defer db.Close()
	s, err = loadState(db, binding)
	require.NoError(t, err)
	require.True(t, s.Ready)
	require.Equal(t, tableProgress{Key: `["20"]`, Done: true}, s.Progress[0])
	require.Equal(t, binding, s.Handoff)
	binding.StartTS++
	_, err = loadState(db, binding)
	require.ErrorContains(t, err, "inconsistent with the requested boundary or binding")
}

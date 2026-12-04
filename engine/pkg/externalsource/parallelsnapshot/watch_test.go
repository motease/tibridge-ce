// Copyright 2026 TenSafe, Inc.

package parallelsnapshot

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWatchNamesTheObjectsStillCopied(t *testing.T) {
	w := NewWatch("test", []string{"A", "B", "C", "D"}, []bool{true, false, false, false})
	require.Equal(t, 1, w.Copied())
	w.Start(1)
	w.Start(2)
	w.Add(1, 10)
	w.Add(2, 5)
	// a later slice of B keeps its first start
	w.started[1] = w.started[1].Add(-time.Minute)
	w.Start(1)
	list, waiting, copied := w.copying()
	require.Equal(t, 1, waiting) // D
	require.Equal(t, 1, copied)  // A
	require.Len(t, list, 2)
	w.Start(3)
	list3, _, _ := w.copying()
	require.Contains(t, list3, "D (no row yet, 0s)")
	require.True(t, strings.HasPrefix(list[0], "B (10 rows, 1m"), list[0])
	require.True(t, strings.HasPrefix(list[1], "C (5 rows, "), list[1])

	rows, took := w.Done(2)
	require.EqualValues(t, 5, rows)
	require.Less(t, took, time.Minute)
	rows, took = w.Done(1)
	require.EqualValues(t, 10, rows)
	require.GreaterOrEqual(t, took, time.Minute)
	require.Equal(t, 3, w.Copied())
	w.Finished()
}

func TestWatchStatus(t *testing.T) {
	w := NewWatch("watermark", []string{"A", "B", "C", "D"}, []bool{true, false, false, false})
	w.Describe(3, "wm-snapshot/objects:d.7", 1)
	w.Start(1)
	w.Add(1, 10)
	w.started[1] = w.started[1].Add(-time.Minute)
	w.Start(2)
	s := w.Status("copying")
	require.Equal(t, 4, s.Objects)
	require.Equal(t, 1, s.ObjectsDone)
	require.Equal(t, 1, s.ObjectsResumed)
	require.Equal(t, 2, s.ObjectsReading)
	require.Equal(t, 1, s.ObjectsWaiting)
	require.EqualValues(t, 10, s.Rows)
	require.EqualValues(t, 0, s.RowsTotal)
	require.Equal(t, 3, s.Workers)
	require.Equal(t, "wm-snapshot/objects:d.7", s.ResumedFrom)
	require.Equal(t, 1, s.ObjectsResumedReading)
	require.Len(t, s.Copying, 2)
	require.Equal(t, "B", s.Copying[0].Name)
	require.False(t, s.Copying[0].NoRowYet)
	require.True(t, s.Copying[1].NoRowYet)
	require.Equal(t, "B", s.Slowest.Name)
	require.Greater(t, s.FirstRowWaitSeconds, -1.0)

	w.Done(1)
	w.Done(2)
	w.Start(3)
	w.Done(3)
	s = w.Status("done")
	require.Equal(t, 4, s.ObjectsDone)
	require.Zero(t, s.ObjectsReading)
	require.Equal(t, "B", s.Slowest.Name)
	require.False(t, s.Hybrid)
	w.Streaming(2)
	require.Equal(t, 2, w.Status("done").ObjectsStreaming)
	require.True(t, w.Status("done").Hybrid)
}

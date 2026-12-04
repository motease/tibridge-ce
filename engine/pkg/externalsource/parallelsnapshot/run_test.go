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

package parallelsnapshot

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

type recordSink struct {
	events []string
	done   []bool
	// encoded is the progress at each batch
	encoded []string
}

func (s *recordSink) Batch(job int, rows []externalsource.RowChange) error {
	s.events = append(s.events, "b"+strconv.Itoa(job)+":"+rows[0].SourceTable)
	s.encoded = append(s.encoded, Encode(s.done))
	return nil
}

func (s *recordSink) Done(job int) error {
	s.events = append(s.events, "d"+strconv.Itoa(job))
	return nil
}

func rowsJob(job, batches int) Job {
	return func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
		for b := 0; b < batches; b++ {
			if err := emit([]externalsource.RowChange{{SourceTable: strconv.Itoa(job) + "." + strconv.Itoa(b)}}); err != nil {
				return err
			}
		}
		return nil
	}
}

func TestRunBatchesBeforeDone(t *testing.T) {
	for _, workers := range []int{1, 3, 8} {
		jobs := make([]Job, 10)
		for j := range jobs {
			jobs[j] = rowsJob(j, j%3+1)
		}
		done := make([]bool, len(jobs))
		done[2], done[5] = true, true
		s := &recordSink{done: done}
		require.NoError(t, Run(context.Background(), workers, jobs, done, s))
		for _, d := range done {
			require.True(t, d)
		}
		seen := map[int]int{}
		ended := map[int]bool{}
		for _, e := range s.events {
			job, _ := strconv.Atoi(e[1:2])
			if e[0] == 'b' {
				require.False(t, ended[job], "batch after done of job %d", job)
				require.Equal(t, strconv.Itoa(job)+"."+strconv.Itoa(seen[job]), e[3:], "batches of a job in order")
				seen[job]++
			} else {
				require.False(t, ended[job])
				ended[job] = true
			}
		}
		require.NotContains(t, seen, 2)
		require.NotContains(t, seen, 5)
		for j := range jobs {
			if j != 2 && j != 5 {
				require.Equal(t, j%3+1, seen[j])
				require.True(t, ended[j])
			}
		}
	}
}

func TestRunStopsAtFirstError(t *testing.T) {
	var started atomic.Int32
	boom := errors.New("boom")
	jobs := make([]Job, 50)
	for j := range jobs {
		jobs[j] = func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
			started.Add(1)
			if j == 3 {
				return boom
			}
			return emit([]externalsource.RowChange{{SourceTable: "x"}})
		}
	}
	done := make([]bool, len(jobs))
	err := Run(context.Background(), 2, jobs, done, &recordSink{done: done})
	require.ErrorIs(t, err, boom)
	require.Less(t, int(started.Load()), len(jobs))
	require.False(t, done[3])
}

func TestRunPastWindow(t *testing.T) {
	// the first job holds until every other job has ended: a slow job does
	// not hold the jobs past the window
	n := Window + 40
	release := make(chan struct{})
	jobs := make([]Job, n)
	for j := range jobs {
		jobs[j] = func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
			if j == 0 {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
	}
	done := make([]bool, n)
	s := &windowSink{release: release, done: done, n: n}
	require.NoError(t, Run(context.Background(), 4, jobs, done, s))
	require.True(t, s.released)
	// the checkpoint holds the jobs done within the window only
	decoded, err := Decode(s.encoded, n)
	require.NoError(t, err)
	for i := range decoded {
		require.Equal(t, i > 0 && i < Window, decoded[i], "job %d", i)
	}
}

type windowSink struct {
	release  chan struct{}
	done     []bool
	n        int
	ended    int
	released bool
	encoded  string
}

func (s *windowSink) Batch(int, []externalsource.RowChange) error { return nil }

func (s *windowSink) Done(int) error {
	s.ended++
	if !s.released && s.ended == s.n-1 {
		s.encoded = Encode(s.done)
		s.released = true
		close(s.release)
	}
	return nil
}

func TestEncodeDecode(t *testing.T) {
	for _, n := range []int{0, 1, 7, 300, Window + 10} {
		for _, pattern := range []func(int) bool{
			func(int) bool { return false },
			func(int) bool { return true },
			func(i int) bool { return i < n/2 },
			func(i int) bool { return i < n/3 || (i > n/3 && i < n/3+Window-1 && i%3 == 0) },
		} {
			done := make([]bool, n)
			for i := range done {
				done[i] = pattern(i)
			}
			// the window holds the done jobs past the first one not done
			low := 0
			for low < n && done[low] {
				low++
			}
			for i := low + Window; i < n; i++ {
				done[i] = false
			}
			got, err := Decode(Encode(done), n)
			require.NoError(t, err)
			require.Equal(t, done, got)
			require.LessOrEqual(t, len(Encode(done)), 50)
		}
	}
	_, err := Decode("x", 3)
	require.Error(t, err)
	_, err = Decode("4.", 3)
	require.Error(t, err)
	_, err = Decode("0.Bw", 2)
	require.Error(t, err)
}

type tickSink struct {
	recordSink
	ticks atomic.Int32
}

func (s *tickSink) Interval() time.Duration { return time.Millisecond }

func (s *tickSink) Tick() error {
	s.ticks.Add(1)
	return nil
}

func TestRunTicksWhileNoRowsCome(t *testing.T) {
	s := &tickSink{}
	jobs := []Job{func(ctx context.Context, emit func([]externalsource.RowChange) error) error {
		// a slice that hands no row over for a while
		for s.ticks.Load() < 3 {
			time.Sleep(time.Millisecond)
		}
		return nil
	}}
	done := make([]bool, 1)
	s.done = done
	require.NoError(t, Run(context.Background(), 2, jobs, done, s))
	require.GreaterOrEqual(t, s.ticks.Load(), int32(3))
}

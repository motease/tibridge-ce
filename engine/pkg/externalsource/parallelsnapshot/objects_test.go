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
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

// fakePlanner plans object i in slices[i] slices; hold, when set, holds a
// plan or a read until it returns.
type fakePlanner struct {
	slices []int
	hold   func(ctx context.Context, i, s int, plan bool) error

	mu      sync.Mutex
	plans   []int
	resumed []int
	reads   []string
}

func (p *fakePlanner) Plan(ctx context.Context, i int) (int, []byte, error) {
	p.mu.Lock()
	p.plans = append(p.plans, i)
	p.mu.Unlock()
	if p.hold != nil {
		if err := p.hold(ctx, i, -1, true); err != nil {
			return 0, nil, err
		}
	}
	return p.slices[i], []byte("plan" + strconv.Itoa(i)), nil
}

func (p *fakePlanner) Resume(_ context.Context, i int, plan []byte) (int, error) {
	p.mu.Lock()
	p.resumed = append(p.resumed, i)
	p.mu.Unlock()
	if string(plan) != "plan"+strconv.Itoa(i) {
		return 0, fmt.Errorf("plan %q of %d", plan, i)
	}
	return p.slices[i], nil
}

func (p *fakePlanner) Read(ctx context.Context, i, s int, _ []byte, emit func([]externalsource.RowChange, []byte) error) error {
	p.mu.Lock()
	p.reads = append(p.reads, fmt.Sprintf("%d/%d", i, s))
	p.mu.Unlock()
	if p.hold != nil {
		if err := p.hold(ctx, i, s, false); err != nil {
			return err
		}
	}
	return emit([]externalsource.RowChange{{SourceTable: fmt.Sprintf("%d/%d", i, s)}}, nil)
}

// objectSink records the calls, and the state encoded at each batch.
type objectSink struct {
	state    *State
	events   []string
	encoded  [][]byte
	finished map[int]bool
}

func (s *objectSink) Planned(i int) error {
	if s.state.Objects[i].Plan == nil {
		return fmt.Errorf("object %d planned without a plan", i)
	}
	s.events = append(s.events, "p"+strconv.Itoa(i))
	return nil
}

func (s *objectSink) Batch(i, sl int, rows []externalsource.RowChange) error {
	if s.state.Objects[i].Plan == nil {
		return fmt.Errorf("batch of %d before its plan", i)
	}
	s.events = append(s.events, "b"+rows[0].SourceTable)
	s.encoded = append(s.encoded, s.state.Encode())
	return nil
}

func (s *objectSink) SliceDone(i, sl int) error {
	s.events = append(s.events, fmt.Sprintf("s%d/%d", i, sl))
	return nil
}

func (s *objectSink) ObjectDone(i int) error {
	if s.finished == nil {
		s.finished = map[int]bool{}
	}
	s.finished[i] = true
	s.events = append(s.events, "d"+strconv.Itoa(i))
	return nil
}

func (s *objectSink) index(event string) int {
	for i, e := range s.events {
		if e == event {
			return i
		}
	}
	return -1
}

func TestRunObjectsReadsEverySlice(t *testing.T) {
	for _, workers := range []int{1, 2, 5} {
		p := &fakePlanner{slices: []int{3, 1, 4, 2}}
		state := NewState(4)
		s := &objectSink{state: state}
		require.NoError(t, RunObjects(context.Background(), workers, p, state, s))
		require.Len(t, p.reads, 10)
		require.Len(t, s.finished, 4)
		for i, o := range state.Objects {
			require.True(t, o.Done, "object %d", i)
		}
		// a slice ends after its batches, an object after its slices
		for i, n := range p.slices {
			for sl := 0; sl < n; sl++ {
				b, e := s.index(fmt.Sprintf("b%d/%d", i, sl)), s.index(fmt.Sprintf("s%d/%d", i, sl))
				require.True(t, s.index("p"+strconv.Itoa(i)) < b && b < e && e < s.index("d"+strconv.Itoa(i)))
			}
		}
	}
}

// slowFirst holds object 0, in its plan or its read, until every other
// object is done.
func slowFirst(t *testing.T, plan bool, others int) (func(ctx context.Context, i, s int, plan bool) error, func(int)) {
	var mu sync.Mutex
	done := map[int]bool{}
	mark := func(i int) {
		mu.Lock()
		done[i] = true
		mu.Unlock()
	}
	hold := func(ctx context.Context, i, s int, isPlan bool) error {
		if i != 0 || isPlan != plan {
			return nil
		}
		deadline := time.After(5 * time.Second)
		for {
			mu.Lock()
			n := len(done)
			mu.Unlock()
			if n == others {
				return nil
			}
			select {
			case <-deadline:
				return errors.New("the other objects waited for the slow one")
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
	}
	return hold, mark
}

type markSink struct {
	objectSink
	mark func(int)
}

func (s *markSink) ObjectDone(i int) error {
	if i != 0 {
		s.mark(i)
	}
	return s.objectSink.ObjectDone(i)
}

func TestRunObjectsSlowObjectHoldsOneWorker(t *testing.T) {
	for _, plan := range []bool{true, false} {
		// many objects of many slices: more than the window of Run
		slices := make([]int, 40)
		slices[0] = 1
		for i := 1; i < len(slices); i++ {
			slices[i] = 10
		}
		hold, mark := slowFirst(t, plan, len(slices)-1)
		p := &fakePlanner{slices: slices, hold: hold}
		state := NewState(len(slices))
		s := &markSink{objectSink: objectSink{state: state}, mark: mark}
		require.NoError(t, RunObjects(context.Background(), 3, p, state, s), "slow plan %v", plan)
		require.Len(t, s.finished, len(slices))
		require.Equal(t, "d0", s.events[len(s.events)-1])
	}
}

func TestRunObjectsSmallObjectsBeforeALargeOne(t *testing.T) {
	// object 0 has many slices, the others one: two workers read the
	// others before object 0 ends
	p := &fakePlanner{slices: []int{50, 1, 1, 1}}
	state := NewState(4)
	s := &objectSink{state: state}
	require.NoError(t, RunObjects(context.Background(), 2, p, state, s))
	for i := 1; i < 4; i++ {
		require.Less(t, s.index("d"+strconv.Itoa(i)), s.index("d0"), "object %d", i)
	}
}

func TestRunObjectsResumes(t *testing.T) {
	p := &fakePlanner{slices: []int{3, 2, 2, 1}}
	state := NewState(4)
	s := &objectSink{state: state}
	require.NoError(t, RunObjects(context.Background(), 1, p, state, s))

	// every state a batch was checkpointed with resumes to the end, reading
	// only the slices not done in it
	for k, data := range s.encoded {
		resumed, err := DecodeState(data, 4)
		require.NoError(t, err)
		before := 0
		for _, o := range resumed.Objects {
			switch {
			case o.Done:
			case o.Plan != nil:
				for _, d := range o.SliceDone {
					if d {
						before++
					}
				}
			}
		}
		q := &fakePlanner{slices: p.slices}
		rs := &objectSink{state: resumed}
		require.NoError(t, RunObjects(context.Background(), 2, q, resumed, rs), "state %d", k)
		for i, o := range resumed.Objects {
			require.True(t, o.Done, "state %d object %d", k, i)
		}
		for _, i := range q.plans {
			require.NotContains(t, q.resumed, i, "state %d: object %d planned again", k, i)
		}
		require.LessOrEqual(t, len(q.reads)+before, 8, "state %d read slices done again", k)
	}

	// a plan of other slices than the checkpoint's is refused
	data := s.encoded[0]
	resumed, err := DecodeState(data, 4)
	require.NoError(t, err)
	q := &fakePlanner{slices: []int{5, 2, 2, 1}}
	err = RunObjects(context.Background(), 1, q, resumed, &objectSink{state: resumed})
	require.Error(t, err)
}

func TestRunObjectsResumeSkipsSlicesDone(t *testing.T) {
	state := NewState(3)
	state.Objects[0].Done = true
	state.Objects[1].Plan, state.Objects[1].SliceDone = []byte("plan1"), []bool{true, false, true}
	// every slice done, the object not yet
	state.Objects[2].Plan, state.Objects[2].SliceDone = []byte("plan2"), []bool{true, true}
	data := state.Encode()
	decoded, err := DecodeState(data, 3)
	require.NoError(t, err)
	require.Equal(t, state, decoded)

	p := &fakePlanner{slices: []int{1, 3, 2}}
	s := &objectSink{state: decoded}
	require.NoError(t, RunObjects(context.Background(), 4, p, decoded, s))
	require.Empty(t, p.plans)
	require.Equal(t, []string{"1/1"}, p.reads)
	require.True(t, s.finished[1] && s.finished[2])

	_, err = DecodeState(data, 4)
	require.Error(t, err)
}

func TestRunObjectsStopsAtFirstError(t *testing.T) {
	boom := errors.New("boom")
	p := &fakePlanner{slices: []int{2, 2, 2}, hold: func(ctx context.Context, i, s int, plan bool) error {
		if i == 1 && !plan {
			return boom
		}
		return nil
	}}
	state := NewState(3)
	err := RunObjects(context.Background(), 2, p, state, &objectSink{state: state})
	require.ErrorIs(t, err, boom)
	require.False(t, state.Objects[1].Done)
}

func TestStateKeepsCursors(t *testing.T) {
	state := NewState(2)
	state.Objects[1].Plan, state.Objects[1].SliceDone = []byte("plan1"), []bool{true, false, false}
	state.Objects[1].Cursors = map[int][]byte{2: []byte(`[{"Value":"7"}]`)}
	decoded, err := DecodeState(state.Encode(), 2)
	require.NoError(t, err)
	require.Equal(t, state, decoded)

	// a cursor of a slice done is refused
	state.Objects[1].Cursors[0] = []byte("x")
	_, err = DecodeState(state.Encode(), 2)
	require.Error(t, err)
}

// cursorPlanner reads object 0 in batches of one row, each with its row
// number as cursor, from after the cursor it is given.
type cursorPlanner struct {
	fakePlanner
	rows   int
	starts []string
}

func (p *cursorPlanner) Read(_ context.Context, i, s int, cursor []byte, emit func([]externalsource.RowChange, []byte) error) error {
	from := 0
	if cursor != nil {
		from, _ = strconv.Atoi(string(cursor))
	}
	p.starts = append(p.starts, strconv.Itoa(from))
	for r := from + 1; r <= p.rows; r++ {
		if err := emit([]externalsource.RowChange{{SourceTable: strconv.Itoa(r)}}, []byte(strconv.Itoa(r))); err != nil {
			return err
		}
	}
	return nil
}

type failingSink struct {
	objectSink
	after int
}

func (s *failingSink) Batch(i, sl int, rows []externalsource.RowChange) error {
	if len(s.encoded) == s.after {
		return errors.New("stop")
	}
	return s.objectSink.Batch(i, sl, rows)
}

func TestRunObjectsResumesASliceAfterItsCursor(t *testing.T) {
	p := &cursorPlanner{fakePlanner: fakePlanner{slices: []int{1}}, rows: 5}
	state := NewState(1)
	s := &failingSink{objectSink: objectSink{state: state}, after: 3}
	require.Error(t, RunObjects(context.Background(), 1, p, state, s))
	// the state of the third batch holds its cursor: the restart reads
	// the rows after it
	resumed, err := DecodeState(s.encoded[2], 1)
	require.NoError(t, err)
	q := &cursorPlanner{fakePlanner: fakePlanner{slices: []int{1}}, rows: 5}
	rs := &objectSink{state: resumed}
	require.NoError(t, RunObjects(context.Background(), 1, q, resumed, rs))
	require.Equal(t, []string{"3"}, q.starts)
	require.Equal(t, []string{"b4", "b5", "s0/0", "d0"}, rs.events)
}

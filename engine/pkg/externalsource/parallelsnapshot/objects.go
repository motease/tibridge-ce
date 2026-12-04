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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Planner plans and reads the objects of a snapshot for RunObjects.
type Planner interface {
	// Plan plans object i: how many slices it is read in, and the plan as
	// data that Resume takes again after a restart.
	Plan(ctx context.Context, i int) (slices int, plan []byte, err error)
	// Resume takes again the plan of object i that a checkpoint recorded,
	// and returns its slices.
	Resume(ctx context.Context, i int, plan []byte) (slices int, err error)
	// Read reads slice s of object i, after cursor when a checkpoint
	// recorded one, and hands its rows over by emit, each batch with the
	// cursor a restart reads the slice again after: nil reads it from its
	// start.
	Read(ctx context.Context, i, s int, cursor []byte, emit func(rows []externalsource.RowChange, cursor []byte) error) error
}

// ObjectSink takes the rows and the progress of RunObjects, from the
// goroutine that called it: the batches of a slice before its end, the plan
// of an object before the batches of its slices. Every call but Batch
// changes the State, which a checkpoint of the batches after it keeps.
type ObjectSink interface {
	Planned(i int) error
	Batch(i, s int, rows []externalsource.RowChange) error
	SliceDone(i, s int) error
	ObjectDone(i int) error
}

// State is the progress of the objects of a snapshot, which RunObjects
// updates and a checkpoint keeps (Encode).
type State struct {
	Objects []ObjectState
}

// ObjectState is the progress of one object: done, or planned with the
// slices done and the cursors of those being read, or neither.
type ObjectState struct {
	Done bool
	// Plan is what Planner.Plan returned, nil before.
	Plan      []byte
	SliceDone []bool
	// Cursors are the cursors of the last batches of the slices, nil for a
	// slice not read yet or done.
	Cursors map[int][]byte
}

// NewState returns the state of n objects none of which is done.
func NewState(n int) *State { return &State{Objects: make([]ObjectState, n)} }

// Counts returns how many objects are done and planned but not done.
func (s *State) Counts() (done, planned int) {
	for _, o := range s.Objects {
		switch {
		case o.Done:
			done++
		case o.Plan != nil:
			planned++
		}
	}
	return done, planned
}

type encodedState struct {
	N int `json:"n"`
	// Done holds a bit of each object done.
	Done string `json:"done,omitempty"`
	// Planned are the objects planned but not done.
	Planned []encodedObject `json:"planned,omitempty"`
}

type encodedObject struct {
	Index int    `json:"i"`
	Plan  []byte `json:"plan"`
	// Slices is how many slices it has, Done a bit of each done.
	Slices int    `json:"slices"`
	Done   string `json:"done,omitempty"`
	// Cursors are those of the slices being read, by slice.
	Cursors map[int][]byte `json:"cursors,omitempty"`
}

func encodeBits(bits []bool) string {
	buf := make([]byte, (len(bits)+7)/8)
	any := false
	for i, b := range bits {
		if b {
			buf[i/8] |= 1 << (i % 8)
			any = true
		}
	}
	if !any {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

func decodeBits(s string, n int) ([]bool, error) {
	bits := make([]bool, n)
	if s == "" {
		return bits, nil
	}
	buf, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(buf) > (n+7)/8 {
		return nil, fmt.Errorf("invalid bits %q of %d", s, n)
	}
	for i := 0; i < len(buf)*8; i++ {
		if buf[i/8]&(1<<(i%8)) == 0 {
			continue
		}
		if i >= n {
			return nil, fmt.Errorf("invalid bits %q of %d", s, n)
		}
		bits[i] = true
	}
	return bits, nil
}

// Encode writes the state: a bit of each object done, and the plans and the
// slices done of the objects planned but not done.
func (s *State) Encode() []byte {
	e := encodedState{N: len(s.Objects)}
	done := make([]bool, len(s.Objects))
	for i, o := range s.Objects {
		switch {
		case o.Done:
			done[i] = true
		case o.Plan != nil:
			e.Planned = append(e.Planned, encodedObject{Index: i, Plan: o.Plan, Slices: len(o.SliceDone),
				Done: encodeBits(o.SliceDone), Cursors: o.Cursors})
		}
	}
	e.Done = encodeBits(done)
	data, err := json.Marshal(e)
	if err != nil {
		panic(err) // strings, numbers and bytes only
	}
	return data
}

// DecodeState reads the state of n objects that Encode wrote.
func DecodeState(data []byte, n int) (*State, error) {
	invalid := func(reason string) error {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid snapshot object progress: " + reason)
	}
	var e encodedState
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, invalid(err.Error())
	}
	if e.N != n {
		return nil, invalid(fmt.Sprintf("%d objects, the snapshot has %d", e.N, n))
	}
	done, err := decodeBits(e.Done, n)
	if err != nil {
		return nil, invalid(err.Error())
	}
	s := NewState(n)
	for i := range done {
		s.Objects[i].Done = done[i]
	}
	for _, p := range e.Planned {
		if p.Index < 0 || p.Index >= n || done[p.Index] || p.Slices <= 0 || p.Plan == nil {
			return nil, invalid(fmt.Sprintf("object %d", p.Index))
		}
		sliceDone, err := decodeBits(p.Done, p.Slices)
		if err != nil {
			return nil, invalid(err.Error())
		}
		for slice := range p.Cursors {
			if slice < 0 || slice >= p.Slices || sliceDone[slice] {
				return nil, invalid(fmt.Sprintf("cursor of slice %d of object %d", slice, p.Index))
			}
		}
		s.Objects[p.Index].Plan, s.Objects[p.Index].SliceDone = p.Plan, sliceDone
		if len(p.Cursors) > 0 {
			s.Objects[p.Index].Cursors = p.Cursors
		}
	}
	return s, nil
}

// objectRun is what RunObjects keeps of an object as it runs.
type objectRun struct {
	planning bool
	running  int
	// next is the slice to start next, past those done or started.
	next int
}

type task struct {
	object, slice int
	plan          bool
	// cursor is where a checkpoint left the slice.
	cursor []byte
}

type result struct {
	task
	slices int
	data   []byte
	rows   []externalsource.RowChange
	cursor []byte
	end    bool
	err    error
}

// RunObjects plans and reads the objects that state does not mark done on
// as many workers at once, and marks them done in state as they end. An
// object is planned only when every object planned has its slices started,
// and its slices start as soon as it is planned: an object slow to plan or
// to read holds back one worker, never the others. A free worker starts a
// slice of an object no worker reads first, so that the small objects are
// not left behind the slices of a large one. A sink that is a Ticker is
// also called every Interval. The first error stops them all.
func RunObjects(ctx context.Context, workers int, planner Planner, state *State, sink ObjectSink) error {
	workers = max(1, workers)
	n := len(state.Objects)
	runs := make([]objectRun, n)
	remaining := 0
	for i := range state.Objects {
		o := &state.Objects[i]
		if o.Done {
			continue
		}
		if o.Plan == nil {
			remaining++
			continue
		}
		slices, err := planner.Resume(ctx, i, o.Plan)
		if err != nil {
			return err
		}
		if slices != len(o.SliceDone) {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(fmt.Sprintf(
				"the plan of snapshot object %d has %d slices, the checkpoint %d", i, slices, len(o.SliceDone)))
		}
		all := true
		for _, d := range o.SliceDone {
			all = all && d
		}
		if all {
			// its last slice ended, but not the object, before the restart
			o.Done, o.Plan, o.SliceDone, o.Cursors = true, nil, nil, nil
			if err := sink.ObjectDone(i); err != nil {
				return err
			}
			continue
		}
		remaining++
	}
	if remaining == 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan result, workers)
	work := make(chan task)
	done := make(chan struct{})
	for w := 0; w < workers; w++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for t := range work {
				r := result{task: t, end: true}
				if t.plan {
					r.slices, r.data, r.err = planner.Plan(ctx, t.object)
				} else {
					r.err = planner.Read(ctx, t.object, t.slice, t.cursor, func(rows []externalsource.RowChange, cursor []byte) error {
						select {
						case results <- result{task: t, rows: rows, cursor: cursor}:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}
				select {
				case results <- r:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	closed := false
	stop := func(err error) error {
		if !closed {
			close(work)
			closed = true
		}
		cancel()
		for w := 0; w < workers; w++ {
			<-done
		}
		return err
	}
	var tick <-chan time.Time
	if t, ok := sink.(Ticker); ok && t.Interval() > 0 {
		ticker := time.NewTicker(t.Interval())
		defer ticker.Stop()
		tick = ticker.C
	}
	// nextSlice returns the next slice of object i not done nor started.
	nextSlice := func(i int) (int, bool) {
		o, r := &state.Objects[i], &runs[i]
		for r.next < len(o.SliceDone) && o.SliceDone[r.next] {
			r.next++
		}
		return r.next, r.next < len(o.SliceDone)
	}
	pick := func() (task, bool) {
		// a slice of an object no worker reads yet
		for i := range state.Objects {
			o := &state.Objects[i]
			if o.Done || o.Plan == nil || runs[i].running > 0 {
				continue
			}
			if s, ok := nextSlice(i); ok {
				return task{object: i, slice: s, cursor: o.Cursors[s]}, true
			}
		}
		// the next object to plan
		for i := range state.Objects {
			if o := &state.Objects[i]; !o.Done && o.Plan == nil && !runs[i].planning {
				return task{object: i, plan: true}, true
			}
		}
		// a slice of the object fewest workers read
		best := -1
		for i := range state.Objects {
			o := &state.Objects[i]
			if o.Done || o.Plan == nil {
				continue
			}
			if _, ok := nextSlice(i); ok && (best < 0 || runs[i].running < runs[best].running) {
				best = i
			}
		}
		if best < 0 {
			return task{}, false
		}
		s, _ := nextSlice(best)
		return task{object: best, slice: s, cursor: state.Objects[best].Cursors[s]}, true
	}
	var (
		pending task
		ready   bool
	)
	for remaining > 0 {
		if !ready {
			pending, ready = pick()
		}
		var dispatch chan task
		if ready {
			dispatch = work
		}
		select {
		case dispatch <- pending:
			ready = false
			if pending.plan {
				runs[pending.object].planning = true
			} else {
				runs[pending.object].running++
				runs[pending.object].next = pending.slice + 1
			}
		case r := <-results:
			if r.err != nil {
				return stop(r.err)
			}
			o := &state.Objects[r.object]
			switch {
			case r.plan:
				runs[r.object].planning = false
				if r.slices <= 0 || r.data == nil {
					return stop(fmt.Errorf("parallelsnapshot: object %d planned in %d slices", r.object, r.slices))
				}
				o.Plan, o.SliceDone = r.data, make([]bool, r.slices)
				if err := sink.Planned(r.object); err != nil {
					return stop(err)
				}
			case !r.end:
				if o.Cursors == nil {
					o.Cursors = map[int][]byte{}
				}
				o.Cursors[r.slice] = r.cursor
				if r.cursor == nil {
					delete(o.Cursors, r.slice)
				}
				if err := sink.Batch(r.object, r.slice, r.rows); err != nil {
					return stop(err)
				}
				continue
			default:
				runs[r.object].running--
				o.SliceDone[r.slice] = true
				delete(o.Cursors, r.slice)
				if err := sink.SliceDone(r.object, r.slice); err != nil {
					return stop(err)
				}
				all := true
				for _, d := range o.SliceDone {
					all = all && d
				}
				if all {
					o.Done, o.Plan, o.SliceDone, o.Cursors = true, nil, nil, nil
					remaining--
					if err := sink.ObjectDone(r.object); err != nil {
						return stop(err)
					}
				}
			}
			// a plan or an end may make a better task ready
			ready = false
		case <-tick:
			if err := sink.(Ticker).Tick(); err != nil {
				return stop(err)
			}
		case <-ctx.Done():
			return stop(ctx.Err())
		}
	}
	return stop(nil)
}

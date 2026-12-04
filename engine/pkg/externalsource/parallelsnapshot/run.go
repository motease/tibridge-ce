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

// Package parallelsnapshot runs the slices of an initial snapshot on several
// sessions at once and applies their rows from one goroutine, and encodes
// the slices done for a checkpoint, which a restart does not read again.
package parallelsnapshot

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// Job reads one slice of an object and hands its rows over by emit, in
// batches.
type Job func(ctx context.Context, emit func([]externalsource.RowChange) error) error

// Sink takes the batches of the jobs and their ends, from the goroutine
// that called Run: the batches of a job before its end.
type Sink interface {
	Batch(job int, rows []externalsource.RowChange) error
	Done(job int) error
}

// Ticker is a sink that Run and RunObjects also call every Interval, from
// the goroutine that called them, so that it can tell how far the jobs got
// while none of them hands rows over, as while a View computes its first
// rows.
type Ticker interface {
	Interval() time.Duration
	Tick() error
}

// Window bounds how far past the first job not done yet the jobs done fit a
// checkpoint (Encode). Jobs start past it all the same, so that one slow job
// does not hold the others: a restart reads again those past it.
const Window = 256

// Run runs the jobs that done does not mark, in order, on as many workers
// at once, and marks them done as they end. The first error stops them all.
func Run(ctx context.Context, workers int, jobs []Job, done []bool, sink Sink) error {
	if len(done) != len(jobs) {
		return fmt.Errorf("parallelsnapshot: %d jobs, %d done marks", len(jobs), len(done))
	}
	workers = max(1, workers)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		job  int
		rows []externalsource.RowChange
		end  bool
		err  error
	}
	results := make(chan result, workers)
	work := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range work {
				err := jobs[j](ctx, func(rows []externalsource.RowChange) error {
					select {
					case results <- result{job: j, rows: rows}:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				select {
				case results <- result{job: j, end: true, err: err}:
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
		wg.Wait()
		return err
	}
	var tick <-chan time.Time
	if t, ok := sink.(Ticker); ok && t.Interval() > 0 {
		ticker := time.NewTicker(t.Interval())
		defer ticker.Stop()
		tick = ticker.C
	}
	low, next, remaining := 0, 0, 0
	for _, d := range done {
		if !d {
			remaining++
		}
	}
	for low < len(done) && done[low] {
		low++
	}
	for remaining > 0 {
		for next < len(jobs) && done[next] {
			next++
		}
		var dispatch chan int
		if next < len(jobs) {
			dispatch = work
		}
		select {
		case dispatch <- next:
			next++
		case r := <-results:
			if r.err != nil {
				return stop(r.err)
			}
			if !r.end {
				if err := sink.Batch(r.job, r.rows); err != nil {
					return stop(err)
				}
				continue
			}
			done[r.job] = true
			remaining--
			for low < len(done) && done[low] {
				low++
			}
			if err := sink.Done(r.job); err != nil {
				return stop(err)
			}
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

// Encode writes the jobs done as "<first not done>.<bits of the Window jobs
// from it>", the bits in base64.
func Encode(done []bool) string {
	low := 0
	for low < len(done) && done[low] {
		low++
	}
	bits := make([]byte, Window/8)
	last := -1
	for i := low; i < len(done) && i < low+Window; i++ {
		if done[i] {
			bits[(i-low)/8] |= 1 << ((i - low) % 8)
			last = (i - low) / 8
		}
	}
	return strconv.Itoa(low) + "." + base64.RawURLEncoding.EncodeToString(bits[:last+1])
}

// Decode reads the jobs done of n jobs from Encode.
func Decode(s string, n int) ([]bool, error) {
	invalid := errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid snapshot slice progress " + s)
	lowText, encoded, ok := strings.Cut(s, ".")
	low, err := strconv.Atoi(lowText)
	if !ok || err != nil || low < 0 || low > n {
		return nil, invalid
	}
	bits, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(bits) > Window/8 {
		return nil, invalid
	}
	done := make([]bool, n)
	for i := 0; i < low; i++ {
		done[i] = true
	}
	for i := 0; i < len(bits)*8; i++ {
		if bits[i/8]&(1<<(i%8)) == 0 {
			continue
		}
		if low+i >= n {
			return nil, invalid
		}
		done[low+i] = true
	}
	return done, nil
}

// Digest identifies the slices of a snapshot, which a resumed snapshot
// reads the same only when its digest is the same.
func Digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)[:4])
}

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

package oraclelogminer

import (
	"fmt"
	"sort"
	"time"
)

// logFile is one redo log of a thread that holds changes in [First, Next).
type logFile struct {
	Thread   uint64
	Sequence uint64
	First    uint64
	Next     uint64
	Name     string
	Archived bool
}

// redoThread is one redo thread (V$THREAD). Every instance of a RAC database
// writes its own thread, whose logs have their own sequence numbers. A thread
// writes no redo while it is closed: its last log ends when it closes, and the
// next sequence starts when it opens again.
type redoThread struct {
	Thread uint64
	// Open is set while an instance writes the thread.
	Open bool
	// Sequence is the sequence of its current log, the last one it wrote.
	Sequence uint64
}

// seqBounds are, for one thread and a window, the last sequence that ends at
// or before the window and the first one that starts after it; 0 for none.
type seqBounds struct{ before, after uint64 }

// selectLogs picks, for every redo thread, one file per sequence that
// together cover the SCN window [lo, hi], preferring archived copies, which
// cannot be overwritten while they are mined. LogMiner merges the threads of
// a RAC database by SCN when it is given the logs of all of them, so a thread
// whose redo for the window is gone fails the window, and a thread that wrote
// nothing in the window adds no log.
//
// online holds every online log that was written to, archived the available
// archived logs of the current incarnation that overlap the window, bounds
// the sequences around the window among all archived logs, and resetlogs the
// SCN the incarnation started at.
func selectLogs(threads []redoThread, bounds map[uint64]seqBounds, archived, online []logFile,
	lo, hi, resetlogs uint64,
) ([]logFile, error) {
	known := make(map[uint64]redoThread, len(threads))
	for _, t := range threads {
		known[t.Thread] = t
	}
	for _, l := range append(append([]logFile(nil), online...), archived...) {
		if _, ok := known[l.Thread]; !ok {
			known[l.Thread] = redoThread{Thread: l.Thread, Open: true}
		}
	}
	ids := make([]uint64, 0, len(known))
	for id := range known {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var logs []logFile
	for _, id := range ids {
		selected, err := selectThreadLogs(known[id], bounds[id], archived, online, lo, hi, resetlogs)
		if err != nil {
			return nil, err
		}
		logs = append(logs, selected...)
	}
	if len(logs) == 0 {
		return nil, errPositionLost(fmt.Sprintf("the redo for SCN %d is no longer available in online or archived logs", lo))
	}
	return logs, nil
}

// selectThreadLogs picks the logs of one thread for the window [lo, hi].
func selectThreadLogs(t redoThread, b seqBounds, archived, online []logFile, lo, hi, resetlogs uint64) ([]logFile, error) {
	lost := func() error {
		return errPositionLost(fmt.Sprintf("the redo of thread %d for SCN %d is no longer available in online or archived logs",
			t.Thread, lo))
	}
	bySeq := make(map[uint64]logFile)
	for _, l := range online {
		if l.Thread != t.Thread {
			continue
		}
		if l.Next <= lo {
			b.before = max(b.before, l.Sequence)
		}
		if l.First > hi && (b.after == 0 || l.Sequence < b.after) {
			b.after = l.Sequence
		}
		if l.Next > lo && l.First <= hi {
			bySeq[l.Sequence] = l
		}
	}
	for _, l := range archived {
		if l.Thread == t.Thread && l.Next > lo && l.First <= hi {
			if prev, ok := bySeq[l.Sequence]; !ok || !prev.Archived {
				bySeq[l.Sequence] = l
			}
		}
	}
	// Sequence 1 of a thread in the incarnation holds its first redo.
	firstEver := func(seq uint64) bool { return seq == 1 && lo >= resetlogs }
	// closedAfter reports whether seq is the last log of a closed thread.
	closedAfter := func(seq uint64) bool { return !t.Open && seq == t.Sequence }
	// follows reports whether seq comes right after the last log that ended
	// before the window.
	follows := func(seq uint64) bool { return b.before != 0 && seq == b.before+1 }
	if len(bySeq) == 0 {
		// No log overlaps the window. The thread wrote nothing in it when
		// the log before the window is followed by one after it, when it
		// was first written after the window, when it was closed before the
		// window, or when it was never written.
		if b.after != 0 && (follows(b.after) || firstEver(b.after)) ||
			b.after == 0 && closedAfter(b.before) || t.Sequence == 0 {
			return nil, nil
		}
		return nil, lost()
	}
	logs := make([]logFile, 0, len(bySeq))
	for _, l := range bySeq {
		logs = append(logs, l)
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i].Sequence < logs[j].Sequence })
	// A first log that starts inside the window follows a log that ended
	// before it, while the thread was closed, or is the first redo of the
	// thread.
	if first := logs[0]; first.First > lo && !firstEver(first.Sequence) && !follows(first.Sequence) {
		return nil, lost()
	}
	// Sequences follow each other; the SCNs between two of them are a
	// time the thread was closed.
	for i := 1; i < len(logs); i++ {
		if logs[i].Sequence != logs[i-1].Sequence+1 {
			return nil, errPositionLost(fmt.Sprintf("redo log sequence %d of thread %d is missing between SCN %d and %d",
				logs[i-1].Sequence+1, t.Thread, logs[i-1].Next, logs[i].First))
		}
	}
	// A last log that ends inside the window is followed by a log that
	// starts after it, or ends the redo of a closed thread; otherwise it was
	// switched after the logs were listed.
	if last := logs[len(logs)-1]; last.Next <= hi && b.after != last.Sequence+1 && !closedAfter(last.Sequence) {
		return nil, fmt.Errorf("redo logs of thread %d end at SCN %d before the window end %d", t.Thread, last.Next, hi)
	}
	return logs, nil
}

// scnClock remembers when each current SCN was observed, so that a window
// only covers redo that the log writer has certainly written: LGWR flushes
// the log buffer at least every three seconds, but uncommitted changes can
// wait in the buffer until then.
type scnClock struct {
	lag     time.Duration
	samples []scnSample
}

type scnSample struct {
	at  time.Time
	scn uint64
}

func (c *scnClock) observe(at time.Time, scn uint64) {
	if n := len(c.samples); n > 0 && scn < c.samples[n-1].scn {
		// A RAC instance can rejoin with a lower current SCN. Samples from
		// before the change cannot establish a safe window for that instance.
		c.samples = nil
	}
	c.samples = append(c.samples, scnSample{at: at, scn: scn})
}

// safe returns the newest SCN observed at least lag ago, or 0.
func (c *scnClock) safe(now time.Time) uint64 {
	var scn uint64
	keep := 0
	for i, s := range c.samples {
		if now.Sub(s.at) < c.lag {
			break
		}
		scn, keep = s.scn, i
	}
	// Older samples are no longer needed.
	c.samples = c.samples[keep:]
	return scn
}

// proven returns the highest SCN up to which a continuous session that read
// a row of SCN scn has read every row, or 0. The row has an SCN above the one
// observed by a sample, so it was written after that sample; the redo up to
// an SCN observed at least lag before that sample was written before it, and
// the session reads the redo in the order it was written.
func (c *scnClock) proven(scn uint64) uint64 {
	after := -1
	for i, s := range c.samples {
		// A sample holds the current SCN minus one.
		if s.scn+1 < scn {
			after = i
		}
	}
	var proven uint64
	for i := 0; i <= after; i++ {
		if c.samples[after].at.Sub(c.samples[i].at) >= c.lag {
			proven = c.samples[i].scn
		}
	}
	return proven
}

// alignedEnd is where a window from lo ends while the capture is behind: at
// the end of an archived log, the earliest of the last logs of the threads
// that end by limit, so that every log a window reads up to its end is not
// parsed again by the next one, LogMiner reading a log from its start. It
// uses limit when no log ends past half of the ordinary window [lo, hi].
func alignedEnd(logs []logFile, lo, hi, limit uint64) uint64 {
	last := map[uint64]uint64{}
	for _, l := range logs {
		if !l.Archived || l.Next == 0 || l.Next-1 > limit || l.Next-1 < lo {
			continue
		}
		last[l.Thread] = max(last[l.Thread], l.Next-1)
	}
	end := uint64(0)
	for _, next := range last {
		if end == 0 || next < end {
			end = next
		}
	}
	if end == 0 || end < lo+(hi-lo)/2 {
		return limit
	}
	return end
}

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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
)

// Sparse probes still mine every SCN in their range. These bounds limit how
// far a low-cost observation can speculate into unobserved redo.
const (
	maxSparseWindowSCNs = uint64(100000000)
	maxSparseWindowRows = uint64(10000)
)

// Window state is only a scheduling hint. It never supplies a resume position
// or changes the transaction journal or downstream checkpoint.
type windowState struct {
	Span uint64 `json:"span"`
	Fast int    `json:"fast"`
	// EmptyThrough/EmptyWindows retain their JSON names for old scheduling files;
	// they now describe contiguous low-cost windows, including sparse records.
	EmptyThrough    uint64 `json:"emptyThrough,omitempty"`
	EmptyWindows    int    `json:"emptyWindows,omitempty"`
	SparseSpan      uint64 `json:"sparseSpan,omitempty"`
	FailedFrom      uint64 `json:"failedFrom,omitempty"`
	FailedThrough   uint64 `json:"failedThrough,omitempty"`
	FailedLimit     uint64 `json:"failedLimit,omitempty"`
	RecoveryThrough uint64 `json:"recoveryThrough,omitempty"`
	RecoverySpan    uint64 `json:"recoverySpan,omitempty"`
	// Replayed records at/below this frontier are not new evidence that a
	// failed probe can grow. This is a cost hint, never a resume position.
	RecoveryFloor   uint64 `json:"recoveryFloor,omitempty"`
	MinimumFrom     uint64 `json:"minimumFrom,omitempty"`
	MinimumThrough  uint64 `json:"minimumThrough,omitempty"`
	MinimumTimeouts int    `json:"minimumTimeouts,omitempty"`
}

type windowController struct {
	windowState
	minimum, maximum uint64
	db               *bbolt.DB
}

var (
	windowBucket = []byte("window")
	windowKey    = []byte("state")
)

// Empty identity is for callers without a stable task identity; they get
// adaptive windows in memory. The app always supplies a source/task identity.
func openWindowController(dir, identity string, maximum uint64) (*windowController, error) {
	if maximum == 0 {
		maximum = 200000
	}
	w := &windowController{minimum: min(maximum, 10000), maximum: maximum}
	w.Span = min(maximum, 50000)
	if identity == "" {
		return w, nil
	}
	if dir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "locate capture window state directory; set --logminer-window-state-dir to a writable persistent directory")
		}
		dir = filepath.Join(cache, "ticdc", "logminer-windows")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create capture window state directory; set --logminer-window-state-dir to a writable persistent directory")
	}
	name := fmt.Sprintf("%x.db", sha256.Sum256([]byte(identity)))
	db, err := bbolt.Open(filepath.Join(dir, name), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open capture window state; check --logminer-window-state-dir is writable and not in use")
	}
	w.db = db
	err = db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(windowBucket)
		if err != nil {
			return err
		}
		if data := b.Get(windowKey); data != nil {
			return json.Unmarshal(data, &w.windowState)
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "load capture window state")
	}
	w.Span = max(w.minimum, min(w.Span, maximum))
	w.SparseSpan = min(w.SparseSpan, maxSparseWindowSCNs)
	w.EmptyWindows = max(0, min(w.EmptyWindows, 2))
	if w.FailedThrough != 0 {
		w.resetSparse()
		w.FailedLimit = max(w.minimum, min(w.FailedLimit, max(maximum, maxSparseWindowSCNs)))
		w.RecoverySpan = min(w.RecoverySpan, maxSparseWindowSCNs)
		w.Span = min(w.Span, w.FailedLimit)
	}
	return w, nil
}

func (w *windowController) close() {
	if w.db != nil {
		_ = w.db.Close()
	}
}

func (w *windowController) save() error {
	if w.db == nil {
		return nil
	}
	data, err := json.Marshal(w.windowState)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode capture window state")
	}
	if err := w.db.Update(func(tx *bbolt.Tx) error { return tx.Bucket(windowBucket).Put(windowKey, data) }); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "save capture window state")
	}
	return nil
}

// end gives the resource ceiling for the next window. Low-cost contiguous
// windows permit a larger, row-bounded probe. A failed range only relaxes its
// ceiling after complete local validation AND a durable ack past that range.
func (w *windowController) end(lo, safe, durableAck uint64) (uint64, error) {
	before := w.windowState
	if w.FailedThrough != 0 && w.RecoveryFloor == 0 {
		// Older scheduling files lack a failure frontier. Discard their
		// speculative growth and anchor recovery at the current durable ack.
		w.RecoveryFloor = max(w.FailedFrom, durableAck)
		w.FailedLimit = w.Span
		w.resetSparse()
		w.RecoveryThrough, w.RecoverySpan = 0, 0
	}
	// A commit at FailedThrough may be only one of several RAC commits at
	// that SCN. Both replay and the durable ack must have crossed the range.
	if w.FailedThrough != 0 && lo > max(w.FailedThrough, w.RecoveryFloor) && durableAck > max(w.FailedThrough, w.RecoveryFloor) {
		w.FailedFrom, w.FailedThrough, w.FailedLimit = 0, 0, 0
		w.RecoveryThrough, w.RecoverySpan = 0, 0
		w.RecoveryFloor = 0
		w.MinimumTimeouts, w.Fast = 0, 0
		w.MinimumFrom, w.MinimumThrough = 0, 0
	} else if w.RecoveryThrough != 0 && lo > w.RecoveryThrough && durableAck > w.RecoveryThrough {
		// RecoveryThrough is an older completed window, not the latest one:
		// an ack at its SCN could still cover only part of the RAC commits.
		w.FailedLimit = max(w.FailedLimit, w.RecoverySpan)
		w.RecoveryThrough, w.RecoverySpan = 0, 0
	}
	if before != w.windowState {
		if err := w.save(); err != nil {
			return 0, err
		}
	}
	span := w.Span
	if w.EmptyWindows >= 2 && lo > 0 && w.EmptyThrough == lo-1 {
		span = max(span, w.SparseSpan)
	}
	if w.FailedThrough != 0 {
		span = min(span, w.FailedLimit)
	}
	return lo + min(span-1, safe-lo), nil
}

// alignEnd lets a log boundary beyond the ordinary span use the learned
// resource ceiling. No suitable boundary means use that ceiling directly;
// otherwise one long archive would prevent sparse growth indefinitely.
// The final range is still listed and validated by mineWindow for every thread.
func (w *windowController) alignEnd(logs []logFile, lo, limit uint64) uint64 {
	ordinary := lo + min(w.Span-1, limit-lo)
	return alignedEnd(logs, lo, ordinary, limit)
}

func (w *windowController) resetSparse() {
	w.EmptyThrough, w.SparseSpan, w.EmptyWindows = 0, 0, 0
}

// windowCost includes setup, consumer flushes, journal writes and retained
// transaction records. No phase is assumed to be a fixed cost: even session
// setup and first-row time can increase with the amount of redo being read.
type windowCost struct {
	rows, transactions, retained uint64
	elapsed                      time.Duration
}

func (c windowCost) growth() uint64 {
	const budget = 90 * time.Second
	const recordBudget = maxSparseWindowRows / 2
	if c.elapsed <= 0 || c.elapsed > budget || c.retained >= recordBudget {
		return 0
	}
	return min(uint64(4), uint64(budget/max(time.Millisecond, c.elapsed)),
		(recordBudget-c.retained)/max(uint64(1), c.rows, c.transactions))
}

func (w *windowController) completed(lo, hi uint64, cost windowCost) error {
	before := w.windowState
	span := hi - lo + 1
	if growth := cost.growth(); growth > 0 && (w.FailedThrough == 0 || lo >= max(w.FailedFrom, w.RecoveryFloor)) {
		if lo == 0 || w.EmptyThrough != lo-1 {
			w.resetSparse()
			w.RecoveryThrough, w.RecoverySpan = 0, 0
		}
		w.EmptyThrough = hi
		w.EmptyWindows = min(2, w.EmptyWindows+1)
		if w.EmptyWindows == 2 {
			bounded := min(span, maxSparseWindowSCNs)
			w.SparseSpan = bounded + min(maxSparseWindowSCNs-bounded, bounded*(growth-1))
			if w.FailedThrough != 0 && w.RecoveryThrough == 0 && w.SparseSpan > w.FailedLimit {
				w.RecoveryThrough, w.RecoverySpan = hi, w.SparseSpan
			}
		}
	} else {
		w.resetSparse()
		w.RecoveryThrough, w.RecoverySpan = 0, 0
	}
	switch {
	case cost.elapsed > 90*time.Second:
		w.Span = max(w.minimum, min(w.Span, span)/2)
		w.Fast = 0
	case cost.elapsed < 30*time.Second && span >= w.Span/2 && w.FailedThrough == 0:
		w.Fast++
		if w.Fast >= 3 {
			w.Span += min(w.maximum-w.Span, max(uint64(1), w.Span/4))
			w.Fast = 0
		}
	default:
		w.Fast = 0
	}
	if before != w.windowState {
		return w.save()
	}
	return nil
}

// timedOut is persisted before handing the error to the normal checkpoint
// recovery path. At the floor, three failed reads require operator attention.
// A sparse probe's row budget uses the same reduction, always above the floor.
func (w *windowController) timedOut(lo, hi, observedThrough uint64) (bool, error) {
	w.resetSparse()
	w.RecoveryThrough, w.RecoverySpan = 0, 0
	// A failed fetch may already have returned or applied a prefix. Replaying
	// that prefix must not count as progress past this failure, even after a
	// restart backs up to an earlier redo boundary.
	w.RecoveryFloor = max(w.RecoveryFloor, lo, observedThrough)
	span := hi - lo + 1
	if span <= w.minimum {
		if hi < w.MinimumFrom || lo > w.MinimumThrough {
			w.MinimumTimeouts = 0
		}
		w.MinimumFrom, w.MinimumThrough = lo, hi
		w.MinimumTimeouts++
	} else {
		w.MinimumTimeouts = 0
	}
	w.Span = max(w.minimum, min(w.Span, span)/2)
	w.Fast = 0
	if w.FailedThrough == 0 {
		w.FailedFrom, w.FailedThrough = lo, hi
	} else {
		w.FailedFrom, w.FailedThrough = min(w.FailedFrom, lo), max(w.FailedThrough, hi)
	}
	w.FailedLimit = w.Span
	return w.MinimumTimeouts >= 3, w.save()
}

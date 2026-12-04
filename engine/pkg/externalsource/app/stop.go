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

package app

import (
	"context"
	"os"
	"runtime/pprof"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// StopGrace is how long a process may take to stop once its context is
// cancelled, by a stop signal or by the loss of its coordinator: a read the
// database does not end, as a query of a slow View whose driver does not see
// the cancellation, would keep it running, and a supervisor waiting for it.
var StopGrace = 45 * time.Second

// exitProcess ends the process; a test replaces it.
var exitProcess = os.Exit

// ExitIfStuck ends the process when what ended tells the end of has not
// ended StopGrace after ctx was cancelled: it writes the stacks of every
// goroutine to stderr first, which tell where it was held. The checkpoint
// the process persisted resumes it, as after a crash.
func ExitIfStuck(ctx context.Context, ended <-chan struct{}) {
	select {
	case <-ended:
		return
	case <-ctx.Done():
	}
	select {
	case <-ended:
		return
	case <-time.After(StopGrace):
	}
	log.Warn("cdc-source did not stop in time after it was asked to; it exits now, its stacks are on stderr, "+
		"and its checkpoint resumes it", zap.Duration("grace", StopGrace))
	_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 2)
	_ = log.Sync()
	exitProcess(1)
}

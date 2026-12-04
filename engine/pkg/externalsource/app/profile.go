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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strconv"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

// defaultGCPercent is the GOGC of an applier when the environment sets none.
// The local upkeep of large Views keeps much memory alive, and the default
// of 100 lets the heap grow to twice that before a collection: 50 keeps it
// at one and a half times, for some more collection work.
const defaultGCPercent = 50

// tuneGC sets defaultGCPercent unless GOGC is set.
func tuneGC() {
	if os.Getenv("GOGC") == "" {
		percent := defaultGCPercent
		// A finite Go memory budget already bounds heap growth. Keep ordinary
		// GC pacing to avoid trading throughput for unnecessarily small heaps.
		if debug.SetMemoryLimit(-1) < math.MaxInt64 {
			percent = 100
		}
		debug.SetGCPercent(percent)
	}
}

// profileDir is where an applier writes the profiles a signal asks for:
// beside its log file, else beside its mapping, as an isolated worker logs
// through its parent, else the temporary directory.
func profileDir(o *Options, logFile string) string {
	switch {
	case logFile != "":
		return filepath.Dir(logFile)
	case o.MappingFile != "":
		return filepath.Dir(o.MappingFile)
	}
	return os.TempDir()
}

// writeProfiles writes the heap and goroutine profiles of the process to dir
// as cdc-source-<pid>-<time>.heap.pprof and .goroutine.txt, after a
// collection, so that the heap profile shows the memory in use.
func writeProfiles(dir string) {
	runtime.GC()
	name := filepath.Join(dir, fmt.Sprintf("cdc-source-%d-%s", os.Getpid(), time.Now().Format("20060102-150405")))
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	write := func(path, profile string, debugLevel int) error {
		f, err := os.Create(path)
		if err != nil {
			return err
		}
		if err := pprof.Lookup(profile).WriteTo(f, debugLevel); err != nil {
			f.Close()
			return err
		}
		return f.Close()
	}
	if err := write(name+".heap.pprof", "heap", 0); err != nil {
		log.Warn("external source cannot write its heap profile", zap.String("dir", dir), zap.Error(err))
		return
	}
	if err := write(name+".goroutine.txt", "goroutine", 2); err != nil {
		log.Warn("external source cannot write its goroutine profile", zap.String("dir", dir), zap.Error(err))
		return
	}
	log.Info("external source wrote its profiles", zap.String("path", name),
		zap.String("heapInUse", strconv.FormatUint(mem.HeapInuse>>20, 10)+"MiB"),
		zap.String("heapSys", strconv.FormatUint(mem.HeapSys>>20, 10)+"MiB"),
		zap.String("released", strconv.FormatUint(mem.HeapReleased>>20, 10)+"MiB"),
		zap.Int("gcPercent", currentGCPercent()))
}

// currentGCPercent reads the GOGC in effect.
func currentGCPercent() int {
	percent := debug.SetGCPercent(-1)
	debug.SetGCPercent(percent)
	return percent
}

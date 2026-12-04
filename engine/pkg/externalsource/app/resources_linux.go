// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
package app

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

func processResourceUsage() (*uint64, *float64) {
	var rss *uint64
	if data, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(data))
		if len(fields) > 1 {
			if pages, e := strconv.ParseUint(fields[1], 10, 64); e == nil {
				bytes := pages * uint64(os.Getpagesize())
				rss = &bytes
			}
		}
	}
	var cpu *float64
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		seconds := float64(usage.Utime.Sec+usage.Stime.Sec) + float64(usage.Utime.Usec+usage.Stime.Usec)/1e6
		cpu = &seconds
	}
	return rss, cpu
}

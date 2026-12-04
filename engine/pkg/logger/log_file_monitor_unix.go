// Copyright 2026 PingCAP, Inc.
// Modifications Copyright 2026 TenSafe, Inc.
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

//go:build !windows

package logger

import "syscall"

func collectDiskTotalUsedBytes(path string) (totalBytes, usedBytes uint64) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0
	}
	totalBytes = uint64(st.Blocks) * uint64(st.Bsize)
	freeBytes := uint64(st.Bfree) * uint64(st.Bsize)
	usedBytes = totalBytes - freeBytes
	return totalBytes, usedBytes
}

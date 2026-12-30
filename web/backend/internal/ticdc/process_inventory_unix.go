//go:build !windows

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

func sourceProcessInventory() ([]sourceProcess, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "ps", "-axww", "-o", "pid=,args=").Output()
	if err != nil {
		return nil, errors.New("process inventory unavailable")
	}
	var out []sourceProcess
	self := false
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		index := strings.IndexAny(line, " \t")
		if index <= 0 {
			continue
		}
		pid, err := strconv.Atoi(line[:index])
		if err == nil {
			out = append(out, sourceProcess{pid: pid, command: strings.TrimSpace(line[index:])})
			self = self || pid == os.Getpid()
		}
	}
	// An empty/truncated response without even the calling process is not
	// evidence of an empty process table.
	if !self {
		return nil, errors.New("incomplete process inventory")
	}
	return out, nil
}

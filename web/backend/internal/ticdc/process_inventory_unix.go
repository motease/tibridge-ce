//go:build !windows

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"errors"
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
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		index := strings.IndexAny(line, " \t")
		if index <= 0 {
			continue
		}
		pid, err := strconv.Atoi(line[:index])
		if err == nil {
			out = append(out, sourceProcess{pid: pid, command: strings.TrimSpace(line[index:])})
		}
	}
	return out, nil
}

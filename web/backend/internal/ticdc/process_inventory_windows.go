//go:build windows

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"time"
)

func sourceProcessInventory() ([]sourceProcess, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// No task data or credentials are interpolated into this fixed command.
	data, err := exec.CommandContext(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
		"ConvertTo-Json -Compress -InputObject @(Get-CimInstance Win32_Process | Where-Object { $_.CommandLine } | Select-Object ProcessId,CommandLine)").Output()
	if err != nil {
		return nil, errors.New("process inventory unavailable")
	}
	var rows []struct {
		PID     int    `json:"ProcessId"`
		Command string `json:"CommandLine"`
	}
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, errors.New("invalid process inventory")
	}
	var out []sourceProcess
	for _, row := range rows {
		out = append(out, sourceProcess{pid: row.PID, command: row.Command})
	}
	return out, nil
}

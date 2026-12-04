// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"os/exec"
	"strings"
	"time"
)

type RuntimeInfo struct {
	TiCDCVersion   string `json:"ticdc_version"`
	TiCDCRevision  string `json:"ticdc_revision,omitempty"`
	TiCDCError     string `json:"ticdc_error,omitempty"`
	SourceVersion  string `json:"source_version,omitempty"`
	SourceRevision string `json:"source_revision,omitempty"`
	SourceError    string `json:"source_error,omitempty"`

	Timezone   string `json:"timezone"`
	UTCOffset  string `json:"utc_offset"`
	ServerTime string `json:"server_time"`
}

func (c *Controller) RuntimeInfo(ctx context.Context) RuntimeInfo {
	now := time.Now()
	out := RuntimeInfo{Timezone: now.Location().String(), UTCOffset: now.Format("-07:00"), ServerTime: now.Format(time.RFC3339)}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, c.runner.cdc, "version").Output()
	if err != nil {
		out.TiCDCError = "暂时无法读取同步程序版本"
	}
	// Return version fields only, never command output containing install paths.
	for _, line := range strings.Split(string(output), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		if value == "None" || value == "unknown" {
			continue
		}
		switch strings.TrimSpace(key) {
		case "Release Version", "ReleaseVersion":
			out.TiCDCVersion = value
		case "Git Commit Hash", "GitCommitHash":
			out.TiCDCRevision = value
		}
	}
	if out.TiCDCVersion == "" && out.TiCDCError == "" {
		out.TiCDCError = "同步程序未提供版本号"
	}
	if source, sourceErr := sourceExecutable(c.runner.cdc); sourceErr == nil {
		version, versionErr := exec.CommandContext(ctx, source, "version").Output()
		if versionErr != nil {
			out.SourceError = "暂时无法读取外部源同步引擎版本"

		} else {
			for _, line := range strings.Split(string(version), "\n") {
				key, value, ok := strings.Cut(line, ":")
				value = strings.TrimSpace(value)
				if !ok || value == "None" || value == "unknown" {
					continue
				}
				switch strings.TrimSpace(key) {
				case "Release Version", "ReleaseVersion":
					out.SourceVersion = value
				case "Git Commit Hash", "GitCommitHash":
					out.SourceRevision = value

				}
			}
			if out.SourceVersion == "" && out.SourceRevision == "" {
				out.SourceError = "外部源同步引擎未提供版本号"
			}
		}
	} else {
		out.SourceError = "未找到外部源同步引擎"

	}
	return out
}

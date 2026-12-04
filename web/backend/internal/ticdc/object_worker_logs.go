// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"regexp"
	"strconv"
	"strings"
)

var objectWorkerPayload = regexp.MustCompile(`\[workerLog=("(?:\\.|[^"\\])*")\]`)
var objectWorkerCohort = regexp.MustCompile(`\[cohort="?([a-z0-9]+)"?\]`)

func unwrapObjectWorkerLog(line string) (string, string) {
	if !strings.Contains(line, "external source object worker log") {
		return line, ""
	}
	match := objectWorkerPayload.FindStringSubmatch(line)
	cohort := objectWorkerCohort.FindStringSubmatch(line)
	if len(match) != 2 || len(cohort) != 2 {
		return line, ""
	}
	inner, err := strconv.Unquote(match[1])
	if err != nil {
		return line, ""
	}
	return inner, cohort[1]
}

func normalizedSyncLogLines(text string) []string {
	lines := strings.Split(text, "\n")
	for i := range lines {
		lines[i], _ = unwrapObjectWorkerLog(lines[i])
	}
	return lines
}

type objectWorkerCounters struct {
	Started      bool  `json:"started"`
	Closed       bool  `json:"closed"`
	LastSnapshot int64 `json:"last_snapshot"`
	LastChange   int64 `json:"last_change"`
}

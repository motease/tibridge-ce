// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"regexp"
	"strconv"
)

type compareRuntimeProgress struct {
	Phase       string `json:"phase"`
	TablesDone  int    `json:"tables_done"`
	Tables      int    `json:"tables"`
	ChunksDone  int    `json:"chunks_done"`
	Chunks      int    `json:"chunks"`
	SourceRows  int64  `json:"source_rows"`
	TargetRows  int64  `json:"target_rows"`
	WrittenRows int64  `json:"written_rows"`
	DeletedRows int64  `json:"deleted_rows"`
}

var compareProgressPattern = regexp.MustCompile(`\bprogress phase=([a-z-]+) tables=(\d+)/(\d+) chunks=(\d+)/(\d+) source-rows=(\d+) target-rows=(\d+) written=(\d+) deleted=(\d+)`)

func latestCompareRuntimeProgress(text string) *compareRuntimeProgress {
	matches := compareProgressPattern.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	m := matches[len(matches)-1]
	intValue := func(index int) int {
		value, _ := strconv.Atoi(m[index])
		return value
	}
	int64Value := func(index int) int64 {
		value, _ := strconv.ParseInt(m[index], 10, 64)
		return value
	}
	return &compareRuntimeProgress{
		Phase: m[1], TablesDone: intValue(2), Tables: intValue(3),
		ChunksDone: intValue(4), Chunks: intValue(5),
		SourceRows: int64Value(6), TargetRows: int64Value(7),
		WrittenRows: int64Value(8), DeletedRows: int64Value(9),
	}
}

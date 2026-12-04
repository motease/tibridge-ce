// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type RowErrorReport struct {
	Count   uint64            `json:"count"`
	Sources map[string]uint64 `json:"sources"`
	Rows    []json.RawMessage `json:"rows"`
}

func (c *Controller) TaskRowErrors(id string) (RowErrorReport, error) {
	result := RowErrorReport{Sources: map[string]uint64{}, Rows: []json.RawMessage{}}
	if _, ok := c.store.get(id); !ok {
		return result, os.ErrNotExist
	}
	root := c.store.path(id, "row-errors")
	dirs, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	secrets := taskSecrets(c.store, id)
	for _, dir := range dirs {
		if !dir.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, dir.Name(), "summary.json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return result, err
		}
		var summary RowErrorReport
		if err = json.Unmarshal(data, &summary); err != nil {
			return result, err
		}
		result.Count += summary.Count
		for source, count := range summary.Sources {
			result.Sources[source] += count
		}
		// Diagnostics are bounded; the original journal is included in log export.
		paths, _ := filepath.Glob(filepath.Join(root, dir.Name(), "rows-*.jsonl"))
		sort.Strings(paths)
		if len(paths) > 1 {
			paths = paths[len(paths)-1:]
		}
		paths = append(paths, filepath.Join(root, dir.Name(), "rows.jsonl"))
		for _, path := range paths {
			text, err := tail(path, 128<<10)
			if err != nil && !os.IsNotExist(err) {
				return result, err
			}
			lines := strings.Split(text, "\n")
			for _, line := range lines[max(0, len(lines)-21):] {
				line = RedactPublicText(line, secrets...)
				if json.Valid([]byte(line)) {
					result.Rows = append(result.Rows, json.RawMessage(line))
				}
			}
		}
	}
	at := func(raw json.RawMessage) string {
		var row struct {
			At string `json:"at"`
		}
		_ = json.Unmarshal(raw, &row)
		return row.At
	}
	sort.SliceStable(result.Rows, func(i, j int) bool { return at(result.Rows[i]) > at(result.Rows[j]) })
	if len(result.Rows) > 20 {
		result.Rows = result.Rows[:20]
	}
	return result, nil
}

func rowErrorFinding(report RowErrorReport) LogFinding {
	return LogFinding{Kind: "view", Severity: "warning", Code: "row_quarantined", Count: int(report.Count),
		Message: fmt.Sprintf("累计 %d 条异常或覆盖记录需核对，同批正常数据继续同步", report.Count),
		Advice:  "查看异常数据和 SQL 明细；同键覆盖表示保留最后一行，不代表写入失败。需要全部明细时核对结果键；空键修复后执行校验与补齐。历史异常记录已独立持久化，不代表当前仍存在差异或已经修复；含空键的视图刷新暂缓删除判断。"}
}

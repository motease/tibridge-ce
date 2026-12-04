// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bytes"
	"encoding/json"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const debugLogTailBytes int64 = 4 << 20

var debugLogField = regexp.MustCompile(`\[debugEvent=("(?:\\.|[^"])*")\]`)

type DebugLogEvent struct {
	Time     string         `json:"time"`
	PID      int            `json:"pid"`
	Revision uint64         `json:"revision"`
	Category string         `json:"category"`
	Event    string         `json:"event"`
	Kind     string         `json:"kind"`
	Details  map[string]any `json:"details"`
}
type DebugQuery struct {
	ID            string         `json:"id"`
	Time          string         `json:"time"`
	Kind          string         `json:"kind"`
	SQL           string         `json:"sql"`
	Binds         string         `json:"binds"`
	SQLComplete   bool           `json:"sql_complete"`
	BindsComplete bool           `json:"binds_complete"`
	RenderedSQL   string         `json:"rendered_sql,omitempty"`
	SQLRenderNote string         `json:"sql_render_note,omitempty"`
	Started       map[string]any `json:"started,omitempty"`
	Finished      map[string]any `json:"finished,omitempty"`
}
type DebugLogReport struct {
	Events         []DebugLogEvent `json:"events"`
	Queries        []DebugQuery    `json:"queries"`
	ReadLimitBytes int64           `json:"read_limit_bytes"`
	Partial        bool            `json:"partial"`
}
type debugTextParts struct {
	total    int
	parts    map[int]string
	conflict bool
}

func (p *debugTextParts) add(n, total int, text string) {
	if n < 1 || total < 1 || n > total || total > 65536 {
		p.conflict = true
		return
	}
	if p.total != 0 && p.total != total {
		p.conflict = true
		return
	}
	p.total = total
	if p.parts == nil {
		p.parts = map[int]string{}
	}
	if previous, ok := p.parts[n]; ok && previous != text {
		p.conflict = true
	}
	p.parts[n] = text
}
func (p *debugTextParts) join() (string, bool) {
	var b strings.Builder
	indexes := make([]int, 0, len(p.parts))
	for n := range p.parts {
		indexes = append(indexes, n)
	}
	sort.Ints(indexes)
	next := 1
	for _, n := range indexes {
		if n != next {
			b.WriteString("\n[missing log part]\n")
		}
		b.WriteString(p.parts[n])
		next = n + 1
	}
	if next <= p.total {
		b.WriteString("\n[missing log part]\n")
	}
	return b.String(), p.total > 0 && !p.conflict && len(p.parts) == p.total
}

func (c *Controller) DebugLogs(id string) (DebugLogReport, error) {
	task, ok := c.store.get(id)
	if !ok {
		return DebugLogReport{}, os.ErrNotExist
	}
	logs := map[string]string{}
	partial := false
	for _, kind := range kinds(task) {
		path := c.store.path(id, kind+".log")
		if info, err := os.Stat(path); err == nil && info.Size() > debugLogTailBytes {
			partial = true
		}
		value, err := tail(path, debugLogTailBytes)
		if err != nil && !os.IsNotExist(err) {
			return DebugLogReport{}, err
		}
		logs[kind] = c.redactTaskSecrets(id, value)
	}
	report := parseDebugLogs(logs)
	if task.Engine == "oracle" {
		for i := range report.Queries {
			report.Queries[i].RenderedSQL, report.Queries[i].SQLRenderNote = renderOracleDebugSQL(report.Queries[i])
		}
	}
	report.Partial = report.Partial || partial
	return report, nil
}

func parseDebugLogs(logs map[string]string) DebugLogReport {
	report := DebugLogReport{Events: []DebugLogEvent{}, Queries: []DebugQuery{}, ReadLimitBytes: debugLogTailBytes}
	type queryState struct {
		query      DebugQuery
		sql, binds debugTextParts
	}
	queries := map[string]*queryState{}
	for kind, text := range logs {
		for _, line := range strings.Split(text, "\n") {
			match := debugLogField.FindStringSubmatch(line)
			if len(match) != 2 {
				continue
			}
			raw, err := strconv.Unquote(match[1])
			if err != nil {
				continue
			}
			var event DebugLogEvent
			decoder := json.NewDecoder(bytes.NewBufferString(raw))
			decoder.UseNumber()
			if decoder.Decode(&event) != nil || event.Category == "" {
				continue
			}
			event.Kind = kind
			event.Details = debugExactNumbers(event.Details).(map[string]any)
			if event.Category != "sql" {
				report.Events = append(report.Events, event)
				continue
			}
			id, _ := event.Details["queryID"].(string)
			if id == "" {
				continue
			}
			key := kind + "/" + id
			state := queries[key]
			if state == nil {
				state = &queryState{query: DebugQuery{ID: id, Time: event.Time, Kind: kind}}
				queries[key] = state
			}
			switch event.Event {
			case "query started":
				state.query.Started = event.Details
			case "query finished":
				state.query.Finished = event.Details
			case "query text":
				n := debugPartNumber(event.Details["part"])
				total := debugPartNumber(event.Details["parts"])
				value, _ := event.Details["text"].(string)
				if event.Details["content"] == "sql" {
					state.sql.add(int(n), int(total), value)
				} else if event.Details["content"] == "binds" {
					state.binds.add(int(n), int(total), value)
				}
			}
		}
	}
	for _, state := range queries {
		state.query.SQL, state.query.SQLComplete = state.sql.join()
		state.query.Binds, state.query.BindsComplete = state.binds.join()
		report.Queries = append(report.Queries, state.query)
	}
	sort.Slice(report.Queries, func(i, j int) bool { return report.Queries[i].Time > report.Queries[j].Time })
	sort.Slice(report.Events, func(i, j int) bool { return report.Events[i].Time > report.Events[j].Time })
	if len(report.Queries) > 200 {
		report.Queries = report.Queries[:200]
		report.Partial = true
	}
	if len(report.Events) > 500 {
		report.Events = report.Events[:500]
		report.Partial = true
	}
	return report
}

// Preserve large Oracle SCNs and checkpoint sequences when JSON reaches a
// browser: JavaScript numbers cannot represent every integer beyond 2^53.
func debugExactNumbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if !strings.ContainsAny(v.String(), ".eE") {
			n, err := strconv.ParseInt(v.String(), 10, 64)
			if err != nil || n > 9007199254740991 || n < -9007199254740991 {
				return v.String()
			}
		}
	case map[string]any:
		for key, item := range v {
			v[key] = debugExactNumbers(item)
		}
	case []any:
		for i, item := range v {
			v[i] = debugExactNumbers(item)
		}
	}
	return value
}
func debugPartNumber(value any) int {
	n, ok := value.(json.Number)
	if !ok {
		return 0
	}
	v, err := n.Int64()
	if err != nil || v < 1 || v > 65536 {
		return 0
	}
	return int(v)
}

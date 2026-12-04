// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package externalsource

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/pingcap/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// DebugPolicy is opt in, scoped to this task, and remains comparable so a
// policy update is checked and published as one immutable value.
type DebugPolicy struct {
	Enabled     bool `json:"enabled"`
	SQL         bool `json:"sql"`
	BindValues  bool `json:"bind_values"`
	QueryTiming bool `json:"query_timing"`
	ViewRefresh bool `json:"view_refresh"`
	LogMiner    bool `json:"logminer"`
	Checkpoint  bool `json:"checkpoint"`
	SelfHeal    bool `json:"self_heal"`
}

func (d DebugPolicy) Allows(category string) bool {
	if !d.Enabled {
		return false
	}
	switch category {
	case "sql":
		return d.SQL || d.BindValues || d.QueryTiming
	case "view":
		return d.ViewRefresh
	case "logminer":
		return d.LogMiner
	case "checkpoint":
		return d.Checkpoint
	case "selfheal":
		return d.SelfHeal
	}
	return false
}

func (p *RuntimePolicies) DebugEnabled(category string) bool {
	return p != nil && p.Current().Policy.Debug.Allows(category)
}

// DebugLog uses the existing log sink and rotation at DEBUG level, without
// lowering the process-wide level or enabling unrelated library diagnostics.
// Only explicitly selected task categories bypass the ordinary level filter.
func (p *RuntimePolicies) DebugLog(category, event string, details map[string]any) {
	if p == nil {
		return
	}
	current := p.Current()
	if !current.Policy.Debug.Allows(category) {
		return
	}
	now := time.Now()
	raw, err := json.Marshal(struct {
		Time     string         `json:"time"`
		PID      int            `json:"pid"`
		Revision uint64         `json:"revision"`
		Category string         `json:"category"`
		Event    string         `json:"event"`
		Details  map[string]any `json:"details"`
	}{now.UTC().Format(time.RFC3339Nano), os.Getpid(), current.Revision, category, event, details})
	if err != nil {
		return
	}
	_ = log.L().Core().Write(zapcore.Entry{Time: now, Level: zap.DebugLevel, Message: "external source task diagnostic"}, []zap.Field{zap.String("debugEvent", string(raw))})
}

type debugContextKey struct{}

// WithDebugContext carries immutable object/round metadata to source queries.
func WithDebugContext(ctx context.Context, details map[string]any) context.Context {
	copy := DebugContext(ctx)
	for k, v := range details {
		copy[k] = v
	}
	return context.WithValue(ctx, debugContextKey{}, copy)
}

func DebugContext(ctx context.Context) map[string]any {
	out := map[string]any{}
	if values, ok := ctx.Value(debugContextKey{}).(map[string]any); ok {
		for k, v := range values {
			out[k] = v
		}
	}
	return out
}

var (
	debugQuerySequence atomic.Uint64
	debugProcessID     = strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
)

func NewDebugQueryID() string {
	return debugProcessID + "/" + strconv.FormatUint(debugQuerySequence.Add(1), 10)
}

// DebugText emits every byte as bounded UTF-8 records. Each part is identified
// explicitly, so a truncated log tail cannot be mistaken for complete SQL.
func (p *RuntimePolicies) DebugText(queryID, content, value string) {
	if !p.DebugEnabled("sql") {
		return
	}
	const chunkSize = 16 << 10
	chunks := make([]string, 0, 1+len(value)/chunkSize)
	for len(value) > 0 {
		n := min(len(value), chunkSize)
		for n < len(value) && !utf8.RuneStart(value[n]) {
			n--
		}
		if n == 0 {
			n = min(len(value), chunkSize)
		}
		chunks = append(chunks, value[:n])
		value = value[n:]
	}
	if len(chunks) == 0 {
		chunks = append(chunks, "")
	}
	for i, chunk := range chunks {
		if p == nil {
			return
		}
		d := p.Current().Policy.Debug
		if !d.Enabled || content == "sql" && !d.SQL || content == "binds" && !d.BindValues {
			return
		}
		p.DebugLog("sql", "query text", map[string]any{"queryID": queryID, "content": content, "part": i + 1, "parts": len(chunks), "text": chunk})
	}
}

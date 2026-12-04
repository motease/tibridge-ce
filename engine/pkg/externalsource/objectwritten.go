// Copyright 2026 TenSafe, Inc.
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

package externalsource

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// objectWritten counts the rows the sink wrote per target table, snapshot
// rows apart from changes. The management page reads the totals of each
// object from the applier progress line, which the process-level counters do
// not split. One pair per target table: entries are made as rows are
// flushed, so the counts keep the semantics of ApplyStats.Written.
type objectWritten struct {
	mu sync.Mutex
	m  map[string]*objectPair
}

// objectPair holds the snapshot and change rows written to one target table.
type objectPair struct {
	snapshot atomic.Uint64
	change   atomic.Uint64
}

func newObjectWritten() *objectWritten {
	return &objectWritten{m: map[string]*objectPair{}}
}

func (o *objectWritten) add(schema, table string, rows uint64, snapshot bool) {
	if schema == "" || table == "" || rows == 0 {
		return
	}
	key := schema + "." + table
	o.mu.Lock()
	p := o.m[key]
	if p == nil {
		p = &objectPair{}
		o.m[key] = p
	}
	o.mu.Unlock()
	if snapshot {
		p.snapshot.Add(rows)
	} else {
		p.change.Add(rows)
	}
}

// json renders the cumulative totals, `{"schema.table":{"s":N,"c":M},...}`,
// empty when nothing was written. The management page parses it.
func (o *objectWritten) json() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(o.m))
	for k := range o.m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		p := o.m[k]
		fmt.Fprintf(&b, "%q:{\"s\":%d,\"c\":%d}", k, p.snapshot.Load(), p.change.Load())
	}
	b.WriteByte('}')
	return b.String()
}

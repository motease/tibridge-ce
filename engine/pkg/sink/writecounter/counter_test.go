// Copyright 2026 TenSafe, Inc.

package writecounter

import (
	"reflect"
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
)

func TestStatementsGroupCommittedCountsByObject(t *testing.T) {
	newEvent := func(table string, rows int32, snapshot bool) *event.DMLEvent {
		return &event.DMLEvent{
			TableInfo:     &common.TableInfo{TableName: common.TableName{Schema: "replica", Table: table}},
			Length:        rows,
			CommitCounter: &event.CommitCounter{Schema: "tidb_cdc", Applier: "task_table", Snapshot: snapshot},
		}
	}
	events := []*event.DMLEvent{newEvent("b", 2, true), newEvent("a", 7, true), newEvent("a", 3, false), newEvent("a", 5, false), {Length: 99}}
	for _, mysql := range []bool{true, false} {
		got := Statements(events, mysql, 2)
		applier := "task_table"
		if mysql {
			applier = writerPrefix(applier) + "2"
			other := Statements(events, mysql, 3)
			if got[0].Args[0] == other[0].Args[0] {
				t.Fatal("independent writers share a counter row")
			}
		}
		if len(got) != 2 || !reflect.DeepEqual(got[0].Args, []any{applier, "replica", "a", int64(7), int64(8)}) ||
			!reflect.DeepEqual(got[1].Args, []any{applier, "replica", "b", int64(2), int64(0)}) {
			t.Fatalf("unexpected statements: %+v", got)
		}
		if !strings.Contains(got[0].SQL, "external_source_write_counters") {
			t.Fatalf("unexpected metadata SQL: %s", got[0].SQL)
		}
	}
}

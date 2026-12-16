// SPDX-License-Identifier: Apache-2.0
package app

import (
	"context"
	"strings"
	"testing"
)

func TestOrderedRejectsUnsafeOptionsBeforeSetup(t *testing.T) {
	cases := map[string]func(*Options){
		"truncate":   func(o *Options) { o.SnapshotMode = SnapshotTruncate },
		"splitRows":  func(o *Options) { o.TxnSplitRows = 1 },
		"splitBytes": func(o *Options) { o.TxnSplitBytes = 1 },
		"follow":     func(o *Options) { o.SchemaRecovery = schemaRecoveryFollow },
		"source":     func(o *Options) { o.Source = SourceMySQL },
	}
	for name, invalid := range cases {
		t.Run(name, func(t *testing.T) {
			o := &Options{Source: SourcePostgres, SnapshotMode: SnapshotAuto}
			o.Postgres.OrderedCommit = true
			invalid(o)
			err := Run(context.Background(), o, nil)
			if err == nil || !strings.Contains(err.Error(), "ordered commit requires") {
				t.Fatalf("expected ordered rejection before setup, got %v", err)
			}
		})
	}
}

// Copyright 2026 TenSafe, Inc.
// TenSafe extracted these adapter options for TiBridge Community Edition.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package app

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// A source adapter supplies a driver-specific capture while the common
// pipeline owns target transactions, checkpoints and restart processing.
type sourceAdapter struct {
	complete func(*Options) error
	prepare  func(context.Context, *Options, *sql.DB, *externalsource.MappingConfig, *externalsource.Router,
		externalsource.TargetCheckpointStore, Extension) (runCapture, *Capture, func(), error)
	retryFatal          func() func(error) (retry, handled bool)
	prepareTargetTables func(context.Context, *Options, *sql.DB, *externalsource.MappingConfig, *externalsource.Router, Extension) error
}

type runCapture func(context.Context, externalsource.Checkpoint, externalsource.TxnSink) error

// Only adapters compiled into the current edition register during init.
var sourceAdapters = make(map[string]sourceAdapter)

// CacheOptions locate an InterSystems Caché instance: the data namespace of
// the tables and the adapter namespace that holds CDC.Journal.Export and
// CDC.Journal.Remote.
type CacheOptions struct {
	Address          string
	User             string
	PasswordFile     string
	Namespace        string
	AdapterNamespace string
	ConnectTimeout   time.Duration
	OperationTimeout time.Duration
	TLS              bool

	SnapshotBatchRows int
	SnapshotAddress   string
	SnapshotID        string
	MaxScanRecords    uint64
	PollInterval      time.Duration
	// ViewInterval is the pause between View refreshes (view-refresh).
	ViewInterval time.Duration
}

// YashanOptions locate YashanDB and its server-side YStream capture.
type YashanOptions struct {
	Address           string
	User              string
	PasswordFile      string
	ServerName        string
	StartSCN          uint64
	LoginTimeout      time.Duration
	SnapshotBatchRows int
	MaxTxnRows        int
	MaxLOBBytes       int
	LOBTxnMaxBytes    int64
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const (
	readOnlyRuntimeInterval     = 30 * time.Second
	readOnlyRuntimeTimeout      = 5 * time.Second
	readOnlyRuntimeVariablesSQL = `SHOW GLOBAL VARIABLES WHERE Variable_name IN (
 'server_uuid','version','gtid_mode','log_bin','binlog_format','binlog_row_image',
 'binlog_row_metadata','binlog_row_value_options',` + readOnlySourceVariables + `)`
)

// These are observations of current settings, not an atomic topology lease.
// All statements use one UUID-checked physical SQL connection. The actual dump
// connection independently verifies the same UUID; direct-instance routing and
// stable configuration remain deployment prerequisites.
func inspectReadOnlyRuntime(ctx context.Context, db *sql.DB, server string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	defer conn.Close()
	rows, err := readOnlyStatus(ctx, conn, readOnlyRuntimeVariablesSQL)
	if err != nil {
		return err
	}
	p := &readOnlySourceProfile{variables: make(map[string]string)}
	for _, row := range rows {
		name, value := strings.ToLower(row["Variable_name"]), row["Value"]
		if _, exists := p.variables[name]; exists {
			return errUnsupported("runtime prerequisite probe returned a duplicate variable")
		}
		p.variables[name] = value
	}
	if err := checkCheckpointServer(server, p.variables["server_uuid"]); err != nil {
		return err
	}
	p.server = &Server{UUID: p.variables["server_uuid"], Version: p.variables["version"], GTIDMode: p.variables["gtid_mode"]}
	if p.variables["log_bin"] != "ON" && p.variables["log_bin"] != "OFF" {
		return errUnsupported("runtime prerequisite probe cannot determine log_bin")
	}
	logBin := 0
	if p.variables["log_bin"] == "ON" {
		logBin = 1
	}
	if _, present := p.variables["binlog_row_value_options"]; !present {
		return errUnsupported("runtime prerequisite probe lacks binlog_row_value_options")
	}
	if err := validateBinlogSettings(logBin, p.variables["binlog_format"], p.variables["binlog_row_image"], p.variables["binlog_row_metadata"], p.variables["binlog_row_value_options"]); err != nil {
		return err
	}
	status, err := readOnlyStatus(ctx, conn, "SHOW MASTER STATUS")
	if err != nil {
		return err
	}
	if err := validateReadOnlyBinlogStatus(status); err != nil {
		return err
	}
	p.channels, err = readOnlyStatus(ctx, conn, "SHOW REPLICA STATUS")
	if err != nil {
		return err
	}
	return p.validate()
}

type readOnlyRuntime struct {
	db      *sql.DB
	server  string
	timeout time.Duration
	// A token serializes snapshot, capture and actual spool delivery probes;
	// waiting for another probe remains cancelable. Failure is task-local and
	// sticky: a later restored setting cannot resume this owner automatically.
	gate    chan struct{}
	next    time.Time
	failure error
}

func newReadOnlyRuntime(cfg Config) *readOnlyRuntime {
	r := &readOnlyRuntime{db: cfg.DB, server: cfg.ServerUUID, timeout: readOnlyRuntimeTimeout, gate: make(chan struct{}, 1)}
	if cfg.ProofTimeout > 0 && cfg.ProofTimeout < r.timeout {
		r.timeout = cfg.ProofTimeout
	}
	r.gate <- struct{}{}
	return r
}

func (r *readOnlyRuntime) check(parent context.Context, force bool) (time.Time, error) {
	ctx, cancel := context.WithTimeout(parent, r.timeout)
	defer cancel()
	select {
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	case <-r.gate:
	}
	defer func() { r.gate <- struct{}{} }()
	if err := ctx.Err(); err != nil {
		return r.next, err
	}
	if r.failure != nil {
		return r.next, r.failure
	}
	if !force && time.Now().Before(r.next) {
		return r.next, nil
	}
	r.failure = ClassifyError(inspectReadOnlyRuntime(ctx, r.db, r.server))
	r.next = time.Now().Add(readOnlyRuntimeInterval)
	return r.next, r.failure
}

// Only the internal read-only GTID owners install the guard. The legacy
// snapshot/file-position path keeps its existing admission and SQL behavior.
func prepareReadOnlyRuntime(cfg *Config, f *flow) *readOnlyRuntime {
	if cfg.gtidSeed == nil && cfg.readOnlyPoint == nil {
		return nil
	}
	if cfg.readOnlyRuntime == nil {
		cfg.readOnlyRuntime = newReadOnlyRuntime(*cfg)
	}
	f.sink = &readOnlyRuntimeSink{runtime: cfg.readOnlyRuntime, sink: f.sink}
	return cfg.readOnlyRuntime
}

// flow calls Apply only after waiting for downstream capacity. Probe at that
// actual boundary rather than before the potentially long backpressure wait.
type readOnlyRuntimeSink struct {
	runtime *readOnlyRuntime
	sink    externalsource.TxnSink
}

func (s *readOnlyRuntimeSink) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if _, err := s.runtime.check(ctx, false); err != nil {
		return false, err
	}
	return s.sink.Apply(ctx, txn)
}
func (s *readOnlyRuntimeSink) Watermark() externalsource.Checkpoint { return s.sink.Watermark() }

// Initial capture first queues events; their later durable callback needs the
// same due check even when the queue already contains complete transactions.
func wrapReadOnlyApply(runtime *readOnlyRuntime, apply ReadOnlyGTIDApply) ReadOnlyGTIDApply {
	return func(ctx context.Context, txn *externalsource.Txn, before, after string) error {
		if _, err := runtime.check(ctx, false); err != nil {
			return err
		}
		return apply(ctx, txn, before, after)
	}
}

// Preserve the dump's cumulative event-wait budget across metadata polls. SQL
// probes and target work are outside this wait; only an actual event resets it.
func readOnlyRuntimeEvent(ctx context.Context, streamer BinlogEventReader, remaining *time.Duration, silence time.Duration) (*replication.BinlogEvent, error) {
	started := time.Now()
	event, err := streamer.GetEvent(ctx)
	if err == nil {
		*remaining = silence
	} else {
		*remaining -= time.Since(started)
	}
	return event, err
}

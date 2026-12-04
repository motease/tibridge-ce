// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
)

// MySQLReadOnlyClockProjection is optional. Identity must additionally bind the
// immutable clock evaluation environment and every transitive clock dependency.
// Sampling reads the admitted source only; refresh uses the supplied owner tx.
// RefreshClock never commits and retains no mutable clock state itself.
type MySQLReadOnlyClockProjection interface {
	MySQLReadOnlyProjection
	ClockInterval() time.Duration
	SourceUUID() string
	SampleClock(context.Context) (string, error)
	RefreshClock(context.Context, *sql.Tx, string) error
}

const mysqlReadOnlyClockStateLimit = 4 << 10

type mysqlReadOnlyClockState struct {
	Version          int
	InitialTimestamp string
	Timestamp        string
	Revision         uint64
	CheckpointHash   string
}

func (t *MySQLReadOnlyTask) prepareClockProjection() error {
	p, ok := t.cfg.Projection.(MySQLReadOnlyClockProjection)
	if !ok {
		return nil
	}
	interval := p.ClockInterval()
	if interval <= 0 {
		return mysqlReadOnlyRefused("clock projection requires a positive immutable refresh interval")
	}
	if p.SourceUUID() != t.cfg.Source.ServerUUID {
		return mysqlReadOnlyRefused("clock sampler source identity differs from the admitted source")
	}
	t.clockProjection, t.clockInterval = p, interval
	return nil
}

func (t *MySQLReadOnlyTask) guardClockPolicy() error {
	if t.clockProjection != nil && (t.clockProjection.ClockInterval() != t.clockInterval || t.clockProjection.SourceUUID() != t.cfg.Source.ServerUUID) {
		return mysqlReadOnlyRefused("clock source or refresh policy changed during a task")
	}
	return nil
}

func (t *MySQLReadOnlyTask) encodeClockIdentity(encoder *json.Encoder) error {
	if t.clockProjection == nil {
		return nil // Preserve every ordinary task identity byte.
	}
	if err := t.guardClockPolicy(); err != nil {
		return err
	}
	for _, value := range []any{"clock-v1", int64(t.clockInterval)} {
		if err := encoder.Encode(value); err != nil {
			return mysqlReadOnlyError(err)
		}
	}
	return nil
}

// Keep the same conservative exact range as the frozen target kernel. Never
// accept a float, exponent, implicit precision conversion or noncanonical form.
func mysqlReadOnlyClockTimestamp(stamp string) (time.Time, error) {
	seconds, fraction, ok := strings.Cut(stamp, ".")
	if !ok || len(seconds) == 0 || len(seconds) > 10 || seconds[0] == '0' || len(fraction) != 6 {
		return time.Time{}, mysqlReadOnlyRefused("clock requires canonical positive epoch seconds and six fractional digits")
	}
	for _, digit := range seconds + fraction {
		if digit < '0' || digit > '9' {
			return time.Time{}, mysqlReadOnlyRefused("invalid clock timestamp")
		}
	}
	whole, err := strconv.ParseInt(seconds, 10, 64)
	if err != nil || whole > 2147483647 || whole == 2147483647 && fraction != "000000" {
		return time.Time{}, mysqlReadOnlyRefused("clock timestamp exceeds the supported range")
	}
	micros, _ := strconv.ParseInt(fraction, 10, 64)
	return time.UnixMicro(whole*1000000 + micros).UTC(), nil
}

func mysqlReadOnlyClockCheckpointHash(point *mysqlbinlog.ReadOnlyCheckpoint, digest string) (string, error) {
	if point == nil {
		if digest != "" {
			return "", mysqlReadOnlyRefused("pending clock state has a published baseline digest")
		}
		return "", nil
	}
	raw, err := json.Marshal([]any{"clock-p-v1", point, digest})
	if err != nil {
		return "", mysqlReadOnlyError(err)
	}
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:]), nil
}

func validateMySQLReadOnlyClockState(state *mysqlReadOnlyClockState, receipt mysqlReadOnlyReceipt) error {
	if state == nil || state.Version != 1 {
		return mysqlReadOnlyRefused("unsupported clock state version")
	}
	initial, err := mysqlReadOnlyClockTimestamp(state.InitialTimestamp)
	if err != nil {
		return err
	}
	current, err := mysqlReadOnlyClockTimestamp(state.Timestamp)
	if err != nil {
		return err
	}
	if current.Before(initial) {
		return mysqlReadOnlyRefused("clock state regresses its immutable initial timestamp")
	}
	hash, err := mysqlReadOnlyClockCheckpointHash(receipt.checkpoint, receipt.digest)
	if err != nil {
		return err
	}
	switch receipt.phase {
	case "pending":
		if receipt.checkpoint != nil || state.Revision != 0 || state.Timestamp != state.InitialTimestamp || state.CheckpointHash != "" {
			return mysqlReadOnlyRefused("pending clock state contains published coordinates")
		}
	case "published":
		if receipt.checkpoint == nil || state.Revision == 0 || state.CheckpointHash != hash {
			return mysqlReadOnlyRefused("clock state differs from the published receipt")
		}
	default:
		return mysqlReadOnlyRefused("clock state requires a known receipt phase")
	}
	return nil
}

func (t *MySQLReadOnlyTask) readClockState(ctx context.Context, tx *sql.Tx, receipt mysqlReadOnlyReceipt) (*mysqlReadOnlyClockState, error) {
	var identity string
	var size int64
	err := tx.QueryRowContext(ctx, "SELECT identity,OCTET_LENGTH(state) FROM "+t.clockTable+" WHERE task_name=? FOR UPDATE", t.cfg.Name).Scan(&identity, &size)
	if err == sql.ErrNoRows {
		return nil, mysqlReadOnlyRefused("clock policy is missing from an existing receipt")
	}
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if identity != t.identity || size <= 0 || size > mysqlReadOnlyClockStateLimit {
		return nil, mysqlReadOnlyRefused("clock identity or state byte budget differs")
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, "SELECT state FROM "+t.clockTable+" WHERE task_name=?", t.cfg.Name).Scan(&raw); err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if len(raw) != int(size) {
		return nil, mysqlReadOnlyRefused("clock state length changed under its row lock")
	}
	var state mysqlReadOnlyClockState
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, mysqlReadOnlyRefused("clock state has trailing data")
	}
	canonical, err := json.Marshal(state)
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if !bytes.Equal(raw, canonical) {
		return nil, mysqlReadOnlyRefused("clock state is not canonical JSON")
	}
	if err := validateMySQLReadOnlyClockState(&state, receipt); err != nil {
		return nil, err
	}
	return &state, nil
}

// This path distinguishes true receipt creation before sampling T0. Existing
// pending receipts are not fresh; neither pending nor published state is repaired
// by inventing a new clock policy. Caller commits ownership and this row together.
func (t *MySQLReadOnlyTask) initializeClockReceipt(ctx context.Context, tx *sql.Tx) (mysqlReadOnlyReceipt, *mysqlReadOnlyClockState, error) {
	if err := t.guardClockPolicy(); err != nil {
		return mysqlReadOnlyReceipt{}, nil, err
	}
	var found int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+t.receiptTable+" WHERE task_name=? FOR UPDATE", t.cfg.Name).Scan(&found)
	fresh := err == sql.ErrNoRows
	if err != nil && !fresh {
		return mysqlReadOnlyReceipt{}, nil, mysqlReadOnlyError(err)
	}
	if fresh {
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+t.receiptTable+" VALUES(?,?,?,'pending','','')", t.cfg.Name, t.identity, t.generation); err != nil {
			return mysqlReadOnlyReceipt{}, nil, mysqlReadOnlyError(err)
		}
	}
	receipt, err := t.readReceipt(ctx, tx, true)
	if err != nil {
		return receipt, nil, err
	}
	if !fresh {
		state, err := t.readClockState(ctx, tx, receipt)
		return receipt, state, err
	}
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+t.clockTable+" WHERE task_name=? FOR UPDATE", t.cfg.Name).Scan(&found)
	if err == nil {
		return receipt, nil, mysqlReadOnlyRefused("clock policy exists without its receipt")
	}
	if err != sql.ErrNoRows {
		return receipt, nil, mysqlReadOnlyError(err)
	}
	// Existing ownership is evidence of an earlier task even if both receipt
	// rows were removed. Never silently reseed such a task with a fresh T0.
	for _, table := range t.managedTargets() {
		var owner string
		err := tx.QueryRowContext(ctx, "SELECT task_name FROM "+t.ownershipTable+" WHERE target_key=? FOR UPDATE", t.targetKey(common.QuoteSchema(table.Schema, table.Name))).Scan(&owner)
		if err == nil {
			return receipt, nil, mysqlReadOnlyRefused("clock ownership exists without its receipt")
		}
		if err != sql.ErrNoRows {
			return receipt, nil, mysqlReadOnlyError(err)
		}
	}
	stamp, err := t.clockProjection.SampleClock(ctx)
	if err != nil {
		return receipt, nil, err
	}
	if _, err := mysqlReadOnlyClockTimestamp(stamp); err != nil {
		return receipt, nil, err
	}
	state := &mysqlReadOnlyClockState{Version: 1, InitialTimestamp: stamp, Timestamp: stamp}
	raw, err := json.Marshal(state)
	if err != nil {
		return receipt, nil, mysqlReadOnlyError(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+t.clockTable+" (task_name,identity,state) VALUES(?,?,?)", t.cfg.Name, t.identity, raw); err != nil {
		return receipt, nil, mysqlReadOnlyError(err)
	}
	return receipt, state, nil
}

func (t *MySQLReadOnlyTask) lockClockState(ctx context.Context, tx *sql.Tx, receipt mysqlReadOnlyReceipt) error {
	if err := t.guardClockPolicy(); err != nil {
		return err
	}
	if t.clockProjection == nil {
		return nil
	}
	state, err := t.readClockState(ctx, tx, receipt)
	if err != nil {
		return err
	}
	if t.clockState == nil || *state != *t.clockState {
		return mysqlReadOnlyRefused("durable clock differs from this owner's acknowledged state")
	}
	return nil
}

// Return an unacknowledged candidate. Only a successful enclosing SQL COMMIT
// permits the caller to replace t.clockState with it. Idle supplies the existing
// checkpoint/digest and MUST NOT call saveReceipt for that unchanged coordinate.
func (t *MySQLReadOnlyTask) saveClockState(ctx context.Context, tx *sql.Tx, stamp string, point *mysqlbinlog.ReadOnlyCheckpoint, digest string) (*mysqlReadOnlyClockState, error) {
	if err := t.guardClockPolicy(); err != nil {
		return nil, err
	}
	if t.clockProjection == nil || t.clockState == nil || point == nil {
		return nil, mysqlReadOnlyRefused("clock publication requires its initialized owner and full checkpoint")
	}
	current, err := mysqlReadOnlyClockTimestamp(t.clockState.Timestamp)
	if err != nil {
		return nil, err
	}
	at, err := mysqlReadOnlyClockTimestamp(stamp)
	if err != nil {
		return nil, err
	}
	if at.Before(current) || t.clockState.Revision == ^uint64(0) {
		return nil, mysqlReadOnlyRefused("clock publication regresses time or exhausts its revision")
	}
	next := *t.clockState
	next.Timestamp, next.Revision = stamp, next.Revision+1
	next.CheckpointHash, err = mysqlReadOnlyClockCheckpointHash(point, digest)
	if err != nil {
		return nil, err
	}
	if err := validateMySQLReadOnlyClockState(&next, mysqlReadOnlyReceipt{phase: "published", checkpoint: point, digest: digest}); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if len(raw) > mysqlReadOnlyClockStateLimit {
		return nil, mysqlReadOnlyRefused("clock state exceeds its byte budget")
	}
	result, err := tx.ExecContext(ctx, "UPDATE "+t.clockTable+" SET state=? WHERE task_name=? AND identity=?", raw, t.cfg.Name, t.identity)
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return nil, mysqlReadOnlyError(err)
	}
	if count != 1 {
		return nil, mysqlReadOnlyRefused("clock policy owner disappeared before commit")
	}
	return &next, nil
}

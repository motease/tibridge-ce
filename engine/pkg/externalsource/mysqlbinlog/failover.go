// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"strings"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/google/uuid"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const coveragePrefix = "gtid:"

func failoverCoverage(set gomysql.GTIDSet) string { return coveragePrefix + set.String() }

func parseFailoverCoverage(value string) (gomysql.GTIDSet, error) {
	text, ok := strings.CutPrefix(value, coveragePrefix)
	if !ok {
		return nil, errPositionLost("MySQL GTID checkpoint coverage is unavailable; restore task state or establish a consistent snapshot")
	}
	set, err := parseWatermark(text)
	if err != nil || set.String() != text {
		return nil, errPositionLost("MySQL GTID checkpoint coverage is invalid")
	}
	return set, nil
}

// ParseFailoverServers identifies the instances of an operator-managed
// topology. The configured MySQL address remains its primary endpoint.
func ParseFailoverServers(value string) (map[string]bool, error) {
	servers := make(map[string]bool)
	for _, member := range strings.Split(value, ",") {
		text := strings.ToLower(strings.TrimSpace(member))
		id, err := uuid.Parse(text)
		if err != nil || id == uuid.Nil || id.String() != text || servers[text] {
			return nil, errUnsupported("MySQL GTID failover requires distinct server UUIDs")
		}
		servers[text] = true
	}
	if len(servers) < 2 {
		return nil, errUnsupported("MySQL GTID failover requires at least two server UUIDs")
	}
	return servers, nil
}

func validateFailoverServers(servers map[string]bool, checkpoint, source string) error {
	if !servers[strings.ToLower(source)] || checkpoint != "" && !servers[strings.ToLower(checkpoint)] {
		return errPositionLost("MySQL source or checkpoint server_uuid is outside the configured failover topology")
	}
	return nil
}

// VerifyFailoverCheckpoint derives a legacy checkpoint's complete GTID set
// from exactly the bytes sealed by that checkpoint, on the original instance.
func VerifyFailoverCheckpoint(ctx context.Context, cfg Config, checkpoint externalsource.Checkpoint) (string, error) {
	p, err := decodePosition(checkpoint.Position)
	if err != nil {
		return "", err
	}
	if err := validateFailoverServers(cfg.FailoverServers, p.server, cfg.ServerUUID); err != nil {
		return "", err
	}
	if err := checkCheckpointServer(p.server, cfg.ServerUUID); err != nil {
		return "", err
	}
	if p.snapshot != nil || p.gtid || p.seal == "" {
		return "", errPositionLost("MySQL GTID failover needs a sealed legacy checkpoint or a consistent snapshot")
	}
	cfg.Syncer.RawModeEnabled = true
	cfg.Syncer.DisableRetrySync = true
	cfg.Syncer.VerifyChecksum = true
	streamer, closeStream, err := openBinlogStream(ctx, cfg.Syncer, p.server, p.file, 4)
	if err != nil {
		return "", err
	}
	defer closeStream()
	proofCtx, proofStream, cancel := withBinlogProofProgress(ctx, streamer, cfg.ProofTimeout)
	defer cancel()
	stop := context.AfterFunc(proofCtx, closeStream)
	defer stop()
	prefix, coverage, err := readReadOnlyPrefix(proofCtx, proofStream, p.server, p.file, p.pos)
	if err != nil {
		return "", err
	}
	if prefix.sum() != p.seal {
		return "", errPositionLost("MySQL Binlog differs from the saved checkpoint; GTID coverage was not established")
	}
	return failoverCoverage(coverage), nil
}

func prepareFailoverResume(ctx context.Context, db *sql.DB, coverage gomysql.GTIDSet) error {
	var mode, executed, purged string
	if err := db.QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_mode,@@GLOBAL.gtid_executed,@@GLOBAL.gtid_purged").Scan(&mode, &executed, &purged); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err, "read MySQL failover history")
	}
	return validateFailoverHistory(coverage, mode, executed, purged)
}

func verifyFailoverDump(conn *client.Conn, coverage gomysql.GTIDSet) error {
	result, err := conn.Execute("SELECT @@GLOBAL.gtid_mode,@@GLOBAL.gtid_executed,@@GLOBAL.gtid_purged")
	if err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err, "verify MySQL GTID dump history")
	}
	defer result.Close()
	mode, err := result.GetString(0, 0)
	if err != nil {
		return err
	}
	executed, err := result.GetString(0, 1)
	if err != nil {
		return err
	}
	purged, err := result.GetString(0, 2)
	if err != nil {
		return err
	}
	return validateFailoverHistory(coverage, mode, executed, purged)
}

func validateFailoverHistory(coverage gomysql.GTIDSet, mode, executed, purged string) error {
	if mode != "ON" {
		return errPositionLost("MySQL failover requires gtid_mode=ON on the selected source")
	}
	return validateGTIDSeed(coverage, executed, purged)
}

func recordFailoverTransaction(coverage gomysql.GTIDSet, txn *externalsource.Txn) error {
	one, err := singleGTID(txn.SourceCommitID)
	if err != nil {
		return err
	}
	if coverage.Contain(one) || txn.Checkpoint != nil {
		return errPositionLost("MySQL failover encountered a repeated GTID or a partial transaction")
	}
	if err := coverage.Update(txn.SourceCommitID); err != nil {
		return err
	}
	p, err := decodePosition(txn.Position)
	if err != nil {
		return err
	}
	p.gtid = true
	txn.Position, txn.GTIDCoverage = p.encode(), failoverCoverage(coverage)
	return nil
}

func validateFailoverEvent(asm *assembler, ev *replication.BinlogEvent) error {
	if rotate, ok := ev.Event.(*replication.RotateEvent); ok {
		if asm.group != nil || rotate.Position != 4 || len(rotate.NextLogName) == 0 {
			return errPositionLost("MySQL GTID dump changed files outside a complete transaction boundary")
		}
	}
	return nil
}

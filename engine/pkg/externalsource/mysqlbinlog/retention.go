// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"go.uber.org/zap"
)

type binlogRetentionWarning struct {
	next time.Time
	last string
}

// A probe failure never disrupts an open dump. Resume independently verifies
// the retained files or GTID history before it delivers any changes.
func (w *binlogRetentionWarning) probe(ctx context.Context, cfg *Config, now time.Time) {
	if cfg.DB == nil || cfg.retentionCheckpoint == nil || cfg.OceanBaseBinlog != nil || now.Before(w.next) {
		return
	}
	w.next = now.Add(time.Minute)
	ckpt := cfg.retentionCheckpoint()
	p, err := decodePosition(ckpt.Position)
	if err != nil || p.snapshot != nil || p.server != cfg.ServerUUID {
		return
	}
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := cfg.DB.Conn(probe)
	if err != nil {
		return
	}
	defer conn.Close()
	var server string
	if err := conn.QueryRowContext(probe, "SELECT @@server_uuid").Scan(&server); err != nil || server != p.server {
		return
	}
	logs, err := readOnlyStatus(probe, conn, "SHOW BINARY LOGS")
	if err != nil {
		return
	}
	reason := retentionRisk(p, logs, ckpt, now)
	if reason == "" || len(logs) == 0 {
		w.last = ""
		return
	}
	key := p.file + "/" + logs[0]["Log_name"] + "/" + reason
	if key == w.last {
		return
	}
	w.last = key
	log.Warn("mysql binlog resume history at risk", zap.String("checkpointFile", p.file),
		zap.Uint32("checkpointOffset", p.pos), zap.String("oldestAvailableFile", logs[0]["Log_name"]),
		zap.String("reason", reason))
}

func retentionRisk(p position, logs []map[string]string, ckpt externalsource.Checkpoint, now time.Time) string {
	if len(logs) == 0 || logs[0]["Log_name"] == "" {
		return ""
	}
	for index, entry := range logs {
		if entry["Log_name"] != p.file {
			continue
		}
		if size, err := strconv.ParseUint(entry["File_size"], 10, 64); err == nil && uint64(p.pos) > size {
			return "saved offset exceeds retained file size"
		}
		if index == 0 && len(logs) > 1 {
			if at, err := time.ParseInLocation(time.DateTime, strings.SplitN(ckpt.CommitTime, ".", 2)[0], time.UTC); err == nil && now.Sub(at) < time.Minute {
				return ""
			}
			return "checkpoint is in the oldest retained log file"
		}
		return ""
	}
	return "checkpoint file is no longer listed; reconnection requires verified transaction history"
}

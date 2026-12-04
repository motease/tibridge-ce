// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
)

// BaselineCertificate is the common handoff contract of a completed SQL or
// datafile copy. It contains no task settings, credentials or mutable buffers.
// SnapshotSCN is coverage; Checkpoint.Position.Offset is the earlier redo floor.
type BaselineCertificate struct {
	Version     int                       `json:"version"`
	Complete    bool                      `json:"complete"`
	Consistent  bool                      `json:"consistent"`
	DBID        string                    `json:"dbid"`
	Resetlogs   string                    `json:"resetlogs"`
	SnapshotSCN string                    `json:"snapshot_scn"`
	ClockPolicy string                    `json:"clock_policy"`
	Plans       map[string]string         `json:"plans,omitempty"`
	Checkpoint  externalsource.Checkpoint `json:"checkpoint"`
	Mapping     json.RawMessage           `json:"mapping"`
	Targets     []BaselineTarget          `json:"targets"`
}

type BaselineTarget struct {
	Source  string `json:"source"`
	Schema  string `json:"schema"`
	Table   string `json:"table"`
	TableID string `json:"table_id"`
}

func (c *BaselineCertificate) validate() error {
	scn, err := strconv.ParseUint(c.SnapshotSCN, 10, 48)
	point, pointErr := oraclelogminer.CompletedSnapshotCheckpoint(scn, c.Checkpoint.Position.Offset)
	if err != nil || pointErr != nil || c.Version != 1 || !c.Complete || !c.Consistent ||
		c.DBID == "" || c.DBID == "0" || c.Resetlogs == "" || c.Resetlogs == "0" ||
		point.Position != c.Checkpoint.Position || point.CommitSeq != c.Checkpoint.CommitSeq {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("baseline is not a completed consistent Oracle snapshot")
	}
	var mapping externalsource.MappingConfig
	if err := json.Unmarshal(c.Mapping, &mapping); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode baseline mapping")
	}
	if len(mapping.Tables) == 0 || len(mapping.Tables) != len(c.Targets) {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("baseline target identities do not cover the mapping")
	}
	router, err := externalsource.NewRouter(&mapping)
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, rule := range mapping.Tables {
		resolved, ok, err := router.Resolve(rule.Source)
		if err != nil {
			return err
		}
		if !ok {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("unresolved baseline mapping")
		}
		matched := false
		for _, table := range c.Targets {
			if table.Source == rule.Source && table.Schema == resolved.TargetSchema && table.Table == resolved.TargetTable && table.TableID != "" && !seen[rule.Source] {
				matched, seen[rule.Source] = true, true
				break
			}
		}
		if !matched {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("baseline target identity differs from the mapping")
		}
	}
	return nil
}

func writeOracleBaselineCertificate(ctx context.Context, o *Options, source, target *sql.DB, mapping *externalsource.MappingConfig, point externalsource.Checkpoint) error {
	certificate := BaselineCertificate{
		Version: 1, Complete: true, Consistent: true, Checkpoint: point,
		SnapshotSCN: strconv.FormatUint(point.CommitSeq>>16, 10), ClockPolicy: "scn",
	}
	if err := source.QueryRowContext(ctx, "SELECT TO_CHAR(DBID), TO_CHAR(RESETLOGS_CHANGE#) FROM V$DATABASE").Scan(&certificate.DBID, &certificate.Resetlogs); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "identify completed baseline source")
	}
	return o.writeBaselineCertificate(ctx, target, mapping, certificate)
}

func (o *Options) writeBaselineCertificate(ctx context.Context, target *sql.DB, mapping *externalsource.MappingConfig, certificate BaselineCertificate) error {
	if o.BaselineOutputFile == "" {
		return nil
	}
	wrap := func(err error) error {
		if err == nil {
			return nil
		}
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "publish completed baseline certificate")
	}
	raw, err := os.ReadFile(o.MappingFile)
	if err != nil {
		return wrap(err)
	}
	certificate.Mapping = raw
	certificate.Plans = o.BaselinePlans
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	for _, rule := range mapping.Tables {
		resolved, ok, err := router.Resolve(rule.Source)
		if err != nil {
			return err
		}
		if !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("baseline has an unresolved mapping")
		}
		table := BaselineTarget{Source: rule.Source, Schema: resolved.TargetSchema, Table: resolved.TargetTable}
		if err := target.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.Schema, table.Table).Scan(&table.TableID); err != nil {
			return wrap(err)
		}
		certificate.Targets = append(certificate.Targets, table)
	}
	data, err := json.MarshalIndent(certificate, "", "  ")
	if err != nil {
		return wrap(err)
	}
	if err := os.MkdirAll(filepath.Dir(o.BaselineOutputFile), 0o700); err != nil {
		return wrap(err)
	}
	file, err := os.OpenFile(o.BaselineOutputFile+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return wrap(err)
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return wrap(err)
	}
	if closeErr != nil {
		return wrap(closeErr)
	}
	return wrap(os.Rename(o.BaselineOutputFile+".tmp", o.BaselineOutputFile))
}

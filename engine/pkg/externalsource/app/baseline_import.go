// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// BaselineImport contains only a frozen baseline's provenance and replay point.
// Checkpoints and writable files belong to the new applier. In particular, an
// imported fusion starts its own collector by replaying source history.
type BaselineImport struct {
	Version         int                       `json:"version"`
	OriginApplier   string                    `json:"origin_applier"`
	OriginSource    string                    `json:"origin_source"`
	Applier         string                    `json:"applier"`
	Source          string                    `json:"source"`
	CacheDir        string                    `json:"cache_dir,omitempty"`
	Checkpoint      externalsource.Checkpoint `json:"checkpoint"`
	Certificate     *BaselineCertificate      `json:"certificate,omitempty"`
	OriginSinkURI   string                    `json:"origin_sink_uri,omitempty"`
	IdentityApplier string                    `json:"identity_applier,omitempty"`
	IdentitySource  string                    `json:"identity_source,omitempty"`
	IdentitySinkURI string                    `json:"identity_sink_uri,omitempty"`
}

func (o *Options) loadBaselineImport() error {
	if o.BaselineImportFile == "" {
		return nil
	}
	data, err := os.ReadFile(o.BaselineImportFile)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read imported baseline manifest")
	}
	var imported BaselineImport
	if err := json.Unmarshal(data, &imported); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode imported baseline manifest")
	}
	if imported.Version != 1 || imported.Applier != o.ApplierName || imported.Source != o.SourceID ||
		imported.OriginApplier == "" || imported.OriginSource == "" || imported.OriginApplier == imported.Applier ||
		(imported.CacheDir != "" && !filepath.IsAbs(imported.CacheDir)) || imported.Checkpoint.Position.IsZero() {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("imported baseline does not belong to this applier or has no recovery position")
	}
	o.BaselineImport = &imported
	if imported.Certificate != nil {
		if err := imported.Certificate.validate(); err != nil {
			return err
		}
		raw, err := os.ReadFile(o.MappingFile)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read baseline consumer mapping")
		}
		if !sameBaselineMapping(imported.Certificate.Mapping, raw) {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("baseline mapping differs from the consumer mapping")
		}
	}
	return nil
}

// A datafile load can export tables and materialized Views together, while the
// consumer uses one applier per kind. Each selected rule must match exactly.
func sameBaselineMapping(original, current []byte) bool {
	var a, b map[string]json.RawMessage
	if json.Unmarshal(original, &a) != nil || json.Unmarshal(current, &b) != nil {
		return false
	}
	var before, after []map[string]any
	if json.Unmarshal(a["tables"], &before) != nil || json.Unmarshal(b["tables"], &after) != nil || len(after) == 0 {
		return false
	}
	delete(a, "tables")
	delete(b, "tables")
	canonical := func(value any) string { raw, _ := json.Marshal(value); return string(raw) }
	// Reparse to ignore formatting of embedded RawMessages.
	var left, right any
	if json.Unmarshal([]byte(canonical(a)), &left) != nil || json.Unmarshal([]byte(canonical(b)), &right) != nil || canonical(left) != canonical(right) {
		return false
	}
	rules := map[string]string{}
	for _, rule := range before {
		name, ok := rule["source"].(string)
		if !ok || rules[name] != "" {
			return false
		}
		rules[name] = canonical(rule)
	}
	for _, rule := range after {
		name, ok := rule["source"].(string)
		if !ok || rules[name] != canonical(rule) {
			return false
		}
	}
	return true
}

// BaselineIdentity returns the provenance used to validate imported content,
// never the identity used for target checkpoints, runtime files or collectors.
func (o *Options) BaselineIdentity() (applier, source string) {
	if o.BaselineImport != nil {
		if o.BaselineImport.IdentityApplier != "" && o.BaselineImport.IdentitySource != "" {
			return o.BaselineImport.IdentityApplier, o.BaselineImport.IdentitySource
		}
		return o.BaselineImport.OriginApplier, o.BaselineImport.OriginSource
	}
	return o.ApplierName, o.SourceID
}

func (o *Options) importedCheckpoint() *externalsource.Checkpoint {
	if o.BaselineImport == nil {
		return nil
	}
	return &o.BaselineImport.Checkpoint
}

func (o *Options) validateImportedSource(ctx context.Context, source, target *sql.DB, point externalsource.Checkpoint) error {
	if o.BaselineImport == nil || o.BaselineImport.Certificate == nil {
		return nil
	}
	c := o.BaselineImport.Certificate
	if err := c.validate(); err != nil {
		return err
	}
	var dbid, resetlogs string
	if err := source.QueryRowContext(ctx, "SELECT TO_CHAR(DBID), TO_CHAR(RESETLOGS_CHANGE#) FROM V$DATABASE").Scan(&dbid, &resetlogs); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "validate imported baseline source")
	}
	if !c.Complete || !c.Consistent || c.Version != 1 || c.DBID != dbid || c.Resetlogs != resetlogs || c.Checkpoint != o.BaselineImport.Checkpoint {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("imported baseline source DBID, incarnation or recovery point differs")
	}
	o.ImportedBaselineCurrent = point == c.Checkpoint
	if point.CommitSeq < c.Checkpoint.CommitSeq {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("consumer checkpoint is older than the imported baseline")
	}
	for _, table := range c.Targets {
		var id string
		if err := target.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", table.Schema, table.Table).Scan(&id); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "validate imported baseline target")
		}
		if id != table.TableID {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("imported baseline target was truncated or recreated")
		}
	}
	return nil
}

func prepareImportedFusion(ctx context.Context, o *Options, state handoffState, handed bool) (handoffState, error) {
	if o.BaselineImport == nil || o.BaselineImport.Certificate == nil || handed || state.FusionID != "" {
		return state, nil
	}
	db, err := openTarget(ctx, o)
	if err != nil {
		return state, err
	}
	defer db.Close()
	store, err := newCheckpointStore(ctx, o, db)
	if err != nil {
		return state, err
	}
	point, found, err := store.Load(ctx)
	if err != nil {
		return state, err
	}
	if !found || point != o.BaselineImport.Checkpoint {
		return state, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("new fusion has no matching imported baseline position")
	}
	digest, err := fusionMappingDigest(o.MappingFile)
	if err != nil {
		return state, err
	}
	sum := sha256.Sum256([]byte(o.ApplierName + "\x00" + o.SourceID + "\x00" + digest + "\x00" + point.Position.String()))
	state = handoffState{Phase: "fixed-scn-v1", Source: SourceLogMiner, FusionID: hex.EncodeToString(sum[:16]), FusionMapping: digest, Checkpoint: &point}
	return state, saveHandoff(ctx, o, db, state)
}

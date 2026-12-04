// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0

package oraclediff

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// SCNResultBaseline is the durable result-repair frontier, independent of the
// native log checkpoint and its transaction/View cache restart state. Pending
// rounds retain the previous verified SCN even if some target batches committed.
type SCNResultBaseline struct {
	PendingSCN  string                 `json:"pending_scn,omitempty"`
	Shards      map[string]*ShardTable `json:"shards,omitempty"`
	Version     int                    `json:"version"`
	ID          string                 `json:"id"`
	Applier     string                 `json:"applier"`
	SourceID    string                 `json:"source_id"`
	Mapping     string                 `json:"mapping"`
	Config      string                 `json:"config"`
	TaskScope   string                 `json:"task_scope"`
	Phase       string                 `json:"phase"`
	SCN         string                 `json:"scn,omitempty"`
	Lower       string                 `json:"lower,omitempty"`
	CompletedAt string                 `json:"completed_at,omitempty"`
}

var scnOwnerName = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func scnBaselinePath(root, owner string) (string, error) {
	if !filepath.IsAbs(root) || !scnOwnerName.MatchString(owner) || owner == "." || owner == ".." {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"SCN result baseline requires an absolute persistent state directory and valid owner")
	}
	return filepath.Join(root, "scn-results", owner+".json"), nil
}

func loadSCNBaseline(path string) (SCNResultBaseline, error) {
	var b SCNResultBaseline
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return b, nil
	}
	if err != nil {
		return b, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read SCN result baseline")
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		return b, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode SCN result baseline")
	}
	if b.Version != 1 || b.ID == "" || b.Config == "" || b.Phase != "pending" && b.Phase != "completed" {
		return b, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"invalid SCN result baseline; retain state and reconcile before replay")
	}
	if b.Phase == "completed" && b.PendingSCN != "" {
		return b, shardError("completed round still has a pending SCN")
	}
	if b.PendingSCN != "" {
		if _, err := pendingSCN(b); err != nil {
			return b, err
		}
	}
	if b.SCN != "" {
		if n, err := strconv.ParseUint(b.SCN, 10, 64); err != nil || n == 0 {
			return b, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("invalid successful SCN result frontier")
		}
		if _, err := time.Parse(time.RFC3339Nano, b.CompletedAt); err != nil {
			return b, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode SCN result completion time")
		}
	} else if b.Phase == "completed" {
		return b, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("completed SCN result baseline has no frontier")
	}
	return b, nil
}

func (r *ReconcileCommand) resultBaseline() (SCNResultBaseline, string, error) {
	path, err := scnBaselinePath(r.StateDir, r.Applier)
	if err != nil {
		return SCNResultBaseline{}, "", err
	}
	raw, err := os.ReadFile(r.Compare.Mapping)
	if err != nil {
		return SCNResultBaseline{}, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read SCN baseline mapping")
	}
	sum := sha256.Sum256(raw)
	mapping := hex.EncodeToString(sum[:])
	var filters []byte
	if r.Compare.CompareFilters != "" {
		filters, err = os.ReadFile(r.Compare.CompareFilters)
		if err != nil {
			return SCNResultBaseline{}, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read SCN baseline scope")
		}
	}
	c := &r.Compare
	raw, err = json.Marshal([]any{
		mapping, string(filters), c.OracleAddress, c.OracleService, c.OraclePDB, c.OracleUser,
		c.TiDBAddress, c.TiDBUser, c.TimeZone, r.SourceID, r.TaskScope,
	})
	if err != nil {
		return SCNResultBaseline{}, "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode SCN baseline identity")
	}
	sum = sha256.Sum256(raw)
	config := hex.EncodeToString(sum[:])
	b, err := loadSCNBaseline(path)
	if err != nil {
		return b, path, err
	}
	if b.Version != 0 && (b.Config != config || b.Applier != r.Applier || b.SourceID != r.SourceID) {
		return b, path, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"SCN result baseline belongs to another mapping, scope or connection; " +
				"retain it and establish a new initial baseline")
	}
	b.Version, b.Applier, b.SourceID, b.Mapping, b.Config, b.TaskScope = 1, r.Applier, r.SourceID, mapping, config, r.TaskScope
	return b, path, nil
}

// CheckSCNResultReplay prevents a restarted ordinary owner (including isolated
// descendants) from replaying its stale native checkpoint over repaired results.
// Controllers resume these owners through scn-sync and the persisted frontier.
func CheckSCNResultReplay(root, applier string) error {
	if root == "" {
		return nil
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "locate SCN result state")
	}
	owners := []string{applier}
	if i := strings.Index(applier, ".oi."); i >= 0 {
		owners = append(owners, applier[:i])
	}
	for _, owner := range owners {
		// Existing owners with other names cannot have a result manifest:
		// scn-sync only creates files for validated owner names.
		if !scnOwnerName.MatchString(owner) || owner == "." || owner == ".." {
			continue
		}
		path, err := scnBaselinePath(root, owner)
		if err != nil {
			return err
		}
		b, err := loadSCNBaseline(path)
		if err != nil {
			return err
		}
		if b.Version != 0 {
			return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
				"SCN result repair owns this target; resume oracle scn-sync from the persisted result baseline, " +
					"not the old native checkpoint")
		}
	}
	return nil
}

func beginSCNResult(b *SCNResultBaseline, path, id string, scn uint64) error {
	previous, _ := strconv.ParseUint(b.SCN, 10, 64)
	if scn == 0 || scn < previous {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("SCN result repair cannot move the successful frontier backwards")
	}
	if b.Phase == "pending" {
		old, err := pendingSCN(*b)
		if err != nil {
			return err
		}
		if old != scn {
			return shardError("cannot change the SCN of an unfinished round")
		}
	} else {
		b.Shards = map[string]*ShardTable{}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create SCN result state directory")
	}
	if err := syncSCNDirectory(filepath.Dir(filepath.Dir(path))); err != nil {
		return err
	}
	b.ID, b.Phase, b.PendingSCN = id, "pending", strconv.FormatUint(scn, 10)
	return saveSCNReconcileJSON(path, b)
}

func completeSCNResult(b *SCNResultBaseline, path string, scn uint64) error {
	previous, _ := strconv.ParseUint(b.SCN, 10, 64)
	if b.Phase != "pending" || scn == 0 || scn < previous || b.PendingSCN != strconv.FormatUint(scn, 10) {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs(
			"SCN result completion requires a pending round and a nondecreasing frontier")
	}
	b.PendingSCN = ""
	b.Lower, b.SCN, b.Phase, b.CompletedAt = b.SCN, strconv.FormatUint(scn, 10), "completed", time.Now().UTC().Format(time.RFC3339Nano)
	return saveSCNReconcileJSON(path, b)
}

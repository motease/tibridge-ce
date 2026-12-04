// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/fsutil"
	"go.uber.org/zap"
)

const objectIsolationCapability = "oracle-object-isolation-v1"

// The main cohort shares one capture. An object excluded before that capture
// starts never rejoins its checkpoint: an explicit retry gets an independent
// capture and a new consistent snapshot. Separate processes also isolate the
// View extensions' process-wide target settings and local upkeep limits.
type objectIsolationState struct {
	Version    int              `json:"version"`
	Capability string           `json:"capability"`
	Identity   string           `json:"identity"`
	Objects    []isolatedObject `json:"objects"`
	RetryIDs   []string         `json:"retry_ids,omitempty"`
	Counts     map[string]int   `json:"counts"`
	UpdatedAt  string           `json:"updated_at"`
}

type isolatedObject struct {
	Source    string   `json:"source"`
	Key       []string `json:"key"`
	RuleHash  string   `json:"rule_hash"`
	Cohort    string   `json:"cohort,omitempty"`
	State     string   `json:"state"`
	WorkerPID int      `json:"worker_pid,omitempty"`
	Stage     string   `json:"stage"`
	Code      string   `json:"code,omitempty"`
	Reason    string   `json:"reason,omitempty"`
	// Retry targets are replaced only after an explicit request; a restart
	// merely resumes their own checkpoint (including an unfinished snapshot).
	Resnapshot bool                       `json:"resnapshot,omitempty"`
	Checkpoint *externalsource.Checkpoint `json:"checkpoint,omitempty"`
}

type objectRetry struct {
	ID     string `json:"id"`
	Source string `json:"source"`
}

func isolationHash(v any) string {
	data, _ := json.Marshal(v)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func isolationError(reason string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(reason)
}

func saveIsolationJSON(path string, v any) (err error) {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode object state")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".object-state-*")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create object state")
	}
	defer func() { f.Close(); os.Remove(f.Name()) }()
	if err = f.Chmod(0o600); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = f.Close()
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err == nil {
		var dir *os.File
		dir, err = os.Open(filepath.Dir(path))
		if err == nil {
			err = dir.Sync()
			dir.Close()
		}
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "persist object state")
	}
	return nil
}

func (s *objectIsolationState) save(path string) error {
	s.Counts = map[string]int{"configured": len(s.Objects), "failed": 0, "initializing": 0, "running": 0, "paused": 0}
	for _, obj := range s.Objects {
		s.Counts[obj.State]++
	}
	s.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return saveIsolationJSON(path, s)
}

func loadIsolationState(path, identity string, mapping *externalsource.MappingConfig) (*objectIsolationState, bool, error) {
	s := &objectIsolationState{Version: 1, Capability: objectIsolationCapability, Identity: identity}
	data, err := os.ReadFile(path)
	fresh := os.IsNotExist(err)
	if err != nil && !fresh {
		return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read object state")
	}
	if !fresh {
		if err = json.Unmarshal(data, s); err != nil {
			return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode object state")
		}
		if s.Version != 1 || s.Capability != objectIsolationCapability || s.Identity != identity || len(s.Objects) != len(mapping.Tables) {
			return nil, false, isolationError("object state belongs to a different capture or mapping; retain the original state and use a new task for a different mapping")
		}
	}
	for i, rule := range mapping.Tables {
		if fresh {
			s.Objects = append(s.Objects, isolatedObject{Source: rule.Source, Key: rule.Key, RuleHash: isolationHash(rule), State: "initializing", Stage: "catalog"})
			continue
		}
		obj := s.Objects[i]
		if obj.Source != rule.Source || obj.RuleHash != isolationHash(rule) && obj.State != "failed" {
			return nil, false, isolationError("active mapping changed for " + rule.Source + "; its checkpoint cannot be reused")
		}
		if obj.RuleHash != isolationHash(rule) {
			s.Objects[i].RuleHash = isolationHash(rule)
			s.Objects[i].Key = rule.Key
			s.Objects[i].Cohort = ""
			s.Objects[i].Checkpoint = nil
		}
		switch obj.State {
		case "failed", "initializing", "running", "paused":
		default:
			return nil, false, isolationError("invalid object state for " + rule.Source)
		}
	}
	return s, fresh, nil
}

func isolationOptions(o *Options, cohort string) Options {
	child := *o
	child.ApplierName = o.ApplierName + ".oi." + cohort
	child.ObjectFailurePolicy = "stop"
	child.PprofAddr = ""
	if cohort != "base" {
		child.Oracle.Flashback = "on"
	}
	// Each worker mines on its own and locks its journal: one directory each.
	if o.LogMinerTxnStateDir != "" {
		child.LogMinerTxnStateDir = filepath.Join(o.LogMinerTxnStateDir, "oi."+cohort)
	}
	return child
}

func isolationIdentity(o *Options, mapping *externalsource.MappingConfig) string {
	settings := *mapping
	settings.Tables = nil
	var sources []string
	for _, rule := range mapping.Tables {
		sources = append(sources, rule.Source)
	}
	return isolationHash([]any{o.Source, o.SourceID, o.ApplierName, o.Oracle.Address, o.Oracle.Service, o.Oracle.PDB, o.Oracle.User, externalsource.RedactSecrets(o.TargetDSN), externalsource.RedactSecrets(o.SinkURI), o.CheckpointSchema, o.CheckpointTable, settings, sources})
}

func objectFailed(obj *isolatedObject, stage string, err error) {
	obj.State, obj.Stage, obj.Code, obj.Reason = "failed", stage, stage+"_failed", externalsource.RedactError(err).Error()
	obj.Checkpoint = nil
	obj.WorkerPID = 0
}

func loadIsolationMapping(o *Options) (*externalsource.MappingConfig, error) {
	mapping, err := externalsource.LoadMappingConfig(o.MappingFile)
	if err == nil && o.BaseTablesOnly {
		err = mapping.RefuseDefinitions("TiBridge CE table applier")
	}
	return mapping, err
}

func runObjectIsolation(ctx context.Context, o *Options, ext Extension) (runErr error) {
	if err := o.complete(); err != nil {
		return err
	}
	if err := guardOracleDictionaryStart(ctx, o, ext); err != nil {
		return err
	}
	if o.Source != SourceLogMiner || o.ObjectStateFile == "" || o.SnapshotMode == SnapshotNone || !o.target().mysql() {
		return isolationError("isolate requires Oracle LogMiner, a MySQL/TiDB target, --object-state-file and a consistent initial snapshot")
	}
	if len(o.ApplierName) > 80 {
		return isolationError("isolate requires an applier name of at most 80 bytes")
	}
	mapping, err := loadIsolationMapping(o)
	if err != nil {
		return err
	}
	if mapping.AutoMap || len(mapping.Tables) == 0 {
		return isolationError("isolate requires explicit object rules")
	}
	if err = os.MkdirAll(filepath.Dir(o.ObjectStateFile), 0o700); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create object state directory")
	}
	lock, err := fsutil.NewFileLock(o.ObjectStateFile + ".lock")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open object state lock")
	}
	defer lock.Close()
	if err = lock.Lock(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "lock object state")
	}
	state, fresh, err := loadIsolationState(o.ObjectStateFile, isolationIdentity(o, mapping), mapping)
	if err != nil {
		return err
	}
	target, err := openTarget(ctx, o)
	if err != nil {
		return err
	}
	defer target.Close()
	store, err := newCheckpointStore(ctx, o, target)
	if err != nil {
		return err
	}
	if fresh {
		// Losing the ledger or turning isolation on must never borrow a prior
		// task checkpoint or silently take over a still-running child.
		_, found, loadErr := store.Load(ctx)
		if loadErr != nil {
			return loadErr
		}
		if found {
			return isolationError("an existing checkpoint requires its original stop policy; create a new isolated task")
		}
		var children int
		err = target.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+o.target().quote(o.CheckpointSchema, o.CheckpointTable)+" WHERE LEFT(applier_name, ?) = ?", len(o.ApplierName+".oi."), o.ApplierName+".oi.").Scan(&children)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "check isolated checkpoints")
		}
		if children != 0 {
			return isolationError("isolated checkpoints exist but their object state is missing; restore the original state file")
		}
	}
	if o.PprofAddr != "" {
		servePprof(o.PprofAddr)
	}
	if ext == nil {
		ext = mappedTables{}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan isolationExit, len(mapping.Tables))
	workers := map[string]*exec.Cmd{}
	defer func() {
		cancel()
		for len(workers) > 0 {
			exit := <-done
			delete(workers, exit.cohort)
		}
		for i := range state.Objects {
			if state.Objects[i].State != "failed" {
				state.Objects[i].State = "paused"
				state.Objects[i].WorkerPID = 0
			}
		}
		if saveErr := state.save(o.ObjectStateFile); saveErr != nil {
			if runErr == nil {
				runErr = saveErr
			} else {
				log.Warn("external source cannot persist stopped object state", zap.Error(saveErr))
			}
		}
	}()
	stores := map[string]externalsource.TargetCheckpointStore{}
	loadCohort := func(child *Options) (externalsource.Checkpoint, bool, error) {
		if existing, ok := stores[child.ApplierName]; ok {
			return existing.Load(ctx)
		}
		created, err := newCheckpointStore(ctx, child, target)
		if err != nil {
			return externalsource.Checkpoint{}, false, err
		}
		stores[child.ApplierName] = created
		return created.Load(ctx)
	}
	// Track the snapshot ordinals before pruning a resumed cohort. If a
	// failed member changes those ordinals, only its unfinished snapshot
	// cohort must start over; a streaming cohort keeps its checkpoint.
	original := map[string][]int{}
	for i, obj := range state.Objects {
		if obj.Cohort != "" && obj.State != "failed" {
			original[obj.Cohort] = append(original[obj.Cohort], i)
		}
	}
	snapshots := map[string]bool{}
	// A durable cohort assignment is written before its child can write data.
	for i := range state.Objects {
		obj := &state.Objects[i]
		if obj.State == "failed" {
			continue
		}
		cohort := obj.Cohort
		if cohort == "" {
			cohort = "base"
		}
		child := isolationOptions(o, cohort)
		if obj.Resnapshot {
			child.SnapshotMode = SnapshotTruncate
		}
		checkpoint, found, loadErr := loadCohort(&child)
		snapshots[cohort] = snapshots[cohort] || found && strings.HasPrefix(checkpoint.Position.File, "snapshot:")
		if loadErr != nil {
			return loadErr
		}
		stage, checkErr := prepareIsolatedObject(ctx, &child, ext, mapping, mapping.Tables[i], target, found)
		if ctx.Err() != nil {
			return nil
		}
		if checkErr != nil {
			if sharedObjectDependencyError(checkErr) {
				return checkErr
			}
			classifyObjectFailure(ext, obj, stage, checkErr)
			obj.Cohort = ""
			continue
		}
		obj.Cohort = cohort
		obj.State = "initializing"
		obj.Stage = "snapshot"
		obj.Code = ""
		obj.Reason = ""
	}
	repairSnapshotCohorts(state, original, snapshots)
	if err = state.save(o.ObjectStateFile); err != nil {
		return err
	}
	start := func(cohort string) error {
		if _, ok := workers[cohort]; ok {
			return nil
		}
		child := isolationOptions(o, cohort)
		subset := *mapping
		subset.Tables = nil
		for i, obj := range state.Objects {
			if obj.Cohort == cohort && obj.State != "failed" {
				subset.Tables = append(subset.Tables, mapping.Tables[i])
				if obj.Resnapshot {
					child.SnapshotMode = SnapshotTruncate
				}
			}
		}
		if len(subset.Tables) == 0 {
			return nil
		}
		path := o.ObjectStateFile + "." + cohort + ".mapping.json"
		if err := saveIsolationJSON(path, &subset); err != nil {
			return err
		}
		cmd, err := startIsolationChild(ctx, &child, path, cohort, done)
		if err != nil {
			return err
		}
		workers[cohort] = cmd
		log.Info("external source object worker started", zap.String("cohort", cohort), zap.Int("workerPID", cmd.Process.Pid), zap.String("applier", child.ApplierName))
		for i := range state.Objects {
			if state.Objects[i].Cohort == cohort && state.Objects[i].State != "failed" {
				state.Objects[i].WorkerPID = cmd.Process.Pid
			}
		}
		return state.save(o.ObjectStateFile)
	}
	cohorts := map[string]bool{}
	for _, obj := range state.Objects {
		if obj.Cohort != "" && obj.State != "failed" {
			cohorts[obj.Cohort] = true
		}
	}
	for cohort := range cohorts {
		if err = start(cohort); err != nil {
			return err
		}
	}
	log.Info("external source object isolation prepared", zap.String("capability", objectIsolationCapability), zap.String("stateFile", o.ObjectStateFile), zap.Int("configured", len(state.Objects)), zap.Int("failed", state.Counts["failed"]))
	lastRetryError := ""
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancel()
			for len(workers) > 0 {
				exit := <-done
				delete(workers, exit.cohort)
			}
			for i := range state.Objects {
				if state.Objects[i].State != "failed" {
					state.Objects[i].State = "paused"
					state.Objects[i].WorkerPID = 0
				}
			}
			return state.save(o.ObjectStateFile)
		case exit := <-done:
			delete(workers, exit.cohort)
			var indexes []int
			for i, obj := range state.Objects {
				if obj.Cohort == exit.cohort && obj.State != "failed" {
					indexes = append(indexes, i)
				}
			}
			child := isolationOptions(o, exit.cohort)
			checkpoint, found, loadErr := loadCohort(&child)
			if loadErr != nil {
				return loadErr
			}
			failed := 0
			for _, i := range indexes {
				obj := &state.Objects[i]
				if obj.Resnapshot {
					child.SnapshotMode = SnapshotTruncate
				}
				stage, checkErr := prepareIsolatedObject(ctx, &child, ext, mapping, mapping.Tables[i], target, found)
				if ctx.Err() != nil {
					break
				}
				if checkErr != nil {
					if sharedObjectDependencyError(checkErr) {
						return checkErr
					}
					classifyObjectFailure(ext, obj, stage, checkErr)
					obj.Cohort = ""
					failed++
				} else {
					obj.State = "initializing"
					obj.WorkerPID = 0
				}
			}
			if ctx.Err() != nil {
				continue
			}
			if failed == 0 {
				// A child fault without a proven object-specific initialization
				// failure belongs to the task, never to every selected object.
				return isolationWorkerFailure(o.ObjectStateFile+"."+exit.cohort+".mapping.json.error.json", exit.cohort)
			} else {
				repairSnapshotCohorts(state, map[string][]int{exit.cohort: indexes}, map[string]bool{exit.cohort: found && strings.HasPrefix(checkpoint.Position.File, "snapshot:")})
			}
			log.Warn("external source object worker exited", zap.String("cohort", exit.cohort), zap.Int("initializationFailures", failed), zap.Error(exit.err))
			if err = state.save(o.ObjectStateFile); err != nil {
				return err
			}
			if failed > 0 {
				for _, i := range indexes {
					obj := state.Objects[i]
					if obj.State != "failed" {
						if err = start(obj.Cohort); err != nil {
							return err
						}
					}
				}
			}

		case <-ticker.C:
			changed := false
			requests, readErr := readObjectRetries(o.ObjectRetryFile)
			if readErr != nil {
				message := externalsource.RedactError(readErr).Error()
				if lastRetryError != message {
					log.Warn("external source rejected object retry requests", zap.String("reason", message))
					lastRetryError = message
				}
			} else {
				lastRetryError = ""
			}
			for _, request := range requests {
				if containsRetry(state.RetryIDs, request.ID) {
					continue
				}
				index := -1
				for i, obj := range state.Objects {
					if strings.EqualFold(obj.Source, request.Source) {
						index = i
						break
					}
				}
				if index < 0 {
					state.RetryIDs = append(state.RetryIDs, request.ID)
					changed = true
					log.Warn("external source rejected an unknown retry object", zap.String("source", request.Source), zap.String("retryID", request.ID))
					continue
				}
				latest, mappingErr := loadIsolationMapping(o)
				if mappingErr == nil && isolationIdentity(o, latest) != state.Identity {
					mappingErr = isolationError("retry cannot change active task membership or global mapping settings")
				}
				if mappingErr == nil {
					mappingErr = updateFailedRules(state, latest)
				}
				if mappingErr != nil {
					state.RetryIDs = append(state.RetryIDs, request.ID)
					changed = true
					log.Warn("external source rejected changed retry mapping", zap.String("source", request.Source), zap.Error(externalsource.RedactError(mappingErr)))
					continue
				}
				mapping = latest
				obj := &state.Objects[index]
				state.RetryIDs = append(state.RetryIDs, request.ID)
				changed = true
				if obj.State != "failed" {
					continue
				}
				// A fresh cohort has no access to base's moving checkpoint. Repeated
				// restarts after interruption resume this object's own checkpoint.
				obj.Cohort = isolationHash([]string{obj.Source, obj.RuleHash, request.ID})[:24]
				child := isolationOptions(o, obj.Cohort)
				child.SnapshotMode = SnapshotTruncate
				_, found, loadErr := loadCohort(&child)
				if loadErr != nil {
					return loadErr
				}
				stage, checkErr := prepareIsolatedObject(ctx, &child, ext, mapping, mapping.Tables[index], target, found)
				if ctx.Err() != nil {
					return nil
				}
				if checkErr != nil {
					if sharedObjectDependencyError(checkErr) {
						log.Warn("external source object retry blocked by a shared dependency", zap.String("source", request.Source), zap.Error(externalsource.RedactError(checkErr)))
						continue
					}
					classifyObjectFailure(ext, obj, stage, checkErr)
					continue
				}
				obj.State = "initializing"
				obj.Stage = "snapshot"
				obj.Code = ""
				obj.Reason = ""
				obj.Resnapshot = true
				if err = state.save(o.ObjectStateFile); err != nil {
					return err
				}
				if err = start(obj.Cohort); err != nil {
					return err
				}
			}
			for cohort := range workers {
				child := isolationOptions(o, cohort)
				ckpt, found, loadErr := loadCohort(&child)
				if loadErr != nil && targetConnectionLost(loadErr) {
					// The progress of the workers is only reported here; a
					// target that does not answer now leaves it for the next
					// tick instead of stopping every worker of the task.
					log.Warn("external source cannot read the progress of object workers now", zap.Error(externalsource.RedactError(loadErr)))
					break
				}
				if loadErr != nil {
					return loadErr
				}
				if !found {
					continue
				}
				phase := "running"
				stage := "stream"
				if strings.HasPrefix(ckpt.Position.File, "snapshot:") {
					phase = "initializing"
					stage = "snapshot"
				}
				for i := range state.Objects {
					obj := &state.Objects[i]
					if obj.Cohort == cohort && obj.State != "failed" {
						if obj.State == phase && obj.Checkpoint != nil && *obj.Checkpoint == ckpt {
							continue
						}
						obj.State = phase
						obj.Stage = stage
						point := ckpt
						obj.Checkpoint = &point
						changed = true
					}
				}
			}
			if changed {
				if err = state.save(o.ObjectStateFile); err != nil {
					return err
				}
			}
		}
	}
}

func containsRetry(ids []string, id string) bool {
	for _, seen := range ids {
		if seen == id {
			return true
		}
	}
	return false
}

func readObjectRetries(path string) ([]objectRetry, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read object retries")
	}
	var requests []objectRetry
	if err = json.Unmarshal(data, &requests); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode object retries")
	}
	for _, r := range requests {
		if strings.TrimSpace(r.ID) == "" || strings.TrimSpace(r.Source) == "" {
			return nil, isolationError("object retry requires id and source")
		}
	}
	return requests, nil
}

type isolationExit struct {
	cohort string
	err    error
}

func isolationChildArgs(args []string, o *Options, mapping string) []string {
	overrides := map[string]string{"object-failure-policy": "stop", "object-state-file": "", "object-retry-file": "", "mapping": mapping, "applier-name": o.ApplierName, "source-id": o.SourceID, "pprof-addr": "", "snapshot": o.SnapshotMode, "log-file": "", "object-worker-parent": strconv.Itoa(os.Getpid())}
	overrides["oracle-flashback"] = o.Oracle.Flashback
	if !o.BaseTablesOnly {
		overrides["oracle-view-inline-key-join"] = strconv.FormatBool(o.Oracle.ViewInlineKeyJoin)
	}
	overrides["logminer-txn-state-dir"] = o.LogMinerTxnStateDir
	overrides["logminer-window-state-dir"] = o.LogMinerWindowStateDir
	overrides["object-worker-error-file"] = mapping + ".error.json"
	var result []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		key := strings.TrimLeft(arg, "-")
		key, _, equal := strings.Cut(key, "=")
		if strings.HasPrefix(arg, "-") {
			if _, ok := overrides[key]; ok {
				if !equal && key != "oracle-view-inline-key-join" && i+1 < len(args) {
					i++
				}
				continue
			}
		}
		result = append(result, arg)
	}
	keys := make([]string, 0, len(overrides))
	for key := range overrides {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		result = append(result, "--"+key+"="+overrides[key])
	}
	return result
}

func startIsolationChild(ctx context.Context, o *Options, mapping, cohort string, done chan<- isolationExit) (*exec.Cmd, error) {
	if err := os.Remove(mapping + ".error.json"); err != nil && !os.IsNotExist(err) {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "clear prior worker failure")
	}
	binary, err := os.Executable()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "find object worker binary")
	}
	cmd := exec.CommandContext(ctx, binary, isolationChildArgs(os.Args[1:], o, mapping)...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "open object worker log")
	}
	cmd.Stderr = cmd.Stdout
	if err = cmd.Start(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "start object worker")
	}
	go func() {
		scanner := bufio.NewScanner(pipe)
		scanner.Buffer(make([]byte, 4096), 4<<20)
		for scanner.Scan() {
			log.Info("external source object worker log", zap.String("cohort", cohort), zap.Int("workerPID", cmd.Process.Pid), zap.String("workerLog", externalsource.RedactSecrets(scanner.Text())))
		}
		pipe.Close()
		err := cmd.Wait()
		done <- isolationExit{cohort: cohort, err: err}
	}()
	return cmd, nil
}

func repairSnapshotCohorts(state *objectIsolationState, original map[string][]int, snapshots map[string]bool) {
	for cohort, indexes := range original {
		if !snapshots[cohort] {
			continue
		}
		var remaining []int
		for _, i := range indexes {
			if state.Objects[i].State != "failed" {
				remaining = append(remaining, i)
			}
		}
		if len(remaining) == len(indexes) {
			continue
		}
		next := isolationHash([]any{cohort, remaining})[:24]
		for _, i := range remaining {
			state.Objects[i].Cohort = next
			state.Objects[i].Resnapshot = true
		}
	}
}

func updateFailedRules(state *objectIsolationState, mapping *externalsource.MappingConfig) error {
	if len(state.Objects) != len(mapping.Tables) {
		return isolationError("retry cannot add or remove selected objects")
	}
	for i, obj := range state.Objects {
		rule := mapping.Tables[i]
		if obj.Source != rule.Source || obj.RuleHash != isolationHash(rule) && obj.State != "failed" {
			return isolationError("retry cannot change a healthy object's mapping")
		}
	}
	for i, rule := range mapping.Tables {
		obj := &state.Objects[i]
		if obj.RuleHash != isolationHash(rule) {
			obj.RuleHash = isolationHash(rule)
			obj.Key = rule.Key
			obj.Cohort = ""
			obj.Checkpoint = nil
		}
	}
	return nil
}

type objectWorkerFailure struct {
	Version int    `json:"version"`
	Fatal   bool   `json:"fatal"`
	Reason  string `json:"reason"`
}

func isolationWorkerFailure(path, cohort string) error {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return errors.ErrExternalSourceCapture.GenWithStackByArgs("isolated worker " + cohort + " exited without an error report; inspect workerLog")
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read worker failure")
	}
	var failure objectWorkerFailure
	if err = json.Unmarshal(data, &failure); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode worker failure")
	}
	if failure.Version != 1 {
		return isolationError("unsupported worker failure report")
	}
	reason := externalsource.RedactSecrets(failure.Reason)
	if failure.Fatal {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(reason)
	}
	return errors.ErrExternalSourceCapture.GenWithStackByArgs(reason)
}

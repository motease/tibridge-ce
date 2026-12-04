// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.etcd.io/bbolt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type ddlJournalIdentity struct {
	SourceID, Binding string
	Start             LSN
	ControlInstance   string
	Producer          *ddlProducerIdentity
	Captures          map[string]ddlCaptureIdentity
	Instances         map[int64]string
}
type ddlPendingCommit struct {
	Commit      LSN
	Entries     []ddlOrderedEntry
	Digest      string
	After       map[int64]string
	Publication *ddlPublicationPlan
	NoChanges   bool
}
type ddlJournalState struct {
	Version   int
	Identity  ddlJournalIdentity
	Confirmed LSN
	Instances map[int64]string
	Pending   *ddlPendingCommit
	Catalogs  map[int64]ddlTableCatalog
	Captures  map[string]ddlCaptureIdentity
	History   map[int64]LSN
}
type ddlCommitJournal struct {
	db                   *bbolt.DB
	identity             ddlJournalIdentity
	maxEntries, maxBytes int
}

var ddlStateBucket = []byte("ordered-ddl-v4")
var ddlStateKey = []byte("state")

func openDDLCommitJournal(directory string, identity ddlJournalIdentity, maxEntries, maxBytes int) (*ddlCommitJournal, error) {
	binding, err := hex.DecodeString(identity.Binding)
	if !filepath.IsAbs(directory) || !strings.HasPrefix(identity.SourceID, "mssql:") || len(identity.SourceID) > 1024 || err != nil || len(binding) != 32 || identity.Start.IsZero() || maxEntries <= 0 || maxEntries > 100000 || maxBytes < 4096 || maxBytes > 64<<20 {
		return nil, errSchema("native DDL journal requires original source binding and bounded absolute storage")
	}
	if _, err := orderDDLCommit(identity.Start, identity.Instances, nil, nil, maxEntries, maxBytes); err != nil {
		return nil, err
	}
	if err := validateDDLCaptures(identity, identity.Instances, identity.Captures); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "create native DDL journal directory")
	}
	file := filepath.Join(directory, "ordered-ddl.db")
	_, statErr := os.Stat(file)
	existing := statErr == nil
	if statErr != nil && !os.IsNotExist(statErr) {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, statErr, "inspect native DDL journal")
	}
	db, err := bbolt.Open(file, 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "open native DDL journal")
	}
	// Freeze caller-owned maps before binding the journal.
	encoded, err := json.Marshal(identity)
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "encode native DDL journal identity")
	}
	var frozen ddlJournalIdentity
	if err := json.Unmarshal(encoded, &frozen); err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "freeze native DDL journal identity")
	}
	j := &ddlCommitJournal{db: db, identity: frozen, maxEntries: maxEntries, maxBytes: maxBytes}
	err = j.update(func(tx *bbolt.Tx) error {
		if existing && (tx.Bucket(ddlStateBucket) == nil || tx.Bucket(ddlStateBucket).Get(ddlStateKey) == nil) {
			return errSchema("existing native DDL journal has no original state; refusing adoption")
		}
		bucket, err := tx.CreateBucketIfNotExists(ddlStateBucket)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceCapture, err, "create native DDL journal bucket")
		}
		if bucket.Get(ddlStateKey) != nil {
			_, err := j.read(tx)
			return err
		}
		return j.write(tx, ddlJournalState{Version: 4, Identity: frozen, Confirmed: frozen.Start, Instances: frozen.Instances, Captures: frozen.Captures, History: initialDDLHistory(frozen)})
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return j, nil
}

func (j *ddlCommitJournal) read(tx *bbolt.Tx) (ddlJournalState, error) {
	var state ddlJournalState
	bucket := tx.Bucket(ddlStateBucket)
	if bucket == nil {
		return state, errSchema("native DDL journal state missing")
	}
	raw := bucket.Get(ddlStateKey)
	if len(raw) < 32 || len(raw) > j.maxBytes {
		return state, errSchema("native DDL journal state exceeds encoded budget")
	}
	sum := sha256.Sum256(raw[32:])
	if !bytes.Equal(sum[:], raw[:32]) {
		return state, errSchema("native DDL journal state checksum differs")
	}
	if err := json.Unmarshal(raw[32:], &state); err != nil {
		return state, errors.WrapError(errors.ErrExternalSourceCapture, err, "decode native DDL journal state")
	}
	a, _ := json.Marshal(state.Identity)
	b, _ := json.Marshal(j.identity)
	if state.Version != 4 || !bytes.Equal(a, b) || state.Confirmed.Compare(state.Identity.Start) < 0 {
		return state, errSchema("native DDL journal belongs to another original source or format")
	}
	if _, err := orderDDLCommit(state.Confirmed, state.Instances, nil, nil, j.maxEntries, j.maxBytes); err != nil {
		return state, err
	}
	if err := validateDDLCaptures(state.Identity, state.Instances, state.Captures); err != nil {
		return state, err
	}

	if state.Identity.ControlInstance != "" {
		if len(state.History) != len(state.Instances)+1 {
			return state, errSchema("native DDL independent history boundaries are missing")
		}
		for _, pin := range state.Captures {
			if state.History[pin.TableID].Compare(state.Identity.Start) < 0 {
				return state, errSchema("native DDL independent history boundary moved behind bootstrap")
			}
		}
	}
	if state.Pending != nil {
		p := state.Pending
		if len(p.Entries) == 0 && !p.NoChanges || p.Commit.Compare(state.Confirmed) <= 0 {
			return state, errSchema("native DDL pending commit does not follow confirmed boundary")
		}
		var rows []ddlNativeRow
		var events []ddlNativeBoundary
		for _, entry := range p.Entries {
			if (entry.Row == nil) == (entry.DDL == nil) {
				return state, errSchema("native DDL pending entry is ambiguous")
			}
			if entry.Row != nil {
				rows = append(rows, *entry.Row)
			} else {
				events = append(events, *entry.DDL)
			}
		}
		entries, err := orderDDLCommit(p.Commit, state.Instances, rows, events, j.maxEntries, j.maxBytes)
		if err != nil {
			return state, err
		}
		if _, err := ddlAfterCaptures(state.Identity, state.Instances, state.Captures, entries); err != nil {
			return state, err
		}
		if _, err := advanceDDLHistory(state, entries); err != nil {
			return state, err
		}
		expected, err := makeDDLPending(p.Commit, state.Instances, entries)
		if err != nil {
			return state, err
		}
		if p.Publication != nil {
			plan, err := compileDDLPublication(state, p.Publication.Before, p.Publication.Base, p.Publication.BaseCursor, state.Catalogs)
			if err != nil {
				return state, err
			}
			if !ddlEqual(plan, p.Publication) {
				return state, errSchema("native DDL persisted publication differs from original history")
			}
			expected.Publication = plan
		}
		a, _ := json.Marshal(expected)
		b, _ := json.Marshal(p)
		if !bytes.Equal(a, b) {
			return state, errSchema("native DDL pending history or digest differs")
		}
	}
	return state, nil
}
func (j *ddlCommitJournal) write(tx *bbolt.Tx, state ddlJournalState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "encode native DDL journal state")
	}
	if len(raw) > j.maxBytes-32 {
		return errSchema("native DDL journal exceeds aggregate encoded byte budget")
	}
	sum := sha256.Sum256(raw)
	data := append(sum[:], raw...)
	if err := tx.Bucket(ddlStateBucket).Put(ddlStateKey, data); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "persist native DDL journal state")
	}
	return nil
}
func makeDDLPending(commit LSN, initial map[int64]string, entries []ddlOrderedEntry) (*ddlPendingCommit, error) {
	raw, err := json.Marshal(entries)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCapture, err, "encode native DDL pending commit")
	}
	sum := sha256.Sum256(raw)
	after := make(map[int64]string, len(initial))
	for id, instance := range initial {
		after[id] = instance
	}
	for _, entry := range entries {
		if entry.DDL != nil {
			after[entry.DDL.TableID] = entry.DDL.AfterInstance
		}
	}
	return &ddlPendingCommit{Commit: commit, Entries: entries, Digest: hex.EncodeToString(sum[:]), After: after, NoChanges: len(entries) == 0}, nil
}
func (j *ddlCommitJournal) update(action func(*bbolt.Tx) error) error {
	var callbackErr error
	err := j.db.Update(func(tx *bbolt.Tx) error { callbackErr = action(tx); return callbackErr })
	if callbackErr != nil {
		return callbackErr
	}
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "commit native DDL journal transaction")
	}
	return nil
}
func (j *ddlCommitJournal) load() (state ddlJournalState, err error) {
	var callbackErr error
	err = j.db.View(func(tx *bbolt.Tx) error { state, callbackErr = j.read(tx); return callbackErr })
	if callbackErr != nil {
		return state, callbackErr
	}
	if err != nil {
		return state, errors.WrapError(errors.ErrExternalSourceCapture, err, "read native DDL journal transaction")
	}
	return state, nil
}
func (j *ddlCommitJournal) stage(commit LSN, rows []ddlNativeRow, events []ddlNativeBoundary) error {
	return j.stageGroup(commit, rows, events, false)
}
func (j *ddlCommitJournal) stageGroup(commit LSN, rows []ddlNativeRow, events []ddlNativeBoundary, noChanges bool) error {
	return j.update(func(tx *bbolt.Tx) error {
		state, err := j.read(tx)
		if err != nil {
			return err
		}
		if commit.Compare(state.Confirmed) <= 0 {
			return errSchema("native DDL staging cannot replace a confirmed commit")
		}
		entries, err := orderDDLCommit(commit, state.Instances, rows, events, j.maxEntries, j.maxBytes)
		if err != nil {
			return err
		}
		if (len(entries) == 0) != noChanges {
			return errSchema("native DDL pending commit cannot be empty")
		}
		if _, err := ddlAfterCaptures(state.Identity, state.Instances, state.Captures, entries); err != nil {
			return err
		}
		if _, err := advanceDDLHistory(state, entries); err != nil {
			return err
		}
		pending, err := makeDDLPending(commit, state.Instances, entries)
		if err != nil {
			return err
		}
		if state.Pending != nil {
			pending.Publication = state.Pending.Publication
			a, _ := json.Marshal(state.Pending)
			b, _ := json.Marshal(pending)
			if bytes.Equal(a, b) {
				return nil
			}
			return errSchema("native DDL pending commit must be recovered before replacement")
		}
		state.Pending = pending
		return j.write(tx, state)
	})
}

// acknowledge is called only after the capture layer has verified the entire
// pending commit against its actual durable publisher receipt. The journal
// cannot infer publication from a successful write call or partial prefix.
func (j *ddlCommitJournal) acknowledge(commit LSN, digest string) error {
	return j.update(func(tx *bbolt.Tx) error {
		state, err := j.read(tx)
		if err != nil {
			return err
		}
		if state.Pending == nil || state.Pending.Commit != commit || state.Pending.Digest != digest {
			return errSchema("native DDL acknowledgement does not cover original pending commit")
		}
		if state.Pending.Publication != nil {
			state.Catalogs = state.Pending.Publication.AfterCatalogs
		}
		nextCaptures, err := ddlAfterCaptures(state.Identity, state.Instances, state.Captures, state.Pending.Entries)
		if err != nil {
			return err
		}
		nextHistory, err := advanceDDLHistory(state, state.Pending.Entries)
		if err != nil {
			return err
		}
		state.History = nextHistory
		state.Captures = nextCaptures
		state.Confirmed = commit
		state.Instances = state.Pending.After
		state.Pending = nil
		return j.write(tx, state)
	})
}
func (j *ddlCommitJournal) close() error {
	if err := j.db.Close(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCapture, err, "close native DDL journal")
	}
	return nil
}

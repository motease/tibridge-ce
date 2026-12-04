// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/txnfile"
	"go.etcd.io/bbolt"
)

var ddlBootstrapMeta = []byte("meta")
var ddlBootstrapFrames = []byte("frames")

type ddlBootstrapHeader struct {
	Version                               int
	Binding, SourceID, Generation, Schema string
	State                                 json.RawMessage
	Start                                 externalsource.Checkpoint
	Cursor                                txnfile.Cursor
	Bytes                                 int64
}

type ddlBootstrapArtifact struct {
	db                *bbolt.DB
	binding, sourceID string
	limit             int64
	header            ddlBootstrapHeader
	codec             *txnfile.Codec
}

func openDDLBootstrap(dir, binding, sourceID string, limit int64) (*ddlBootstrapArtifact, error) {
	if binding == "" || sourceID == "" || limit < 4096 || limit > 1<<30 {
		return nil, errUnsupported("Oracle private bootstrap requires an identity and bounded artifact")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "create Oracle bootstrap artifact directory")
	}
	db, err := bbolt.Open(filepath.Join(dir, "ddl-bootstrap.db"), 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open Oracle bootstrap artifact")
	}
	a := &ddlBootstrapArtifact{db: db, binding: binding, sourceID: sourceID, limit: limit}
	err = db.Update(func(tx *bbolt.Tx) error {
		meta, err := tx.CreateBucketIfNotExists(ddlBootstrapMeta)
		if err != nil {
			return err
		}
		identity := binding + ":" + sourceID
		if previous := meta.Get([]byte("binding")); previous != nil && string(previous) != identity {
			return errSchema("Oracle bootstrap artifact belongs to another original source")
		}
		if err := meta.Put([]byte("binding"), []byte(identity)); err != nil {
			return err
		}
		_, err = tx.CreateBucketIfNotExists(ddlBootstrapFrames)
		return err
	})
	if err == nil {
		var f *os.File
		f, err = os.Open(dir)
		if err == nil {
			err = f.Sync()
			f.Close()
		}
	}
	if err != nil {
		db.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "initialize Oracle bootstrap artifact")
	}
	return a, nil
}

func (a *ddlBootstrapArtifact) close() error { return a.db.Close() }

func (a *ddlBootstrapArtifact) begin(state *ddlSchemaState, start externalsource.Checkpoint) error {
	if state == nil || state.SourceID != a.sourceID || start.Position.Offset != state.ThroughSCN || CurrentSnapshot(start.Position) {
		return errSchema("Oracle bootstrap artifact requires its frozen AS OF boundary")
	}
	_, _, snapshot, err := parseSnapshotPosition(start.Position)
	if err != nil || !snapshot {
		return errSchema("Oracle bootstrap artifact has no native snapshot boundary")
	}
	event, err := state.event(state.Epochs[0])
	if err != nil {
		return err
	}
	schema, err := commonOracleDDLSchema(event, state.SourceID, state.Namespaces, state.Charset, state.NCharset)
	if err != nil {
		return err
	}
	schemaBytes, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return err
	}
	data, err := json.Marshal(state)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle bootstrap catalog")
	}
	generation := ddlIdentityDigest(append(append([]byte(nil), data...), []byte(start.Position.String())...))
	header := ddlBootstrapHeader{Version: 1, Binding: a.binding, SourceID: a.sourceID, Generation: generation, Schema: ddlIdentityDigest(schemaBytes), State: data, Start: start, Bytes: int64(len(data))}
	codec, err := txnfile.NewCodec(txnfile.Stream{ID: generation, SourceID: a.sourceID, Binding: a.binding, SchemaEvolution: true}, a.limit)
	if err != nil {
		return err
	}
	err = a.db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket(ddlBootstrapMeta).Get([]byte("ready")) != nil {
			return errSchema("Oracle completed bootstrap artifact is immutable")
		}
		if err := tx.DeleteBucket(ddlBootstrapFrames); err != nil {
			return err
		}
		_, err := tx.CreateBucket(ddlBootstrapFrames)
		return err
	})
	if err != nil {
		return err
	}
	a.header, a.codec = header, codec
	return nil
}

func (a *ddlBootstrapArtifact) Apply(ctx context.Context, txn *externalsource.Txn) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if a.codec == nil || txn == nil {
		return false, errSchema("Oracle bootstrap materialization has no private generation")
	}
	record := txnfile.Record{Origin: txnfile.Origin{Instance: a.sourceID, Transaction: "bootstrap:" + a.header.Generation + ":" + strconv.FormatUint(txn.CommitSeq, 10)}, Schema: a.header.Schema, Txn: *txn}
	if txn.Snapshot {
		record.SnapshotID = a.header.Generation
	} else {
		record.SnapshotEnd = a.header.Generation
	}
	data, next, err := a.codec.Encode(a.header.Cursor, record)
	if err != nil {
		return false, err
	}
	if int64(len(data)) > a.limit-a.header.Bytes || next.Sequence > maxSnapshotBatches+1 {
		return false, errUnsupported("Oracle bootstrap artifact exceeds its aggregate snapshot budget")
	}
	err = a.db.Update(func(tx *bbolt.Tx) error {
		if tx.Bucket(ddlBootstrapMeta).Get([]byte("ready")) != nil {
			return errSchema("Oracle completed bootstrap artifact cannot accept more rows")
		}
		return tx.Bucket(ddlBootstrapFrames).Put(encodeUint64(next.Sequence), data)
	})
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "store Oracle private snapshot frame")
	}
	a.header.Cursor = next
	a.header.Bytes += int64(len(data))
	return true, nil
}

func (a *ddlBootstrapArtifact) Watermark() externalsource.Checkpoint {
	return externalsource.Checkpoint{}
}

func (a *ddlBootstrapArtifact) complete(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity) error {
	if a.codec == nil {
		return errSchema("Oracle bootstrap has no materialized generation")
	}
	data, err := json.Marshal(a.header)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle ready bootstrap")
	}
	if a.header.Bytes+int64(len(data)) > a.limit {
		return errUnsupported("Oracle bootstrap metadata exceeds its aggregate snapshot budget")
	}
	// Validate the whole private chain before making it readable for publication.
	if _, err := a.validate(ctx, p, id, a.header, nil); err != nil {
		return err
	}
	return a.db.Update(func(tx *bbolt.Tx) error {
		meta := tx.Bucket(ddlBootstrapMeta)
		if old := meta.Get([]byte("ready")); old != nil && string(old) != string(data) {
			return errSchema("Oracle bootstrap ready boundary is immutable")
		}
		return meta.Put([]byte("ready"), data)
	})
}

func (a *ddlBootstrapArtifact) load(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity) (*ddlSchemaState, bool, error) {
	var data []byte
	if err := a.db.View(func(tx *bbolt.Tx) error {
		data = append(data, tx.Bucket(ddlBootstrapMeta).Get([]byte("ready"))...)
		return nil
	}); err != nil {
		return nil, false, err
	}
	if len(data) == 0 {
		return nil, false, nil
	}
	if int64(len(data)) > a.limit {
		return nil, false, errSchema("Oracle bootstrap ready metadata exceeds its budget")
	}
	var header ddlBootstrapHeader
	if err := json.Unmarshal(data, &header); err != nil {
		return nil, false, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle bootstrap ready metadata")
	}
	state, err := a.validate(ctx, p, id, header, nil)
	if err != nil {
		return nil, false, err
	}
	a.header = header
	a.codec, err = txnfile.NewCodec(txnfile.Stream{ID: header.Generation, SourceID: a.sourceID, Binding: a.binding, SchemaEvolution: true}, a.limit)
	return state, err == nil, err
}

func (a *ddlBootstrapArtifact) validate(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity, h ddlBootstrapHeader, apply func(*externalsource.Txn) error) (*ddlSchemaState, error) {
	binding, err := ddlProducerIdentityDigest(id)
	if err != nil {
		return nil, err
	}
	if h.Version != 1 || h.Binding != binding || h.Binding != a.binding || h.SourceID != a.sourceID || h.Bytes > a.limit || h.Cursor.Sequence == 0 {
		return nil, errSchema("Oracle bootstrap original identity or complete frame chain is missing")
	}
	state, err := restoreDDLSchemaState(h.State, p, a.sourceID, p.MaxBytes)
	if err != nil {
		return nil, err
	}
	scn, restart, snapshot, err := parseSnapshotPosition(h.Start.Position)
	if err != nil || !snapshot || CurrentSnapshot(h.Start.Position) || scn != state.ThroughSCN || state.ThroughSCN < id.StartSCN || h.Start.CommitSeq != scn<<ordinalBits || restart == 0 || restart > scn || len(state.Epochs) != 1 {
		return nil, errSchema("Oracle bootstrap native snapshot boundary differs from its frozen catalog")
	}
	event, err := state.event(state.Epochs[0])
	if err != nil {
		return nil, err
	}
	schema, err := commonOracleDDLSchema(event, a.sourceID, state.Namespaces, state.Charset, state.NCharset)
	if err != nil {
		return nil, err
	}
	schemaBytes, err := txnfile.EncodeSchema(schema)
	if err != nil {
		return nil, err
	}
	generation := ddlIdentityDigest(append(append([]byte(nil), h.State...), []byte(h.Start.Position.String())...))
	if h.Schema != ddlIdentityDigest(schemaBytes) || h.Generation != generation {
		return nil, errSchema("Oracle bootstrap frozen schema or generation changed")
	}
	codec, err := txnfile.NewCodec(txnfile.Stream{ID: h.Generation, SourceID: a.sourceID, Binding: a.binding, SchemaEvolution: true}, a.limit)
	if err != nil {
		return nil, err
	}
	var cursor txnfile.Cursor
	bytes := int64(len(h.State))
	lastSeq := h.Start.CommitSeq
	ended := false
	err = a.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(ddlBootstrapFrames).ForEach(func(key, data []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if ended || string(key) != string(encodeUint64(cursor.Sequence+1)) || int64(len(data)) > a.limit-bytes {
				return errSchema("Oracle bootstrap frame order or aggregate budget changed")
			}
			record, next, err := codec.Decode(cursor, data)
			if err != nil {
				return err
			}
			txn := record.Txn
			if record.Schema != h.Schema || record.Origin.Instance != a.sourceID || record.DDL != nil || txn.CommitSeq <= lastSeq || txn.Checkpoint != nil {
				return errSchema("Oracle bootstrap frame has a different schema or source order")
			}
			if txn.Snapshot {
				if record.SnapshotID != h.Generation || txn.CommitSeq>>ordinalBits != scn || txn.CommitSeq&maxOrdinal >= heartbeatOrder || txn.Position != h.Start.Position {
					return errSchema("Oracle bootstrap snapshot frame escaped its native boundary")
				}
			} else {
				endSeq, err := CommitSeq(scn, heartbeatOrder)
				if err != nil {
					return errUnsupported(err.Error())
				}
				if record.SnapshotEnd != h.Generation || len(txn.Rows) != 0 || txn.CommitSeq != endSeq || txn.Position != restartPosition(restart) {
					return errSchema("Oracle bootstrap completion barrier differs from its native restart boundary")
				}
				ended = true
			}
			if apply != nil {
				if err := apply(&txn); err != nil {
					return err
				}
			}
			cursor = next
			bytes += int64(len(data))
			lastSeq = txn.CommitSeq
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	if !ended || cursor != h.Cursor || bytes != h.Bytes {
		return nil, errSchema("Oracle bootstrap complete frame chain is truncated")
	}
	return state, nil
}

// Validate every frame before the first public Apply. A restarted sink handles
// its own durable deduplication; this artifact never invents acknowledgements.
func (a *ddlBootstrapArtifact) publish(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity, sink externalsource.TxnSink) error {
	_, ready, err := a.load(ctx, p, id)
	if err != nil {
		return err
	}
	if !ready {
		return errSchema("Oracle incomplete private bootstrap cannot be published")
	}
	_, err = a.validate(ctx, p, id, a.header, func(txn *externalsource.Txn) error { _, err := sink.Apply(ctx, txn); return err })
	return err
}

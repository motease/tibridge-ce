// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package txnfile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/fsutil"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
)

const (
	metadataLimit = 64 << 10
	schemaLimit   = 1 << 20
)

type localState struct {
	Version int
	Stream  string
	Cursor  Cursor
	Spec    *Stream `json:",omitempty"`
}

// LocalReader reads a single source stream through the existing TiCDC storage
// API. The directory must already exist on a trusted local filesystem. Readers
// only expose the durable publication watermark, never pending transactions.
// Callers own their independent, target-bound consumer checkpoints.
type LocalReader struct {
	storage storeapi.Storage
	dir     string
	codec   *Codec
}

// LocalPublisher serializes writers with TiCDC's existing FileLock. Publication
// adds file/directory sync around LocalStorage's atomic writes and renames.
// No files are garbage collected. Budget includes retained and pending files,
// with space reserved for publication metadata, not filesystem allocation size.
// The trusted directory has one publisher; other processes must not mutate its
// files. Reopen inventories all retained bytes before resuming publication.
type LocalPublisher struct {
	*LocalReader
	mu         sync.Mutex
	lock       *fsutil.FileLock
	tail       Cursor
	budget     int64
	closed     bool
	poisoned   bool
	usedBytes  int64
	usageKnown bool
}

func localReader(dir string, codec *Codec) (*LocalReader, error) {
	if codec == nil || !filepath.IsAbs(dir) {
		return nil, invalid("local stream requires a codec and absolute existing directory")
	}
	dir = filepath.Clean(dir)
	info, err := os.Stat(dir)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "stat local transaction directory")
	}
	if !info.IsDir() {
		return nil, invalid("local transaction path is not a directory")
	}
	s, err := objstore.NewLocalStorage(dir)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open existing local storage")
	}
	return &LocalReader{storage: s, dir: dir, codec: codec}, nil
}

// OpenLocalReader performs no writes and rejects a different source binding.
func OpenLocalReader(ctx context.Context, dir string, codec *Codec) (*LocalReader, error) {
	r, err := localReader(dir, codec)
	if err != nil {
		return nil, err
	}
	if _, err := r.state(ctx, "stream.json"); err != nil {
		r.storage.Close()
		return nil, err
	}
	return r, nil
}

// OpenLocalStream discovers the source-neutral stream identity from its public
// manifest. It never opens a source database or requires source credentials.
func OpenLocalStream(ctx context.Context, dir string, maxRecordBytes int64) (*LocalReader, error) {
	r, err := localReader(dir, &Codec{})
	if err != nil {
		return nil, err
	}
	b, err := r.read(ctx, "stream.json", metadataLimit)
	if err != nil {
		r.Close()
		return nil, err
	}
	var state localState
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&state); err != nil {
		r.Close()
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "discover local transaction stream")
	}
	if err := d.Decode(new(any)); err != io.EOF || state.Spec == nil {
		r.Close()
		return nil, invalid("public stream manifest requires complete source/configuration identity")
	}
	c, err := NewCodec(*state.Spec, maxRecordBytes)
	if err != nil {
		r.Close()
		return nil, err
	}
	r.codec = c
	if _, err := r.state(ctx, "stream.json"); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// OpenLocalPublisher validates the entire retained chain and schemas before
// resuming. Complete files left before a watermark update are adopted only
// after validation and sync. The caller must derive source resume state from
// Tail, rather than assuming the last publish response was received.
func OpenLocalPublisher(ctx context.Context, dir string, codec *Codec, maxBytes int64) (_ *LocalPublisher, err error) {
	if maxBytes == 0 {
		maxBytes = 1 << 30
	}
	if maxBytes < metadataLimit || maxBytes > 1<<50 {
		return nil, invalid("invalid local transaction storage budget")
	}
	r, err := localReader(dir, codec)
	if err != nil {
		return nil, err
	}
	p := &LocalPublisher{LocalReader: r, budget: maxBytes}
	dir = r.dir
	defer func() {
		if err != nil {
			_ = p.Close()
		}
	}()
	p.lock, err = fsutil.NewFileLock(filepath.Join(dir, ".publisher.lock"))
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open transaction publisher lock")
	}
	if err := p.lock.Lock(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "lock transaction publisher")
	}
	// The directory is provisioned by the caller. Persist its directory entry
	// as well, rather than assuming an earlier mkdir was durable.
	if err := syncPath(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	exists, err := r.storage.FileExists(ctx, "stream.json")
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "find transaction stream manifest")
	}
	if exists {
		if _, err := r.state(ctx, "stream.json"); err != nil {
			return nil, err
		}
	} else {
		// A missing manifest is only initializable in an empty directory.
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "inspect new transaction directory")
		}
		for _, entry := range entries {
			if entry.Name() != ".publisher.lock" && !strings.HasPrefix(entry.Name(), ".pending-stream.json") {
				return nil, invalid("missing stream manifest in a nonempty directory")
			}
		}
		if err := p.writeState(ctx, "stream.json", Cursor{}); err != nil {
			return nil, err
		}
	}
	if err := p.recover(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

// Close releases only resources and the writer lock, retaining all log files.
func (r *LocalReader) Close() { r.storage.Close() }

// Fingerprint identifies the immutable source stream, without exposing source
// credentials or depending on its current file path.
func (r *LocalReader) Fingerprint() string { return r.codec.Fingerprint() }

// Close is idempotent and also releases the lock after failed publication.
func (p *LocalPublisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	p.storage.Close()
	if p.lock != nil {
		if err := p.lock.Close(); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "close transaction publisher lock")
		}
	}
	return nil
}

func recordName(seq uint64) string { return fmt.Sprintf("%020d.txn", seq) }

func (r *LocalReader) read(ctx context.Context, name string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read transaction storage object")
	}
	reader, err := r.storage.Open(ctx, name, nil)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "open transaction storage object")
	}
	b, readErr := io.ReadAll(io.LimitReader(reader, limit+1))
	closeErr := reader.Close()
	if readErr != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, readErr, "read transaction storage object")
	}
	if closeErr != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, closeErr, "close transaction storage reader")
	}
	if int64(len(b)) > limit {
		return nil, invalid("storage object exceeds read budget")
	}
	return b, nil
}

func (r *LocalReader) state(ctx context.Context, name string) (localState, error) {
	b, err := r.read(ctx, name, metadataLimit)
	if err != nil {
		return localState{}, err
	}
	var s localState
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&s); err != nil {
		return s, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode local transaction state")
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return s, invalid("trailing local transaction state")
	}
	if s.Version != 1 || s.Stream != r.codec.Fingerprint() || name == "stream.json" && s.Cursor != (Cursor{}) {
		return s, invalid("local transaction state version or source binding differs")
	}
	if s.Spec != nil && (name != "stream.json" || *s.Spec != r.codec.spec) {
		return s, invalid("public stream identity differs from bound manifest")
	}
	if _, err := previousDigest(s.Cursor); err != nil {
		return s, err
	}
	return s, nil
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "open local path for sync")
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, syncErr, "sync local transaction path")
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, closeErr, "close synced local transaction path")
}

// durableWrite reuses storage write/rename, adding the sync ordering missing
// from LocalStorage.WriteFile. A failed call leaves the publisher unusable
// until reopen/recovery; source acknowledgement must not advance on error.
func (p *LocalPublisher) durableWrite(ctx context.Context, name string, b []byte) (err error) {
	defer func() {
		if err != nil {
			// Staging or rename may have changed disk contents even on error.
			p.usageKnown = false
		}
	}()
	if err := ctx.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "publish transaction storage object")
	}
	stage := ".pending-" + name
	var replaced int64
	if p.usageKnown {
		for _, path := range []string{name, stage} {
			info, err := os.Stat(filepath.Join(p.dir, path))
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return errors.WrapError(errors.ErrExternalSourceFeed, err, "stat replaced transaction storage object")
			}
			replaced += info.Size()
		}
		if replaced > p.usedBytes {
			return invalid("transaction storage usage changed outside its publisher; reopen and recover")
		}
	}
	if err := p.storage.WriteFile(ctx, stage, b); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "stage transaction storage object")
	}
	if err := syncPath(filepath.Join(p.dir, stage)); err != nil {
		return err
	}
	if err := p.storage.Rename(ctx, stage, name); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "publish transaction storage object")
	}
	if err := syncPath(p.dir); err != nil {
		return err
	}
	if p.usageKnown {
		p.usedBytes += int64(len(b)) - replaced
	}
	return nil
}

func (p *LocalPublisher) writeState(ctx context.Context, name string, cursor Cursor) error {
	s := localState{Version: 1, Stream: p.codec.Fingerprint(), Cursor: cursor}
	if name == "stream.json" {
		s.Spec = &p.codec.spec
	}
	b, err := json.Marshal(s)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "encode local transaction state")
	}
	return p.durableWrite(ctx, name, b)
}

func (p *LocalPublisher) usable() error {
	if p.closed || p.poisoned {
		return invalid("publisher closed or publication uncertain; reopen and recover before continuing")
	}
	return nil
}

func (p *LocalPublisher) room(ctx context.Context, needed int64) error {
	if err := ctx.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "account retained transaction files")
	}
	remaining := p.budget - metadataLimit - needed
	if remaining < 0 {
		return invalid("local transaction disk budget exceeded; retained files are not deleted")
	}
	if !p.usageKnown {
		var used int64
		err := p.storage.WalkDir(ctx, nil, func(_ string, size int64) error {
			if size < 0 || size > remaining-used {
				return invalid("local transaction disk budget exceeded; retained files are not deleted")
			}
			used += size
			return nil
		})
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "account retained transaction files")
		}
		p.usedBytes, p.usageKnown = used, true
	}
	if p.usedBytes > remaining {
		return invalid("local transaction disk budget exceeded; retained files are not deleted")
	}
	return nil
}

// PublishSchema stores immutable source schema bytes addressed by SHA256. The
// source adapter owns the versioned schema format; replay must understand it.
func (p *LocalPublisher) PublishSchema(ctx context.Context, schema []byte) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.usable(); err != nil {
		return "", err
	}
	if len(schema) == 0 || len(schema) > schemaLimit {
		return "", invalid("schema artifact must be nonempty and bounded")
	}
	h := sha256.Sum256(schema)
	ref := hex.EncodeToString(h[:])
	name := "schema-" + ref
	exists, err := p.storage.FileExists(ctx, name)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceFeed, err, "find transaction schema artifact")
	}
	if exists {
		b, err := p.Schema(ctx, ref)
		if err != nil {
			return "", err
		}
		if !bytes.Equal(b, schema) {
			return "", invalid("schema artifact contents differ")
		}
		return ref, nil
	}
	if err := p.room(ctx, int64(len(schema))); err != nil {
		return "", err
	}
	if err := p.durableWrite(ctx, name, schema); err != nil {
		p.poisoned = true
		return "", err
	}
	return ref, nil
}

// Schema verifies the artifact digest before returning its exact bytes.
func (r *LocalReader) Schema(ctx context.Context, ref string) ([]byte, error) {
	if !shaString(ref) {
		return nil, invalid("invalid schema reference")
	}
	b, err := r.read(ctx, "schema-"+ref, schemaLimit)
	if err != nil {
		return nil, err
	}
	h := sha256.Sum256(b)
	if len(b) == 0 || hex.EncodeToString(h[:]) != ref {
		return nil, invalid("schema artifact checksum mismatch")
	}
	return b, nil
}

func (p *LocalPublisher) recover(ctx context.Context) error {
	return p.recoverWithSync(ctx, syncPath)
}

// Inject only the recovery sync boundary so tests can verify ordering and
// failure handling without weakening durableWrite's publication protocol.
func (p *LocalPublisher) recoverWithSync(ctx context.Context, syncRecovered func(string) error) error {
	var names []string
	if err := p.storage.WalkDir(ctx, nil, func(name string, _ int64) error {
		if strings.HasSuffix(name, ".txn") && !strings.HasPrefix(name, ".pending-") {
			seq, err := strconv.ParseUint(strings.TrimSuffix(name, ".txn"), 10, 64)
			if err != nil || seq == 0 || name != recordName(seq) {
				return invalid("invalid published transaction filename")
			}
			names = append(names, name)
		}
		return nil
	}); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "list retained transaction files")
	}
	sort.Strings(names)
	var published Cursor
	exists, err := p.storage.FileExists(ctx, "published.json")
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "find transaction publication watermark")
	}
	if exists {
		s, err := p.state(ctx, "published.json")
		if err != nil {
			return err
		}
		published = s.Cursor
	}
	matched := published == (Cursor{})
	for _, name := range names {
		if name != recordName(p.tail.Sequence+1) {
			return invalid("retained transaction sequence has a gap")
		}
		b, err := p.read(ctx, name, p.codec.limit)
		if err != nil {
			return err
		}
		r, cursor, err := p.codec.Decode(p.tail, b)
		if err != nil {
			return err
		}
		if _, err := p.Schema(ctx, r.Schema); err != nil {
			return err
		}
		// A visible publication watermark is written only after its complete
		// prefix (schema, record and directory entries) has been synced. Still
		// decode every frame and revalidate every schema above, but only orphan
		// records beyond that watermark need another durability barrier. A
		// mismatching watermark still rejects the whole recovery below.
		if cursor.Sequence > published.Sequence {
			if err := syncRecovered(filepath.Join(p.dir, "schema-"+r.Schema)); err != nil {
				return err
			}
			if err := syncRecovered(filepath.Join(p.dir, name)); err != nil {
				return err
			}
		}
		p.tail = cursor
		if cursor == published {
			matched = true
		}
	}
	if !matched {
		return invalid("publication watermark is absent from the retained transaction chain")
	}
	if err := p.room(ctx, 0); err != nil {
		return err
	}
	if err := syncRecovered(p.dir); err != nil {
		return err
	}
	return p.writeState(ctx, "published.json", p.tail)
}

// Publish is idempotent for the same previous cursor and identical record.
// A different record at an existing sequence is rejected, never overwritten.
// Success certifies local publication, not source checkpoint or target commit.
func (p *LocalPublisher) Publish(ctx context.Context, previous Cursor, record Record) (Cursor, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.usable(); err != nil {
		return previous, err
	}
	b, cursor, err := p.codec.Encode(previous, record)
	if err != nil {
		return previous, err
	}
	if _, err := p.Schema(ctx, record.Schema); err != nil {
		return previous, err
	}
	if previous != p.tail {
		if cursor.Sequence > p.tail.Sequence {
			return previous, invalid("publish previous cursor differs from the durable tail")
		}
		existing, err := p.read(ctx, recordName(cursor.Sequence), p.codec.limit)
		if err != nil {
			return previous, err
		}
		if !bytes.Equal(b, existing) {
			return previous, invalid("repeated publication differs from immutable transaction")
		}
		return cursor, nil
	}
	if err := p.room(ctx, int64(len(b))); err != nil {
		return previous, err
	}
	if err := p.durableWrite(ctx, recordName(cursor.Sequence), b); err != nil {
		p.poisoned = true
		return previous, err
	}
	if err := p.writeState(ctx, "published.json", cursor); err != nil {
		p.poisoned = true
		return previous, err
	}
	p.tail = cursor
	return cursor, nil
}

// Tail returns the last complete published record for native capture recovery.
// Its safe Checkpoint can precede its audit Position. Empty logs return ok=false.
func (p *LocalPublisher) Tail(ctx context.Context) (Record, Cursor, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.usable(); err != nil {
		return Record{}, Cursor{}, false, err
	}
	if p.tail.Sequence == 0 {
		return Record{}, Cursor{}, false, nil
	}
	r, cursor, err := p.at(ctx, p.tail)
	return r, cursor, err == nil, err
}

// at validates an already acknowledged cursor against the retained record.
func (r *LocalReader) at(ctx context.Context, cursor Cursor) (Record, Cursor, error) {
	b, err := r.read(ctx, recordName(cursor.Sequence), r.codec.limit)
	if err != nil {
		return Record{}, cursor, err
	}
	if len(b) < frameSize {
		return Record{}, cursor, invalid("truncated cursor transaction")
	}
	previous := Cursor{Sequence: cursor.Sequence - 1}
	if previous.Sequence != 0 {
		previous.Digest = hex.EncodeToString(b[48:80])
	}
	record, actual, err := r.codec.Decode(previous, b)
	if err != nil {
		return Record{}, cursor, err
	}
	if actual != cursor {
		return Record{}, cursor, invalid("consumer cursor does not match retained transaction")
	}
	return record, cursor, nil
}

// Next returns one whole transaction after the caller's own cursor. ok=false
// means no newer durable publication yet. It never updates a consumer cursor.
func (r *LocalReader) Next(ctx context.Context, previous Cursor) (Record, Cursor, bool, error) {
	record, cursor, ok, _, err := r.nextWithPrevious(ctx, previous)
	return record, cursor, ok, err
}

// nextWithPrevious also returns the acknowledged record validated during this
// read. Replay uses the same decoded record for schema and snapshot barriers;
// no record is cached across calls or across durable checkpoint reloads.
func (r *LocalReader) nextWithPrevious(ctx context.Context, previous Cursor) (Record, Cursor, bool, Record, error) {
	bad := func(err error) (Record, Cursor, bool, Record, error) {
		return Record{}, previous, false, Record{}, err
	}
	var last Record
	if _, err := previousDigest(previous); err != nil {
		return bad(err)
	}
	s, err := r.state(ctx, "published.json")
	if err != nil {
		return bad(err)
	}
	if previous.Sequence > s.Cursor.Sequence {
		return bad(invalid("consumer cursor is ahead of publication watermark"))
	}
	if previous.Sequence != 0 {
		if last, _, err = r.at(ctx, previous); err != nil {
			return bad(err)
		}
	}
	if previous.Sequence == s.Cursor.Sequence {
		if previous != s.Cursor {
			return bad(invalid("consumer cursor differs from publication watermark"))
		}
		return Record{}, previous, false, last, nil
	}
	b, err := r.read(ctx, recordName(previous.Sequence+1), r.codec.limit)
	if err != nil {
		return bad(err)
	}
	record, cursor, err := r.codec.Decode(previous, b)
	if err != nil {
		return bad(err)
	}
	if cursor.Sequence == s.Cursor.Sequence && cursor != s.Cursor {
		return bad(invalid("transaction differs from publication watermark"))
	}
	if _, err := r.Schema(ctx, record.Schema); err != nil {
		return bad(err)
	}
	return record, cursor, true, last, nil
}

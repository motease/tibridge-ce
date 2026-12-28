// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// BinlogSealer reads an exact boundary, optionally verifying and extending a
// previously accepted boundary on the same stream.
type BinlogSealer func(context.Context, externalsource.Position, externalsource.Position) (externalsource.Position, error)

func proofTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 30 * time.Second
	}
	return timeout
}

func replicationIdentity(server string) func(*client.Conn) error {
	return func(c *client.Conn) error {
		result, err := c.Execute("SELECT @@server_uuid")
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		uuid, err := result.GetString(0, 0)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		if err := checkCheckpointServer(server, uuid); err != nil {
			return err
		}
		_, err = c.Execute("SET SESSION net_write_timeout = 1800")
		if err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		return nil
	}
}

// Tie socket lifetime to the caller, including handshake/StartSync (which use
// go-mysql's private context). A canceled proof cannot leave a live dump behind.
func openBinlogStream(ctx context.Context, sc replication.BinlogSyncerConfig, server, file string, offset uint32) (*replication.BinlogStreamer, func(), error) {
	return openBinlogCapture(ctx, sc, server, file, offset, nil)
}

// A nonnil GTID seed selects COM_BINLOG_DUMP_GTID, independently of file/pos.
func openBinlogCapture(ctx context.Context, sc replication.BinlogSyncerConfig, server, file string, offset uint32, seed gomysql.GTIDSet) (*replication.BinlogStreamer, func(), error) {
	return openBinlogCaptureChecked(ctx, sc, server, file, offset, seed, nil)
}

func openBinlogCaptureChecked(ctx context.Context, sc replication.BinlogSyncerConfig, server, file string, offset uint32, seed gomysql.GTIDSet, verify func(*client.Conn) error) (*replication.BinlogStreamer, func(), error) {
	life, cancel := context.WithCancel(ctx)
	dial := sc.Dialer
	if dial == nil {
		dial = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	}
	var socket net.Conn
	sc.Dialer = func(_ context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(life, network, address)
		if err != nil {
			return nil, err
		}
		socket = conn
		deadline := time.Now().Add(30 * time.Second)
		if bound, ok := life.Deadline(); ok && bound.Before(deadline) {
			deadline = bound
		}
		if err := conn.SetDeadline(deadline); err != nil {
			conn.Close()
			return nil, err
		}
		context.AfterFunc(life, func() { _ = conn.Close() })
		return conn, nil
	}
	var connectionID uint32
	sc.Option = func(conn *client.Conn) error {
		if err := replicationIdentity(server)(conn); err != nil {
			return err
		}
		if seed != nil {
			result, err := conn.Execute("SELECT @@GLOBAL.gtid_executed,@@GLOBAL.gtid_purged,@@GLOBAL.gtid_mode,@@GLOBAL.enforce_gtid_consistency")
			if err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			values := make([]string, 4)
			for i := range values {
				values[i], err = result.GetString(0, i)
				if err != nil {
					return errors.WrapError(errors.ErrMySQLQueryError, err)
				}
			}
			if values[2] != "ON" || values[3] != "ON" {
				return errUnsupported("GTID capture requires gtid_mode and enforce_gtid_consistency ON on the dump connection")
			}
			if err := validateGTIDSeed(seed, values[0], values[1]); err != nil {
				return err
			}
		}
		if verify != nil {
			if err := verify(conn); err != nil {
				return err
			}
		}
		connectionID = conn.GetConnectionID()
		return nil
	}
	sc.DisableRetrySync, sc.VerifyChecksum = true, true
	sc.Logger = slog.New(slog.DiscardHandler)
	syncer := replication.NewBinlogSyncer(sc)
	close := sync.OnceFunc(func() {
		cancel()
		syncer.Close()
		// MySQL can keep an idle dump after the local socket has closed.
		// The library cleanup dial uses the canceled capture context, so do
		// one bounded cleanup with a fresh identity check before KILL.
		closeBinlogDump(ctx, sc, dial, server, connectionID)
	})
	var stream *replication.BinlogStreamer
	var err error
	if seed != nil {
		stream, err = syncer.StartSyncGTID(seed.Clone())
	} else {
		stream, err = syncer.StartSync(gomysql.Position{Name: file, Pos: offset})
	}
	if err != nil {
		close()
		return nil, func() {}, ClassifyError(errors.WrapError(errors.ErrMySQLConnectionError, err))
	}
	if socket != nil {
		if err := socket.SetDeadline(time.Time{}); err != nil {
			close()
			return nil, func() {}, errors.WrapError(errors.ErrMySQLConnectionError, err)
		}
	}
	return stream, close, nil
}

// Cleanup must not inherit capture cancellation or run an unbounded handshake.
func closeBinlogDump(parent context.Context, sc replication.BinlogSyncerConfig, dial client.Dialer, server string, id uint32) {
	if id == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	address := sc.Host
	if sc.Port != 0 {
		address = net.JoinHostPort(sc.Host, strconv.Itoa(int(sc.Port)))
	}
	cleanupDial := func(_ context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		deadline, _ := ctx.Deadline()
		if err := conn.SetDeadline(deadline); err != nil {
			conn.Close()
			return nil, err
		}
		context.AfterFunc(ctx, func() { _ = conn.Close() })
		return conn, nil
	}
	conn, err := client.ConnectWithDialer(ctx, "", address, sc.User, sc.Password, "", cleanupDial, func(c *client.Conn) error { c.SetTLSConfig(sc.TLSConfig); return nil })
	if err != nil {
		return
	}
	defer conn.Close()
	result, err := conn.Execute("SELECT @@server_uuid")
	if err != nil {
		return
	}
	actual, err := result.GetString(0, 0)
	if err != nil || checkCheckpointServer(server, actual) != nil {
		return
	}
	// A server restart can reuse an old connection ID without changing its
	// UUID. Only terminate a still-identifiable dump owned by this account;
	// ordinary SQL sessions and unverifiable IDs must be left alone.
	result, err = conn.Execute(fmt.Sprintf("SELECT USER,COMMAND FROM information_schema.PROCESSLIST WHERE ID=%d", id))
	if err != nil || len(result.Values) != 1 {
		return
	}
	user, err := result.GetString(0, 0)
	if err != nil || user != sc.User {
		return
	}
	command, err := result.GetString(0, 1)
	if err != nil || command != "Binlog Dump" && command != "Binlog Dump GTID" {
		return
	}
	_, _ = conn.Execute(fmt.Sprintf("KILL CONNECTION %d", id))
}

// PreparedBinlogSeal keeps the verified byte prefix and its live dump together.
// Seal extends it to the exact position protected by the snapshot's table locks.
type PreparedBinlogSeal interface {
	Seal(context.Context, externalsource.Position) (externalsource.Position, error)
	Close()
}

// BinlogProofPreparer verifies an unlocked sample against an optional saved
// anchor. On success the caller owns the live proof and must close it.
type BinlogProofPreparer func(context.Context, externalsource.Position, externalsource.Position) (PreparedBinlogSeal, error)

// SealPosition is the one-shot operation for a saved checkpoint or bootstrap
// position. Neither operation holds the snapshot's table locks.
func (prepare BinlogProofPreparer) SealPosition(ctx context.Context, point, anchor externalsource.Position) (externalsource.Position, error) {
	proof, err := prepare(ctx, point, anchor)
	if err != nil {
		return externalsource.Position{}, err
	}
	defer proof.Close()
	return proof.Seal(ctx, point)
}

func NewBinlogSealer(sc replication.BinlogSyncerConfig, server string, timeout time.Duration) BinlogSealer {
	return NewSnapshotBinlogPreparer(sc, server, timeout).SealPosition
}

// NewSnapshotBinlogPreparer uses a separate replica ID and streams raw
// events; it never changes the source's current file or durable checkpoint.
func NewSnapshotBinlogPreparer(sc replication.BinlogSyncerConfig, server string, timeout time.Duration) BinlogProofPreparer {
	open := func(ctx context.Context, file string) (BinlogEventReader, func(), error) {
		clone := sc
		for clone.ServerID == sc.ServerID || clone.ServerID == 0 {
			var random [4]byte
			if _, err := rand.Read(random[:]); err != nil {
				return nil, nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "allocate Binlog verifier replica ID")
			}
			clone.ServerID = binary.LittleEndian.Uint32(random[:])
		}
		clone.RawModeEnabled, clone.EventCacheCount, clone.ReadTimeout = true, 1, 0
		return openBinlogStream(ctx, clone, server, file, 4)
	}
	return func(ctx context.Context, point, anchor externalsource.Position) (PreparedBinlogSeal, error) {
		return prepareBinlogSeal(ctx, server, timeout, point, anchor, open)
	}
}

type binlogProofSession struct {
	stream  BinlogEventReader
	prefix  *binlogPrefix
	server  string
	timeout time.Duration
	close   func()
}

func prepareBinlogSeal(ctx context.Context, server string, timeout time.Duration, point, anchor externalsource.Position,
	open func(context.Context, string) (BinlogEventReader, func(), error),
) (PreparedBinlogSeal, error) {
	target, err := decodeProofTarget(point)
	if err != nil {
		return nil, err
	}
	if err := checkCheckpointServer(server, target.server); err != nil {
		return nil, err
	}
	start := target
	if anchor.File != "" {
		start, err = decodePosition(anchor)
		if err != nil {
			return nil, err
		}
		if start.snapshot != nil || start.seal == "" {
			return nil, errPositionLost("accepted MySQL boundary has no Binlog content proof")
		}
		if err := checkCheckpointServer(server, start.server); err != nil {
			return nil, err
		}
	}

	// Bound the handshake separately. A successful connection must outlive the
	// unlocked prefix scan, so its context cannot have the prefix's idle deadline.
	timeout = proofTimeout(timeout)
	life, cancel := context.WithCancel(ctx)
	dialTimer := time.AfterFunc(timeout, cancel)
	stream, release, err := open(life, start.file)
	if !dialTimer.Stop() {
		if err == nil {
			release()
		}
		cancel()
		return nil, context.DeadlineExceeded
	}
	if err != nil {
		cancel()
		return nil, err
	}
	s := &binlogProofSession{stream: stream, server: server, timeout: timeout, close: sync.OnceFunc(func() {
		cancel()
		release()
	})}
	readCtx, reader, stop := withBinlogProofProgress(life, stream, timeout)
	defer stop()
	s.prefix, err = readBinlogPrefix(readCtx, reader, server, start.file, start.pos)
	if err == nil && start.seal != "" && s.prefix.sum() != start.seal {
		err = errPositionLost("Binlog content differs from the durable or accepted checkpoint; checkpoint retained; restore continuous logs or perform an explicit reconciled rebuild")
	}
	if err == nil {
		_, err = s.extend(readCtx, reader, target)
	}
	if cause := context.Cause(readCtx); cause != nil && (err == nil || errors.Is(err, context.Canceled)) {
		err = cause
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *binlogProofSession) extend(ctx context.Context, reader BinlogEventReader, target position) (externalsource.Position, error) {
	if err := ctx.Err(); err != nil {
		return externalsource.Position{}, err
	}
	if err := checkCheckpointServer(s.server, target.server); err != nil {
		return externalsource.Position{}, err
	}
	prefix, err := extendBinlogPrefix(ctx, reader, s.server, s.prefix, target.file, target.pos)
	if err != nil {
		return externalsource.Position{}, err
	}
	s.prefix = prefix
	sum := prefix.sum()
	if target.seal != "" && sum != target.seal {
		return externalsource.Position{}, errPositionLost("Binlog checkpoint content proof does not match the source")
	}
	return target.withSeal(sum)
}

func (s *binlogProofSession) Seal(ctx context.Context, point externalsource.Position) (externalsource.Position, error) {
	target, err := decodeProofTarget(point)
	if err != nil {
		return externalsource.Position{}, err
	}
	// An unlocked catch-up can take as long as the stream makes progress.
	// The snapshot caller also bounds total elapsed time while holding locks.
	readCtx, reader, stop := withBinlogProofProgress(ctx, s.stream, s.timeout)
	defer stop()
	sealed, err := s.extend(readCtx, reader, target)
	if cause := context.Cause(readCtx); cause != nil && (err == nil || errors.Is(err, context.Canceled)) {
		err = cause
	}
	if err != nil {
		return externalsource.Position{}, err
	}
	return sealed, nil
}

func (s *binlogProofSession) Close() { s.close() }

func comparePhysicalFiles(a, b string) (int, error) {
	split := func(file string) (string, uint64, error) {
		at := strings.LastIndexByte(file, '.')
		if at < 1 {
			return "", 0, errPositionLost("Binlog continuity requires numbered files")
		}
		number, err := strconv.ParseUint(file[at+1:], 10, 64)
		if err != nil {
			return "", 0, errPositionLost("Binlog continuity requires numbered files")
		}
		return file[:at], number, nil
	}
	familyA, x, err := split(a)
	if err != nil {
		return 0, err
	}
	familyB, y, err := split(b)
	if err != nil {
		return 0, err
	}
	if familyA != familyB {
		return 0, errPositionLost("Binlog file family changed during content verification")
	}
	if x < y {
		return -1, nil
	}
	if x > y {
		return 1, nil
	}
	return 0, nil
}

func extendBinlogPrefix(ctx context.Context, stream BinlogEventReader, server string, prefix *binlogPrefix, file string, end uint64) (*binlogPrefix, error) {
	for {
		cmp, err := comparePhysicalFiles(prefix.file, file)
		if err != nil {
			return nil, err
		}
		if cmp == 0 && prefix.file != file {
			return nil, errPositionLost("Binlog file identity changed during content verification")
		}
		if cmp > 0 || cmp == 0 && prefix.offset > end {
			return nil, errPositionLost("Binlog content boundary moved backwards or inside an event")
		}
		if cmp == 0 && prefix.offset == end {
			if !prefix.format {
				return nil, errPositionLost("Binlog boundary contains no format evidence")
			}
			return prefix, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ev, err := stream.GetEvent(ctx)
		if err != nil {
			return nil, ClassifyError(errors.WrapError(errors.ErrMySQLQueryError, err))
		}
		if err := prefix.add(ev); err != nil {
			return nil, err
		}
		if rotate, ok := ev.Event.(*replication.RotateEvent); ok && !syntheticRotate(ev.Header) {
			order, err := comparePhysicalFiles(prefix.file, string(rotate.NextLogName))
			if err != nil {
				return nil, err
			}
			if order >= 0 || rotate.Position != 4 {
				return nil, errPositionLost("Binlog content stream rotated backwards")
			}
			prefix, err = newBinlogPrefix(server, string(rotate.NextLogName))
			if err != nil {
				return nil, err
			}
		}
	}
}

// VerifyCheckpointPrefix must precede extension setup. A fresh consistent
// snapshot/reconciliation establishes new evidence; an old streaming boundary
// cannot be signed retroactively without already knowing its original bytes.
func VerifyCheckpointPrefix(ctx context.Context, sealer BinlogSealer, point externalsource.Position) error {
	p, err := decodePosition(point)
	if err != nil {
		return err
	}
	if p.consistent && p.snapshot != nil {
		return nil
	}
	if sealer == nil {
		if p.seal != "" {
			return errPositionLost("sealed MySQL checkpoint requires Binlog continuity verification")
		}
		return nil
	}
	if p.seal == "" {
		return errPositionLost("MySQL streaming checkpoint has no Binlog content proof; retain it and perform an explicit verified migration or reconciled rebuild")
	}
	_, err = sealer(ctx, point, point)
	return err
}

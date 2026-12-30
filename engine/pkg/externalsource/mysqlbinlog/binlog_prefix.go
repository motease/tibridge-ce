// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"hash/crc32"
	"math"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
)

// binlogPrefix hashes one file from byte 4 through an exact event boundary.
// UUID, name and a versioned domain are included. Row payloads and compressed
// transactions remain raw bytes: SQL's SHOW BINLOG EVENTS omits that content.
// This primitive does not itself authorize a checkpoint or a source switch.
type binlogPrefix struct {
	file      string
	offset    uint64
	digest    hash.Hash
	format    bool
	checksum  byte
	formatRaw []byte
}

func newBinlogPrefix(server, file string) (*binlogPrefix, error) {
	if server == "" || file == "" || strings.ContainsRune(server, 0) || strings.ContainsRune(file, 0) {
		return nil, errPositionLost("Binlog prefix requires source and file identities")
	}
	h := sha256.New()
	_, _ = h.Write([]byte("ticdc-mysql-binlog-prefix-v1\x00" + server + "\x00" + file + "\x00"))
	return &binlogPrefix{file: file, offset: 4, digest: h}, nil
}

func (p *binlogPrefix) sum() string { return hex.EncodeToString(p.digest.Sum(nil)) }

// A real ROTATE can also end at a multiple of 2^32. Only the dump's
// artificial introduction has no physical bytes in the file.
func syntheticRotate(h *replication.EventHeader) bool {
	return h.EventType == replication.ROTATE_EVENT && h.LogPos == 0 && h.Flags&replication.LOG_EVENT_ARTIFICIAL_F != 0
}

func (p *binlogPrefix) add(ev *replication.BinlogEvent) error {
	if ev == nil || ev.Header == nil {
		return errPositionLost("Binlog prefix received an empty event")
	}
	// The server introduces a dump with an artificial rotate. It is not in
	// the file and must neither enter the digest nor silently switch files.
	if rotate, ok := ev.Event.(*replication.RotateEvent); ok && syntheticRotate(ev.Header) {
		if p.offset != 4 || p.format || string(rotate.NextLogName) != p.file || rotate.Position != 4 {
			return errPositionLost("Binlog prefix received an unexpected synthetic rotation")
		}
		return nil
	}
	if ev.Header.EventType == replication.HEARTBEAT_EVENT || ev.Header.EventType == replication.HEARTBEAT_LOG_EVENT_V2 {
		return nil
	}
	// A single transaction can grow a file past 4 GiB before MySQL rotates
	// it. LogPos contains only the low 32 bits. Derive the physical end
	// from the verified byte count, never from a decrease in LogPos.
	size := uint64(ev.Header.EventSize)
	if size < replication.EventHeaderSize || uint64(len(ev.RawData)) != size || size > math.MaxUint64-p.offset {
		return errPositionLost(fmt.Sprintf("Binlog prefix invalid event length at %s:%d (event=%s size=%d raw=%d)", p.file, p.offset, ev.Header.EventType, size, len(ev.RawData)))
	}
	end := p.offset + size
	if uint32(end) != ev.Header.LogPos {
		return errPositionLost(fmt.Sprintf("Binlog prefix gap or overlap at %s:%d (event=%s size=%d expected_end=%d expected_log_pos=%d log_pos=%d)", p.file, p.offset, ev.Header.EventType, size, end, uint32(end), ev.Header.LogPos))
	}
	if ev.Header.EventType == replication.FORMAT_DESCRIPTION_EVENT {
		if _, ok := ev.Event.(*replication.FormatDescriptionEvent); !ok {
			return errPositionLost("Binlog prefix format event was not decoded")
		}
	}
	if !p.format && ev.Header.EventType != replication.FORMAT_DESCRIPTION_EVENT {
		return errPositionLost("Binlog prefix does not start with its format description")
	}
	raw := ev.RawData
	if format, ok := ev.Event.(*replication.FormatDescriptionEvent); ok {
		if p.format || p.offset != 4 || (format.ChecksumAlgorithm != replication.BINLOG_CHECKSUM_ALG_OFF && format.ChecksumAlgorithm != replication.BINLOG_CHECKSUM_ALG_CRC32) {
			return errPositionLost("Binlog prefix has an unsupported format description")
		}
		if format.ChecksumAlgorithm == replication.BINLOG_CHECKSUM_ALG_CRC32 {
			if len(raw) < replication.EventHeaderSize+5 || crc32.ChecksumIEEE(raw[:len(raw)-4]) != binary.LittleEndian.Uint32(raw[len(raw)-4:]) {
				return errPositionLost("Binlog prefix format checksum does not match")
			}
		}
		p.format, p.checksum = true, format.ChecksumAlgorithm
		p.formatRaw = append([]byte(nil), ev.RawData...)
		// MySQL clears BINLOG_IN_USE_F when a file closes and updates its
		// checksum. Normalize only that mutable flag and the FDE checksum;
		// retain timestamps, server identity and every other format byte.
		raw = append([]byte(nil), raw...)
		flags := binary.LittleEndian.Uint16(raw[17:19])
		binary.LittleEndian.PutUint16(raw[17:19], flags&^replication.LOG_EVENT_BINLOG_IN_USE_F)
		if p.checksum == replication.BINLOG_CHECKSUM_ALG_CRC32 {
			clear(raw[len(raw)-4:])
		}
	}
	_, _ = p.digest.Write(raw)
	p.offset = end
	return nil
}

// readBinlogPrefix consumes a streamer started at file:4 and leaves it at the
// requested boundary. Its owner can verify the saved digest and continue on
// this same connection, avoiding a verify/reconnect race. The caller owns the
// connection, identity check, checksum verification and cancellation cleanup.
func readBinlogPrefix(ctx context.Context, streamer BinlogEventReader, server, file string, end uint64) (*binlogPrefix, error) {
	prefix, err := newBinlogPrefix(server, file)
	if err != nil {
		return nil, err
	}
	if end <= 4 {
		return nil, errPositionLost("Binlog prefix boundary contains no file content")
	}
	for prefix.offset < end {
		if err := context.Cause(ctx); err != nil {
			return nil, errors.Annotatef(err, "verifying %s at byte %d of %d", file, prefix.offset, end)
		}
		ev, err := streamer.GetEvent(ctx)
		if err != nil {
			err = ClassifyError(errors.WrapError(errors.ErrMySQLQueryError, err))
			return nil, errors.Annotatef(err, "verifying %s at byte %d of %d", file, prefix.offset, end)
		}
		if err := prefix.add(ev); err != nil {
			return nil, err
		}
		if prefix.offset > end {
			return nil, errPositionLost("Binlog prefix checkpoint is inside an event")
		}
	}
	return prefix, nil
}

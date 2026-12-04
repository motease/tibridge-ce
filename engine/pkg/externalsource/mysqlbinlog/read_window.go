// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource"
)

// ReadWindow binds all reads of the configured tables and Views to one actual
// binlog boundary. The consumer must collect CDC through Position before using
// the reads to acknowledge that boundary. This is not a historical snapshot.
// One owner serializes queries; concurrent Close may end a cancelled window.
// The window is never resumed on error.
type ReadWindow struct {
	Conn     *sql.Conn
	Position externalsource.Position
	Clock    *ReadClock
	close    func()
}

func OpenReadWindow(ctx context.Context, cfg *Config) (*ReadWindow, error) {
	conn, boundary, end, err := openConsistentRead(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ReadWindow{Conn: conn, Position: (position{server: cfg.ServerUUID, file: boundary.file, pos: boundary.pos, seal: boundary.seal}).encode(), Clock: boundary.clock, close: end}, nil
}

func (w *ReadWindow) Close() {
	if w != nil && w.close != nil {
		w.close()
	}
}

// Compare orders p against the boundary, refusing another server or log family.
func (w *ReadWindow) Compare(p externalsource.Position) (int, error) {
	current, err := decodePosition(p)
	if err != nil {
		return 0, err
	}
	boundary, err := decodePosition(w.Position)
	if err != nil {
		return 0, err
	}
	if current.snapshot != nil || boundary.snapshot != nil || !strings.EqualFold(current.server, boundary.server) {
		return 0, errPositionLost("read window and CDC belong to different source identities")
	}
	split := func(file string) (string, uint64, error) {
		i := strings.LastIndexByte(file, '.')
		if i < 1 {
			return "", 0, errPositionLost("read window requires numbered binlog files")
		}
		n, err := strconv.ParseUint(file[i+1:], 10, 64)
		if err != nil {
			return "", 0, errPositionLost("read window requires numbered binlog files")
		}
		return file[:i], n, nil
	}
	a, x, err := split(current.file)
	if err != nil {
		return 0, err
	}
	b, y, err := split(boundary.file)
	if err != nil {
		return 0, err
	}
	if a != b {
		return 0, errPositionLost("binlog file family changed across read window")
	}
	if x < y || x == y && current.pos < boundary.pos {
		return -1, nil
	}
	if x > y || x == y && current.pos > boundary.pos {
		return 1, nil
	}
	if current.seal != boundary.seal {
		return 0, errPositionLost("read window and CDC have different Binlog content proofs")
	}
	return 0, nil
}

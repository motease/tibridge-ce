// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"strconv"
	"strings"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

// gtidReadWindow proves that all GTIDs of high have completed in a stream
// seeded at an independently established earlier boundary. It does not align
// an MVCC snapshot, establish retention/identity, or persist any checkpoint.
// Only the completeGTIDs assembler's committed outputs may be observed here.
// Row events, GTID begin events and coordinate-only heartbeats are not proof.
type gtidReadWindow struct {
	low, high, seen gomysql.GTIDSet
}

func parseWatermark(value string) (gomysql.GTIDSet, error) {
	set, err := gomysql.ParseMysqlGTIDSet(value)
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "invalid MySQL GTID watermark")
	}
	return set, nil
}

func singleGTID(value string) (gomysql.GTIDSet, error) {
	pieces := strings.Split(value, ":")
	if len(pieces) != 2 || len(pieces[0]) != 36 {
		return nil, errUnsupported("complete GTID coverage requires a single untagged GTID")
	}
	number, err := strconv.ParseInt(pieces[1], 10, 64)
	if err != nil || number <= 0 || number == 1<<63-1 || strconv.FormatInt(number, 10) != pieces[1] {
		return nil, errUnsupported("complete GTID coverage requires a valid transaction number")
	}
	return parseWatermark(value)
}

func newGTIDReadWindow(low, high, seed string) (*gtidReadWindow, error) {
	l, err := parseWatermark(low)
	if err != nil {
		return nil, err
	}
	h, err := parseWatermark(high)
	if err != nil {
		return nil, err
	}
	s, err := parseWatermark(seed)
	if err != nil {
		return nil, err
	}
	if !h.Contain(l) {
		return nil, errPositionLost("GTID high watermark does not contain low watermark")
	}
	if !l.Contain(s) {
		return nil, errPositionLost("GTID stream seed is ahead of or unrelated to the low watermark")
	}
	return &gtidReadWindow{low: l, high: h, seen: s}, nil
}

func (w *gtidReadWindow) complete() bool { return w.seen.Contain(w.high) }

// observe returns true for a transaction inside (low, high]. Closing requires
// every GTID, even when high spans multiple source UUIDs or has interval holes.
// The owner must remove collisions for all before/after keys of the complete
// transaction before publishing the chunk. No checkpoint is advanced here.
func (w *gtidReadWindow) observe(txn *externalsource.Txn) (bool, error) {
	if txn == nil || txn.Snapshot {
		return false, errUnsupported("GTID window requires a complete streaming transaction")
	}
	if txn.SourceCommitID == "" {
		if len(txn.Rows) == 0 && txn.ID == "" {
			return false, nil
		} // A heartbeat proves no additional GTIDs.
		return false, errUnsupported("GTID window transaction is missing its GTID")
	}
	one, err := singleGTID(txn.SourceCommitID)
	if err != nil {
		return false, err
	}
	if w.seen.Contain(one) {
		return false, errPositionLost("GTID window observed a duplicate transaction")
	}
	if !w.high.Contain(one) {
		return false, errPositionLost("GTID stream passed the high watermark without a matching window")
	}
	if err := w.seen.Update(txn.SourceCommitID); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "extend GTID window coverage")
	}
	return !w.low.Contain(one), nil
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package oraclelogminer

import (
	"strconv"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/sijms/go-ora/v2/network"
)

// RecoverySnapshotExpired distinguishes an unavailable historical image from
// transient connection errors and schema changes, which must not replace IDs.
func RecoverySnapshotExpired(err error) bool {
	var oracle *network.OracleError
	if !errors.As(err, &oracle) {
		return false
	}
	switch oracle.ErrCode {
	case 1555, 8180, 8181, 22924, 30052:
		return true
	default:
		return false
	}
}

// RecoverySnapshotAtCheckpoint describes the exact database image covered by a
// completed mining window. A transaction checkpoint inside an SCN is not a
// database snapshot: other transactions may commit at that same SCN.
func RecoverySnapshotAtCheckpoint(checkpoint externalsource.Checkpoint) (externalsource.Checkpoint, bool) {
	if checkpoint.Position.File != positionFile || checkpoint.CommitSeq&maxOrdinal != heartbeatOrder {
		return externalsource.Checkpoint{}, false
	}
	scn := checkpoint.CommitSeq >> ordinalBits
	if scn == 0 || checkpoint.Position.Offset == 0 || checkpoint.Position.Offset > scn+1 {
		return externalsource.Checkpoint{}, false
	}
	seq, err := CommitSeq(scn, 0)
	if err != nil {
		return externalsource.Checkpoint{}, false
	}
	return externalsource.Checkpoint{
		Position: externalsource.Position{
			File: snapshotPrefix + strconv.FormatUint(checkpoint.Position.Offset, 10), Offset: scn,
		},
		CommitSeq: seq,
	}, true
}

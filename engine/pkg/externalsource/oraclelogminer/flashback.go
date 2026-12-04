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

package oraclelogminer

import (
	"fmt"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// Flashback tells whether the source reads rows as of an SCN (AS OF SCN),
// which needs the FLASHBACK privilege on the tables, or FLASHBACK ANY TABLE,
// and the undo of that SCN.
//
// Without it, the snapshot copies the rows as they are when it reads them,
// and the rows read again at commit, for their LOB values or the fractional
// seconds that the redo of Oracle 10g loses, are read as they are when the
// transaction is applied. The target converges all the same: every change
// committed after the snapshot SCN is streamed, and every row is written in
// safe mode. It is exact at a checkpoint only once the capture caught up.
type Flashback string

const (
	// FlashbackAuto reads as of an SCN where the capture user may, and as
	// the rows are now where Oracle refuses it (ORA-01031). It is the
	// default, and the zero value.
	FlashbackAuto Flashback = "auto"
	// FlashbackOn always reads as of an SCN, and stops where it cannot.
	FlashbackOn Flashback = "on"
	// FlashbackOff never reads as of an SCN.
	FlashbackOff Flashback = "off"
)

// ParseFlashback parses a Flashback mode; empty is FlashbackAuto.
func ParseFlashback(s string) (Flashback, error) {
	switch f := Flashback(s); f {
	case "":
		return FlashbackAuto, nil
	case FlashbackAuto, FlashbackOn, FlashbackOff:
		return f, nil
	}
	return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
		fmt.Sprintf("flashback mode %q is not one of auto, on and off", s))
}

// flashbackRefused reports whether Oracle refused a read as of an SCN for
// lack of privileges.
func flashbackRefused(err error) bool {
	var oe *network.OracleError
	return errors.As(err, &oe) && oe.ErrCode == 1031
}

// asOf decides whether rows are read as of an SCN. It is shared by the reads
// of one capture.
type asOf struct {
	mode Flashback
	// refused holds once Oracle refused a read as of an SCN in auto mode.
	refused bool
}

// current reports whether rows are read as they are now.
func (a *asOf) current() bool {
	return a != nil && (a.mode == FlashbackOff || a.refused)
}

// refuse reports whether err refuses a read as of an SCN that the mode
// reads as the rows are now instead, which every later read then does.
func (a *asOf) refuse(err error, table string) bool {
	if a == nil || (a.mode != FlashbackAuto && a.mode != "") || !flashbackRefused(err) {
		return false
	}
	if !a.refused {
		a.refused = true
		log.Warn("oracle logminer cannot read rows as of a commit SCN, the capture user has no FLASHBACK privilege; "+
			"it reads them as they are now, and the target catches up with the source once the capture does",
			zap.String("table", table), zap.Error(err))
	}
	return true
}

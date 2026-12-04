// Copyright 2026 TenSafe, Inc.

package mysqlbinlog

import (
	"context"
	"strings"

	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
)

type CommittedProbe struct {
	File            string
	Begin, XID, End uint32
}

func FindCommittedProbe(ctx context.Context, stream BinlogEventReader, file string, offset uint32, table *Table, foldCase bool, token string) (CommittedProbe, error) {
	return scanCommittedProbe(ctx, stream, file, offset, table, foldCase, token, nil)
}

func VerifyCommittedProbe(ctx context.Context, stream BinlogEventReader, expected CommittedProbe, table *Table, foldCase bool, token string) error {
	if expected.File == "" || expected.Begin < 4 || expected.Begin >= expected.XID || expected.XID >= expected.End {
		return errUnsupported("invalid OceanBase probe transaction range")
	}
	_, err := scanCommittedProbe(ctx, stream, expected.File, expected.Begin, table, foldCase, token, &expected)
	return err
}

func scanCommittedProbe(ctx context.Context, stream BinlogEventReader, file string, offset uint32, table *Table, foldCase bool, token string, expected *CommittedProbe) (CommittedProbe, error) {
	probe := commitProbe{table: table, foldCase: foldCase, token: token, file: file, floor: offset}
	for {
		event, err := stream.GetEvent(ctx)
		if err != nil {
			return CommittedProbe{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Binlog while waiting for committed cutover probe")
		}
		xid, end, err := probe.event(event)
		if err != nil {
			return CommittedProbe{}, err
		}
		if end != 0 {
			position := CommittedProbe{File: probe.file, Begin: probe.begin, XID: xid, End: end}
			if expected != nil && position != *expected {
				return CommittedProbe{}, errPositionLost("OceanBase cutover token does not belong to the specified Binlog transaction")
			}
			return position, nil
		}
		if expected != nil && (probe.file != expected.File || event.Header.LogPos >= expected.End) {
			return CommittedProbe{}, errPositionLost("OceanBase cutover token does not belong to the specified Binlog transaction")
		}
	}
}

type commitProbe struct {
	table           *Table
	token, file     string
	floor, marker   uint32
	begin           uint32
	openTransaction bool
	foldCase        bool
}

func (probe *commitProbe) matches(table *replication.TableMapEvent) bool {
	if table == nil {
		return false
	}
	if probe.foldCase {
		return strings.EqualFold(string(table.Schema), probe.table.Schema) && strings.EqualFold(string(table.Table), probe.table.Name)
	}
	return string(table.Schema) == probe.table.Schema && string(table.Table) == probe.table.Name
}

func (probe *commitProbe) event(event *replication.BinlogEvent) (begin, end uint32, err error) {
	header := event.Header
	switch payload := event.Event.(type) {
	case *replication.RotateEvent:
		next := string(payload.NextLogName)
		if probe.openTransaction || next == "" {
			return 0, 0, errPositionLost("unexpected Binlog rotation while waiting for the cutover probe")
		}
		if header.LogPos == 0 && next == probe.file && payload.Position == uint64(probe.floor) {
			break
		}
		order, err := comparePhysicalFiles(probe.file, next)
		if err != nil {
			return 0, 0, err
		}
		if header.LogPos == 0 || payload.Position != 4 || order >= 0 {
			return 0, 0, errPositionLost("invalid Binlog file transition while waiting for the cutover probe")
		}
		probe.file, probe.floor = next, uint32(payload.Position)
	case *replication.TransactionPayloadEvent:
		return 0, 0, errUnsupported("cutover probe requires uncompressed transactions with visible Xid events")
	case *replication.QueryEvent:
		switch strings.ToUpper(strings.TrimSpace(string(payload.Query))) {
		case "BEGIN":
			if probe.openTransaction {
				return 0, 0, errPositionLost("unexpected BEGIN while waiting for the cutover probe")
			}
			if header.EventSize < replication.EventHeaderSize || header.LogPos <= header.EventSize || header.LogPos-header.EventSize < probe.floor {
				return 0, 0, errPositionLost("invalid Binlog BEGIN offset while waiting for the cutover probe")
			}
			probe.begin = header.LogPos - header.EventSize
			probe.openTransaction = true
		case "ROLLBACK", "COMMIT":
			probe.openTransaction, probe.marker = false, 0
		default:
			return 0, 0, errUnsupported("cutover probe requires a window without DDL or statement-based writes")
		}
	case *replication.RowsEvent:
		if !probe.matches(payload.Table) {
			break
		}
		if header.EventType != replication.WRITE_ROWS_EVENTv1 && header.EventType != replication.WRITE_ROWS_EVENTv2 {
			return 0, 0, errUnsupported("cutover probe table only permits inserts in the verification window")
		}
		for _, row := range payload.Rows {
			if len(row) != 1 || row[0] == nil {
				return 0, 0, errUnsupported("cutover probe requires a complete single-column row image")
			}
			var value string
			switch decoded := row[0].(type) {
			case string:
				value = decoded
			case []byte:
				value = string(decoded)
			default:
				return 0, 0, errUnsupported("cutover probe requires a binary token row image")
			}
			if value == probe.token {
				if !probe.openTransaction || probe.marker != 0 || header.LogPos <= probe.floor {
					return 0, 0, errPositionLost("cutover probe insert is not inside one visible transaction after the scan start")
				}
				probe.marker = header.LogPos
			}
		}
	case *replication.XIDEvent:
		probe.openTransaction = false
		if probe.marker != 0 {
			if header.EventSize < replication.EventHeaderSize || header.LogPos <= header.EventSize || header.LogPos-header.EventSize < probe.marker {
				return 0, 0, errPositionLost("invalid Binlog Xid offset for the cutover probe")
			}
			return header.LogPos - header.EventSize, header.LogPos, nil
		}
	}
	return 0, 0, nil
}

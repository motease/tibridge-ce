// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package postgreslogical

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"os"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

// snapshotWAL stores individual XLogData frames, including partial transactions.
// Its single owner replays them through the live pgoutput assembler. Keepalives
// are serviced during the copy but cannot move its durable boundary.
type snapshotWAL struct {
	file      *os.File
	path      string
	writer    *bufio.Writer
	reader    *bufio.Reader
	remaining int64
	ready     chan struct{}
}

func newSnapshotWAL() (*snapshotWAL, error) {
	f, err := os.CreateTemp("", "ticdc-pg-snapshot-*")
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "create PostgreSQL snapshot WAL spool")
	}
	w := &snapshotWAL{file: f, writer: bufio.NewWriterSize(f, 256<<10), ready: make(chan struct{})}
	// On Unix the open handle owns the spool even across process termination.
	if err := os.Remove(f.Name()); err != nil {
		w.path = f.Name()
	}
	return w, nil
}

func (w *snapshotWAL) close() {
	if w.file != nil {
		w.file.Close()
		w.file = nil
		if w.path != "" {
			os.Remove(w.path)
		}
	}
}

// appendFrame returns false at capacity without writing a partial record.
func (w *snapshotWAL) appendFrame(data []byte) (bool, error) {
	if int64(len(data))+4 > snapshotSpoolLimit-w.remaining {
		return false, nil
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))
	if _, err := w.writer.Write(header[:]); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write PostgreSQL snapshot WAL header")
	}
	if _, err := w.writer.Write(data); err != nil {
		return false, errors.WrapError(errors.ErrExternalSourceFeed, err, "write PostgreSQL snapshot WAL frame")
	}
	w.remaining += 4 + int64(len(data))
	return true, nil
}

func (w *snapshotWAL) rewind() error {
	if w.remaining == 0 {
		w.close()
		return nil
	}
	if err := w.writer.Flush(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "flush PostgreSQL snapshot WAL spool")
	}
	w.writer = nil
	w.reader = bufio.NewReaderSize(io.NewSectionReader(w.file, 0, w.remaining), 256<<10)
	return nil
}

func (w *snapshotWAL) next() (pgproto3.BackendMessage, error) {
	var header [4]byte
	if _, err := io.ReadFull(w.reader, header[:]); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL snapshot WAL header")
	}
	n := int64(binary.BigEndian.Uint32(header[:]))
	if n == 0 || n > w.remaining-4 {
		return nil, errUnsupported("invalid frame length in PostgreSQL snapshot WAL spool")
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(w.reader, data); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL snapshot WAL frame")
	}
	w.remaining -= 4 + n
	if w.remaining == 0 {
		w.close()
		w.reader = nil
	}
	return &pgproto3.CopyData{Data: data}, nil
}

// capture never calls the sink while snapshot readers own it. The ready signal
// transfers ownership, even if it arrives between BEGIN and COMMIT.
func (w *snapshotWAL) capture(ctx context.Context, conn, catalog *pgconn.PgConn, cfg Config, start pglogrepl.LSN) (bool, error) {
	var nextStatus time.Time
	lastReceive := time.Now()
	nextCheck := lastReceive.Add(tableCheckInterval)
	reply := false
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-w.ready:
			return false, w.rewind()
		default:
		}
		if reply || !time.Now().Before(nextStatus) {
			err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
				WALWritePosition: start, WALFlushPosition: start, WALApplyPosition: start,
				ReplyRequested: time.Since(lastReceive) >= cfg.StatusInterval,
			})
			if err != nil {
				return false, err
			}
			nextStatus = time.Now().Add(cfg.StatusInterval)
			reply = false
		}
		if !time.Now().Before(nextCheck) {
			if err := verifyStreamingTables(ctx, catalog, cfg); err != nil {
				return false, err
			}
			nextCheck = time.Now().Add(tableCheckInterval)
		}
		deadline := time.Now().Add(100 * time.Millisecond)
		if nextStatus.Before(deadline) {
			deadline = nextStatus
		}
		readCtx, cancel := context.WithDeadline(ctx, deadline)
		msg, err := conn.ReceiveMessage(readCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil && pgconn.Timeout(err) && time.Since(lastReceive) < cfg.ReceiveTimeout {
				continue
			}
			return false, err
		}
		lastReceive = time.Now()
		switch m := msg.(type) {
		case *pgproto3.ErrorResponse:
			return false, pgconn.ErrorResponseToPgError(m)
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				k, err := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if err != nil {
					return false, err
				}
				reply = k.ReplyRequested
			case pglogrepl.XLogDataByteID:
				ok, err := w.appendFrame(m.Data)
				if err != nil {
					return false, err
				}
				if !ok {
					w.close()
					log.Info("postgres snapshot WAL spool reached capacity, retaining WAL in replication slot until snapshot checkpoint",
						zap.String("slot", cfg.Slot), zap.Stringer("startLSN", start))
					return true, nil
				}
			}
		}
	}
}

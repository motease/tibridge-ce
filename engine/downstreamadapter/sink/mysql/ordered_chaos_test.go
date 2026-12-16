// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"database/sql"
	"errors"
	"github.com/DATA-DOG/go-sqlmock"
	event "github.com/pingcap/ticdc/pkg/common/event"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func TestOrderedChaos(t *testing.T) {
	for _, mode := range []string{"unlock", "lost_ack", "lost_before_commit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			db, m, e := sqlmock.New()
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			const count = 64
			var durable, checkpoint atomic.Uint64
			for round := 0; round < 2; round++ {
				run, stop := context.WithCancel(ctx)
				s := &OrderedSink{Sink: &Sink{dmlDB: db}, ctx: run, input: make(chan submission), floor: durable.Load(), table: "ledger", scope: "test"}
				lock := make(chan struct{})
				second := make(chan struct{})
				done := make(chan error, 1)
				finished := make(chan struct{})
				inject := round == 0
				go func() {
					done <- s.runWindow(2, func(l int, w orderedWork, c context.Context, gate func(*sql.Tx) error) error {
						db, m, e := sqlmock.New()
						if e != nil {
							return e
						}
						defer db.Close()
						m.ExpectBegin()
						tx, err := db.BeginTx(c, nil)
						if err != nil {
							return err
						}
						defer tx.Rollback()
						rows := 2
						if w.ev.GetSize() > 1<<20 {
							rows = 128
						}
						for r := 0; r < rows; r++ {
							m.ExpectExec("INSERT INTO orders").WithArgs(w.lsn, r).WillReturnResult(sqlmock.NewResult(0, 1))
							if _, err = tx.ExecContext(c, "INSERT INTO orders VALUES (?,?)", w.lsn, r); err != nil {
								return err
							}
							if r == 0 {
								if inject && w.lsn == 1 {
									select {
									case <-lock:
									case <-c.Done():
										return c.Err()
									}
								}
								if inject && w.lsn == 2 {
									close(second)
								}
							}
						}
						m.ExpectExec("INSERT INTO ledger").WithArgs("test", l, w.lsn).WillReturnResult(sqlmock.NewResult(0, 1))
						if err = gate(tx); err != nil {
							return err
						}
						if inject && mode == "lost_before_commit" {
							return io.EOF
						}
						m.ExpectCommit()
						if err = tx.Commit(); err != nil {
							return err
						}
						if err = m.ExpectationsWereMet(); err != nil {
							return err
						}
						if !durable.CompareAndSwap(w.lsn-1, w.lsn) {
							return errors.New("duplicate or gap")
						}
						if inject && mode == "lost_ack" {
							return io.EOF
						}
						w.ev.PostFlush()
						return nil
					})
				}()
				sent := make(chan struct{})
				go func() {
					defer close(sent)
					for i := uint64(1); i <= count; i++ {
						ev := &event.DMLEvent{ApproximateSize: 128}
						if i%8 == 1 {
							ev.ApproximateSize = 16 << 20
						}
						ev.AddPostFlushFunc(func() {
							if !checkpoint.CompareAndSwap(i-1, i) {
								t.Error("checkpoint gap")
							}
							if i == count {
								close(finished)
							}
						})
						if s.SubmitOrdered(run, ev, i) != nil {
							return
						}
					}
				}()
				if inject {
					select {
					case <-second:
					case <-ctx.Done():
						t.Fatal("no parallel DML")
					}
					if durable.Load() != 0 || checkpoint.Load() != 0 {
						t.Fatal("early publish")
					}
					close(lock)
				}
				if inject && mode != "unlock" {
					if err := <-done; !errors.Is(err, io.EOF) || checkpoint.Load() != 0 {
						t.Fatal(err)
					}
					stop()
					<-sent
					continue
				}
				select {
				case <-finished:
				case err := <-done:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal("stalled")
				}
				stop()
				<-sent
				<-done
				break
			}
			if durable.Load() != count || checkpoint.Load() != count || m.ExpectationsWereMet() != nil {
				t.Fatal("incomplete")
			}
		})
	}
}
func TestOrderedBudget(t *testing.T) {
	var a admission
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ev := &event.DMLEvent{ApproximateSize: windowBytes + 1}
	if a.acquire(ctx, submission{ev, 7}, 2) != nil {
		t.Fatal()
	}
	cancel()
	if a.acquire(ctx, submission{ev, 8}, 2) == nil {
		t.Fatal("oversize not exclusive")
	}
	st := a.snapshot()
	if st.HeadLSN != 7 || st.Count != 1 || st.PendingBytes == 0 {
		t.Fatal(st)
	}
	a.release()
	if a.snapshot().Count != 0 {
		t.Fatal("leak")
	}
}

// Compare the same dispatcher at the old worker width and the new cap.
// Both fit in the byte budget, so only the lane limit differs.
func TestOrderedPressure(t *testing.T) {
	for _, width := range []int{16, 2} {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		s := &OrderedSink{ctx: ctx, input: make(chan submission)}
		entered := make(chan struct{}, 32)
		done := make(chan error, 1)
		go func() {
			done <- s.runWindow(width, func(_ int, w orderedWork, c context.Context, _ func(*sql.Tx) error) error {
				entered <- struct{}{}
				<-c.Done()
				return c.Err()
			})
		}()
		for i := 1; i <= width+1; i++ {
			if e := s.SubmitOrdered(ctx, &event.DMLEvent{ApproximateSize: 1 << 20}, uint64(i)); e != nil {
				t.Fatal(e)
			}
		}
		for i := 0; i < width; i++ {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("starved")
			}
		}
		select {
		case s.input <- submission{&event.DMLEvent{}, 99}:
			t.Fatal("missing backpressure")
		case <-time.After(20 * time.Millisecond):
		}
		t.Logf("width=%d active=%d accepted=%d payload_MiB=%d", width, width, width+1, width+1)
		cancel()
		if !errors.Is(<-done, context.Canceled) {
			t.Fatal("shutdown")
		}
	}
}

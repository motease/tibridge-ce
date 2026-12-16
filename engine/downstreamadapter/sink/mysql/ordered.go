// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/ticdc/downstreamadapter/sink/mysql/causality"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"golang.org/x/sync/errgroup"
)

// One PG source, one base table, one active owner. Each writer keeps its
// last committed end-LSN in the very same transaction as the row changes.
// Rows are per writer to avoid concurrent optimistic updates of one key.
type OrderedSink struct {
	*Sink
	ctx          context.Context
	stop         context.CancelFunc
	lifecycle    sync.Mutex
	input        chan submission
	floor        uint64
	table, scope string
}
type submission struct {
	ev  *commonEvent.DMLEvent
	lsn uint64
}
type orderedWork struct {
	submission
	previous <-chan struct{}
	done     chan struct{}
	deps     []<-chan struct{}
	keys     map[uint64]struct{}
}

func (s *Sink) Ordered(ctx context.Context, schema, scope string) (*OrderedSink, error) {
	if !s.cfg.IsTiDB || s.cfg.DryRun || s.enableActiveActive || s.bdrMode || schema == "" {
		return nil, fmt.Errorf("ordered commit needs a writable one-way TiDB sink")
	}
	table := "`" + strings.ReplaceAll(schema, "`", "``") + "`.`pg_ordered_commit`"
	_, err := s.controlDB.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+table+" (scope CHAR(64) NOT NULL, lane INT NOT NULL, end_lsn BIGINT UNSIGNED NOT NULL, PRIMARY KEY(scope,lane))")
	if err != nil {
		return nil, err
	}
	var floor uint64
	if err := s.controlDB.QueryRowContext(ctx, "SELECT COALESCE(MAX(end_lsn),0) FROM "+table+" WHERE scope=?", scope).Scan(&floor); err != nil {
		return nil, err
	}
	c, cancel := context.WithCancel(ctx)
	return &OrderedSink{Sink: s, ctx: c, stop: cancel, table: table, scope: scope, floor: floor, input: make(chan submission)}, nil
}

func (s *OrderedSink) SubmitOrdered(ctx context.Context, ev *commonEvent.DMLEvent, lsn uint64) error {
	if ev.ExternalSnapshot && s.floor != 0 {
		return fmt.Errorf("reset ordered metadata together with target before resnapshot")
	}
	if !ev.ExternalSnapshot && lsn <= s.floor {
		ev.PostFlush()
		return nil
	}
	select {
	case s.input <- submission{ev, lsn}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	}
}

func (s *OrderedSink) Close() {
	s.stop()
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	s.Sink.Close()
}

// A FIFO worker queue prevents later work occupying every connection while
// the head still waits to be scheduled. Conflicts wait before executing DML;
// disjoint writes need only wait before COMMIT.
type chain struct {
	mu   sync.Mutex
	last map[uint64]chan struct{}
	tail chan struct{}
}

func newChain() *chain {
	first := make(chan struct{})
	close(first)
	return &chain{last: make(map[uint64]chan struct{}), tail: first}
}
func (c *chain) append(in submission, keys map[uint64]struct{}) orderedWork {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := orderedWork{submission: in, previous: c.tail, done: make(chan struct{}), keys: keys}
	c.tail = w.done
	deps := make(map[chan struct{}]bool)
	for k := range keys {
		if d := c.last[k]; d != nil && !deps[d] {
			deps[d] = true
			w.deps = append(w.deps, d)
		}
		c.last[k] = w.done
	}
	return w
}
func (c *chain) finish(w orderedWork) {
	c.mu.Lock()
	for k := range w.keys {
		if c.last[k] == w.done {
			delete(c.last, k)
		}
	}
	close(w.done)
	c.mu.Unlock()
}
func waitCommit(ctx context.Context, ch <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-ch:
		return ctx.Err()
	}
}
func (s *OrderedSink) Run(ctx context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	defer s.stop()
	stop := context.AfterFunc(ctx, s.stop)
	defer stop()
	lanes := min(2, len(s.dmlWriter))
	if n := s.dmlDB.Stats().MaxOpenConnections; n > 0 {
		lanes = min(n, lanes)
	}
	return s.runWindow(lanes, func(lane int, w orderedWork, ctx context.Context, gate func(*sql.Tx) error) error {
		return s.dmlWriter[lane].FlushOrdered(ctx, w.ev, gate)
	})
}
func (s *OrderedSink) runWindow(lanes int, flush func(int, orderedWork, context.Context, func(*sql.Tx) error) error) error {
	if lanes < 1 {
		return fmt.Errorf("ordered sink needs a writer")
	}
	g, group := errgroup.WithContext(s.ctx)
	q := make(chan orderedWork)
	order := newChain()
	var window admission
	g.Go(func() error {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-group.Done():
				return context.Cause(group)
			case <-ticker.C:
				if st := window.snapshot(); st.Count > 0 && st.Age >= time.Second {
					pool := s.dmlDB.Stats()
					log.Printf("ordered scope=%s %+v pool_in_use=%d pool_open=%d", s.scope, st, pool.InUse, pool.OpenConnections)
				}
			}
		}
	})
	g.Go(func() error {
		for {
			select {
			case <-group.Done():
				return context.Cause(group)
			case input := <-s.input:
				if err := window.acquire(group, input, lanes); err != nil {
					return err
				}
				w := order.append(input, causality.ConflictKeys(input.ev))
				select {
				case q <- w:
				case <-group.Done():
					return context.Cause(group)
				}
			}
		}
	})
	for lane := range lanes {
		g.Go(func() error {
			for {
				select {
				case <-group.Done():
					return context.Cause(group)
				case w := <-q:
					for _, dep := range w.deps {
						if err := waitCommit(group, dep); err != nil {
							return err
						}
					}
					err := flush(lane, w, group, func(tx *sql.Tx) error {
						window.waiting(1)
						err := waitCommit(group, w.previous)
						window.waiting(-1)
						if err != nil {
							return err
						}
						if w.ev.ExternalSnapshot {
							return nil
						}
						_, err = tx.ExecContext(group, "INSERT INTO "+s.table+" (scope,lane,end_lsn) VALUES(?,?,?) ON DUPLICATE KEY UPDATE end_lsn=GREATEST(end_lsn,VALUES(end_lsn))", s.scope, lane, w.lsn)
						return err
					})
					if err != nil {
						return err
					}
					window.release()
					order.finish(w)
				}
			}
		})
	}
	return g.Wait()
}

// SPDX-License-Identifier: Apache-2.0
package mysql

import (
	"context"
	"testing"
)

func TestOrderedChain(t *testing.T) {
	c := newChain()
	a := c.append(submission{}, map[uint64]struct{}{1: {}, 2: {}})
	b := c.append(submission{}, map[uint64]struct{}{3: {}})
	d := c.append(submission{}, map[uint64]struct{}{1: {}, 2: {}, 3: {}})
	if len(a.deps) != 0 || len(b.deps) != 0 || len(d.deps) != 2 {
		t.Fatal("unexpected conflict dependencies")
	}
	select {
	case <-b.previous:
		t.Fatal("second commit overtook first")
	default:
	}
	c.finish(a)
	if err := waitCommit(context.Background(), b.previous); err != nil {
		t.Fatal(err)
	}
	if c.last[1] != d.done {
		t.Fatal("key ownership lost")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if waitCommit(ctx, d.previous) == nil {
		t.Fatal("cancelled follower committed")
	}
	c.finish(b)
	if err := waitCommit(context.Background(), d.previous); err != nil {
		t.Fatal(err)
	}
	c.finish(d)
	if len(c.last) != 0 {
		t.Fatal("completed keys leaked")
	}
}

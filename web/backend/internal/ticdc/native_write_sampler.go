// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
)

// One scheduler owns the local published snapshots. UI reads, task startup,
// remote pause, worker shutdown and exact row counts never block on a scrape.
func (c *Controller) scheduleNativeWrites(ctx context.Context) {
	ticker := time.NewTicker(nativeWriteInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		c.sampleNativeWrites(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type nativeSampleTarget struct {
	task   Task
	id     nativeWriteIdentity
	ledger nativeWriteLedger
}

func (c *Controller) sampleNativeWrites(ctx context.Context) {
	groups := map[string][]nativeSampleTarget{}
	for _, task := range c.store.list() {
		if ctx.Err() != nil {
			return
		}
		id, ok := c.store.nativeWriteIdentity(task)
		if !ok || nativeURL(task.TiDBCDCAddress) != nil {
			continue
		}
		current, err := c.store.nativeLedger(task.ID, id)
		if err != nil {
			// A damaged Web ledger must never change a replication checkpoint.
			// Keep it for diagnosis rather than silently establishing a new base.
			continue
		}
		switch task.State {
		case "running", "pausing", "stopping":
		default:
			// Observe the retained final sink sample once after a pause, even
			// when a feed was started and paused between two scheduler ticks.
			if current.Epoch != "" && current.LastStartedAt == task.LastStartedAt && (!current.Active || current.Legacy) {
				continue
			}
		}
		address := strings.TrimRight(task.TiDBCDCAddress, "/")
		groups[address] = append(groups[address], nativeSampleTarget{task, id, current})
	}
	var collectors errgroup.Group
	collectors.SetLimit(4)
	for address, targets := range groups {
		if ctx.Err() != nil {
			break
		}
		collectors.Go(func() error {
			bounded, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			c.sampleNativeEndpoint(bounded, newNativeHTTP(address), targets)
			return nil
		})
	}
	_ = collectors.Wait()
}

func (c *Controller) sampleNativeEndpoint(ctx context.Context, client nativeHTTP, targets []nativeSampleTarget) {
	wanted := make(map[string]nativeGeneration, len(targets))
	for _, target := range targets {
		wanted[target.id.FeedID] = target.id.Generation
	}
	values, err := client.writeMetrics(ctx, wanted)
	if err != nil || len(values) == 0 {
		return
	}
	at := time.Now().UTC()
	// /metrics is local to one capture. Never present a node's data as the
	// complete cluster total, or automatically follow advertised addresses.
	var captures struct {
		Total int `json:"total"`
	}
	single := client.request(ctx, http.MethodGet, "/api/v2/captures", nil, &captures) == nil && captures.Total == 1
	for _, target := range targets {
		o, ok := values[target.id.FeedID]
		if !ok || target.id.Generation != wanted[target.id.FeedID] || ctx.Err() != nil {
			continue
		}
		t := target.task
		if o.Legacy {
			// Older aggregate metrics lack GID labels. Pair them with the
			// actual feed identity and sink route, never just the public name.
			state, err := readNativeState(c.store.path(t.ID, "tidb-native.json"))
			if err != nil {
				continue
			}
			f, err := client.feed(ctx, target.id.FeedID)
			if err != nil || !nativeFeedMatches(f, state, t) || f.State != "normal" {
				continue
			}
		}
		if !single {
			o.Partial = true
		}
		if err := c.publishNativeObservation(target, o, at); err != nil && !os.IsNotExist(err) {
			log.Printf("task %s: cannot publish native write counts: %v", t.ID, err)
		}
	}
}

func (c *Controller) publishNativeObservation(target nativeSampleTarget, o nativeObservation, at time.Time) error {
	task, ok := c.store.get(target.task.ID)
	if !ok || task.LastStartedAt != target.task.LastStartedAt || task.CreatedAt != target.task.CreatedAt {
		return nil
	}
	id, ok := c.store.nativeWriteIdentity(task)
	if !ok || id != target.id {
		return nil
	}
	l := target.ledger
	if l.Epoch == "" {
		l.nativeWriteIdentity = id
		if !o.Legacy {
			base, since, partial, err := c.store.nativeLegacyBase(task.ID, id)
			if err != nil {
				return err
			}
			l.Base, l.Since, l.TablePartial, l.Partial = base, since, base.Rows > 0, partial
			// The state file is bound after bootstrap, even for very long
			// full loads. A newly created series well after that binding
			// cannot establish coverage of the intervening history.
			if since.IsZero() {
				info, err := os.Stat(c.store.path(task.ID, "tidb-native.json"))
				if epoch, e := strconv.ParseInt(o.Epoch, 10, 64); err == nil && e == nil && time.Unix(0, epoch).After(info.ModTime().Add(5*time.Minute)) {
					l.Partial = true
				}
			}
		}
	}
	// The source table is the lookup key even if schema and table names are
	// changed in the downstream dispatcher. Never attribute unmapped rows.
	if len(o.Counts.Tables) > 0 {
		names := newProgressObjectNames(task)
		mapped := make(map[string]nativeOperations, len(o.Counts.Tables))
		for key, n := range o.Counts.Tables {
			name := names.resolve(task, key)
			if name == "" {
				o.Partial = true
				continue
			}
			mapped[name] = mapped[name].plus(n)
		}
		o.Counts.Tables = mapped
	}
	if err := l.observe(task, o, at); err != nil {
		return err
	}
	return c.store.persistNativeWrites(task.ID, l)
}

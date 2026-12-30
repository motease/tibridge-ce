// Copyright 2026 TenSafe, Inc.
package ticdc

import (
	"strconv"
	"time"
)

// NativeFrontier compares full TSOs. Millisecond timestamps alone cannot
// distinguish consecutive commits in the same physical clock tick.
type NativeFrontier struct {
	CheckpointTS   string `json:"checkpoint_ts"`
	ResolvedTS     string `json:"resolved_ts"`
	CheckpointTime string `json:"checkpoint_time"`
	ResolvedTime   string `json:"resolved_time"`
	ObservedAt     string `json:"observed_at"`
	State          string `json:"state"`
	CaughtUp       bool   `json:"caught_up"`
	LagMS          int64  `json:"lag_ms"`
}

func nativeFrontierForFeed(t Task, s nativeState, f nativeFeed, observed time.Time) *NativeFrontier {
	resolved, checkpoint := f.DispatcherResolvedTS, f.CheckpointTS
	if t.State != "running" || f.State != "normal" || f.Error != nil ||
		!nativeBound(s) || s.Generation == nil || *s.Generation == (nativeGeneration{}) ||
		s.FeedID != t.TiDBChangefeedID || !nativeFeedMatches(f, s, t) || !nativeFeedTimeZoneMatches(f, t) ||
		resolved <= s.StartTS || checkpoint < s.StartTS || checkpoint == 0 {
		return nil
	}
	ct, rt := time.UnixMilli(int64(checkpoint>>18)), time.UnixMilli(int64(resolved>>18))
	return &NativeFrontier{
		CheckpointTS: strconv.FormatUint(checkpoint, 10), ResolvedTS: strconv.FormatUint(resolved, 10),
		CheckpointTime: ct.UTC().Format(time.RFC3339Nano), ResolvedTime: rt.UTC().Format(time.RFC3339Nano),
		ObservedAt: observed.UTC().Format(time.RFC3339Nano), State: f.State,
		CaughtUp: checkpoint >= resolved, LagMS: max(0, rt.UnixMilli()-ct.UnixMilli()),
	}
}

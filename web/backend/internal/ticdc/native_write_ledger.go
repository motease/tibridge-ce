// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	nativeWritesFile       = "tidb-native-writes.json"
	nativeLegacyWritesFile = "tidb-legacy-writes.json"
	nativeWriteInterval    = 5 * time.Second
)

// NativeWrites is a read model. Nil fields distinguish an unsupported
// measurement from an observed zero. A legacy total cannot be attributed to
// individual tables or operations after the fact.
type NativeWrites struct {
	Rows           int64    `json:"rows"`
	Bytes          *int64   `json:"bytes,omitempty"`
	InsertedRows   *int64   `json:"inserted_rows,omitempty"`
	UpdatedRows    *int64   `json:"updated_rows,omitempty"`
	DeletedRows    *int64   `json:"deleted_rows,omitempty"`
	RowsPerSecond  *float64 `json:"rows_per_second,omitempty"`
	BytesPerSecond *float64 `json:"bytes_per_second,omitempty"`
	Partial        bool     `json:"partial,omitempty"`
	TablePartial   bool     `json:"table_partial,omitempty"`
	Stale          bool     `json:"stale,omitempty"`
	SampledAt      string   `json:"sampled_at,omitempty"`
	Reason         string   `json:"reason,omitempty"`
}

type nativeWriteIdentity struct {
	FeedID     string           `json:"feed_id"`
	StartTS    uint64           `json:"start_ts"`
	Generation nativeGeneration `json:"native_generation"`
}

type nativeWriteLedger struct {
	nativeWriteIdentity
	// Base contains prior resets and optional legacy counts. Current is
	// replaced by an absolute snapshot, never added twice on a retry.
	Base           nativeTotals `json:"base"`
	Current        nativeTotals `json:"current"`
	Epoch          string       `json:"epoch"`
	Since          time.Time    `json:"since"`
	At             time.Time    `json:"sampled_at"`
	LastStartedAt  string       `json:"last_started_at"`
	Active         bool         `json:"active"`
	Legacy         bool         `json:"legacy,omitempty"`
	Partial        bool         `json:"partial,omitempty"`
	TablePartial   bool         `json:"table_partial,omitempty"`
	RowsPerSecond  *float64     `json:"rows_per_second,omitempty"`
	BytesPerSecond *float64     `json:"bytes_per_second,omitempty"`
}

func (s *store) nativeWriteIdentity(t Task) (nativeWriteIdentity, bool) {
	if !nativeTiDBTask(t) || t.ResyncPending || t.TiDBChangefeedID == "" {
		return nativeWriteIdentity{}, false
	}
	n, err := readNativeState(s.path(t.ID, "tidb-native.json"))
	if err != nil || !nativeBound(n) || n.StartTS == 0 || n.FeedID != t.TiDBChangefeedID || n.Fingerprint != nativeFingerprint(t) ||
		n.Generation == nil || *n.Generation == (nativeGeneration{}) || (t.Incremental != nil) != n.IncrementalBound {
		return nativeWriteIdentity{}, false
	}
	return nativeWriteIdentity{n.FeedID, n.StartTS, *n.Generation}, true
}

func (v nativeTotals) valid() bool {
	if v.Rows < 0 || v.Bytes < 0 || v.Rows >= 1<<53 || v.Bytes >= 1<<53 {
		return false
	}
	remaining := v.Rows
	for name, n := range v.Tables {
		if name == "" || n.Insert < 0 || n.Update < 0 || n.Delete < 0 || n.Insert > remaining || n.Update > remaining-n.Insert || n.Delete > remaining-n.Insert-n.Update {
			return false
		}
		remaining -= n.rows()
	}
	return true
}

func (s *store) nativeLedger(task string, id nativeWriteIdentity) (nativeWriteLedger, error) {
	var l nativeWriteLedger
	data, err := os.ReadFile(s.path(task, nativeWritesFile))
	if os.IsNotExist(err) {
		return l, nil
	}
	if err != nil || json.Unmarshal(data, &l) != nil || l.Epoch == "" || l.At.IsZero() || l.Since.IsZero() || !l.Current.valid() || !l.Base.valid() {
		return nativeWriteLedger{}, errNativeScrape
	}
	if l.nativeWriteIdentity != id {
		return nativeWriteLedger{}, nil
	}
	return l, nil
}

// A migration can capture a final pre-upgrade sink counter. It belongs to
// one GID only and is not a per-table count or a new replication checkpoint.
func (s *store) nativeLegacyBase(task string, id nativeWriteIdentity) (nativeTotals, time.Time, bool, error) {
	var v struct {
		nativeWriteIdentity
		Partial bool      `json:"partial,omitempty"`
		Rows    *int64    `json:"rows"`
		Bytes   *int64    `json:"bytes"`
		At      time.Time `json:"sampled_at"`
	}
	data, err := os.ReadFile(s.path(task, nativeLegacyWritesFile))
	if os.IsNotExist(err) {
		return nativeTotals{}, time.Time{}, false, nil
	}
	if err != nil || json.Unmarshal(data, &v) != nil || v.Rows == nil || v.Bytes == nil || v.At.IsZero() {
		return nativeTotals{}, time.Time{}, false, errNativeScrape
	}
	if v.nativeWriteIdentity != id {
		return nativeTotals{}, time.Time{}, false, nil
	}
	a := nativeTotals{Rows: *v.Rows, Bytes: *v.Bytes}
	if !a.valid() {
		return nativeTotals{}, time.Time{}, false, errNativeScrape
	}
	return a, v.At, v.Partial, nil
}

func (v nativeTotals) covers(old nativeTotals) bool {
	if v.Rows < old.Rows || v.Bytes < old.Bytes {
		return false
	}
	for name, a := range old.Tables {
		b := v.Tables[name]
		if b.Insert < a.Insert || b.Update < a.Update || b.Delete < a.Delete {
			return false
		}
	}
	return true
}

func (n nativeOperations) plus(b nativeOperations) nativeOperations {
	return nativeOperations{n.Insert + b.Insert, n.Update + b.Update, n.Delete + b.Delete}
}

func (l nativeWriteLedger) totals() nativeTotals {
	total := nativeTotals{Rows: l.Base.Rows + l.Current.Rows, Bytes: l.Base.Bytes + l.Current.Bytes}
	if len(l.Base.Tables) == 0 {
		total.Tables = l.Current.Tables
		return total
	}
	total.Tables = make(map[string]nativeOperations, len(l.Base.Tables)+len(l.Current.Tables))
	for name, n := range l.Base.Tables {
		total.Tables[name] = n
	}
	for name, n := range l.Current.Tables {
		total.Tables[name] = total.Tables[name].plus(n)
	}
	return total
}

// A rollback of a durable epoch may be a delayed scrape, a restore or an
// incomplete restart. Never add its prior values again as if it was a reset.
func (l *nativeWriteLedger) observe(t Task, o nativeObservation, at time.Time) error {
	if l.Epoch != "" && !l.Legacy && o.Legacy {
		return errNativeScrape
	}
	first := l.Epoch == ""
	same := !first && o.Epoch == l.Epoch
	if !first && !same && !o.Legacy && !l.Legacy {
		// A previous epoch may still be exposed through a proxy. Never add
		// it a second time if that capture is contacted again.
		previous, _ := strconv.ParseInt(l.Epoch, 10, 64)
		next, _ := strconv.ParseInt(o.Epoch, 10, 64)
		if next <= previous {
			return errNativeScrape
		}
	}
	if same && !o.Counts.covers(l.Current) {
		if !o.Legacy {
			return errNativeScrape
		}
		same = false
	}
	if !first && !same {
		l.Base = l.totals()
		// Only the explicit transition from a legacy service to the new
		// durable series has a known carry-in without an epoch gap.
		if !l.Legacy || o.Legacy {
			l.Partial = true
		}
	}
	if l.Since.IsZero() {
		l.Since = at
		if epoch, err := strconv.ParseInt(o.Epoch, 10, 64); err == nil && epoch > 0 && epoch < at.UnixNano() {
			l.Since = time.Unix(0, epoch).UTC()
		}
	}
	l.RowsPerSecond, l.BytesPerSecond = nil, nil
	elapsed := at.Sub(l.At)
	if same && l.Active && o.Active && elapsed > 0 && elapsed <= metricProgressFreshness && t.LastStartedAt == l.LastStartedAt && t.State == "running" {
		rows := float64(o.Counts.Rows-l.Current.Rows) / elapsed.Seconds()
		bytes := float64(o.Counts.Bytes-l.Current.Bytes) / elapsed.Seconds()
		l.RowsPerSecond, l.BytesPerSecond = &rows, &bytes
	}
	l.Partial = l.Partial || o.Partial
	l.TablePartial = l.TablePartial || o.Legacy && o.Counts.Rows > 0
	l.Current, l.Epoch, l.At, l.Active, l.Legacy, l.LastStartedAt = o.Counts, o.Epoch, at, o.Active, o.Legacy, t.LastStartedAt
	if !l.totals().valid() {
		return errNativeScrape
	}
	return nil
}

func (s *store) persistNativeWrites(id string, l nativeWriteLedger) error {
	path := s.path(id, nativeWritesFile)
	data, err := json.Marshal(l)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".tidb-writes-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

type nativeWriteSnapshot struct {
	total    *NativeWrites
	tables   map[string]nativeOperations
	detailed bool
	since    string
}

func (v *NativeWrites) setOperations(n nativeOperations) {
	v.InsertedRows, v.UpdatedRows, v.DeletedRows = &n.Insert, &n.Update, &n.Delete
}

func (s nativeWriteSnapshot) object(name string) *NativeWrites {
	if !s.detailed {
		return nil
	}
	n := s.tables[name]
	v := &NativeWrites{Rows: n.rows(), Partial: s.total.Partial || s.total.TablePartial, Stale: s.total.Stale, SampledAt: s.total.SampledAt}
	v.setOperations(n)
	return v
}

func (s *store) nativeWrites(t Task) nativeWriteSnapshot {
	id, ok := s.nativeWriteIdentity(t)
	if !ok {
		return nativeWriteSnapshot{}
	}
	l, err := s.nativeLedger(t.ID, id)
	if err != nil || l.Epoch == "" {
		return nativeWriteSnapshot{}
	}
	all := l.totals()
	v := &NativeWrites{Rows: all.Rows, Bytes: &all.Bytes, SampledAt: l.At.UTC().Format(time.RFC3339Nano), Partial: l.Partial, TablePartial: l.TablePartial || l.Legacy}
	detailed := !l.Legacy
	if detailed {
		var ops nativeOperations
		for _, n := range all.Tables {
			ops = ops.plus(n)
		}
		v.setOperations(ops)
	}
	if t.State == "running" {
		v.Stale = !l.Active || l.LastStartedAt != t.LastStartedAt || time.Since(l.At) > 3*nativeWriteInterval
		if !v.Stale {
			v.RowsPerSecond, v.BytesPerSecond = l.RowsPerSecond, l.BytesPerSecond
		}
	} else if l.Active || l.LastStartedAt != t.LastStartedAt {
		// Until an inactive sample arrives, the visible total may still
		// omit the last flush before pause.
		v.Stale = true
	}
	v.describe(l.Legacy)
	return nativeWriteSnapshot{v, all.Tables, detailed, l.Since.UTC().Format(time.RFC3339Nano)}
}

func (v *NativeWrites) describe(legacy bool) {
	var reasons []string
	if v.Stale {
		reasons = append(reasons, "采样中断，显示上次有效累计值")
	}
	if v.Partial {
		reasons = append(reasons, "历史计数不完整")
	}
	if legacy {
		reasons = append(reasons, "当前 TiCDC 未提供逐表计数")
	} else if v.TablePartial {
		reasons = append(reasons, "升级前的写入仅计入任务总数")
	}
	v.Reason = strings.Join(reasons, "，")
}

// Dynamic table workers have independent changefeeds. The aggregate is
// produced only for display; no worker's source data is changed.
func combineNativeWrites(a, b *NativeWrites) *NativeWrites {
	if a == nil && b == nil {
		return nil
	}
	if a == nil {
		a, b = b, a
	}
	v := *a
	if b == nil {
		v.Partial = true
		v.RowsPerSecond, v.BytesPerSecond = nil, nil
	} else {
		v.Rows += b.Rows
		v.Bytes = totalWrites(a.Bytes, b.Bytes)
		v.InsertedRows = totalWrites(a.InsertedRows, b.InsertedRows)
		v.UpdatedRows = totalWrites(a.UpdatedRows, b.UpdatedRows)
		v.DeletedRows = totalWrites(a.DeletedRows, b.DeletedRows)
		v.Partial = a.Partial || b.Partial
		v.TablePartial = a.TablePartial || b.TablePartial
		v.Stale = a.Stale || b.Stale
		if b.SampledAt < a.SampledAt {
			v.SampledAt = b.SampledAt
		}
		rate := func(x, y *float64) *float64 {
			if v.Stale || x == nil || y == nil {
				return nil
			}
			n := *x + *y
			return &n
		}
		v.RowsPerSecond = rate(a.RowsPerSecond, b.RowsPerSecond)
		v.BytesPerSecond = rate(a.BytesPerSecond, b.BytesPerSecond)
	}
	v.describe(v.InsertedRows == nil)
	return &v
}

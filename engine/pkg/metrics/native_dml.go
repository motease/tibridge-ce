// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package metrics

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

// This collector is enabled by the native TiCDC server only. In particular,
// external-source appliers using the same SQL writers keep their own counters.
var nativeDML nativeDMLCollector

type nativeDMLCollector struct {
	mu    sync.Mutex
	dir   string
	feeds map[common.ChangeFeedID]*nativeDMLFeed
	stop  chan struct{}
	done  chan struct{}
}

type nativeTable struct{ Schema, Table string }

type nativeCounts struct {
	nativeTable
	Insert, Update, Delete uint64
}

type nativeDMLSnapshot struct {
	Version         int
	Feed            common.ChangeFeedID
	Epoch           int64
	Active, Partial bool
	Bytes           uint64
	Tables          []nativeCounts
}

type nativeDMLFeed struct {
	// A writer never waits for disk or a Prometheus client. Only copying
	// counters to a snapshot requires the same mutex as a committed batch.
	mu          sync.Mutex
	disk        sync.Mutex
	path        string
	removed     bool
	writeFailed bool
	users       int
	dirty       bool
	state       nativeDMLSnapshot
	tables      map[nativeTable]nativeCounts
}

// RecordNativeDML is called once after a successful SQL batch and before
// PostFlush releases the event. It does not advance row cursors. Count logical
// events received by the sink, including updates with two physical images,
// independently of SQL batching, REPLACE expansion or internal retry attempts.
func (s *Statistics) RecordNativeDML(events []*event.DMLEvent) {
	if s == nil || s.native == nil {
		return
	}
	f := s.native
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, ev := range events {
		if ev == nil || ev.Len() == 0 || ev.ExternalSnapshot || ev.CommitCounter != nil {
			continue
		}
		f.dirty = true
		if ev.TableInfo == nil || ev.GetSize() < 0 {
			f.state.Partial = true
			continue
		}
		name := ev.TableInfo.TableName
		key := nativeTable{name.Schema, name.Table} // TargetSchema/TargetTable are routing overlays.
		counts, known := f.tables[key]
		if !known {
			if key.Schema == "" || key.Table == "" || !utf8.ValidString(key.Schema) || !utf8.ValidString(key.Table) {
				f.state.Partial = true
				continue
			}
			counts.nativeTable = key
		}
		var rows int32
		for i := 0; i < len(ev.RowTypes); i++ {
			rows++
			switch ev.RowTypes[i] {
			case common.RowTypeInsert:
				counts.Insert++
			case common.RowTypeUpdate:
				if i+1 >= len(ev.RowTypes) || ev.RowTypes[i+1] != common.RowTypeUpdate {
					f.state.Partial = true
					continue
				}
				counts.Update++
				i++
			case common.RowTypeDelete:
				counts.Delete++
			default:
				f.state.Partial = true
			}
		}
		if rows != ev.Len() {
			f.state.Partial = true
		}
		f.tables[key] = counts
		f.state.Bytes += uint64(ev.GetSize())
	}
}

func (f *nativeDMLFeed) snapshot(forDisk bool) (nativeDMLSnapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removed || (forDisk && !f.dirty) {
		return nativeDMLSnapshot{}, false
	}
	if forDisk {
		f.dirty = false
	}
	s := f.state
	s.Active = f.users > 0
	s.Tables = make([]nativeCounts, 0, len(f.tables))
	for _, row := range f.tables {
		s.Tables = append(s.Tables, row)
	}
	return s, true
}

func (c *nativeDMLCollector) list() []*nativeDMLFeed {
	c.mu.Lock()
	defer c.mu.Unlock()
	feeds := make([]*nativeDMLFeed, 0, len(c.feeds))
	for _, f := range c.feeds {
		feeds = append(feeds, f)
	}
	return feeds
}

func (c *nativeDMLCollector) acquire(id common.ChangeFeedID) *nativeDMLFeed {
	c.mu.Lock()
	if c.feeds == nil || id.ID().IsZero() {
		c.mu.Unlock()
		return nil
	}
	f := c.feeds[id]
	if f == nil {
		f = &nativeDMLFeed{
			state:  nativeDMLSnapshot{Version: 1, Feed: id, Epoch: time.Now().UnixNano()},
			path:   filepath.Join(c.dir, nativeDMLFilename(id)),
			tables: make(map[nativeTable]nativeCounts),
		}
		// A file that could not be restored must not silently become a
		// complete zero-based counter when the same feed starts again.
		if _, err := os.Stat(f.path); !os.IsNotExist(err) {
			f.state.Partial = true
		}
		c.feeds[id] = f
	}
	f.mu.Lock()
	f.users++
	f.dirty = true
	f.mu.Unlock()
	c.mu.Unlock()
	// Mark the interval open before processing DML. If a crash interrupts
	// sampling, restored counts are explicitly identified as incomplete.
	f.save()
	return f
}

func (f *nativeDMLFeed) release() {
	f.mu.Lock()
	if f.users > 0 {
		f.users--
		f.dirty = true
	}
	f.mu.Unlock()
	f.save()
}

func nativeDMLFilename(id common.ChangeFeedID) string {
	return fmt.Sprintf("%016x-%016x.json", id.ID().High, id.ID().Low)
}

func (f *nativeDMLFeed) save() {
	f.disk.Lock()
	defer f.disk.Unlock()
	s, ok := f.snapshot(true)
	if !ok {
		return
	}
	if err := writeNativeDMLFile(f.path, s); err != nil {
		f.mu.Lock()
		f.state.Partial, f.dirty = true, true
		f.mu.Unlock()
		if !f.writeFailed {
			log.Warn("cannot save TiCDC table write metrics", zap.Error(err))
			f.writeFailed = true
		}
		return
	}
	f.writeFailed = false
}

func writeNativeDMLFile(path string, s nativeDMLSnapshot) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".dml-")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	err = json.NewEncoder(tmp).Encode(s)
	if err == nil {
		err = tmp.Sync()
	}
	if e := tmp.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}

func readNativeDMLFile(path string) (*nativeDMLFeed, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s nativeDMLSnapshot
	if err = json.Unmarshal(data, &s); err != nil {
		return nil, err
	}
	if s.Version != 1 || s.Feed.ID().IsZero() || s.Epoch <= 0 || nativeDMLFilename(s.Feed) != filepath.Base(path) {
		return nil, errors.New("invalid native DML counter snapshot")
	}
	tables := make(map[nativeTable]nativeCounts, len(s.Tables))
	for _, row := range s.Tables {
		if _, ok := tables[row.nativeTable]; ok || row.Schema == "" || row.Table == "" {
			return nil, errors.New("invalid table in native DML counter snapshot")
		}
		tables[row.nativeTable] = row
	}
	s.Tables = nil
	s.Partial = s.Partial || s.Active
	s.Active = false
	return &nativeDMLFeed{state: s, path: path, tables: tables}, nil
}

// StartNativeDML loads the last per-generation counts on this capture. A
// damaged metrics file is never used as a checkpoint or a reason to block CDC.
func StartNativeDML(dir string) {
	nativeDML.start(dir)
}

func (c *nativeDMLCollector) start(dir string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.feeds != nil || dir == "" {
		return
	}
	c.dir = filepath.Join(dir, "tibridge-dml")
	c.feeds = make(map[common.ChangeFeedID]*nativeDMLFeed)
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		log.Warn("cannot create TiCDC metrics directory", zap.Error(err))
	}
	files, err := os.ReadDir(c.dir)
	if err != nil {
		log.Warn("cannot enumerate TiCDC metrics", zap.Error(err))
	}
	for _, file := range files {
		if !file.Type().IsRegular() || !strings.HasSuffix(file.Name(), ".json") {
			continue
		}
		f, err := readNativeDMLFile(filepath.Join(c.dir, file.Name()))
		if err != nil {
			log.Warn("ignoring invalid TiCDC metrics snapshot", zap.Error(err))
			continue
		}
		c.feeds[f.state.Feed] = f
	}
	stop, done := make(chan struct{}), make(chan struct{})
	c.stop, c.done = stop, done
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				for _, f := range c.list() {
					f.save()
				}
			case <-stop:
				return
			}
		}
	}()
}

// StopNativeDML takes a final snapshot even when a sink has not been explicitly
// closed during server shutdown. Never label a timed-out shutdown as complete.
func StopNativeDML(clean bool) {
	nativeDML.shutdown(clean)
}

func (c *nativeDMLCollector) shutdown(clean bool) {
	c.mu.Lock()
	feeds, done := c.feeds, c.done
	if feeds == nil {
		c.mu.Unlock()
		return
	}
	close(c.stop)
	c.feeds = nil
	c.mu.Unlock()
	<-done
	for _, f := range feeds {
		f.mu.Lock()
		if f.users > 0 {
			f.state.Partial = f.state.Partial || !clean
			f.users = 0
			f.dirty = true
		}
		f.mu.Unlock()
		f.save()
	}
}

// RemoveNativeDML is called only for feed deletion. Paused feeds retain their
// final values so a client can still sample writes between its last poll and stop.
func RemoveNativeDML(id common.ChangeFeedID) {
	nativeDML.remove(id)
}

func (c *nativeDMLCollector) remove(id common.ChangeFeedID) {
	c.mu.Lock()
	f := c.feeds[id]
	delete(c.feeds, id)
	c.mu.Unlock()
	if f == nil {
		return
	}
	f.disk.Lock()
	defer f.disk.Unlock()
	f.mu.Lock()
	f.removed = true
	f.mu.Unlock()
	if err := os.Remove(f.path); err != nil && !os.IsNotExist(err) {
		log.Warn("cannot remove retired TiCDC metrics snapshot", zap.Error(err))
	}
}

var (
	dmlLabels  = []string{"namespace", "changefeed", "gid_low", "gid_high", "epoch"}
	dmlRows    = prometheus.NewDesc("ticdc_sink_table_dml_rows_total", "Committed logical change rows by source table and sink operation.", append(dmlLabels, "schema", "table", "operation"), nil)
	dmlBytes   = prometheus.NewDesc("ticdc_sink_table_dml_bytes_total", "Estimated bytes of committed DML events on this capture.", dmlLabels, nil)
	dmlActive  = prometheus.NewDesc("ticdc_sink_table_dml_active", "Whether this capture has an active SQL sink for this feed.", dmlLabels, nil)
	dmlPartial = prometheus.NewDesc("ticdc_sink_table_dml_partial", "Whether committed counts may be incomplete.", dmlLabels, nil)
)

func (c *nativeDMLCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- dmlRows
	ch <- dmlBytes
	ch <- dmlActive
	ch <- dmlPartial
}

func (c *nativeDMLCollector) Collect(ch chan<- prometheus.Metric) {
	for _, f := range c.list() {
		s, ok := f.snapshot(false)
		if !ok {
			continue
		}
		id := s.Feed.ID()
		l := []string{s.Feed.Keyspace(), s.Feed.Name(), strconv.FormatUint(id.Low, 10), strconv.FormatUint(id.High, 10), strconv.FormatInt(s.Epoch, 10)}
		ch <- prometheus.MustNewConstMetric(dmlActive, prometheus.GaugeValue, metricBit(s.Active), l...)
		ch <- prometheus.MustNewConstMetric(dmlPartial, prometheus.GaugeValue, metricBit(s.Partial), l...)
		ch <- prometheus.MustNewConstMetric(dmlBytes, prometheus.CounterValue, float64(s.Bytes), l...)
		for _, row := range s.Tables {
			labels := append(l, row.Schema, row.Table)
			ch <- prometheus.MustNewConstMetric(dmlRows, prometheus.CounterValue, float64(row.Insert), append(labels, "insert")...)
			ch <- prometheus.MustNewConstMetric(dmlRows, prometheus.CounterValue, float64(row.Update), append(labels, "update")...)
			ch <- prometheus.MustNewConstMetric(dmlRows, prometheus.CounterValue, float64(row.Delete), append(labels, "delete")...)
		}
	}
}

func metricBit(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

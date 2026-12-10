// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const oraclePositionTimeSQL = `SELECT TO_CHAR(
    FROM_TZ(SCN_TO_TIMESTAMP(TO_NUMBER(:1)), TO_CHAR(SYSTIMESTAMP, 'TZH:TZM')),
    'YYYY-MM-DD"T"HH24:MI:SSTZH:TZM') FROM DUAL`

type oraclePositionTime struct {
	value     string
	expiresAt time.Time
}

type oraclePositionTimes struct {
	source      Endpoint
	values      map[uint64]oraclePositionTime
	lookupAfter time.Time
}

func checkpointPositionSCN(point Checkpoint) uint64 {
	if strings.TrimSpace(point.SourceCommitTime) != "" {
		return 0
	}
	if point.PositionFile == "scn" {
		return point.PositionOffset
	}
	if value, ok := strings.CutPrefix(point.PositionFile, "scn:"); ok {
		if scn, err := strconv.ParseUint(value, 10, 64); err == nil {
			return scn
		}
	}
	return 0
}

func (c *Controller) fillOraclePositionTimes(ctx context.Context, task Task, points []Checkpoint) {
	var scns []uint64
	for _, point := range points {
		if scn := checkpointPositionSCN(point); scn > 0 {
			scns = append(scns, scn)
		}
	}
	if len(scns) == 0 {
		return
	}
	slices.Sort(scns)
	scns = slices.Compact(scns)
	now := time.Now()
	source := task.Source
	source.Password = ""
	c.oraclePositionMu.Lock()
	if c.oraclePositions == nil {
		c.oraclePositions = make(map[string]*oraclePositionTimes)
	}
	cache := c.oraclePositions[task.ID]
	if cache == nil || cache.source != source {
		cache = &oraclePositionTimes{source: source, values: make(map[uint64]oraclePositionTime)}
		c.oraclePositions[task.ID] = cache
	}
	for scn, cached := range cache.values {
		if !now.Before(cached.expiresAt) {
			delete(cache.values, scn)
		}
	}
	for i := range points {
		points[i].SourcePositionTime = cache.values[checkpointPositionSCN(points[i])].value
	}
	missing := make([]uint64, 0, 4)
	for _, scn := range scns {
		if _, ok := cache.values[scn]; !ok {
			missing = append(missing, scn)
			if len(missing) == cap(missing) {
				break
			}
		}
	}
	if len(missing) == 0 || now.Before(cache.lookupAfter) {
		c.oraclePositionMu.Unlock()
		return
	}
	// Progress, monitor and background sampling can ask for the same SCNs.
	// Bound the optional source query even when a task reports many cohorts.
	cache.lookupAfter = now.Add(5 * time.Second)
	c.oraclePositionMu.Unlock()

	password, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
	if err != nil {
		return
	}
	source.Password = string(password)
	queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	db, err := openDBWithReadTimeout(queryCtx, "oracle", source, 2*time.Second)
	if err != nil {
		return
	}
	defer db.Close()
	found := make(map[uint64]oraclePositionTime, len(missing))
	for _, scn := range missing {
		value := queryOraclePositionTime(queryCtx, db, scn)
		found[scn] = oraclePositionTime{value: value, expiresAt: now.Add(time.Minute)}
	}
	c.oraclePositionMu.Lock()
	defer c.oraclePositionMu.Unlock()
	if c.oraclePositions[task.ID] != cache {
		return
	}
	for scn, value := range found {
		cache.values[scn] = value
	}
	for i := range points {
		points[i].SourcePositionTime = cache.values[checkpointPositionSCN(points[i])].value
	}
}

func queryOraclePositionTime(ctx context.Context, db *sql.DB, scn uint64) string {
	var result sql.NullString
	if err := db.QueryRowContext(ctx, oraclePositionTimeSQL, strconv.FormatUint(scn, 10)).Scan(&result); err != nil {
		return ""
	}
	value, err := time.Parse(time.RFC3339, result.String)
	if err != nil || !result.Valid {
		return ""
	}
	return value.Format(time.RFC3339)
}

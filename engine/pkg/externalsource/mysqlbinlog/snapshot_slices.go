// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

type snapshotJob struct {
	index     int
	predicate string
}

// A leading exact numeric key partitions the complete tuple key without
// comparing text collations, rounding floating point, or inventing row IDs.
func snapshotSliceColumn(t *Table) *Column {
	if t.View || len(t.Key) == 0 {
		return nil
	}
	col := &t.Columns[t.Key[0]]
	if col.Nullable || col.Generated != "" {
		return nil
	}
	switch col.DataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint", "decimal":
		return col
	}
	return nil
}

func snapshotReaderCount(cfg *Config) int {
	jobs := 0
	for _, t := range cfg.snapshotTables() {
		if cfg.SnapshotSlices > 1 && (t.View && cfg.PlanViewSnapshot != nil || t.Rows >= cfg.SnapshotSliceMinRows && snapshotSliceColumn(t) != nil) {
			jobs += cfg.SnapshotSlices
		} else {
			jobs++
		}
		if jobs >= max(cfg.SnapshotWorkers, 1) {
			return max(cfg.SnapshotWorkers, 1)
		}
	}
	return min(max(cfg.SnapshotWorkers, 1), jobs)
}

// decimalUnits parses database exact numbers without a floating point step.
func decimalUnits(value string, scale int) (*big.Int, error) {
	if scale < 0 || scale > 30 || len(value) > 67 {
		return nil, errUnsupported("invalid snapshot numeric boundary")
	}
	negative := strings.HasPrefix(value, "-")
	if negative {
		value = value[1:]
	}
	parts := strings.Split(value, ".")
	if len(parts) > 2 || len(parts[0]) == 0 {
		return nil, errUnsupported("invalid snapshot numeric boundary")
	}
	fraction := ""
	if len(parts) == 2 {
		fraction = parts[1]
	}
	if len(fraction) > scale {
		return nil, errUnsupported("snapshot numeric boundary exceeds column scale")
	}
	digits := parts[0] + fraction
	for _, r := range digits {
		if r < '0' || r > '9' {
			return nil, errUnsupported("invalid snapshot numeric boundary")
		}
	}
	n, ok := new(big.Int).SetString(digits+strings.Repeat("0", scale-len(fraction)), 10)
	if !ok {
		return nil, errUnsupported("invalid snapshot numeric boundary")
	}
	if negative {
		n.Neg(n)
	}
	return n, nil
}

func formatDecimalUnits(n *big.Int, scale int) string {
	s := new(big.Int).Abs(n).String()
	if scale > 0 {
		if len(s) <= scale {
			s = strings.Repeat("0", scale-len(s)+1) + s
		}
		s = s[:len(s)-scale] + "." + s[len(s)-scale:]
	}
	if n.Sign() < 0 {
		s = "-" + s
	}
	return s
}

// Bounds only choose workload distribution. The first and last intervals
// stay unbounded; neither MIN/MAX nor row-count estimates restrict coverage.
func numericSnapshotPredicates(col *Column, lower, upper string, slices int) ([]string, error) {
	scale := 0
	if col.DataType == "decimal" {
		scale = int(col.Scale)
	}
	low, err := decimalUnits(lower, scale)
	if err != nil {
		return nil, err
	}
	high, err := decimalUnits(upper, scale)
	if err != nil {
		return nil, err
	}
	if high.Cmp(low) < 0 {
		return nil, errUnsupported("reversed MySQL snapshot boundaries")
	}
	width := new(big.Int).Sub(high, low)
	width.Add(width, big.NewInt(1))
	if width.IsInt64() && width.Int64() < int64(slices) {
		slices = int(width.Int64())
	}
	if slices < 2 {
		return nil, nil
	}
	bounds := make([]string, slices-1)
	for i := 1; i < slices; i++ {
		b := new(big.Int).Mul(width, big.NewInt(int64(i)))
		b.Quo(b, big.NewInt(int64(slices)))
		b.Add(b, low)
		bounds[i-1] = formatDecimalUnits(b, scale)
	}
	name := quoteIdent(col.Name)
	predicates := make([]string, slices)
	for i := range predicates {
		if i > 0 {
			predicates[i] = name + " >= " + bounds[i-1]
		}
		if i < len(bounds) {
			if predicates[i] != "" {
				predicates[i] += " AND "
			}
			predicates[i] += name + " < " + bounds[i]
		}
	}
	return predicates, nil
}

type snapshotExplain struct {
	QueryBlock struct {
		CostInfo struct {
			QueryCost string `json:"query_cost"`
		} `json:"cost_info"`
		Table *struct {
			Access string `json:"access_type"`
			Key    string `json:"key"`
		} `json:"table"`
		Message string `json:"message"`
	} `json:"query_block"`
}

func explainSnapshot(ctx context.Context, conn *sql.Conn, query string) (cost float64, access string, err error) {
	var raw string
	if err := conn.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+query).Scan(&raw); err != nil {
		return 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	var plan snapshotExplain
	if err := json.Unmarshal([]byte(raw), &plan); err != nil {
		return 0, "", errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if plan.QueryBlock.Table == nil {
		if strings.Contains(strings.ToLower(plan.QueryBlock.Message), "impossible where") {
			return 0, "empty", nil
		}
		return 0, "unsupported", nil
	}
	cost, err = strconv.ParseFloat(plan.QueryBlock.CostInfo.QueryCost, 64)
	if err != nil || cost < 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
		return 0, "unsupported", nil
	}
	access = plan.QueryBlock.Table.Access
	if plan.QueryBlock.Table.Key == "" {
		access = "unindexed"
	}
	return cost, access, nil
}

func planSnapshotTableRanges(ctx context.Context, conn *sql.Conn, cfg *Config, t *Table) ([]string, string, error) {
	if t.View && cfg.PlanViewSnapshot != nil {
		if _, ok := cfg.Views[t.String()]; !ok || !cfg.ConsistentSnapshot {
			return nil, "", errUnsupported("View snapshot ranges require pinned native definitions and a consistent snapshot")
		}
		partition, reason, err := cfg.PlanViewSnapshot(ctx, conn, t, cfg.SnapshotSlices, cfg.SnapshotSliceMinRows)
		if err != nil || partition == nil {
			return nil, reason, err
		}
		predicates, err := partition.Predicates(t, cfg.SnapshotSlices)
		return predicates, "", err
	}
	col := snapshotSliceColumn(t)
	if col == nil {
		return nil, "no ordinary exact numeric leading key", nil
	}
	if t.Rows < cfg.SnapshotSliceMinRows {
		return nil, "below estimated row threshold", nil
	}
	var lower, upper string
	query := "SELECT " + quoteIdent(col.Name) + " FROM " + t.quoted() + " ORDER BY " + quoteIdent(col.Name)
	for _, item := range []struct {
		order string
		value *string
	}{{" ASC LIMIT 1", &lower}, {" DESC LIMIT 1", &upper}} {
		if err := conn.QueryRowContext(ctx, query+item.order).Scan(item.value); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, "empty snapshot", nil
			}
			return nil, "", errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	predicates, err := numericSnapshotPredicates(col, lower, upper, cfg.SnapshotSlices)
	if err != nil {
		return nil, "", err
	}
	if len(predicates) < 2 {
		return nil, "single leading key value", nil
	}
	columns := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		columns[i] = quoteIdent(c.Name)
	}
	query = "SELECT " + strings.Join(columns, ",") + " FROM " + t.quoted()
	whole, _, err := explainSnapshot(ctx, conn, query)
	if err != nil {
		return nil, "", err
	}
	if whole <= 0 {
		return nil, "no whole scan cost estimate", nil
	}
	sum := float64(0)
	for _, predicate := range predicates {
		cost, access, err := explainSnapshot(ctx, conn, query+" WHERE "+predicate)
		if err != nil {
			return nil, "", err
		}
		if access != "range" && access != "const" && access != "empty" {
			return nil, "range index access not selected", nil
		}
		sum += cost
	}
	if sum > 2*whole {
		return nil, "estimated range cost exceeds twice whole scan", nil
	}
	return predicates, "", nil
}

func planSnapshotJobs(ctx context.Context, conn *sql.Conn, cfg *Config, tables []*Table) ([]snapshotJob, error) {
	var jobs []snapshotJob
	if cfg.SnapshotSlices <= 1 {
		for i := range tables {
			jobs = append(jobs, snapshotJob{index: i})
		}
		return jobs, nil
	}
	timeout := cfg.SnapshotPlanTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	reasons := map[string]int{}
	sliced := 0
	for i, t := range tables {
		predicates, reason, err := planSnapshotTableRanges(ctx, conn, cfg, t)
		if err != nil {
			return nil, err
		} // A canceled SQL read may destroy its MVCC session; never replace it silently.
		if len(predicates) == 0 {
			jobs = append(jobs, snapshotJob{index: i})
			reasons[reason]++
			continue
		}
		sliced++
		for _, predicate := range predicates {
			jobs = append(jobs, snapshotJob{index: i, predicate: predicate})
		}
	}
	log.Info("mysql snapshot planned ranges", zap.Int("objects", len(tables)), zap.Int("slicedObjects", sliced), zap.Int("jobs", len(jobs)), zap.Int("maxSlices", cfg.SnapshotSlices), zap.Any("wholeReasons", reasons))
	if len(jobs) == 0 {
		return nil, errUnsupported("MySQL snapshot has no copy jobs")
	}
	return jobs, nil
}

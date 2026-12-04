// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"math/big"
)

// SnapshotViewPlanner proves a deterministic final-output partition while the
// coordinator owns the pinned MVCC connection and definition locks. It must not
// replace that connection, end its transaction or partition underlying inputs.
// A nil partition means whole-object fallback; SQL cancellation is an error.
type SnapshotViewPlanner func(context.Context, *sql.Conn, *Table, int, int64) (*SnapshotValuePartition, string, error)

// SnapshotValuePartition covers all final integer output values. NULL has an
// independent first job; both non-NULL outer ends are open. Decimal text bounds
// preserve unsigned BIGINT without float64 or signed int64 coercion.
type SnapshotValuePartition struct {
	Column string
	Bounds []string
}

func NewSnapshotValuePartition(column, low, high string, slices int) (*SnapshotValuePartition, error) {
	if slices < 3 || slices > 128 {
		return nil, nil
	}
	lower, err := decimalUnits(low, 0)
	if err != nil {
		return nil, err
	}
	upper, err := decimalUnits(high, 0)
	if err != nil {
		return nil, err
	}
	if lower.Cmp(upper) >= 0 {
		return nil, nil
	}
	slices--
	width := new(big.Int).Sub(upper, lower)
	width.Add(width, big.NewInt(1))
	if width.IsInt64() && width.Int64() < int64(slices) {
		slices = int(width.Int64())
	}
	partition := &SnapshotValuePartition{Column: column}
	for i := 1; i < slices; i++ {
		cut := new(big.Int).Mul(width, big.NewInt(int64(i)))
		cut.Quo(cut, big.NewInt(int64(slices)))
		cut.Add(cut, lower)
		partition.Bounds = append(partition.Bounds, cut.String())
	}
	return partition, nil
}

// Predicates validates the adapter's partition and is also used to cost the
// exact queries workers will execute. No caller-supplied SQL is accepted.
func (p *SnapshotValuePartition) Predicates(t *Table, maxSlices int) ([]string, error) {
	if p == nil || t == nil || !t.View || p.Column == "" || len(p.Bounds) == 0 || len(p.Bounds)+2 > maxSlices || maxSlices > 128 {
		return nil, errUnsupported("invalid MySQL View snapshot partition")
	}
	found := false
	for _, c := range t.Columns {
		if c.Name != p.Column || c.Generated != "" {
			continue
		}
		switch c.DataType {
		case "tinyint", "smallint", "mediumint", "int", "bigint":
			found = true
		}
	}
	if !found {
		return nil, errUnsupported("MySQL View snapshot partition requires an ordinary integer output")
	}
	var previous *big.Int
	for _, bound := range p.Bounds {
		value, err := decimalUnits(bound, 0)
		if err != nil || value.String() != bound || previous != nil && previous.Cmp(value) >= 0 {
			return nil, errUnsupported("invalid MySQL View snapshot partition bounds")
		}
		previous = value
	}
	name := quoteIdent(p.Column)
	predicates := []string{name + " IS NULL", name + " < " + p.Bounds[0]}
	for i, bound := range p.Bounds {
		predicate := name + " >= " + bound
		if i+1 < len(p.Bounds) {
			predicate += " AND " + name + " < " + p.Bounds[i+1]
		}
		predicates = append(predicates, predicate)
	}
	return predicates, nil
}

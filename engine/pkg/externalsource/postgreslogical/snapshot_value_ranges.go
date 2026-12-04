// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import "strconv"

// SnapshotValuePartition partitions a deterministic View's final integer
// output, not its underlying join inputs. Bounds are strictly increasing.
// NULL has its own first job; both non-NULL outer ends are unbounded.
// The adapter must prove determinism and plan under the exported snapshot.
type SnapshotValuePartition struct {
	Column string
	Bounds []int64
}

func (p *SnapshotValuePartition) validate(maxSlices int) error {
	if p.Column == "" || len(p.Bounds) == 0 || len(p.Bounds)+2 > maxSlices {
		return errUnsupported("invalid PostgreSQL snapshot value partition")
	}
	for i := 1; i < len(p.Bounds); i++ {
		if p.Bounds[i-1] >= p.Bounds[i] {
			return errUnsupported("PostgreSQL snapshot value bounds are not strictly increasing")
		}
	}
	return nil
}

// Predicates are the exact predicates used by the snapshot cursors. The
// planner can cost these without reconstructing their NULL/range semantics.
func (p *SnapshotValuePartition) Predicates() ([]string, error) {
	if err := p.validate(128); err != nil {
		return nil, err
	}
	conditions := make([]string, len(p.Bounds)+2)
	for i := range conditions {
		conditions[i] = (snapshotValueRange{plan: p, index: i}).predicate()
	}
	return conditions, nil
}

type snapshotValueRange struct {
	plan  *SnapshotValuePartition
	index int
}

func (r snapshotValueRange) predicate() string {
	column := quoteIdent(r.plan.Column)
	if r.index == 0 {
		return column + " IS NULL"
	}
	if r.index == 1 {
		return column + " < " + strconv.FormatInt(r.plan.Bounds[0], 10)
	}
	p := column + " >= " + strconv.FormatInt(r.plan.Bounds[r.index-2], 10)
	if r.index-1 < len(r.plan.Bounds) {
		p += " AND " + column + " < " + strconv.FormatInt(r.plan.Bounds[r.index-1], 10)
	}
	return p
}

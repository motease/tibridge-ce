// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

// TiBridge CE contributions by TenSafe.

package tidbbootstrap

import (
	"context"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
)

// PDClient is the source PD client needed to own a bootstrap service lease.
type PDClient interface {
	GetClusterID(context.Context) uint64
	UpdateServiceGCSafePoint(context.Context, string, int64, uint64) (uint64, error)
}

const bootstrapLeaseTTL int64 = 300

func leaseSafePoint(ctx context.Context, pd PDClient, id string, tso uint64) error {
	// Classic native create rejects start-ts <= the minimum service GC point.
	// The bootstrap also reads history at TSO and native initialization may
	// read the schema at TSO-1. Protect exactly TSO-1 in both cases.
	minGC, err := pd.UpdateServiceGCSafePoint(ctx, id, bootstrapLeaseTTL, tso-1)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "renew TiDB bootstrap GC lease")
	}
	if minGC >= tso {
		return bootstrapConfigError("fixed TiDB snapshot is behind the PD service GC safepoint")
	}
	return nil
}

func acquireLease(ctx context.Context, pd PDClient, id string, tso uint64, interval time.Duration) (context.Context, func(), error) {
	renew := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return leaseSafePoint(ctx, pd, id, tso)
	}
	if err := renew(ctx); err != nil {
		return nil, nil, err
	}
	protected, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-protected.Done():
				return
			case <-ticker.C:
				if err := renew(protected); err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	return protected, func() { cancel(nil); <-done }, nil
}

func releaseTransferredLease(ctx context.Context, pd PDClient, id string, tso uint64) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if _, err := pd.UpdateServiceGCSafePoint(cleanup, id, 0, tso-1); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "release transferred TiDB bootstrap GC lease")
	}
	return nil
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import "context"

// bootstrapDecoder binds lookback decoding to a complete original private
// snapshot. It does not rewrite persisted epochs or query current metadata.
func (w *ddlPreparedWindow) bootstrapDecoder(ctx context.Context, p ddlCatalogProducer, id ddlProducerIdentity, artifact *ddlBootstrapArtifact) (*nodictDict, error) {
	if w == nil || w.State == nil || w.Dictionary == nil || w.Dictionary.history == nil || artifact == nil {
		return nil, errSchema("Oracle bootstrap decoding requires its prepared frozen dictionary")
	}
	baseline, ready, err := artifact.load(ctx, p, id)
	if err != nil {
		return nil, err
	}
	if !ready || !w.State.extends(baseline) {
		return nil, errSchema("Oracle bootstrap decoder differs from its ready original snapshot")
	}
	_, restart, _, err := parseSnapshotPosition(artifact.header.Start.Position)
	if err != nil {
		return nil, err
	}
	expected, err := w.State.history()
	if err != nil {
		return nil, err
	}
	// State and decoder must be a pair: another caller must not attach the
	// original restart range to unrelated layouts under the same source ID.
	if !w.Dictionary.history.extends(expected) || !expected.extends(w.Dictionary.history) {
		return nil, errSchema("Oracle bootstrap dictionary differs from its prepared history")
	}
	decoder := *w.Dictionary
	decoder.bootstrapFrom = restart
	return &decoder, nil
}

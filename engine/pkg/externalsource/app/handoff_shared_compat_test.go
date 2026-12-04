// Copyright 2026 TenSafe, Inc.

// TiBridge CE contributions by TenSafe.
// SPDX-License-Identifier: Apache-2.0

package app

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestHistoricalOracleSharedHandoffIsRefused(t *testing.T) {
	for _, record := range []string{
		`{"source":"shared-logminer"}`,
		`{"source":"logminer","shared":{"scn":1}}`,
		`{"source":"logminer","view_repair":true}`,
		`{"source":"logminer","checkpoint":{"position":{"file":"lmshared.v1/retired"}}}`,
	} {
		_, err := decodeHandoffState(record)
		require.ErrorContains(t, err, "requires the original EE task")
	}
	got, err := decodeHandoffState(`{"source":"logminer","phase":"fixed-scn-v1","scn":8,"shared":null}`)
	require.NoError(t, err)
	require.Equal(t, SourceLogMiner, got.Source)
	require.Equal(t, uint64(8), got.SCN)
	require.ErrorContains(t, refuseSharedOraclePosition(externalsource.Position{File: "lmshared.v1/retired"}), "preserve its position")
	require.NoError(t, refuseSharedOraclePosition(externalsource.Position{File: "scn"}))
}

func TestRetiredOracleSourceRejectedBeforeConnection(t *testing.T) {
	options := Options{Source: retiredSharedLogMiner}
	require.ErrorContains(t, options.complete(), "shared-logminer is EE-only")
}

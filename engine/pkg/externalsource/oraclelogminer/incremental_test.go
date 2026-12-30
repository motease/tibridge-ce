// Copyright 2026 TenSafe, Inc.

package oraclelogminer

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

type incrementalCheckpoint struct {
	externalsource.TargetCheckpointStore
	point externalsource.Checkpoint
}

func (s *incrementalCheckpoint) Save(_ context.Context, p externalsource.Checkpoint) error {
	s.point = p
	return nil
}

func TestIncrementalCoveredSCN(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	for _, head := range []int{101, 100} {
		mock.ExpectQuery("SELECT MIN").WillReturnRows(sqlmock.NewRows([]string{"current"}).AddRow(head))
		store := &incrementalCheckpoint{}
		err := InitializeIncremental(t.Context(), db, store, 100)
		if head == 100 {
			require.Error(t, err)
			require.Zero(t, store.point)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, uint64(100), store.point.Position.Offset)
		seq, err := CommitSeq(100, heartbeatOrder)
		require.NoError(t, err)
		require.Equal(t, seq, store.point.CommitSeq)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

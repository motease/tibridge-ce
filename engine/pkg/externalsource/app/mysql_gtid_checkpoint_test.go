package app

import (
	"context"
	"errors"
	"testing"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

type gtidReceiptTestTarget struct {
	checkpoint externalsource.Checkpoint
	found      bool
	fail       bool
}

func (s *gtidReceiptTestTarget) Load(context.Context) (externalsource.Checkpoint, bool, error) {
	return s.checkpoint, s.found, nil
}

func (s *gtidReceiptTestTarget) Save(_ context.Context, checkpoint externalsource.Checkpoint) error {
	if s.fail {
		return errors.New("target checkpoint commit unavailable")
	}
	s.checkpoint, s.found = checkpoint, true
	return nil
}

func (s *gtidReceiptTestTarget) Delete(context.Context) error {
	s.checkpoint, s.found = externalsource.Checkpoint{}, false
	return nil
}

func TestMySQLGTIDReceiptsFollowTheDurableTargetCheckpoint(t *testing.T) {
	target := &gtidReceiptTestTarget{}
	dir := t.TempDir()
	store, err := openMySQLGTIDCheckpointStore(dir, target)
	require.NoError(t, err)
	old := externalsource.Checkpoint{
		Position: externalsource.Position{File: "gtid/server/binlog.000001", Offset: 17}, CommitSeq: 1, GTIDCoverage: "gtid:old",
	}
	next := externalsource.Checkpoint{
		Position: externalsource.Position{File: "gtid/server/binlog.000001", Offset: 25}, CommitSeq: 2, GTIDCoverage: "gtid:new",
	}
	require.NoError(t, store.Save(t.Context(), old))
	require.Empty(t, target.checkpoint.GTIDCoverage)
	target.fail = true
	require.Error(t, store.Save(t.Context(), next))
	require.NoError(t, store.receipts.Close())

	store, err = openMySQLGTIDCheckpointStore(dir, target)
	require.NoError(t, err)
	defer store.receipts.Close()
	got, found, err := store.Load(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, old, got)

	// The inverse outcome is also possible if communication was lost after
	// the target committed. It must resolve the proposed receipt.
	target.checkpoint = next
	target.checkpoint.GTIDCoverage = ""
	got, found, err = store.Load(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, next, got)
}

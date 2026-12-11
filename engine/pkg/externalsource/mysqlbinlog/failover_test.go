package mysqlbinlog

import (
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/stretchr/testify/require"
)

func TestFailoverRequiresCompleteRetainedHistory(t *testing.T) {
	const old = "51b3923a-bef0-11ea-b3de-0242ac130004"
	const promoted = "84b3923a-bef0-11ea-b3de-0242ac130004"
	members, err := ParseFailoverServers(old + "," + promoted)
	require.NoError(t, err)
	require.NoError(t, validateFailoverServers(members, old, promoted))
	require.Error(t, validateFailoverServers(members, old, "unrelated"))
	coverage, err := parseFailoverCoverage("gtid:" + old + ":1-10")
	require.NoError(t, err)
	require.NoError(t, validateFailoverHistory(coverage, "ON", old+":1-12,"+promoted+":1", old+":1-8"))
	require.Error(t, validateFailoverHistory(coverage, "ON", old+":1-9", ""))
	require.Error(t, validateFailoverHistory(coverage, "ON", old+":1-12", old+":1-11"))
	require.Error(t, validateFailoverHistory(coverage, "OFF", old+":1-12", ""))
	require.Error(t, recordFailoverTransaction(coverage, &externalsource.Txn{SourceCommitID: old + ":10"}))
	txn := &externalsource.Txn{Position: StreamPosition(promoted, "binlog.000001", 46), SourceCommitID: old + ":11"}
	require.NoError(t, recordFailoverTransaction(coverage, txn))
	require.Equal(t, "gtid:"+old+":1-11", txn.GTIDCoverage)
	p, err := decodePosition(txn.Position)
	require.NoError(t, err)
	require.True(t, p.gtid)
	require.Equal(t, promoted, p.server)
}

func TestRetentionRiskFromDurableCheckpoint(t *testing.T) {
	logs := []map[string]string{
		{"Log_name": "binlog.000003", "File_size": "90"},
		{"Log_name": "binlog.000004", "File_size": "75"},
	}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	require.Contains(t, retentionRisk(position{file: "binlog.000002", pos: 50}, logs, externalsource.Checkpoint{}, now), "no longer listed")
	require.Contains(t, retentionRisk(position{file: "binlog.000003", pos: 30}, logs, externalsource.Checkpoint{}, now), "oldest retained")
	require.Empty(t, retentionRisk(position{file: "binlog.000004", pos: 50}, logs, externalsource.Checkpoint{}, now))
}

// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package app

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"io"
	"net"
	"regexp"
	"syscall"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"
)

const (
	fusionIdentityQuery = "SELECT DBID, RESETLOGS_CHANGE# FROM V$DATABASE"
	fusionTestIdentity  = "source\x00FREE\x00FREEPDB1\x0042\x00900"
)

func TestBindFusionSourceRestartsAfterTransportFailure(t *testing.T) {
	for _, initial := range []bool{true, false} {
		name := "resume persisted identity"
		if initial {
			name = "bind initial identity"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			source, sourceSQL, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer source.Close()
			target, targetSQL, err := sqlmock.New()
			require.NoError(t, err)
			defer target.Close()

			o := &Options{
				SourceID: "source", Oracle: OracleOptions{Service: "FREE", PDB: "FREEPDB1"},
				CheckpointSchema: "ce", ApplierName: "task",
			}
			state := handoffState{Phase: "fixed-scn-v1", Source: SourceLogMiner, FusionID: "generation", FusionMapping: "mapping"}
			if initial {
				persisted := state
				persisted.FusionSource = fusionTestIdentity
				encoded, err := json.Marshal(persisted)
				require.NoError(t, err)
				targetSQL.ExpectExec(regexp.QuoteMeta("CREATE DATABASE IF NOT EXISTS `ce`")).WillReturnResult(sqlmock.NewResult(0, 0))
				targetSQL.ExpectExec(regexp.QuoteMeta("CREATE TABLE IF NOT EXISTS `ce`.`external_source_watermarks`")).WillReturnResult(sqlmock.NewResult(0, 0))
				targetSQL.ExpectBegin()
				targetSQL.ExpectExec("DELETE FROM .*`external_source_watermarks`").
					WithArgs("task", handoffKey).WillReturnResult(sqlmock.NewResult(0, 0))
				targetSQL.ExpectExec("INSERT INTO .*`external_source_watermarks`").
					WithArgs("task", handoffKey, string(encoded)).WillReturnResult(sqlmock.NewResult(0, 1))
				targetSQL.ExpectCommit()
			} else {
				state.FusionSource = fusionTestIdentity
				state.Checkpoint = &externalsource.Checkpoint{CommitSeq: 901}
			}
			before := state
			transportErrors := []error{
				io.EOF,
				&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
				io.ErrUnexpectedEOF,
				network.NewOracleError(3113),
			}
			for _, readErr := range transportErrors {
				sourceSQL.ExpectQuery(fusionIdentityQuery).WillReturnError(readErr)
			}
			sourceSQL.ExpectQuery(fusionIdentityQuery).WillReturnRows(sqlmock.NewRows([]string{"DBID", "RESETLOGS_CHANGE#"}).AddRow(42, 900))

			attempts := 0
			err = externalsource.Supervise(ctx, externalsource.SupervisorConfig{
				Name: "fusion-test", MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
			}, func(ctx context.Context) (bool, error) {
				attempts++
				err := bindFusionSource(ctx, o, source, target, &state)
				if attempts <= len(transportErrors) {
					require.Equal(t, before, state)
					require.False(t, externalsource.IsFatal(err))
					require.ErrorIs(t, err, errors.ErrExternalSourceCapture)
					require.ErrorContains(t, err, "identify fixed SCN source")
				} else {
					require.NoError(t, err)
					cancel()
				}
				return false, err
			})
			require.NoError(t, err)
			require.Equal(t, len(transportErrors)+1, attempts)
			require.Equal(t, fusionTestIdentity, state.FusionSource)
			require.Equal(t, before.Checkpoint, state.Checkpoint)
			require.NoError(t, sourceSQL.ExpectationsWereMet())
			require.NoError(t, targetSQL.ExpectationsWereMet())
		})
	}
	require.True(t, oracleIdentityConnectionError(driver.ErrBadConn))
}

func TestBindFusionSourceStopsOnInvalidIdentityOrHistory(t *testing.T) {
	tests := []struct {
		name        string
		identity    []driver.Value
		queryErr    error
		disposition externalsource.Disposition
		message     string
	}{
		{"wrong DBID", []driver.Value{43, 900}, nil, externalsource.RepairRequired, "source DBID, incarnation or service changed"},
		{"changed RESETLOGS", []driver.Value{42, 901}, nil, externalsource.RepairRequired, "source DBID, incarnation or service changed"},
		{"missing identity", []driver.Value{0, 900}, nil, externalsource.RepairRequired, "source identity is incomplete"},
		{"invalid identity type", []driver.Value{"invalid", 900}, nil, externalsource.RepairRequired, "identify fixed SCN source"},
		{"permission denied", nil, network.NewOracleError(1031), externalsource.Fatal, "capture user cannot run"},
		{"invalid login", nil, network.NewOracleError(1017), externalsource.Fatal, "capture user cannot run"},
		{"wrong service", nil, network.NewOracleError(12514), externalsource.RepairRequired, "identify fixed SCN source"},
		{"missing archive", nil, network.NewOracleError(308), externalsource.RepairRequired, "redo log required by the checkpoint"},
		{"expired SCN", nil, network.NewOracleError(1555), externalsource.RepairRequired, "snapshot SCN is no longer readable"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer source.Close()
			query := mock.ExpectQuery(fusionIdentityQuery)
			if test.queryErr != nil {
				query.WillReturnError(test.queryErr)
			} else {
				query.WillReturnRows(sqlmock.NewRows([]string{"DBID", "RESETLOGS_CHANGE#"}).AddRow(test.identity...))
			}
			o := &Options{SourceID: "source", Oracle: OracleOptions{Service: "FREE", PDB: "FREEPDB1"}}
			state := handoffState{FusionSource: fusionTestIdentity}
			attempts := 0
			err = externalsource.Supervise(context.Background(), externalsource.SupervisorConfig{}, func(ctx context.Context) (bool, error) {
				attempts++
				require.Equal(t, 1, attempts)
				return false, bindFusionSource(ctx, o, source, nil, &state)
			})
			require.ErrorContains(t, err, test.message)
			require.Equal(t, test.disposition, externalsource.Classify(err))
			require.Equal(t, fusionTestIdentity, state.FusionSource)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

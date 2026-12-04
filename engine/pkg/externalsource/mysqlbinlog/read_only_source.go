// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package mysqlbinlog

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

const readOnlySourceVariables = `
 'enforce_gtid_consistency','binlog_order_commits','read_only','super_read_only',
 'replica_parallel_workers','slave_parallel_workers',
 'replica_preserve_commit_order','slave_preserve_commit_order',
 'log_replica_updates','log_slave_updates','group_replication_group_name'`

// readOnlySourceProfile checks prerequisites for the read-only GTID baseline
// and task owner, independently of the legacy locking snapshot path.
// read_only is informational: a writable replica is still a replica, and a
// read-only standalone server is not necessarily a replica. This is not a
// topology lease; the reader must detect changes throughout its lifetime.
type readOnlySourceProfile struct {
	server    *Server
	variables map[string]string
	channels  []map[string]string
}

// inspectReadOnlySource never changes source settings or stops replication.
// Use a direct instance connection, not a load-balanced writer/reader endpoint.
// Unknown/missing prerequisites fail closed.
// CheckReadOnlySource validates the direct instance prerequisites without
// source writes or explicit locks. It does not establish a recovery boundary.
func CheckReadOnlySource(ctx context.Context, db *sql.DB) (*Server, error) {
	profile, err := inspectReadOnlySource(ctx, db)
	if err != nil {
		return nil, err
	}
	return profile.server, nil
}

func inspectReadOnlySource(ctx context.Context, db *sql.DB) (*readOnlySourceProfile, error) {
	server, err := CheckServer(ctx, db)
	if err != nil {
		return nil, err
	}
	p := &readOnlySourceProfile{server: server, variables: make(map[string]string)}
	rows, err := readOnlyStatus(ctx, db, "SHOW GLOBAL VARIABLES WHERE Variable_name IN ("+readOnlySourceVariables+")")
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		p.variables[strings.ToLower(row["Variable_name"])] = row["Value"]
	}
	status, err := readOnlyStatus(ctx, db, "SHOW MASTER STATUS")
	if err != nil {
		return nil, err
	}
	if err := validateReadOnlyBinlogStatus(status); err != nil {
		return nil, err
	}
	p.channels, err = readOnlyStatus(ctx, db, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, err
	}
	if err = p.validate(); err != nil {
		return nil, err
	}
	return p, nil
}

// Only retain status in memory; SHOW REPLICA STATUS can contain deployment
// details that must not be printed in errors or operational logs.
type readOnlyStatusQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readOnlyStatus(ctx context.Context, db readOnlyStatusQueryer, query string) ([]map[string]string, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	var result []map[string]string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		destinations := make([]any, len(columns))
		for i := range values {
			destinations[i] = &values[i]
		}
		if err := rows.Scan(destinations...); err != nil {
			return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		row := make(map[string]string, len(columns))
		for i, column := range columns {
			if values[i].Valid {
				row[column] = values[i].String
			}
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return result, nil
}

func (p *readOnlySourceProfile) variable(current, legacy string) string {
	if value, ok := p.variables[current]; ok {
		return value
	}
	return p.variables[legacy]
}

func (p *readOnlySourceProfile) validate() error {
	invalid := func(reason string) error {
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("read-only GTID snapshot prerequisite: " + reason)
	}
	if !strings.HasPrefix(p.server.Version, "8.0.") || p.server.Tracked {
		return invalid("only MySQL 8.0 is currently evaluated")
	}
	if p.server.GTIDMode != "ON" || p.variables["enforce_gtid_consistency"] != "ON" {
		return invalid("gtid_mode and enforce_gtid_consistency must be ON")
	}
	if p.variables["binlog_order_commits"] != "ON" {
		return invalid("binlog_order_commits must be ON")
	}
	if p.variables["group_replication_group_name"] != "" {
		return invalid("Group Replication is not yet evaluated")
	}
	if len(p.channels) > 1 {
		return invalid("multiple replication channels are not yet evaluated")
	}
	if len(p.channels) == 0 {
		return nil
	}
	if p.variable("log_replica_updates", "log_slave_updates") != "ON" {
		return invalid("replicated transactions must be written to the local binlog (log_replica_updates)")
	}
	workers, err := strconv.Atoi(p.variable("replica_parallel_workers", "slave_parallel_workers"))
	if err != nil || workers < 0 {
		return invalid("cannot determine replica parallel worker count")
	}
	if workers > 0 && p.variable("replica_preserve_commit_order", "slave_preserve_commit_order") != "ON" {
		return invalid("parallel replica requires replica_preserve_commit_order=ON")
	}
	channel := p.channels[0]
	for _, key := range []string{"Replica_IO_Running", "Replica_SQL_Running"} {
		if channel[key] != "Yes" {
			return invalid("replication IO and SQL threads must both be running")
		}
	}
	for _, key := range []string{"Replicate_Do_DB", "Replicate_Ignore_DB", "Replicate_Do_Table", "Replicate_Ignore_Table", "Replicate_Wild_Do_Table", "Replicate_Wild_Ignore_Table", "Replicate_Rewrite_DB"} {
		value, present := channel[key]
		if !present || value != "" {
			return invalid("replication filters or incomplete filter visibility are not yet evaluated")
		}
	}
	return nil
}

func validateReadOnlyBinlogStatus(status []map[string]string) error {
	if len(status) != 1 {
		return errUnsupported("read-only GTID snapshot requires visible binlog status")
	}
	for _, key := range []string{"Binlog_Do_DB", "Binlog_Ignore_DB"} {
		value, present := status[0][key]
		if !present || value != "" {
			return errUnsupported("read-only GTID snapshot does not admit binlog filters or incomplete filter visibility")
		}
	}
	return nil
}

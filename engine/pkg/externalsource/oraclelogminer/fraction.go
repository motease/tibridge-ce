// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/sijms/go-ora/v2/network"
	"go.uber.org/zap"
)

// The LogMiner of Oracle 10g writes TIMESTAMP values without their fractional
// seconds: SQL_REDO, and MINE_VALUE, write 12:34:56.123456 as
// 12:34:56.000000000 whatever the session formats, and round the seconds of a
// TIMESTAMP WITH TIME ZONE, in the row images as in the WHERE clause. Oracle
// 11g writes them exactly. The capture reads the rows that transactions touch
// in tables with such columns again as of their commit SCN, as it reads those
// of tables with LOB columns (lobRead): the redo still tells which rows
// changed.

// fractionReadBatch bounds the keys read by one query of a table without LOB
// columns.
const fractionReadBatch = 256

// serverMajor returns the major version of the Oracle server, or 0 when it
// does not tell, which is taken for a later one than any named here. The
// LogMiner of a server before 11 loses the fractional seconds of TIMESTAMP
// values, and that of a server before 12 rounds long numbers (see
// describeNumberTables).
func ServerMajor(ctx context.Context, conn *sql.Conn) (int, error) {
	var (
		version string
		oe      *network.OracleError
	)
	err := conn.QueryRowContext(ctx, "SELECT VERSION FROM PRODUCT_COMPONENT_VERSION WHERE PRODUCT LIKE 'Oracle%'").Scan(&version)
	switch {
	case errors.Is(err, sql.ErrNoRows) || errors.As(err, &oe):
		return 0, nil
	case err != nil:
		return 0, err
	}
	major, err := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	if err != nil {
		return 0, nil
	}
	return major, nil
}

// describeFractionTables returns the tracked tables, but those with LOB
// columns, that have TIMESTAMP columns with fractional seconds, to read at
// commit. A table that cannot be read by key, without a primary key or a
// unique key over NOT NULL columns, or with such a TIMESTAMP in its key,
// keeps the values of the redo, with a warning, as do the tables with LOB
// columns that are not read at commit. conn is a session in the container
// of the tables.
func describeFractionTables(ctx context.Context, conn *sql.Conn, cfg *Config, lobs map[string]*lobTable,
) (map[string]*lobTable, error) {
	tracked := make(map[string]bool, len(cfg.Tables))
	var owners []string
	for _, t := range cfg.Tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
		tracked[owner+"."+table] = true
	}
	var names []string
	for _, owner := range owners {
		rows, err := conn.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND DATA_TYPE LIKE 'TIMESTAMP%' AND DATA_SCALE > 0 AND HIDDEN_COLUMN = 'NO' AND VIRTUAL_COLUMN = 'NO'
 ORDER BY TABLE_NAME`, owner)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var table, column string
			if err := rows.Scan(&table, &column); err != nil {
				rows.Close()
				return nil, err
			}
			name := owner + "." + table
			key := strings.ToUpper(name)
			if tracked[key] && !slices.Contains(names, name) &&
				!slices.Contains(cfg.IgnoreColumns[key], strings.ToUpper(column)) {
				names = append(names, name)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	tables := make(map[string]*lobTable, len(names))
	var read, kept []string
	for _, name := range names {
		key := strings.ToUpper(name)
		if lt := lobs[key]; lt != nil {
			if lt.mode != lobRead {
				kept = append(kept, name+": its LOB columns are not read at commit")
			}
			continue
		}
		lt := &lobTable{name: name, lobs: map[string]bool{}, mode: lobRead}
		err := lt.describeRead(ctx, conn, cfg.IgnoreColumns[key], cfg.LOBMaxBytes, false)
		switch {
		case err != nil && !errors.ErrExternalSourceInvalidConfig.Equal(err) && !errors.ErrExternalSourceFeed.Equal(err):
			return nil, err
		case err != nil:
			kept = append(kept, err.Error())
		case slices.ContainsFunc(lt.keyTypes, fractionalTimestamp):
			kept = append(kept, name+": its key has a TIMESTAMP column with fractional seconds")
		default:
			tables[key] = lt
			read = append(read, name)
		}
	}
	if len(names) != 0 {
		log.Warn("oracle logminer of this server writes TIMESTAMP values without their fractional seconds, "+
			"the rows that transactions change in these tables are read again by key as of their commit SCN",
			zap.Strings("readAtCommit", read), zap.Strings("fractionsLost", kept))
	}
	return tables, nil
}

// The LogMiner of Oracle 10g and 11g writes a number whose text in fixed
// notation is longer than 42 characters in scientific notation, rounded to 42
// characters, and pads every number it writes so to that width: both 1E+64
// and 1.0000000000000000000000000000000000001E+64 come as
// 1.000000000000000000000000000000000000E+64, and -1E+64 as
// -1.00000000000000000000000000000000000E+64. Up to 35 significant digits
// always fit. Oracle 12c writes them exactly. The capture reads the rows of a transaction again at commit
// when the redo writes a number of a column that can hold more digits in
// scientific notation (numberRead).

// describeNumberTables returns the tracked tables, but those in tables, that
// have NUMBER or FLOAT columns of more than 35 significant digits, to read at
// commit when the redo writes one of their values in scientific notation. A
// table that cannot be read by key is returned without a reader: such a
// value stops the capture. The tables in cfg.IgnoreNumbers are left out.
// conn is a session in the container of the tables.
func describeNumberTables(ctx context.Context, conn *sql.Conn, cfg *Config, tables map[string]*lobTable,
) (map[string]*lobTable, error) {
	ignored := make(map[string]bool, len(cfg.IgnoreNumbers))
	for _, t := range cfg.IgnoreNumbers {
		ignored[strings.ToUpper(t)] = true
	}
	tracked := make(map[string]bool, len(cfg.Tables))
	var owners []string
	for _, t := range cfg.Tables {
		owner, table, err := SplitTable(t)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(owners, owner) {
			owners = append(owners, owner)
		}
		if !ignored[strings.ToUpper(owner+"."+table)] {
			tracked[owner+"."+table] = true
		}
	}
	var names []string
	numbers := map[string]map[string]bool{}
	for _, owner := range owners {
		rows, err := conn.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME FROM ALL_TAB_COLS
 WHERE OWNER = :1 AND HIDDEN_COLUMN = 'NO' AND VIRTUAL_COLUMN = 'NO'
 AND (DATA_TYPE = 'NUMBER' AND (DATA_PRECISION IS NULL OR DATA_PRECISION > 35)
 OR DATA_TYPE = 'FLOAT' AND (DATA_PRECISION IS NULL OR DATA_PRECISION > 116))
 ORDER BY TABLE_NAME`, owner)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var table, column string
			if err := rows.Scan(&table, &column); err != nil {
				rows.Close()
				return nil, err
			}
			name := owner + "." + table
			key := strings.ToUpper(name)
			if !tracked[key] || slices.Contains(cfg.IgnoreColumns[key], strings.ToUpper(column)) {
				continue
			}
			if numbers[key] == nil {
				numbers[key] = map[string]bool{}
				names = append(names, name)
			}
			numbers[key][column] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	out := make(map[string]*lobTable, len(names))
	var read, unread, kept []string
	for _, name := range names {
		key := strings.ToUpper(name)
		if lt := tables[key]; lt != nil {
			if lt.mode != lobRead {
				kept = append(kept, name+": its LOB columns are not read at commit")
			} else {
				// read at commit anyway: the rounded numbers of its before
				// images are left out, and its key checked
				lt.numbers = numbers[key]
			}
			continue
		}
		lt := &lobTable{name: name, lobs: map[string]bool{}, mode: numberRead, numbers: numbers[key]}
		err := lt.describeRead(ctx, conn, cfg.IgnoreColumns[key], cfg.LOBMaxBytes, false)
		switch {
		case err != nil && !errors.ErrExternalSourceInvalidConfig.Equal(err) && !errors.ErrExternalSourceFeed.Equal(err):
			return nil, err
		case err != nil:
			lt.reader, lt.key, lt.keyTypes, lt.unread = nil, nil, nil, err.Error()
			unread = append(unread, lt.unread)
		default:
			read = append(read, name)
		}
		out[key] = lt
	}
	if len(names) != 0 {
		log.Warn("oracle logminer of this server rounds numbers of more than 35 digits, the rows of a transaction "+
			"that changes such a number in these tables are read again by key as of its commit SCN",
			zap.Strings("readAtCommit", read), zap.Strings("stopAtRoundedNumber", unread), zap.Strings("roundedNumbers", kept))
	}
	return out, nil
}

// fractionalTimestamp reports whether an Oracle type is a TIMESTAMP with
// fractional seconds.
func fractionalTimestamp(dataType string) bool {
	t := strings.ToUpper(dataType)
	return strings.HasPrefix(t, "TIMESTAMP") && !strings.HasPrefix(t, "TIMESTAMP(0)")
}

// historyGone reports whether err tells that rows cannot be read as of an
// SCN: their undo is gone, the SCN is too old, or DDL, such as TRUNCATE,
// changed the table since.
func historyGone(err error) bool {
	var oe *network.OracleError
	return errors.As(err, &oe) && (oe.ErrCode == 1555 || oe.ErrCode == 1466 || oe.ErrCode == 8181)
}

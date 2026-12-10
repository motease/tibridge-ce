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

// TenSafe modified this file for TiBridge Community Edition.

package app

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
	"github.com/pingcap/ticdc/pkg/externalsource/oraclelogminer"
	"github.com/pingcap/ticdc/pkg/externalsource/oracleschema"
	go_ora "github.com/sijms/go-ora/v2"
	"go.uber.org/zap"
)

// Snapshot modes of a LogMiner pipeline that starts without a checkpoint.
const (
	SnapshotAuto     = "auto"
	SnapshotTruncate = "truncate"
	SnapshotNone     = "none"
)

// prefetchRows is how many rows an Oracle session fetches per round trip.
const prefetchRows = 1000

// OracleOptions locates the Oracle database and its capture user.
type OracleOptions struct {
	RuntimePolicies *externalsource.RuntimePolicies
	Address         string
	Service         string
	User            string
	PasswordFile    string
	PDB             string
	ReadTimeout     time.Duration
	// SnapshotReadTimeout bounds the reads of the initial snapshot and of
	// View refreshes, whose queries can run long before a first row.
	SnapshotReadTimeout time.Duration
	// Flashback tells whether rows are read as of an SCN
	// (oraclelogminer.Flashback): auto, on or off.
	Flashback string
	// ViewInlineKeyJoin enables the opt-in Oracle composite private-slice read.
	ViewInlineKeyJoin bool
	// Program is the program of the sessions in V$SESSION, the executable
	// when empty.
	Program string
	// ConnectionAdmission, when set by the shared View command, reserves a
	// source connection before even the character-set probe opens a session.
	// The release runs only after the physical connection closes.
	ConnectionAdmission func(context.Context) (func(), error)
	BeforeLogin         func(context.Context) error

	// lobFetch is the go-ora "LOB FETCH" option for the server, found by the
	// first open (oraclelogminer.LOBsAfterRows).
	lobFetch string
}

func (o *OracleOptions) registerFlags(fs *flag.FlagSet) {
	fs.BoolVar(&o.ViewInlineKeyJoin, "oracle-view-inline-key-join", false,
		"Oracle Views: read proven composite private slices through a typed candidate key join; false preserves the existing query strategy")
	fs.StringVar(&o.Address, "oracle-address", "", "logminer: Oracle host:port")
	fs.StringVar(&o.Service, "oracle-service", "", "logminer: service of the CDB root, or of a non-CDB database")
	fs.StringVar(&o.User, "oracle-user", "", "logminer: capture user")
	fs.StringVar(&o.PasswordFile, "oracle-password-file", "", "logminer: file containing the capture user's password")
	fs.StringVar(&o.PDB, "oracle-pdb", "", "logminer: pluggable database to capture; empty for a non-CDB database")
	fs.DurationVar(&o.ReadTimeout, "oracle-read-timeout", 6*time.Minute, "logminer: network read timeout of Oracle sessions")
	fs.DurationVar(&o.SnapshotReadTimeout, "oracle-snapshot-read-timeout", 30*time.Minute,
		"logminer: network read timeout of the initial snapshot queries and of the View refresh queries, which can run long before their first row, for example on an aggregating View")
	fs.StringVar(&o.Flashback, "oracle-flashback", string(oraclelogminer.FlashbackAuto),
		"logminer: read rows as of an SCN with flashback: auto where the capture user may (FLASHBACK on the tables, EXECUTE on "+
			"DBMS_FLASHBACK for Views), on always, off never; without it the snapshot and the reads at commit read the rows as "+
			"they are, and the target converges once the capture caught up")
}

func (o *OracleOptions) validate() error {
	switch {
	case o.Address == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--oracle-address is required")
	case o.Service == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--oracle-service is required")
	case o.User == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--oracle-user is required")
	case o.PasswordFile == "":
		return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("--oracle-password-file is required")
	}
	if _, _, err := net.SplitHostPort(o.Address); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	if _, err := oraclelogminer.ParseFlashback(o.Flashback); err != nil {
		return err
	}
	return nil
}

// Open returns a pool of sessions of the capture user on service; connection
// errors surface on use, except in the first open, which reads the server
// version. Its sessions are never reused, because they carry LogMiner,
// container and flashback state.
func (o *OracleOptions) Open(service string) (*sql.DB, error) {
	return o.OpenContext(context.Background(), service)
}

func (o *OracleOptions) OpenContext(ctx context.Context, service string) (*sql.DB, error) {
	return o.open(ctx, service, o.ReadTimeout, prefetchRows)
}

// OpenSnapshot is Open with the read timeout of the snapshot queries.
func (o *OracleOptions) OpenSnapshot(service string) (*sql.DB, error) {
	return o.OpenSnapshotContext(context.Background(), service)
}

func (o *OracleOptions) OpenSnapshotContext(ctx context.Context, service string) (*sql.DB, error) {
	return o.open(ctx, service, o.SnapshotReadTimeout, prefetchRows)
}

// OpenLOB is OpenSnapshot for queries that read LOB values of at most maxLOB
// bytes, which go-ora fetches with their rows: a round trip fetches fewer
// rows (oraclelogminer.LOBFetchRows).
func (o *OracleOptions) OpenLOB(service string, maxLOB int64) (*sql.DB, error) {
	return o.open(context.Background(), service, o.SnapshotReadTimeout, oraclelogminer.LOBFetchRows(maxLOB, prefetchRows))
}

// OpenViewLOBContext includes every LOB output and worst-case UTF-8 expansion
// in the driver's round-trip budget. It uses the same 11g LOB FETCH policy.
func (o *OracleOptions) OpenViewLOBContext(ctx context.Context, service string, maxLOB int64, columns int) (*sql.DB, error) {
	return o.open(ctx, service, o.SnapshotReadTimeout, oraclelogminer.ViewLOBFetchRows(maxLOB, columns, prefetchRows))
}

// OpenStream returns the pool of the continuous LogMiner session on service
// (oraclelogminer.Config.Stream): it fetches one row per round trip and has
// no read timeout, since its query waits for redo.
func (o *OracleOptions) OpenStream(service string) (*oraclelogminer.Stream, error) {
	url, err := o.url(context.Background(), service, -1, 1)
	if err != nil {
		return nil, err
	}
	return oraclelogminer.OpenStream(url, o.RuntimePolicies)
}

func (o *OracleOptions) open(ctx context.Context, service string, readTimeout time.Duration, fetchRows int) (*sql.DB, error) {
	url, err := o.url(ctx, service, readTimeout, fetchRows)
	if err != nil {
		return nil, err
	}
	db, err := oraclelogminer.OpenDBAdmitted(url, o.ConnectionAdmission, o.BeforeLogin, o.RuntimePolicies)
	if err != nil {
		return nil, err
	}
	db.SetMaxIdleConns(0)
	return db, nil
}

// url is the go-ora URL of sessions on service; a negative readTimeout sets
// none.
func (o *OracleOptions) url(ctx context.Context, service string, readTimeout time.Duration, fetchRows int) (string, error) {
	secret, err := os.ReadFile(o.PasswordFile)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read --oracle-password-file")
	}
	host, port, err := net.SplitHostPort(o.Address)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	portNum, err := strconv.Atoi(port)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "--oracle-address must be host:port")
	}
	password := strings.TrimRight(string(secret), "\r\n")
	options := map[string]string{
		"CONNECTION TIMEOUT": "10",
		// go-ora fetches 25 rows per round trip by default, which bounds how
		// fast LogMiner contents, snapshots and View reads can be read.
		"PREFETCH_ROWS": strconv.Itoa(fetchRows),
	}
	if o.Program != "" {
		// V$SESSION.PROGRAM holds 48 bytes.
		options["PROGRAM"] = o.Program[:min(len(o.Program), 48)]
	}
	if readTimeout >= 0 {
		// A lost or hung source connection must fail, so that the pipeline
		// restarts from the checkpoint.
		options["TIMEOUT"] = strconv.Itoa(max(1, int(readTimeout.Seconds())))
	}
	if o.lobFetch == "" {
		after, err := oraclelogminer.ProbeLOBsAfterRows(ctx,
			go_ora.BuildUrl(host, portNum, service, o.User, password, options), o.ConnectionAdmission, o.BeforeLogin)
		if err != nil {
			return "", err
		}
		o.lobFetch = "PRE"
		if after {
			o.lobFetch = "POST"
			log.Info("oracle server is older than 12c, sessions read LOB values after their rows, a round trip each")
		}
	}
	options["LOB FETCH"] = o.lobFetch
	return go_ora.BuildUrl(host, portNum, service, o.User, password, options), nil
}

// mappedTables captures the tables of the mapping rules as they are.
type mappedTables struct{}

func (mappedTables) Setup(ctx context.Context, env *Env) (*Capture, error) {
	if env.Mapping.AutoMap {
		return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(
			"the source needs explicit table rules; auto_map is not supported")
	}
	if env.Options.Source == SourcePostgres || env.Options.Source == SourceGreenplum || env.Options.Source == SourceYashan ||
		env.Options.Source == SourceCache {
		// Source setup resolves the mapping sources. Their values reach the
		// target as they are, or stop the applier.
		c := &Capture{ExactNumbers: true}
		for _, r := range env.Mapping.Tables {
			c.Tables = append(c.Tables, r.Source)
		}
		return c, nil
	}
	// The applier writes whole rows: those of tables with LOB columns are
	// read again at commit, since the redo does not hold their LOB values.
	// Their numbers reach TiDB as they are, or stop the applier: a NUMBER
	// without precision, or a FLOAT, with more fractional digits than its
	// DECIMAL(65,30) keeps is rounded to 30 and counted only where the
	// mapping sets round_numbers.
	c := &Capture{ReadLOB: true, IgnoreColumns: map[string][]string{}, ExactNumbers: true}
	var oracleConn *sql.Conn
	if env.Options.Source == SourceLogMiner && env.Oracle != nil {
		var err error
		oracleConn, err = env.Oracle.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer oracleConn.Close()
		if env.Options.Oracle.PDB != "" {
			container := `"` + strings.ReplaceAll(strings.ToUpper(env.Options.Oracle.PDB), `"`, `""`) + `"`
			if _, err := oracleConn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
				return nil, oraclelogminer.ClassifyError(err)
			}
		}
	}
	for _, r := range env.Mapping.Tables {
		owner, table, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return nil, err
		}
		c.Tables = append(c.Tables, owner+"."+table)
		if oracleConn != nil {
			if env.Options.BaseTablesOnly {
				if err := oracleschema.RequireBaseTable(ctx, oracleConn, owner, table); err != nil {
					return nil, err
				}
			} else {
				// LogMiner logs the changes of tables, so a View would get its snapshot only.
				var views int
				if err := oracleConn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2",
					owner, table).Scan(&views); err != nil {
					return nil, oraclelogminer.ClassifyError(err)
				}
				if views != 0 {
					return nil, errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
						"%s is a View, whose changes LogMiner does not log: replicate Views with "+
							"cdc source oracle view-sync (oracle-view-applier)", r.Source))
				}
			}
			_, key, err := oracleschema.Describe(ctx, oracleConn, owner, table)
			if err != nil {
				return nil, oraclelogminer.ClassifyError(err)
			}
			c.Snapshot = append(c.Snapshot, oraclelogminer.SnapshotTable{Name: owner + "." + table, OrderBy: key})
		}
		for _, col := range r.IgnoreColumns {
			c.IgnoreColumns[owner+"."+table] = append(c.IgnoreColumns[owner+"."+table], strings.ToUpper(strings.TrimSpace(col)))
		}
	}
	return c, nil
}

// oracleCutObjects describes the mapped tables or Views for refuseCutKeys:
// TIMESTAMP(7) to TIMESTAMP(9) values, with a time zone or not, lose their
// digits below a microsecond. objects are nil where one is missing.
func oracleCutObjects(ctx context.Context, db *sql.DB, pdb string, mapping *externalsource.MappingConfig, baseTablesOnly, initial bool,
) ([]*cutObject, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, oraclelogminer.ClassifyError(err)
	}
	defer conn.Close()
	if pdb != "" {
		container := `"` + strings.ReplaceAll(strings.ToUpper(pdb), `"`, `""`) + `"`
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
			return nil, oraclelogminer.ClassifyError(err)
		}
	}
	objects := make([]*cutObject, len(mapping.Tables))
	err = inspectStructures(ctx, mapping.Tables, initial, "source_keys", func(i int, r externalsource.TableRule) error {
		owner, table, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return err
		}
		if baseTablesOnly {
			if err := oracleschema.RequireBaseTable(ctx, conn, owner, table); err != nil {
				return err
			}
		}
		cols, key, err := oracleschema.Describe(ctx, conn, owner, table)
		if errors.Is(err, errors.ErrExternalSourceObjectMissing) {
			return nil
		}
		if err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		o := &cutObject{key: key}
		for _, c := range cols {
			if strings.HasPrefix(c.DataType, "TIMESTAMP") && c.Scale > 6 {
				o.cuts = append(o.cuts, cutColumn{name: c.Name, typ: c.DataType})
			}
			if c.DataType == "XMLTYPE" || c.DataType == "SYS.XMLTYPE" {
				o.xmlColumns = append(o.xmlColumns, c.Name)
			}
			if oracleschema.UTCZonedTimestamp(c.DataType) {
				o.utcColumns = append(o.utcColumns, cutColumn{name: c.Name, typ: c.DataType})
			}
			if oracleschema.PreserveZonedTimestamp(c.DataType) {
				o.zonedTextColumns = append(o.zonedTextColumns, c.Name)
			}
		}
		objects[i] = o
		return nil
	})
	return objects, err
}

// oracleUTCColumns maps zoned source columns to the portable targets
// that must receive an explicit UTC offset. MySQL-compatible targets take
// the UTC wall clock in DATETIME and do not use these text carriers.
func oracleUTCColumns(mapping *externalsource.MappingConfig, router *externalsource.Router, objects []*cutObject) map[string]map[string]bool {
	result := make(map[string]map[string]bool)
	for i, object := range objects {
		if object == nil || len(object.utcColumns) == 0 {
			continue
		}
		rule, ok, err := router.Resolve(mapping.Tables[i].Source)
		if err != nil || !ok {
			continue
		}
		table := strings.ToLower(rule.TargetSchema + "." + rule.TargetTable)
		for _, column := range object.utcColumns {
			if name, ignored := rule.TargetColumn(column.name); !ignored {
				if result[table] == nil {
					result[table] = make(map[string]bool)
				}
				result[table][strings.ToUpper(name)] = true
			}
		}
	}
	return result
}

// validateResumedOracleXML catches targets created before the Oracle XML
// column was included in snapshots. Adding an empty column alone would
// leave the rows before the checkpoint with missing XML.
func validateResumedOracleXML(ctx context.Context, mapping *externalsource.MappingConfig, router *externalsource.Router,
	schemas externalsource.TableSource, objects []*cutObject,
) error {
	return inspectStructures(ctx, mapping.Tables, false, "resumed_xml_columns", func(i int, r externalsource.TableRule) error {
		object := objects[i]
		if object == nil || len(object.xmlColumns) == 0 {
			return nil
		}
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		var missing []string
		var target *externalsource.TargetTable
		for _, column := range object.xmlColumns {
			name, ignored := rule.TargetColumn(column)
			if ignored {
				continue
			}
			if target == nil {
				target, err = schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
				if err != nil {
					return err
				}
			}
			if _, ok := target.ColumnOffset(name); !ok {
				missing = append(missing, name)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		return errors.ErrExternalSourceSchemaDrift.GenWithStackByArgs(fmt.Sprintf(
			"%s.%s is missing mapped XMLTYPE columns %s. Add the target columns and rerun the full snapshot so rows before the saved checkpoint get their XML values",
			rule.TargetSchema, rule.TargetTable, strings.Join(missing, ", ")))
	})
}

// oracleWarnStructure names, once per table, how the existing target tables
// of the mapped Oracle tables differ from their structure: the primary keys
// and unique indexes they lack, their unique keys that Oracle does not
// enforce, and the virtual columns, which are not replicated. Views have no
// such structure.
func oracleWarnStructure(ctx context.Context, ts targetSQL, target, oracleDB *sql.DB, pdb string,
	mapping *externalsource.MappingConfig, router *externalsource.Router, schemas externalsource.TableSource,
) error {
	conn, err := oracleDB.Conn(ctx)
	if err != nil {
		return oraclelogminer.ClassifyError(err)
	}
	defer conn.Close()
	if pdb != "" {
		container := `"` + strings.ReplaceAll(strings.ToUpper(pdb), `"`, `""`) + `"`
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
			return oraclelogminer.ClassifyError(err)
		}
	}
	for _, r := range mapping.Tables {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		if exists, err := targetExists(ctx, ts, target, rule); err != nil || !exists {
			if err != nil {
				return err
			}
			continue
		}
		owner, name, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return err
		}
		var views int
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2",
			owner, name).Scan(&views); err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		if views != 0 {
			continue
		}
		cols, _, err := oracleschema.Describe(ctx, conn, owner, name)
		if errors.Is(err, errors.ErrExternalSourceObjectMissing) {
			continue
		}
		if err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		uniques, err := oracleschema.UniqueIndexes(ctx, conn, owner, name, cols)
		if err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		virtual, err := oracleschema.VirtualColumns(ctx, conn, owner, name)
		if err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		table, err := schemas.Get(ctx, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		notes := externalsource.StructureNotes(uniques, virtual, func(c string) (string, bool) {
			target, ignored := rule.TargetColumn(c)
			return target, !ignored
		}, externalsource.TargetUniqueKeys(table))
		for _, note := range notes {
			initialddl.Warn(r.Source, note)
		}
	}
	return nil
}

// oracleRecoverable tells whether a new snapshot can replace the targets of
// the mapping after a schema change: every mapped object exists, and the key
// that a mapping rule gives a table is still unique in Oracle: a unique index
// is over some of its columns, or, in a table without unique indexes, no rows
// share it. While an object is missing, as after a rename, the recovery waits
// with the targets in place; a key that the unique indexes of its table do
// not cover, as after the primary key moved to other columns, would let rows
// share it, which a new snapshot, or its changes, would meet again, so it
// stops the applier.
func oracleRecoverable(ctx context.Context, o *Options, mapping *externalsource.MappingConfig) error {
	db, err := o.Oracle.Open(o.Oracle.Service)
	if err != nil {
		return err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return oraclelogminer.ClassifyError(err)
	}
	defer conn.Close()
	if o.Oracle.PDB != "" {
		container := `"` + strings.ReplaceAll(strings.ToUpper(o.Oracle.PDB), `"`, `""`) + `"`
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+container); err != nil {
			return oraclelogminer.ClassifyError(err)
		}
	}
	return recoverableObjects(ctx, conn, mapping)
}

func recoverableObjects(ctx context.Context, conn *sql.Conn, mapping *externalsource.MappingConfig) error {
	for _, r := range mapping.Tables {
		owner, table, err := oraclelogminer.SplitTable(r.Source)
		if err != nil {
			return err
		}
		cols, _, err := oracleschema.Describe(ctx, conn, owner, table)
		if errors.Is(err, errors.ErrExternalSourceObjectMissing) {
			return errors.ErrExternalSourceObjectMissing.GenWithStackByArgs(fmt.Sprintf(
				"%s does not exist or is not visible, as after a rename or a drop: a new snapshot cannot replace its target "+
					"until it is back; map the object by its name now, or restore it", r.Source))
		}
		if err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		if len(r.Key) == 0 {
			continue
		}
		var views int
		if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM ALL_VIEWS WHERE OWNER = :1 AND VIEW_NAME = :2",
			owner, table).Scan(&views); err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		if views != 0 {
			continue
		}
		var key []string
		for _, k := range r.Key {
			for _, c := range cols {
				if strings.EqualFold(c.Name, strings.TrimSpace(k)) {
					key = append(key, c.Name)
				}
			}
		}
		covered, others, err := uniqueIndexIn(ctx, conn, owner, table, key)
		if err != nil || covered {
			return err
		}
		if len(others) != 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the key (%s) of the mapping rule of %s is covered by no unique index of the table any more, whose unique "+
					"keys are %s: rows may share it, which a new snapshot cannot replicate; give the rule a key that "+
					"a primary key or unique index of the table covers, and start the applier again",
				strings.Join(key, ", "), r.Source, strings.Join(others, ", ")))
		}
		quoted := make([]string, len(key))
		for i, k := range key {
			quoted[i] = `"` + strings.ReplaceAll(k, `"`, `""`) + `"`
		}
		var shared int
		q := fmt.Sprintf(`SELECT COUNT(*) FROM (SELECT 1 FROM "%s"."%s" GROUP BY %s HAVING COUNT(*) > 1) WHERE ROWNUM = 1`,
			strings.ReplaceAll(owner, `"`, `""`), strings.ReplaceAll(table, `"`, `""`), strings.Join(quoted, ", "))
		if err := conn.QueryRowContext(ctx, q).Scan(&shared); err != nil {
			return oraclelogminer.ClassifyError(err)
		}
		if shared != 0 {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"the key (%s) of the mapping rule of %s is not unique in Oracle any more: rows share it, which a new snapshot "+
					"cannot replicate either; give the rule a key that a primary key or unique index of the table covers, "+
					"and start the applier again", strings.Join(key, ", "), r.Source))
		}
	}
	return nil
}

// uniqueIndexIn reports whether a unique index of the table is over some of
// the columns of key, which makes key unique; otherwise others lists the
// columns of the unique indexes the table has.
func uniqueIndexIn(ctx context.Context, conn *sql.Conn, owner, table string, key []string) (covered bool, others []string, err error) {
	rows, err := conn.QueryContext(ctx, `SELECT i.INDEX_NAME, c.COLUMN_NAME
  FROM ALL_INDEXES i JOIN ALL_IND_COLUMNS c ON c.INDEX_OWNER = i.OWNER AND c.INDEX_NAME = i.INDEX_NAME
 WHERE i.TABLE_OWNER = :1 AND i.TABLE_NAME = :2 AND i.UNIQUENESS = 'UNIQUE' AND i.STATUS IN ('VALID', 'N/A')
 ORDER BY i.INDEX_NAME, c.COLUMN_POSITION`, owner, table)
	if err != nil {
		return false, nil, oraclelogminer.ClassifyError(err)
	}
	defer rows.Close()
	var (
		names   []string
		columns = map[string][]string{}
	)
	for rows.Next() {
		var index, column string
		if err := rows.Scan(&index, &column); err != nil {
			return false, nil, oraclelogminer.ClassifyError(err)
		}
		if _, ok := columns[index]; !ok {
			names = append(names, index)
		}
		columns[index] = append(columns[index], column)
	}
	if err := rows.Err(); err != nil {
		return false, nil, oraclelogminer.ClassifyError(err)
	}
	for _, index := range names {
		if !slices.ContainsFunc(columns[index], func(c string) bool { return !slices.Contains(key, c) }) {
			return true, nil, nil
		}
		others = append(others, "("+strings.Join(columns[index], ", ")+")")
	}
	return false, others, nil
}

// prepareSnapshot persists the snapshot checkpoint when the applier starts
// without a checkpoint, so that a crash at any point of the snapshot resumes
// it at the same SCN instead of mixing two snapshots in one table. A
// snapshot without flashback must read the source again. Eligible View
// adapters reconcile in place; other adapters check target replacement.
func prepareSnapshot(ctx context.Context, mode string, lookback time.Duration, flashback oraclelogminer.Flashback,
	target targetSQL, db *sql.DB, mapping *externalsource.MappingConfig, oracleDB *sql.DB, store externalsource.TargetCheckpointStore, pdb string,
	capture *Capture, datafile *DatafileOptions,
) error {
	last, found, err := store.Load(ctx)
	retake := false
	switch {
	case err != nil:
		return err
	case mode == SnapshotNone:
		if found {
			return oraclelogminer.ValidateCheckpointPosition(last.Position)
		}
		return nil
	case found && oraclelogminer.CurrentSnapshot(last.Position):
		if mode != SnapshotDatafile && capture.ResumeCurrentSnapshot != nil {
			return resumeCurrentSnapshot(ctx, oracleDB, lookback, store, last, capture.ResumeCurrentSnapshot)
		}
		log.Info("oracle applier restarts the interrupted current snapshot after checking target replacement",
			zap.Stringer("position", last.Position))
		if mode == SnapshotDatafile {
			retake = true
		} else {
			mode = SnapshotTruncate
		}
	case found:
		return oraclelogminer.ValidateCheckpointPosition(last.Position)
	}
	if mode == SnapshotDatafile {
		// The copies are new: the targets must be empty, as for auto, or are
		// emptied for a snapshot of live datafiles taken again.
		empty := SnapshotAuto
		if retake || datafile.TruncateTargets {
			empty = SnapshotTruncate
		}
		if err := emptySnapshotTargets(ctx, empty, target, db, mapping, "oracle applier"); err != nil {
			return err
		}
		ckpt, err := datafileCheckpoint(ctx, datafile, oracleDB, lookback)
		if err != nil {
			return err
		}
		if err := store.Save(ctx, ckpt); err != nil {
			return err
		}
		log.Info("oracle applier prepared the datafile snapshot; the copies must checkpoint at or after its SCN",
			zap.Stringer("position", ckpt.Position), zap.Uint64("snapshotSCN", ckpt.Position.Offset))
		return nil
	}
	objects := capture.Tables
	if len(capture.Snapshot) != 0 {
		objects = nil
		for _, o := range capture.Snapshot {
			objects = append(objects, o.Name)
		}
	}
	ckpt, err := oraclelogminer.PrepareSnapshot(ctx, oracleDB, pdb, objects, lookback, flashback)
	if err != nil {
		return err
	}
	// Pick a usable replacement before clearing an interrupted current-read
	// snapshot. If the source cannot supply a boundary, retain its targets
	// and checkpoint for the next attempt.
	if err := emptySnapshotTargets(ctx, mode, target, db, mapping, "oracle applier"); err != nil {
		return err
	}
	if err := store.Save(ctx, ckpt); err != nil {
		return err
	}
	log.Info("oracle applier prepared the initial snapshot", zap.Stringer("position", ckpt.Position))
	return nil
}

// emptySnapshotTargets makes sure the targets of the initial snapshot are
// empty: truncate empties them, auto fails on a table with rows.
func emptySnapshotTargets(ctx context.Context, mode string, t targetSQL, db *sql.DB, mapping *externalsource.MappingConfig, name string) error {
	router, err := externalsource.NewRouter(mapping)
	if err != nil {
		return err
	}
	for _, r := range mapping.Tables {
		rule, ok, err := router.Resolve(r.Source)
		if err != nil || !ok {
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf("cannot resolve table %s", r.Source))
		}
		// The name the target catalog holds, which may be folded.
		schema, table, err := t.catalogName(ctx, db, rule.TargetSchema, rule.TargetTable)
		if err != nil {
			return err
		}
		target := t.quote(schema, table)
		var one int
		err = db.QueryRowContext(ctx, t.firstRow(target)).Scan(&one)
		switch {
		case err == sql.ErrNoRows:
		case err != nil:
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		case mode == SnapshotTruncate:
			if r.ExchangeType != nil && externalsource.IsRowKey(r.Key) {
				return rowKeyIdentityResetError(target)
			}
			if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+target); err != nil {
				return errors.WrapError(errors.ErrMySQLQueryError, err)
			}
			log.Info(name+" truncated a target table before the initial snapshot", zap.String("table", target))
		default:
			if r.ExchangeType != nil && externalsource.IsRowKey(r.Key) {
				return rowKeyIdentityResetError(target)
			}
			return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(fmt.Sprintf(
				"target table %s is not empty; the initial snapshot needs empty targets, "+
					"use --snapshot=truncate to replace them or --snapshot=none to only stream changes", target))
		}
	}
	return nil
}

func rowKeyIdentityResetError(target string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("[manual_recovery_required] " + target + ": replacing the target would discard stable row identities; keep the target and repair it in place")
}

func checkRowKeyIdentityReset(tables []externalsource.TableRule) error {
	for _, table := range tables {
		if table.ExchangeType != nil && externalsource.IsRowKey(table.Key) {
			return rowKeyIdentityResetError(table.Source)
		}
	}
	return nil
}

// noDictionary reports whether LogMiner mines without a dictionary
// (--logminer-dictionary none).
func (o *Options) noDictionary() bool { return o.LogMinerDictionary == "none" }

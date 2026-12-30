// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbbootstrap

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	stderrors "errors"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource/mysqlbinlog"
	"github.com/pingcap/ticdc/pkg/externalsource/runtimeguard"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/sink/sqltarget"
)

const mySQLTargetIdentity = "SELECT @@server_uuid, VERSION(), @@version_comment, @@lower_case_table_names, @@read_only, @@super_read_only"

var mySQLServerUUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func normalizeMySQLTarget(uri *url.URL, query url.Values) (*url.URL, error) {
	port, err := strconv.ParseUint(uri.Port(), 10, 16)
	if err != nil || port == 0 || uri.Hostname() == "" || uri.Fragment != "" || uri.Opaque != "" ||
		uri.Path != "" && uri.Path != "/" || uri.RawPath != "" || strings.Contains(uri.User.Username(), ":") {
		return nil, bootstrapConfigError("MySQL target requires one explicit TCP host and port, login and no database path")
	}
	for key, value := range query {
		if len(value) != 1 || value[0] == "" {
			return nil, bootstrapConfigError("MySQL target URI parameters must be unique and nonempty")
		}
		switch key {
		case "time-zone":
			if value[0] != "UTC" {
				return nil, bootstrapConfigError("MySQL target and native feed must use UTC")
			}
		case "ssl-ca", "ssl-cert", "ssl-key":
			if !filepath.IsAbs(value[0]) {
				return nil, bootstrapConfigError("MySQL target TLS files require absolute paths")
			}
		case "read-timeout", "write-timeout", "timeout":
			duration, err := time.ParseDuration(value[0])
			if err != nil || duration <= 0 {
				return nil, bootstrapConfigError("MySQL target requires positive timeouts")
			}
		default:
			return nil, bootstrapConfigError("unsupported MySQL bootstrap URI parameter: " + key)
		}
	}
	hasCA, hasCert, hasKey := query.Has("ssl-ca"), query.Has("ssl-cert"), query.Has("ssl-key")
	encryptionRequired := uri.Scheme == config.MySQLSSLScheme || uri.Scheme == config.TiDBSSLScheme
	if encryptionRequired && !hasCA || hasCert != hasKey || hasCert && !hasCA {
		return nil, bootstrapConfigError("MySQL target TLS needs a CA; client certificate and key must be supplied together")
	}
	query.Set("time-zone", "UTC")
	uri.RawQuery = query.Encode()
	return uri, nil
}

type mySQLSnapshotTarget struct {
	db            *sql.DB
	cfg           *mysql.Config
	id            common.ChangeFeedID
	uuid          string
	tidbClusterID uint64
	tables        map[string]*mysqlbinlog.Table
}

func bindMySQLTarget(ctx context.Context, binding *Handoff, uri *url.URL) (*mySQLSnapshotTarget, error) {
	id := common.NewChangeFeedIDWithName(binding.Changefeed, binding.Keyspace)
	cfg, db, err := mysql.NewMysqlConfigAndDB(ctx, id, uri, &config.ChangefeedConfig{
		TimeZone: "UTC", SinkConfig: config.GetDefaultReplicaConfig().Sink,
	})
	if err != nil {
		return nil, err
	}
	target := &mySQLSnapshotTarget{db: db, cfg: cfg, id: id, tables: make(map[string]*mysqlbinlog.Table)}
	identity := ""
	switch uri.Scheme {
	case config.TiDBScheme, config.TiDBSSLScheme:
		if !cfg.IsTiDB {
			target.Close()
			return nil, bootstrapConfigError("explicit TiDB target requires a TiDB-compatible SQL connection")
		}
		target.tidbClusterID, err = writableTiDBClusterID(ctx, db)
		if err == nil && target.tidbClusterID == binding.SourceClusterID {
			err = bootstrapConfigError("TiDB target belongs to the source cluster")
		}
		identity = "tidb:" + strconv.FormatUint(target.tidbClusterID, 10)
	default:
		target.uuid, err = writableMySQLServerUUID(ctx, db)
		identity = target.uuid
	}
	if err != nil {
		target.Close()
		return nil, err
	}
	// Bind to the server identity in addition to the password-free target URI.
	sum := sha256.Sum256([]byte(binding.TargetDigest + "\x00" + identity))
	binding.TargetDigest = hex.EncodeToString(sum[:])
	cfg.IgnoreTargetColumns = targetColumns(binding.Routes)
	cfg.SafeMode = true
	return target, nil
}

func writableMySQLServerUUID(ctx context.Context, q sqltarget.Querier) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var uuid, version, comment string
	var names int
	var readOnly, superReadOnly bool
	if err := q.QueryRowContext(ctx, mySQLTargetIdentity).Scan(&uuid, &version, &comment, &names, &readOnly, &superReadOnly); err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "read MySQL target identity")
	}
	uuid = strings.ToLower(uuid)
	if !mySQLServerUUID.MatchString(uuid) || !strings.Contains(comment, "MySQL") ||
		!strings.HasPrefix(version, "8.0.") && !strings.HasPrefix(version, "8.4.") || names != 0 || readOnly || superReadOnly {
		return "", bootstrapConfigError("requires writable MySQL 8.0 or 8.4 with server UUID and lower_case_table_names=0")
	}
	return uuid, nil
}

func (m *mySQLSnapshotTarget) Close() {
	_ = m.db.Close()
}

func (m *mySQLSnapshotTarget) admit(ctx context.Context, source *mysqlbinlog.Table, info *common.TableInfo, fresh bool) (tableShape, error) {
	schema, table := info.GetTargetSchemaName(), info.GetTargetTableName()
	name := schema + "." + table
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return tableShape{}, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "open MySQL target admission transaction")
	}
	defer tx.Rollback()
	catalog, err := m.protectTable(ctx, tx, source, name)
	if err != nil {
		return tableShape{}, err
	}
	if fresh {
		var ignored int
		err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+common.QuoteSchema(schema, table)+" LIMIT 1 FOR UPDATE").Scan(&ignored)
		if err == nil {
			return tableShape{}, bootstrapConfigError("new bootstrap requires empty precreated target: " + name)
		}
		if !stderrors.Is(err, sql.ErrNoRows) {
			return tableShape{}, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "check MySQL snapshot target is empty")
		}
	}
	m.tables[name] = source
	return tableShape{SourceColumns: source.Columns, SourceKey: source.Key, Schema: catalog.Schema, Table: catalog.Name,
		MySQLColumns: catalog.Columns, UniqueKeys: [][]int{catalog.Key}}, nil
}

func (m *mySQLSnapshotTarget) writer(ctx context.Context, stats *metrics.Statistics) (func(*commonEvent.DMLEvent) error, func()) {
	w := mysql.NewWriter(ctx, 0, m.db, m.cfg, m.id, stats, nil)
	return func(event *commonEvent.DMLEvent) error {
		name := event.TableInfo.GetTargetSchemaName() + "." + event.TableInfo.GetTargetTableName()
		return w.FlushSnapshotPage(event, func(ctx context.Context, tx *sql.Tx) error {
			_, err := m.protectTable(ctx, tx, m.tables[name], name)
			return err
		})
	}, w.Close
}

const mySQLUniqueAndPartitionCount = `SELECT
 (SELECT COUNT(DISTINCT INDEX_NAME) FROM INFORMATION_SCHEMA.STATISTICS
 WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 AND INDEX_NAME<>'PRIMARY'),
 (SELECT COUNT(*) FROM INFORMATION_SCHEMA.PARTITIONS
 WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND PARTITION_NAME IS NOT NULL)`

func (m *mySQLSnapshotTarget) protectTable(ctx context.Context, tx *sql.Tx, source *mysqlbinlog.Table, name string) (*mysqlbinlog.Table, error) {
	if err := m.protectLayout(ctx, tx, name); err != nil {
		return nil, err
	}
	catalog, err := mysqlbinlog.DescribeTable(ctx, tx, name)
	if err != nil {
		return nil, err
	}
	if catalog == nil || catalog.String() != name || source == nil || !matchesMySQLShape(source, catalog, m.cfg.IgnoreTargetColumns[source.String()]...) {
		return nil, bootstrapConfigError("MySQL-compatible target must match source columns and primary key exactly: " + name)
	}
	var secondary, partitions int
	if err := tx.QueryRowContext(ctx, mySQLUniqueAndPartitionCount, catalog.Schema, catalog.Name, catalog.Schema, catalog.Name).
		Scan(&secondary, &partitions); err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "inspect target secondary unique keys and partitions")
	}
	if secondary != 0 || partitions != 0 {
		return nil, bootstrapConfigError("MySQL-compatible bootstrap target excludes secondary unique keys and partitions: " + name)
	}
	return catalog, nil
}

func (m *mySQLSnapshotTarget) protectLayout(ctx context.Context, tx *sql.Tx, name string) error {
	if m.tidbClusterID != 0 {
		if err := m.verifyTiDBIdentity(ctx, tx); err != nil {
			return err
		}
		schema, table, err := mysqlbinlog.SplitTable(name)
		if err != nil {
			return err
		}
		return protectTiDBSnapshotTable(ctx, tx, schema, table)
	}
	uuid, err := writableMySQLServerUUID(ctx, tx)
	if err != nil {
		return err
	}
	if uuid != m.uuid {
		return bootstrapConfigError("MySQL target UUID changed since bootstrap bound the target")
	}
	return runtimeguard.Protect(ctx, tx, "mysql", []string{name})
}

func (m *mySQLSnapshotTarget) verifyTiDBIdentity(ctx context.Context, q sqltarget.Querier) error {
	actual, err := writableTiDBClusterID(ctx, q)
	if err != nil {
		return err
	}
	if actual != m.tidbClusterID {
		return bootstrapConfigError("TiDB target cluster ID changed since bootstrap bound the target")
	}
	return nil
}

func matchesMySQLShape(source, target *mysqlbinlog.Table, names ...string) bool {
	if len(names) > 0 {
		mask := map[string]bool{}
		for _, n := range names {
			mask[strings.ToLower(n)] = true
		}
		project := func(t *mysqlbinlog.Table) *mysqlbinlog.Table {
			filtered := *t
			filtered.Columns = nil
			filtered.Key = nil
			positions := map[int]int{}
			for i, col := range t.Columns {
				if mask[strings.ToLower(col.Name)] {
					continue
				}
				positions[i] = len(filtered.Columns)
				filtered.Columns = append(filtered.Columns, col)
			}
			for _, k := range t.Key {
				pos, ok := positions[k]
				if !ok {
					return nil
				}
				filtered.Key = append(filtered.Key, pos)
			}
			return &filtered
		}
		source, target = project(source), project(target)
		if source == nil || target == nil {
			return false
		}
	}
	if len(source.Key) == 0 || !slices.Equal(source.Key, target.Key) || len(source.Columns) != len(target.Columns) {
		return false
	}
	for i, src := range source.Columns {
		dst := target.Columns[i]
		// MySQL and TiDB resolve column names case-insensitively even when
		// table names are case-sensitive. Keep catalog and route names intact.
		if !strings.EqualFold(src.Name, dst.Name) {
			return false
		}
		dst.Name = src.Name
		if normalizedMySQLColumn(src) != normalizedMySQLColumn(dst) || src.Generated != "" {
			return false
		}
	}
	for _, key := range source.Key {
		if !source.Columns[key].PrimaryKey || !target.Columns[key].PrimaryKey {
			return false
		}
	}
	return true
}

func normalizedMySQLColumn(column mysqlbinlog.Column) mysqlbinlog.Column {
	switch column.DataType {
	case "tinyint", "smallint", "mediumint", "int", "bigint":
		// TiDB can report integer display width as numeric precision, while
		// MySQL reports digits in the integer range. The shared storage
		// type and signedness are already specified by ColumnType.
		column.ColumnType = column.StorageType()
		column.Precision = 0
	}
	return column
}

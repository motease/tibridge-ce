// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	moderncsqlite "modernc.org/sqlite"
)

const dataSourceSQLiteDriver = "ticdc-data-source-sqlite"

func init() { sql.Register(dataSourceSQLiteDriver, &moderncsqlite.Driver{}) }

type DataSource struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	Type     string   `json:"type"`
	Endpoint Endpoint `json:"endpoint"`
	// PrimaryDataSourceID is, for an Oracle physical standby (ADG), its
	// primary: the shared LogMiner producer of the standby proves its first
	// transaction boundary there once (shared_capture.go).
	PrimaryDataSourceID string   `json:"primary_data_source_id,omitempty"`
	Enabled             bool     `json:"enabled"`
	PasswordSet         bool     `json:"password_set"`
	CreatedAt           string   `json:"created_at"`
	UpdatedAt           string   `json:"updated_at"`
	References          []string `json:"references"`
	TestStatus          string   `json:"test_status"`
	TestedAt            string   `json:"tested_at,omitempty"`
	TestError           string   `json:"test_error,omitempty"`
}

type dataSourceStore struct {
	db   *sql.DB
	aead cipher.AEAD
}

func newDataSourceStore(dir string) (*dataSourceStore, error) {
	databasePath := filepath.Join(dir, "data-sources.db")
	_, databaseErr := os.Stat(databasePath)
	databaseExists := databaseErr == nil
	if databaseErr != nil && !errors.Is(databaseErr, os.ErrNotExist) {
		return nil, databaseErr
	}
	key, err := loadOrCreateDataSourceKey(filepath.Join(dir, "data-source.key"), !databaseExists)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open(dataSourceSQLiteDriver, databasePath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s := &dataSourceStore{db: db, aead: aead}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := os.Chmod(databasePath, 0600); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func loadOrCreateDataSourceKey(path string, allowCreate bool) ([]byte, error) {
	if key, err := os.ReadFile(path); err == nil {
		if len(key) != 32 {
			return nil, errors.New("数据源加密主密钥长度无效")
		}
		if err := os.Chmod(path, 0600); err != nil {
			return nil, err
		}
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if !allowCreate {
		return nil, errors.New("数据源数据库存在但加密主密钥缺失；请从同一备份恢复 data-source.key")
	}
	key := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	if _, err = f.Write(key); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return key, f.Close()
}

func (s *dataSourceStore) migrate(ctx context.Context) error {
	if err := s.migrateEdition(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS data_sources (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL UNIQUE,
		type TEXT NOT NULL,
		address TEXT NOT NULL,
		database_name TEXT NOT NULL DEFAULT '',
		service_name TEXT NOT NULL DEFAULT '',
		pdb_name TEXT NOT NULL DEFAULT '',
		pdb_service TEXT NOT NULL DEFAULT '',
		username TEXT NOT NULL,
		password_cipher BLOB NOT NULL,
		instance_name TEXT NOT NULL DEFAULT '',
		enabled INTEGER NOT NULL DEFAULT 1,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`); err != nil {
		return err
	}
	// Keep existing encrypted connections when upgrading the registry.
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(data_sources)`)
	if err != nil {
		return err
	}
	columns := map[string]bool{}
	for rows.Next() {
		var cid, notNull, pk int
		var name, kind string
		var defaultValue any
		if err := rows.Scan(&cid, &name, &kind, &notNull, &defaultValue, &pk); err != nil {
			rows.Close()
			return err
		}
		columns[name] = true
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, column := range []struct{ name, definition string }{
		{"test_status", "TEXT NOT NULL DEFAULT 'untested'"},
		{"tested_at", "TEXT NOT NULL DEFAULT ''"},
		{"test_error", "TEXT NOT NULL DEFAULT ''"},
		{"primary_data_source_id", "TEXT NOT NULL DEFAULT ''"},
	} {
		if !columns[column.name] {
			if _, err := s.db.ExecContext(ctx, "ALTER TABLE data_sources ADD COLUMN "+column.name+" "+column.definition); err != nil {
				return err
			}
		}
	}
	_, err = s.db.ExecContext(ctx, `PRAGMA user_version = 2`)
	return err
}

func (s *dataSourceStore) close() error { return s.db.Close() }

func (s *dataSourceStore) encrypt(id, password string) ([]byte, error) {
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return s.aead.Seal(nonce, nonce, []byte(password), []byte(id)), nil
}

func (s *dataSourceStore) decrypt(id string, value []byte) (string, error) {
	n := s.aead.NonceSize()
	if len(value) < n {
		return "", errors.New("数据源密码密文无效")
	}
	plain, err := s.aead.Open(nil, value[:n], value[n:], []byte(id))
	if err != nil {
		return "", errors.New("数据源密码无法解密")
	}
	return string(plain), nil
}

func validateDataSource(ds DataSource, requirePassword bool) error {
	ds.Name = strings.TrimSpace(ds.Name)
	if ds.Name == "" || len(ds.Name) > 128 {
		return errors.New("数据源名称必填且不能超过 128 个字符")
	}
	switch ds.Type {
	case "mysql", "oracle", "postgres", "mssql", "tidb":
	default:
		if !supportedEditionDataSource(ds.Type) {
			return errors.New("不支持该数据源类型")
		}
	}
	endpoint := ds.Endpoint
	if !requirePassword && endpoint.Password == "" {
		endpoint.Password = "preserved"
	}
	if ds.PrimaryDataSourceID != "" && (ds.Type != "oracle" || ds.PrimaryDataSourceID == ds.ID) {
		return errors.New("只有 Oracle 备库数据源可以绑定另一个 Oracle 主库数据源")
	}
	source := ds.Type != "tidb"
	engine := ds.Type
	if engine == "tidb" {
		engine = "mysql"
	}
	return validateEndpoint(endpoint, engine, source)
}

func newDataSourceID() (string, error) {
	b := make([]byte, 12)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", err
	}
	return "ds_" + hex.EncodeToString(b), nil
}

func (s *dataSourceStore) create(ctx context.Context, ds DataSource) (DataSource, error) {
	if err := validateDataSource(ds, true); err != nil {
		return DataSource{}, err
	}
	id, err := newDataSourceID()
	if err != nil {
		return DataSource{}, err
	}
	ciphertext, err := s.encrypt(id, ds.Endpoint.Password)
	if err != nil {
		return DataSource{}, err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err = s.db.ExecContext(ctx, `INSERT INTO data_sources (id,name,type,address,database_name,service_name,pdb_name,pdb_service,username,password_cipher,instance_name,enabled,created_at,updated_at,primary_data_source_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		id, strings.TrimSpace(ds.Name), ds.Type, ds.Endpoint.Address, ds.Endpoint.Database, ds.Endpoint.Service, ds.Endpoint.PDB, ds.Endpoint.PDBService, ds.Endpoint.User, ciphertext, ds.Endpoint.Instance, boolInt(ds.Enabled), now, now, ds.PrimaryDataSourceID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return DataSource{}, errors.New("数据源名称已存在")
		}
		return DataSource{}, err
	}
	ds.ID, ds.Name, ds.CreatedAt, ds.UpdatedAt, ds.PasswordSet = id, strings.TrimSpace(ds.Name), now, now, true
	ds.Endpoint.Password = ""
	ds.TestStatus = "untested"
	return ds, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (s *dataSourceStore) get(ctx context.Context, id string, withPassword bool) (DataSource, error) {
	var ds DataSource
	var encrypted []byte
	var enabled int
	err := s.db.QueryRowContext(ctx, `SELECT id,name,type,address,database_name,service_name,pdb_name,pdb_service,username,password_cipher,instance_name,enabled,created_at,updated_at,test_status,tested_at,test_error,primary_data_source_id FROM data_sources WHERE id=?`, id).Scan(
		&ds.ID, &ds.Name, &ds.Type, &ds.Endpoint.Address, &ds.Endpoint.Database, &ds.Endpoint.Service, &ds.Endpoint.PDB, &ds.Endpoint.PDBService, &ds.Endpoint.User, &encrypted, &ds.Endpoint.Instance, &enabled, &ds.CreatedAt, &ds.UpdatedAt, &ds.TestStatus, &ds.TestedAt, &ds.TestError, &ds.PrimaryDataSourceID)
	if errors.Is(err, sql.ErrNoRows) {
		return DataSource{}, os.ErrNotExist
	}
	if err != nil {
		return DataSource{}, err
	}
	ds.Enabled, ds.PasswordSet = enabled == 1, len(encrypted) > 0
	if withPassword {
		ds.Endpoint.Password, err = s.decrypt(ds.ID, encrypted)
		if err != nil {
			return DataSource{}, err
		}
	}
	return ds, nil
}

func (s *dataSourceStore) list(ctx context.Context) ([]DataSource, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,name,type,address,database_name,service_name,pdb_name,pdb_service,username,length(password_cipher),instance_name,enabled,created_at,updated_at,test_status,tested_at,test_error,primary_data_source_id FROM data_sources ORDER BY name,id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DataSource{}
	for rows.Next() {
		var ds DataSource
		var passwordBytes, enabled int
		if err := rows.Scan(&ds.ID, &ds.Name, &ds.Type, &ds.Endpoint.Address, &ds.Endpoint.Database, &ds.Endpoint.Service, &ds.Endpoint.PDB, &ds.Endpoint.PDBService, &ds.Endpoint.User, &passwordBytes, &ds.Endpoint.Instance, &enabled, &ds.CreatedAt, &ds.UpdatedAt, &ds.TestStatus, &ds.TestedAt, &ds.TestError, &ds.PrimaryDataSourceID); err != nil {
			return nil, err
		}
		ds.Enabled, ds.PasswordSet = enabled == 1, passwordBytes > 0
		out = append(out, ds)
	}
	return out, rows.Err()
}

func (s *dataSourceStore) update(ctx context.Context, id string, next DataSource) (DataSource, error) {
	current, err := s.get(ctx, id, true)
	if err != nil {
		return DataSource{}, err
	}
	if next.Endpoint.Password == "" {
		next.Endpoint.Password = current.Endpoint.Password
	}
	next.ID = id
	if err := validateDataSource(next, true); err != nil {
		return DataSource{}, err
	}
	ciphertext, err := s.encrypt(id, next.Endpoint.Password)
	if err != nil {
		return DataSource{}, err
	}
	next.TestStatus, next.TestedAt, next.TestError = current.TestStatus, current.TestedAt, current.TestError
	// Renaming or enabling a source keeps its test result. Connection changes invalidate it.
	before, after := current.Endpoint, next.Endpoint
	before.Instance, after.Instance = "", ""
	if current.Type != next.Type || before != after {
		next.TestStatus, next.TestedAt, next.TestError = "untested", "", ""
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err = s.db.ExecContext(ctx, `UPDATE data_sources SET name=?,type=?,address=?,database_name=?,service_name=?,pdb_name=?,pdb_service=?,username=?,password_cipher=?,instance_name=?,enabled=?,updated_at=?,test_status=?,tested_at=?,test_error=?,primary_data_source_id=? WHERE id=?`,
		strings.TrimSpace(next.Name), next.Type, next.Endpoint.Address, next.Endpoint.Database, next.Endpoint.Service, next.Endpoint.PDB, next.Endpoint.PDBService, next.Endpoint.User, ciphertext, next.Endpoint.Instance, boolInt(next.Enabled), now, next.TestStatus, next.TestedAt, next.TestError, next.PrimaryDataSourceID, id)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return DataSource{}, errors.New("数据源名称已存在")
		}
		return DataSource{}, err
	}
	next.ID, next.Name, next.CreatedAt, next.UpdatedAt, next.PasswordSet = id, strings.TrimSpace(next.Name), current.CreatedAt, now, true
	next.Endpoint.Password = ""
	return next, nil
}

func (s *dataSourceStore) delete(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM data_sources WHERE id=?`, id)
	if err != nil {
		return err
	}
	count, _ := result.RowsAffected()
	if count == 0 {
		return os.ErrNotExist
	}
	return nil
}

func (c *Controller) dataSourceReferences(id string) []string {
	refs := []string{}
	for _, task := range c.store.visibleTasks() {
		linked := false
		if task.SourceDataSourceID == id || task.TargetDataSourceID == id || linked {
			refs = append(refs, task.ID+"（"+task.Name+"）")
		}
	}
	sort.Strings(refs)
	return refs
}

func (c *Controller) ListDataSources(ctx context.Context) ([]DataSource, error) {
	if c.dataSources == nil {
		return []DataSource{}, nil
	}
	items, err := c.dataSources.list(ctx)
	if err != nil {
		return nil, err
	}
	for i := range items {
		items[i].References = c.dataSourceReferences(items[i].ID)
	}
	return items, nil
}

func (c *Controller) CreateDataSource(ctx context.Context, ds DataSource) (DataSource, error) {
	if err := c.checkPrimaryDataSource(ctx, ds); err != nil {
		return DataSource{}, err
	}
	return c.dataSources.create(ctx, ds)
}
func (c *Controller) UpdateDataSource(ctx context.Context, id string, ds DataSource) (DataSource, error) {
	c.workflowMu.Lock()
	defer c.workflowMu.Unlock()
	if err := c.workflowDataSourceMutable(ctx, id); err != nil {
		return DataSource{}, err
	}
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	ds.ID = id
	if err := c.checkPrimaryDataSource(ctx, ds); err != nil {
		return DataSource{}, err
	}
	return c.dataSources.update(ctx, id, ds)
}

// checkPrimaryDataSource requires the primary a standby names to be another
// Oracle data source that is not itself bound to a primary.
func (c *Controller) checkPrimaryDataSource(ctx context.Context, ds DataSource) error {
	if ds.PrimaryDataSourceID == "" {
		return nil
	}
	primary, err := c.dataSources.get(ctx, ds.PrimaryDataSourceID, false)
	if err != nil {
		return fmt.Errorf("主库数据源: %w", err)
	}
	if primary.Type != "oracle" || primary.ID == ds.ID || primary.PrimaryDataSourceID != "" {
		return errors.New("主库数据源必须是另一个未绑定主库的 Oracle 数据源")
	}
	items, err := c.dataSources.list(ctx)
	if err != nil {
		return err
	}
	for _, item := range items {
		if ds.ID != "" && item.PrimaryDataSourceID == ds.ID {
			return fmt.Errorf("数据源已是备库数据源 %s 的主库，不能再绑定主库", item.Name)
		}
	}
	return nil
}
func (c *Controller) DeleteDataSource(ctx context.Context, id string) error {
	c.workflowMu.Lock()
	defer c.workflowMu.Unlock()
	if err := c.workflowDataSourceMutable(ctx, id); err != nil {
		return err
	}
	c.dataSourceRefMu.Lock()
	defer c.dataSourceRefMu.Unlock()
	refs := c.dataSourceReferences(id)
	if len(refs) > 0 {
		return fmt.Errorf("数据源仍被任务引用：%s", strings.Join(refs, "、"))
	}
	items, err := c.dataSources.list(ctx)
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.PrimaryDataSourceID == id {
			return fmt.Errorf("数据源仍被备库数据源 %s 绑定为主库", item.Name)
		}
	}
	return c.dataSources.delete(ctx, id)
}

func mergeEndpoint(base, override Endpoint, explicitFields []string) Endpoint {
	explicit := make(map[string]bool, len(explicitFields))
	for _, field := range explicitFields {
		explicit[field] = true
	}
	if explicit["address"] || override.Address != "" {
		base.Address = override.Address
	}
	if explicit["database"] || override.Database != "" {
		base.Database = override.Database
	}
	if explicit["service"] || override.Service != "" {
		base.Service = override.Service
	}
	if explicit["pdb"] || override.PDB != "" {
		base.PDB = override.PDB
	}
	if explicit["pdb_service"] || override.PDBService != "" {
		base.PDBService = override.PDBService
	}
	if explicit["user"] || override.User != "" {
		base.User = override.User
	}
	if override.Password != "" {
		base.Password = override.Password
	}
	if explicit["instance"] || override.Instance != "" {
		base.Instance = override.Instance
	}
	return base
}

func (c *Controller) resolveDataSourceEndpoint(id, wantType string, override Endpoint, explicitFields []string) (Endpoint, error) {
	if c.dataSources == nil {
		return Endpoint{}, errors.New("数据源存储不可用")
	}
	ds, err := c.dataSources.get(context.Background(), id, true)
	if err != nil {
		return Endpoint{}, err
	}
	if !ds.Enabled {
		return Endpoint{}, errors.New("数据源已停用")
	}
	if ds.Type != wantType {
		return Endpoint{}, fmt.Errorf("数据源类型为 %s，当前需要 %s", ds.Type, wantType)
	}
	return mergeEndpoint(ds.Endpoint, override, explicitFields), nil
}

func (c *Controller) ResolveDataSourceEndpoint(id, wantType string, override Endpoint, explicitFields []string) (Endpoint, error) {
	return c.resolveDataSourceEndpoint(id, wantType, override, explicitFields)
}

// Record only against the connection revision actually tested. An in-flight
// probe must not mark a freshly edited connection as healthy.
func (s *dataSourceStore) recordTest(ctx context.Context, ds DataSource, probeErr error) error {
	status, detail := "healthy", ""
	if probeErr != nil {
		status, detail = "failed", redactDBError(probeErr, ds.Endpoint.Password).Error()
		if len(detail) > 2048 {
			detail = detail[:2048]
		}
	}
	_, err := s.db.ExecContext(ctx, `UPDATE data_sources SET test_status=?,tested_at=?,test_error=? WHERE id=? AND updated_at=?`, status, time.Now().UTC().Format(time.RFC3339Nano), detail, ds.ID, ds.UpdatedAt)
	return err
}

func (c *Controller) TestDataSource(ctx context.Context, id string) error {
	ds, err := c.dataSources.get(ctx, id, true)
	if err != nil {
		return err
	}
	var probeErr error
	if ds.Type == "dameng" || ds.Type == "yashandb" || ds.Type == "oceanbase" {
		probeErr = c.probeRelayDataSource(ctx, ds)
	} else {
		db, err := openDB(ctx, ds.Type, ds.Endpoint)
		probeErr = err
		if probeErr == nil {
			probeErr = db.Close()
		}
	}
	if probeErr != nil {
		probeErr = redactDBError(probeErr, ds.Endpoint.Password)
	}
	// Even a probe that times out should leave a dated result in the registry.
	recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := c.dataSources.recordTest(recordCtx, ds, probeErr); err != nil {
		return err
	}
	return probeErr
}

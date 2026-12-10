// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// The staging name is persisted before CREATE, and its physical ID before
// RENAME. A final table of the right shape alone never proves ownership.
type nativeTablePreparation struct {
	Stage   string `json:"stage"`
	TableID int64  `json:"table_id,omitempty"`
}

func nativePhysicalTableID(ctx context.Context, db *sql.DB, r sourceRelation) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, "SELECT TIDB_TABLE_ID FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'", r.schema, r.name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err == nil && id <= 0 {
		return 0, fmt.Errorf("目标 %s 缺少有效物理表 ID", r.label())
	}
	return id, err
}

// A SQL-only snapshot can use two schemas in one cluster. An overlap is
// safe when the two connections see different physical tables. Only an
// ambiguous pair of IDs across endpoints needs the stronger cluster proof.
func snapshotTiDBOverlapCheck(ctx context.Context, source, target Endpoint, overlaps []string) Check {
	check := Check{Name: "源表与目标表隔离"}
	if targetEndpointKey(source) == targetEndpointKey(target) {
		check.Detail = "同一 TiDB 地址的源表与目标表重合：" + strings.Join(overlaps, "、")
		return check
	}
	src, err := openDB(ctx, "tidb", source)
	if err != nil {
		check.Detail = redactDBError(err, source.Password).Error()
		return check
	}
	defer src.Close()
	dst, err := openDB(ctx, "tidb", target)
	if err != nil {
		check.Detail = redactDBError(err, target.Password).Error()
		return check
	}
	defer dst.Close()
	for _, name := range overlaps {
		schema, table, _ := strings.Cut(name, ".")
		relation := sourceRelation{schema, table}
		a, err := nativePhysicalTableID(ctx, src, relation)
		if err != nil {
			check.Detail = err.Error()
			return check
		}
		b, err := nativePhysicalTableID(ctx, dst, relation)
		if err != nil {
			check.Detail = err.Error()
			return check
		}
		if a != 0 && a == b {
			x, xerr := sqlClusterID(ctx, src)
			y, yerr := sqlClusterID(ctx, dst)
			if xerr != nil || yerr != nil || x == y {
				check.Detail = "无法确认同名表 " + name + " 属于不同集群，请核对目标表映射"
				return check
			}
			break
		}
	}
	check.OK, check.Detail = true, "同名表的源目标隔离已确认"
	return check
}

func nativeTableDefinition(ctx context.Context, db *sql.DB, r sourceRelation) (string, error) {
	var name, ddl string
	if err := db.QueryRowContext(ctx, "SHOW CREATE TABLE "+r.quoted("tidb")).Scan(&name, &ddl); err != nil {
		return "", err
	}
	prefix := "CREATE TABLE " + quoteNativeIdentifier(r.name)
	if name != r.name || !strings.HasPrefix(ddl, prefix+" (") {
		return "", fmt.Errorf("%s 建表语句格式不支持", r.label())
	}
	return strings.TrimPrefix(ddl, prefix), nil
}

func quoteNativeIdentifier(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

// SHOW CREATE can report a different next allocation even on two identical
// tables. Ignore only table-option counters outside literals and identifiers.
func nativeDefinitionShape(s string) string {
	var b strings.Builder
	var quote byte
	for i := 0; i < len(s); {
		c := s[i]
		if quote != 0 {
			b.WriteByte(c)
			i++
			if (c == '\\' || c == quote && i < len(s) && s[i] == quote) && i < len(s) {
				b.WriteByte(s[i])
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == 39 || c == 34 || c == 96 {
			quote = c
		}
		if strings.HasPrefix(s[i:], " AUTO_INCREMENT=") || strings.HasPrefix(s[i:], " AUTO_RANDOM_BASE=") {
			end := i + strings.IndexByte(s[i:], '=') + 1
			j := end
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			if j > end {
				i = j
				continue
			}
		}
		b.WriteByte(c)
		i++
	}
	return b.String()
}

func nativeOwnedColumn(names []string, col string) bool {
	for _, n := range names {
		if strings.EqualFold(n, col) {
			return true
		}
	}
	return false
}

// TiDB SHOW CREATE emits one definition per top-level comma. Keep constraints,
// options and unowned columns intact, including commas in literals or expressions.
func nativeOwnedShape(ddl string, names []string) string {
	ddl = nativeDefinitionShape(ddl)
	if len(names) == 0 {
		return ddl
	}
	start := strings.IndexByte(ddl, '(')
	if start < 0 {
		return ddl
	}
	parts := []string{}
	keep := func(part string) {
		part = strings.TrimSpace(part)
		for _, name := range names {
			if strings.HasPrefix(strings.ToLower(part), strings.ToLower(quoteNativeIdentifier(name))+" ") {
				return
			}
		}
		parts = append(parts, part)
	}
	var quote byte
	depth, begin := 1, start+1
	for i := begin; i < len(ddl); i++ {
		c := ddl[i]
		if quote != 0 {
			if c == 92 && quote != 96 {
				i++
				continue
			}
			if c == quote {
				if i+1 < len(ddl) && ddl[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case 39, 34, 96:
			quote = c
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				keep(ddl[begin:i])
				return ddl[:start+1] + strings.Join(parts, ",") + ddl[i:]
			}
		case ',':
			if depth == 1 {
				keep(ddl[begin:i])
				begin = i + 1
			}
		}
	}
	return ddl
}

// A native feed derives its keys from the catalog, independently of Web object.Key.
func checkNativeOwnedColumns(ctx context.Context, db *sql.DB, r sourceRelation, names []string, target bool) error {
	if len(names) == 0 {
		return nil
	}
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND NON_UNIQUE=0 AND COLUMN_NAME IS NOT NULL", r.schema, r.name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return err
		}
		if nativeOwnedColumn(names, col) {
			return fmt.Errorf("%s 的下游维护字段不能是唯一键 %s", r.label(), col)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !target {
		return nil
	}
	required, err := db.QueryContext(ctx, "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND IS_NULLABLE='NO' AND COLUMN_DEFAULT IS NULL AND COALESCE(GENERATION_EXPRESSION,'')='' AND EXTRA NOT LIKE '%auto_increment%'", r.schema, r.name)
	if err != nil {
		return err
	}
	defer required.Close()
	for required.Next() {
		var col string
		if err := required.Scan(&col); err != nil {
			return err
		}
		if nativeOwnedColumn(names, col) {
			return fmt.Errorf("%s 的下游维护字段 %s 需要允许 NULL、默认值或由目标库生成", r.label(), col)
		}
	}
	return required.Err()
}

func prepareNativeTable(ctx context.Context, source, target *sql.DB, t Task, o Object, s *nativeState, stateFile string) error {
	src, err := relationFromObject(t, o)
	if err != nil {
		return err
	}
	if err = checkNativeOwnedColumns(ctx, source, src, o.IgnoreTargetColumns, false); err != nil {
		return err
	}
	if targetTableMode(t) == TargetTableModeAuto {
		return prepareNativeTarget(ctx, source, target, o, s, stateFile)
	}
	dst := sourceRelation{o.TargetSchema, o.TargetTable}
	id, err := nativePhysicalTableID(ctx, target, dst)
	if err != nil {
		return err
	}
	if id == 0 || s.Prepared[o.Source] && s.TablePreparation[o.Source].TableID != id {
		return fmt.Errorf("目标表 %s 缺失或已替换", dst.label())
	}
	want, err := nativeTableDefinition(ctx, source, src)
	if err != nil {
		return err
	}
	got, err := nativeTableDefinition(ctx, target, dst)
	if err != nil {
		return err
	}
	if err := checkNativeOwnedColumns(ctx, target, dst, o.IgnoreTargetColumns, true); err != nil {
		return err
	}
	if nativeOwnedShape(want, o.IgnoreTargetColumns) != nativeOwnedShape(got, o.IgnoreTargetColumns) {
		return fmt.Errorf("目标 %s 与源表结构不一致", dst.label())
	}
	var occupied bool
	if err := target.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+dst.quoted("tidb")+" LIMIT 1)").Scan(&occupied); err != nil {
		return err
	}
	if occupied {
		return fmt.Errorf("首次同步需要空目标表 %s", dst.label())
	}
	if s.Prepared == nil {
		s.Prepared = map[string]bool{}
	}
	if s.TablePreparation == nil {
		s.TablePreparation = map[string]nativeTablePreparation{}
	}
	s.Prepared[o.Source] = true
	s.TablePreparation[o.Source] = nativeTablePreparation{TableID: id}
	return writeNativeState(stateFile, *s)
}

func prepareNativeTarget(ctx context.Context, source, target *sql.DB, o Object, s *nativeState, stateFile string) error {
	final := sourceRelation{o.TargetSchema, o.TargetTable}
	if _, err := target.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+quoteNativeIdentifier(final.schema)); err != nil {
		return err
	}
	id, err := nativePhysicalTableID(ctx, target, final)
	if err != nil {
		return err
	}
	record, started := s.TablePreparation[o.Source]
	owned := s.Prepared[o.Source]
	if id != 0 && !(owned && record.TableID == 0 || record.TableID == id) {
		return fmt.Errorf("目标 %s 已存在或物理表已替换，拒绝接管", final.label())
	}
	if owned && id == 0 {
		return fmt.Errorf("已准备的目标表 %s 已丢失", final.label())
	}
	src, err := relationFromObject(Task{Engine: "tidb"}, o)
	if err != nil {
		return err
	}
	ddl, err := nativeTableDefinition(ctx, source, src)
	if err != nil {
		return err
	}
	verify := func(r sourceRelation) error {
		got, err := nativeTableDefinition(ctx, target, r)
		if err != nil {
			return err
		}
		if err := checkNativeOwnedColumns(ctx, target, r, o.IgnoreTargetColumns, true); err != nil {
			return err
		}
		if nativeOwnedShape(got, o.IgnoreTargetColumns) != nativeOwnedShape(ddl, o.IgnoreTargetColumns) {
			return fmt.Errorf("目标 %s 与源表结构不一致", r.label())
		}
		return nil
	}
	if s.TablePreparation == nil {
		s.TablePreparation = map[string]nativeTablePreparation{}
	}
	if s.Prepared == nil {
		s.Prepared = map[string]bool{}
	}
	if id == 0 {
		if started && (!strings.HasPrefix(record.Stage, "_tibridge_ddl_") || len(record.Stage) != len("_tibridge_ddl_")+32 || !safeName.MatchString(record.Stage)) {
			return fmt.Errorf("目标 %s 的建表进度缺少有效临时表名", final.label())
		}
		if !started {
			var token [16]byte
			if _, err := rand.Read(token[:]); err != nil {
				return err
			}
			record.Stage = "_tibridge_ddl_" + hex.EncodeToString(token[:])
			s.TablePreparation[o.Source] = record
			if err := writeNativeState(stateFile, *s); err != nil {
				return err
			}
		}
		stage := sourceRelation{final.schema, record.Stage}
		stageID, err := nativePhysicalTableID(ctx, target, stage)
		if err != nil {
			return err
		}
		if record.TableID != 0 && record.TableID != stageID {
			return fmt.Errorf("临时表 %s 物理身份已变化", stage.label())
		}
		if stageID == 0 {
			if _, err := target.ExecContext(ctx, "CREATE TABLE "+stage.quoted("tidb")+ddl); err != nil {
				return err
			}
			stageID, err = nativePhysicalTableID(ctx, target, stage)
			if err != nil {
				return err
			}
			if stageID == 0 {
				return fmt.Errorf("无法确认新建临时表 %s", stage.label())
			}
		}
		if err := verify(stage); err != nil {
			return err
		}
		record.TableID = stageID
		s.TablePreparation[o.Source] = record
		if err := writeNativeState(stateFile, *s); err != nil {
			return err
		}
		if _, err := target.ExecContext(ctx, "RENAME TABLE "+stage.quoted("tidb")+" TO "+final.quoted("tidb")); err != nil {
			return err
		}
		id, err = nativePhysicalTableID(ctx, target, final)
		if err != nil {
			return err
		}
		if id != stageID {
			return fmt.Errorf("目标 %s 在改名后物理身份不一致", final.label())
		}
	}
	if err := verify(final); err != nil {
		return err
	}
	record.TableID = id
	s.TablePreparation[o.Source] = record
	s.Prepared[o.Source] = true
	if err := writeNativeState(stateFile, *s); err != nil {
		return err
	}
	if !owned {
		nativeLog("tidb created a target table", "[table="+o.Source+"]")
	}
	return nil
}

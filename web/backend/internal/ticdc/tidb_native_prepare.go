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
	ddl, err := nativeTableDefinition(ctx, source, final)
	if err != nil {
		return err
	}
	verify := func(r sourceRelation) error {
		got, err := nativeTableDefinition(ctx, target, r)
		if err != nil {
			return err
		}
		if nativeDefinitionShape(got) != nativeDefinitionShape(ddl) {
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

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"strings"
)

// These are target column names, independent of the source-column ignore list.
// Defaults belong to the new-object editor; loading an old task never changes it.
func validateIgnoreTargetColumns(task Task) error {
	for _, object := range task.Objects {
		if len(object.IgnoreTargetColumns) == 0 {
			continue
		}
		if nativeTiDBTask(task) {
			return fmt.Errorf("TiDB 原生链路暂不支持下游维护字段")
		}
		seen := map[string]bool{}
		for _, column := range object.IgnoreTargetColumns {
			name := strings.ToLower(column)
			if !safeName.MatchString(column) || seen[name] {
				return fmt.Errorf("对象 %s 的下游维护字段无效或重复: %q", object.Source, column)
			}
			seen[name] = true
			if name == rowKeyColumn {
				return fmt.Errorf("对象 %s 的下游维护字段不能是行键 %s", object.Source, column)
			}
			if object.ExchangeType != nil && strings.EqualFold(column, object.ExchangeType.Column) {
				return fmt.Errorf("对象 %s 的下游维护字段不能是操作标记列 %s", object.Source, column)
			}
			for source, target := range object.Columns {
				if strings.EqualFold(column, target) {
					return fmt.Errorf("对象 %s 的源字段 %s 不能映射到下游维护字段 %s", object.Source, source, column)
				}
			}
			for _, key := range object.Key {
				targetKey := key
				for source, target := range object.Columns {
					if strings.EqualFold(source, key) {
						targetKey = target
					}
				}
				if strings.EqualFold(column, targetKey) {
					return fmt.Errorf("对象 %s 的下游维护字段不能是唯一键 %s", object.Source, column)
				}
			}
		}
	}
	return nil
}

func hasIgnoreTargetColumns(task Task) bool {
	for _, object := range task.Objects {
		if len(object.IgnoreTargetColumns) > 0 {
			return true
		}
	}
	return false
}

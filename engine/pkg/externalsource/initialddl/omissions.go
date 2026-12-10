// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package initialddl

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

// ReportCatalogOmissions reads object names only. Failure to inventory optional
// DDL must be visible without changing the admission rules for data replication.
func ReportCatalogOmissions(ctx context.Context, db Catalog, source, query string, args ...any) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var kind, name string
			if err = rows.Scan(&kind, &name); err != nil {
				break
			}
			Warn(source, fmt.Sprintf("跳过 %s %s：初始结构转换未复制此定义", kind, name))
		}
		if err == nil {
			err = rows.Err()
		}
	}
	if err != nil && ctx.Err() == nil {
		Warn(source, "未能完整检查源库的 DDL 对象："+err.Error())
	}
}

const MySQLOmissions = `SELECT CONSTRAINT_TYPE,CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS
WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND CONSTRAINT_TYPE IN ('FOREIGN KEY','CHECK') AND ?=0
UNION ALL SELECT 'TRIGGER',TRIGGER_NAME FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?
UNION ALL SELECT DISTINCT 'PARTITION',TABLE_NAME FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND PARTITION_NAME IS NOT NULL AND ?=0`

const MSSQLOmissions = `SELECT type_desc,name FROM sys.objects WHERE parent_object_id=@p1 AND type IN ('F','C','TR','TA')
UNION ALL SELECT 'COMPUTED COLUMN',name FROM sys.computed_columns WHERE object_id=@p1
UNION ALL SELECT 'PARTITION SCHEME',p.name FROM sys.indexes i JOIN sys.partition_schemes p ON p.data_space_id=i.data_space_id WHERE i.object_id=@p1 AND i.index_id IN (0,1)
UNION ALL SELECT 'INDEX',name FROM sys.indexes WHERE object_id=@p1 AND index_id>0 AND is_hypothetical=0
AND (type NOT IN (1,2) OR is_disabled=1 OR (has_filter=1 AND is_unique=0))
UNION ALL SELECT 'INDEX INCLUDE',i.name FROM sys.indexes i WHERE i.object_id=@p1 AND i.type IN (1,2) AND EXISTS
(SELECT 1 FROM sys.index_columns c WHERE c.object_id=i.object_id AND c.index_id=i.index_id AND c.is_included_column=1)`

const OracleOmissions = `WITH obj AS (SELECT :1 own,:2 tab FROM dual) SELECT 'FOREIGN KEY',constraint_name FROM all_constraints WHERE owner=(SELECT own FROM obj) AND table_name=(SELECT tab FROM obj) AND constraint_type='R'
UNION ALL SELECT 'VIRTUAL COLUMN',column_name FROM all_tab_cols WHERE owner=(SELECT own FROM obj) AND table_name=(SELECT tab FROM obj) AND virtual_column='YES' AND hidden_column='NO' AND data_type NOT IN ('XMLTYPE','SYS.XMLTYPE')
UNION ALL SELECT 'PARTITION',table_name FROM all_part_tables WHERE owner=(SELECT own FROM obj) AND table_name=(SELECT tab FROM obj)
UNION ALL SELECT 'INDEX',index_name FROM all_indexes WHERE table_owner=(SELECT own FROM obj) AND table_name=(SELECT tab FROM obj)
AND ((uniqueness='NONUNIQUE' AND index_type<>'NORMAL') OR status NOT IN ('VALID','N/A'))
UNION ALL SELECT 'TRIGGER',g.trigger_name FROM all_triggers g WHERE g.table_owner=(SELECT own FROM obj) AND g.table_name=(SELECT tab FROM obj) AND NOT EXISTS
(SELECT 1 FROM all_dependencies d WHERE d.owner=g.owner AND d.name=g.trigger_name AND d.type='TRIGGER'
 AND d.referenced_type='SEQUENCE' AND g.status='ENABLED' AND g.triggering_event LIKE '%INSERT%')`

var columnNotNull = regexp.MustCompile(`(?i)^"(?:[^"]|"")+"\s+IS\s+NOT\s+NULL$`)

func ReportOracleChecks(ctx context.Context, db Catalog, source, owner, table string) {
	rows, err := db.QueryContext(ctx, `SELECT constraint_name,search_condition FROM all_constraints WHERE owner=:1 AND table_name=:2 AND constraint_type='C'`, owner, table)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var name, expr string
			if err = rows.Scan(&name, &expr); err != nil {
				break
			}
			if !columnNotNull.MatchString(strings.TrimSpace(expr)) {
				Warn(source, "跳过 CHECK "+name+"：初始结构转换未复制此约束")
			}
		}
		if err == nil {
			err = rows.Err()
		}
	}
	if err != nil && ctx.Err() == nil {
		Warn(source, "未能完整检查 Oracle CHECK 约束："+err.Error())
	}
}

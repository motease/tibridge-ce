// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package externalsource

import (
	"context"
	"database/sql"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

// MySQLMetadataVisible proves global catalog visibility for absence checks.
// Empty catalog results do not prove absence with a restricted account. Full
// trigger visibility needs TRIGGER; incoming cross-schema FKs need global table
// visibility. Admit explicit global SELECT/TRIGGER grants only. Roles, scoped
// grants and partial revokes need a separate effective-privilege proof.
func MySQLMetadataVisible(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
},
) (bool, error) {
	rows, err := q.QueryContext(ctx, "SHOW GRANTS FOR CURRENT_USER")
	if err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	defer rows.Close()
	var grants []string
	for rows.Next() {
		var grant string
		if err = rows.Scan(&grant); err != nil {
			return false, errors.WrapError(errors.ErrMySQLQueryError, err)
		}
		grants = append(grants, grant)
		if len(grants) > 256 {
			return false, nil
		}
	}
	if err = rows.Err(); err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return mysqlVisibilityGrants(grants), nil
}

func mysqlVisibilityGrants(grants []string) bool {
	selectAll, triggerAll := false, false
	for _, grant := range grants {
		grant = strings.ToUpper(strings.TrimSpace(grant))
		if strings.HasPrefix(grant, "REVOKE ") {
			return false
		}
		if !strings.HasPrefix(grant, "GRANT ") {
			continue
		}
		at := strings.Index(grant, " ON *.* TO ")
		if at < 6 {
			continue
		}
		privileges := grant[6:at]
		// A quoted role/account name must never be parsed as a privilege clause.
		plain := true
		for _, r := range privileges {
			if !(r >= 'A' && r <= 'Z' || r == '_' || r == ' ' || r == ',') {
				plain = false
				break
			}
		}
		if !plain {
			continue
		}
		for _, privilege := range strings.Split(privileges, ",") {
			switch strings.TrimSpace(privilege) {
			case "ALL PRIVILEGES":
				selectAll, triggerAll = true, true
			case "SELECT":
				selectAll = true
			case "TRIGGER":
				triggerAll = true
			}
		}
	}
	return selectAll && triggerAll
}

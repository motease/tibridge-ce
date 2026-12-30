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

package sqltarget

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

// ddlCheck is how the sink decides that the target has caught up with a
// DDL.
type ddlCheck int

const (
	// checkNone: the DDL changes nothing the target holds, such as a
	// placement rule or a View.
	checkNone ddlCheck = iota
	// checkTable: the target table must hold the rows of the new table.
	checkTable
	// checkTruncated: the target table must match and be empty.
	checkTruncated
	// checkRenamed: the new table must match and the old name be gone.
	checkRenamed
	// checkDropped: the target table must be gone.
	checkDropped
	// checkSchemaCreated: the target schema must exist.
	checkSchemaCreated
	// checkSchemaDropped: the target schema must be gone.
	checkSchemaDropped
	// checkAck: the DDL changes rows in a way the sink cannot verify; only
	// an acknowledgement lets it pass.
	checkAck
)

func classifyDDL(t model.ActionType) ddlCheck {
	switch t {
	case model.ActionCreateSchema:
		return checkSchemaCreated
	case model.ActionDropSchema:
		return checkSchemaDropped
	case model.ActionDropTable:
		return checkDropped
	case model.ActionTruncateTable:
		return checkTruncated
	case model.ActionRenameTable:
		return checkRenamed
	case model.ActionDropTablePartition, model.ActionTruncateTablePartition,
		model.ActionExchangeTablePartition, model.ActionRecoverTable,
		model.ActionRecoverSchema, model.ActionFlashbackCluster:
		return checkAck
	case model.ActionCreateView, model.ActionDropView,
		model.ActionCreateSequence, model.ActionAlterSequence, model.ActionDropSequence,
		model.ActionModifySchemaCharsetAndCollate, model.ActionModifySchemaDefaultPlacement,
		model.ActionCreatePlacementPolicy, model.ActionAlterPlacementPolicy, model.ActionDropPlacementPolicy,
		model.ActionCreateResourceGroup, model.ActionAlterResourceGroup, model.ActionDropResourceGroup,
		model.ActionModifySchemaReadOnly, model.ActionModifySchemaSoftDeleteAndActiveActive,
		model.ActionCreateMaskingPolicy, model.ActionAlterMaskingPolicy, model.ActionDropMaskingPolicy:
		return checkNone
	default:
		// Every other DDL alters one table. Most leave the target valid,
		// so the check passes at once; the ones that add, drop or retype
		// columns or keys wait for the operator.
		return checkTable
	}
}

// ddlVerifier lets a DDL pass once the target matches it.
type ddlVerifier struct {
	ignoreTargetColumns map[string][]string
	db                  *sql.DB
	dialect             Dialect
	store               *ddlTsStore
	forceReplicate      bool
	incrementalOnly     bool
}

// verify returns ErrSQLTargetDDLPending while the target does not match the
// DDL and the operator did not acknowledge it.
func (v *ddlVerifier) verify(ctx context.Context, event *commonEvent.DDLEvent) error {
	var problems []string
	for _, e := range event.GetEvents() {
		p, err := v.check(ctx, e)
		if err != nil {
			return err
		}
		problems = append(problems, p...)
	}
	if len(problems) == 0 {
		return nil
	}
	ts := event.GetCommitTs()
	acked, err := v.store.acked(ctx, ts)
	if err != nil {
		return err
	}
	if acked {
		log.Info("SQL target DDL acknowledged by the operator",
			zap.Uint64("commitTs", ts), zap.String("query", event.GetDDLQuery()),
			zap.Strings("unverified", problems))
		return nil
	}
	return errors.ErrSQLTargetDDLPending.GenWithStackByArgs(fmt.Sprintf(
		"commit ts %d, DDL %q: %s. Change the %s target so that it matches; the changefeed retries "+
			"and continues once it does. If the target must stay as it is, acknowledge the "+
			"DDL with: %s",
		ts, event.GetDDLQuery(), strings.Join(problems, "; "), v.dialect.Name(), v.store.ackSQL(ts)))
}

// check returns what still differs on the target for one DDL.
func (v *ddlVerifier) check(ctx context.Context, e *commonEvent.DDLEvent) ([]string, error) {
	action := e.GetDDLType()
	schema, table := e.GetTargetSchemaName(), e.GetTargetTableName()
	switch classifyDDL(action) {
	case checkNone:
		return nil, nil
	case checkAck:
		return []string{fmt.Sprintf("%s changes rows in a way that cannot be verified on the target", action)}, nil
	case checkSchemaCreated:
		name, err := v.dialect.LoadSchema(ctx, v.db, schema)
		if err != nil || name != "" {
			return nil, err
		}
		return []string{fmt.Sprintf("schema %s does not exist", schema)}, nil
	case checkSchemaDropped:
		name, err := v.dialect.LoadSchema(ctx, v.db, schema)
		if err != nil || name == "" || v.dialect.SchemaIsUser() {
			return nil, err
		}
		return []string{fmt.Sprintf("schema %s still exists", schema)}, nil
	case checkDropped:
		return v.checkGone(ctx, schema, table)
	case checkRenamed:
		problems, err := v.checkTableMatches(ctx, e.TableInfo)
		if err != nil {
			return nil, err
		}
		oldSchema, oldTable := e.GetTargetExtraSchemaName(), e.GetTargetExtraTableName()
		if oldTable != "" && !(strings.EqualFold(oldSchema, schema) && strings.EqualFold(oldTable, table)) {
			gone, err := v.checkGone(ctx, oldSchema, oldTable)
			if err != nil {
				return nil, err
			}
			problems = append(problems, gone...)
		}
		return problems, nil
	case checkTruncated:
		problems, err := v.checkTableMatches(ctx, e.TableInfo)
		if err != nil || len(problems) > 0 {
			return problems, err
		}
		t, err := v.dialect.LoadTable(ctx, v.db, schema, table)
		if err != nil || t == nil {
			return nil, err
		}
		empty, err := v.dialect.IsEmpty(ctx, v.db, t)
		if err != nil || empty {
			return nil, err
		}
		return []string{fmt.Sprintf("table %s still has rows", targetName(t.Schema, t.Name))}, nil
	default:
		return v.checkTableMatches(ctx, e.TableInfo)
	}
}

func (v *ddlVerifier) checkGone(ctx context.Context, schema, table string) ([]string, error) {
	t, err := v.dialect.LoadTable(ctx, v.db, schema, table)
	if err != nil || t == nil {
		return nil, err
	}
	return []string{fmt.Sprintf("table %s still exists", targetName(t.Schema, t.Name))}, nil
}

// checkTableMatches reports why the target table cannot take the rows of ti.
func (v *ddlVerifier) checkTableMatches(ctx context.Context, ti *common.TableInfo) ([]string, error) {
	if ti == nil || ti.IsView() || ti.IsSequence() || !ti.IsEligible(v.forceReplicate) {
		return nil, nil
	}
	_, err := buildPlan(ctx, v.dialect, v.db, ti, planMode{incrementalOnly: v.incrementalOnly}, v.ignoreTargetColumns[ti.TableName.Schema+"."+ti.TableName.Table]...)
	if err == nil {
		return nil, nil
	}
	if errors.ErrSQLTargetTable.Equal(err) {
		return []string{err.Error()}, nil
	}
	return nil, err
}

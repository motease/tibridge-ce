// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

// Sequence is schema-qualified. ReservedThrough is the largest number still
// held by an application, not the number of values held in Oracle's cache.
type RollbackBinding struct {
	Table           string `json:"table" public:"identifier"`
	Column          string `json:"column" public:"identifier"`
	Sequence        string `json:"sequence" public:"identifier"`
	ReservedThrough string `json:"reserved_through,omitempty"`
	Shared          bool   `json:"shared,omitempty"`
}

func normalizeRollbackBindings(t Task, in *RollbackRequest) error {
	if targetEngine(t) != "oracle" && (len(in.Bindings) > 0 || in.NoSequences) ||
		in.NoSequences && len(in.Bindings) > 0 || len(in.Bindings) > len(t.Objects) {
		return errors.New("Oracle 序列登记与任务不匹配")
	}
	tables := map[string]bool{}
	for _, o := range t.Objects {
		tables[strings.ToUpper(o.TargetSchema+"."+o.TargetTable)] = true
	}
	for i := range in.Bindings {
		b := &in.Bindings[i]
		b.Table = strings.ToUpper(strings.TrimSpace(b.Table))
		b.Column = strings.ToUpper(strings.TrimSpace(b.Column))
		b.Sequence = strings.ToUpper(strings.TrimSpace(b.Sequence))
		owner, name, ok := strings.Cut(b.Sequence, ".")
		if !tables[b.Table] || !safeOracleName.MatchString(b.Column) || !ok || !safeOracleName.MatchString(owner) || !safeOracleName.MatchString(name) {
			return errors.New("请按目标表登记主键和所属用户.序列名，每表仅登记一次")
		}
		delete(tables, b.Table)
		if b.ReservedThrough != "" {
			n, valid := new(big.Int).SetString(b.ReservedThrough, 10)
			if len(b.ReservedThrough) > 38 || !valid || n.String() != b.ReservedThrough {
				return errors.New("预留号段上界须为十进制整数")
			}
		}
	}
	return nil
}

func (c *Controller) checkRollbackSequences(ctx context.Context, t Task, input RollbackRequest, p *RollbackReport) {
	if len(input.Bindings) == 0 && !input.NoSequences {
		p.check("Oracle 业务序列已登记", false, "")
		return
	}
	db, err := c.openResyncTarget(ctx, t)
	if err != nil {
		p.check("Oracle 序列和触发器可读取", false, "")
		return
	}
	defer db.Close()
	counts := map[string]int{}
	bound := make(map[string]RollbackBinding, len(input.Bindings))
	for _, b := range input.Bindings {
		counts[b.Sequence]++
		bound[b.Table] = b
	}
	// An enabled trigger can replace an explicit ID or call an allocator
	// indirectly. Absence of a direct sequence dependency is not proof of safety.
	for _, o := range t.Objects {
		table := strings.ToUpper(o.TargetSchema + "." + o.TargetTable)
		var triggers int
		err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_TRIGGERS WHERE TABLE_OWNER=:1 AND TABLE_NAME=:2 AND STATUS='ENABLED' AND TRIGGERING_EVENT LIKE '%INSERT%'`, strings.ToUpper(o.TargetSchema), strings.ToUpper(o.TargetTable)).Scan(&triggers)
		if err != nil || triggers > 0 {
			p.check("插入触发器需单独核实", false, table)
			continue
		}
		if b, ok := bound[table]; ok {
			if b.Shared || counts[b.Sequence] > 1 {
				p.check("共享序列需跨表核实", false, b.Sequence)
				continue
			}
			inspectRollbackSequence(ctx, db, t, b, p)
		}
	}
	if input.NoSequences {
		p.confirm("已确认业务不使用 Oracle 序列", true)
	}
}

const rollbackSequenceSQL = `SELECT TO_CHAR(s.LAST_NUMBER,'TM9'), TO_CHAR(s.INCREMENT_BY,'TM9'), TO_CHAR(s.MAX_VALUE,'TM9'), s.CACHE_SIZE, s.CYCLE_FLAG,
 (SELECT COUNT(*) FROM ALL_DEPENDENCIES d WHERE d.REFERENCED_OWNER=s.SEQUENCE_OWNER AND d.REFERENCED_NAME=s.SEQUENCE_NAME AND d.REFERENCED_TYPE='SEQUENCE')
 FROM ALL_SEQUENCES s WHERE s.SEQUENCE_OWNER=:1 AND s.SEQUENCE_NAME=:2`
const rollbackPrimaryKeySQL = `SELECT COUNT(*), NVL(MAX(a.DATA_PRECISION),0) FROM ALL_CONSTRAINTS c
 JOIN ALL_CONS_COLUMNS k ON k.OWNER=c.OWNER AND k.CONSTRAINT_NAME=c.CONSTRAINT_NAME
 JOIN ALL_TAB_COLUMNS a ON a.OWNER=k.OWNER AND a.TABLE_NAME=k.TABLE_NAME AND a.COLUMN_NAME=k.COLUMN_NAME
 WHERE c.OWNER=:1 AND c.TABLE_NAME=:2 AND c.CONSTRAINT_TYPE='P' AND c.STATUS='ENABLED' AND c.VALIDATED='VALIDATED'
 AND k.COLUMN_NAME=:3 AND a.DATA_TYPE='NUMBER' AND a.DATA_SCALE=0
 AND NOT EXISTS (SELECT 1 FROM ALL_CONS_COLUMNS x WHERE x.OWNER=c.OWNER AND x.CONSTRAINT_NAME=c.CONSTRAINT_NAME AND x.POSITION>1)`

func inspectRollbackSequence(ctx context.Context, db targetQuerier, t Task, b RollbackBinding, p *RollbackReport) {
	schema, table, _ := strings.Cut(b.Table, ".")
	owner, name, _ := strings.Cut(b.Sequence, ".")
	label := b.Table + "." + b.Column + " → " + b.Sequence
	var keys, precision, cache, deps int
	var last, step, limit, cycle string
	var highest sql.NullString
	maximum := `SELECT TO_CHAR(MAX(` + quoteTargetIdentifier(b.Column, `"`) + `),'TM9') FROM ` + targetTableSQL(t, schema, table)
	if db.QueryRowContext(ctx, rollbackPrimaryKeySQL, schema, table, b.Column).Scan(&keys, &precision) != nil || keys != 1 || precision < 1 || precision > 38 ||
		db.QueryRowContext(ctx, rollbackSequenceSQL, owner, name).Scan(&last, &step, &limit, &cache, &cycle, &deps) != nil ||
		db.QueryRowContext(ctx, maximum).Scan(&highest) != nil {
		p.check("无法核实整数主键、序列或现有数据", false, label)
		return
	}
	detail := fmt.Sprintf("%s · MAX=%s · LAST_NUMBER=%s · CACHE_SIZE=%d · INCREMENT_BY=%s · CYCLE=%s · DEPENDENCIES=%d", label, highest.String, last, cache, step, cycle, deps)
	if b.ReservedThrough != "" {
		detail += " · RESERVED=" + b.ReservedThrough
	}
	if cache != 0 || cycle != "N" || step != "1" || deps != 0 {
		p.check("缓存、循环、非单位步长或其他依赖需单独核实", false, detail)
		return
	}
	next, ok := new(big.Int).SetString(last, 10)
	upper, valid := new(big.Int).SetString(limit, 10)
	if !ok || !valid || next.Cmp(upper) > 0 {
		p.check("序列范围异常", false, detail)
		return
	}
	floor := new(big.Int).Set(next)
	for _, value := range []string{highest.String, b.ReservedThrough} {
		if value == "" {
			continue
		}
		n, ok := new(big.Int).SetString(value, 10)
		if !ok {
			p.check("序列范围异常", false, detail)
			return
		}
		if n.Cmp(floor) >= 0 {
			floor.Add(n, big.NewInt(1))
		}
	}
	if floor.Cmp(upper) > 0 || len(strings.TrimPrefix(floor.String(), "-")) > precision {
		p.check("序列或主键剩余范围不足", false, detail+fmt.Sprintf(" · NUMBER(%d,0)", precision))
		return
	}
	safe := floor.Cmp(next) == 0
	p.check("序列下一号高于主键和预留号段", safe, detail)
	gap := new(big.Int).Sub(floor, next)
	if !safe && gap.Cmp(big.NewInt(4096)) <= 0 && b.ReservedThrough == "" {
		// This is review text only. No NEXTVAL is read by the checker.
		// Recheck the exact boundary to avoid consuming values on a stale plan.
		seq := quoteTargetIdentifier(owner, `"`) + "." + quoteTargetIdentifier(name, `"`)
		p.Checks[len(p.Checks)-1].SQL = fmt.Sprintf(`-- DBA review only. Isolate all writers first. NEXTVAL is irreversible.
DECLARE n NUMBER;
BEGIN
  SELECT LAST_NUMBER INTO n FROM ALL_SEQUENCES
    WHERE SEQUENCE_OWNER='%s' AND SEQUENCE_NAME='%s'
    AND CACHE_SIZE=0 AND CYCLE_FLAG='N' AND INCREMENT_BY=1;
  IF n <> %s THEN RAISE_APPLICATION_ERROR(-20001, 'Sequence changed'); END IF;
  FOR i IN 1..%s LOOP SELECT %s.NEXTVAL INTO n FROM SYS.DUAL; END LOOP;
END;
/
-- Recheck the sequence and all writers before opening traffic.`, owner, name, last, gap.String(), seq)
	}
}

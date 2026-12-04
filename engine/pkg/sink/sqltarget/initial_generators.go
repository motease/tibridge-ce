// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package sqltarget

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/externalsource/initialddl"
)

// PrepareInitialGenerators verifies native allocators and completes Oracle's
// multi-statement definition after a restart. Names are the physical catalog
// names, including explicit mixed-case mappings.
func PrepareInitialGenerators(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, attrs initialddl.Attributes) error {
	for _, c := range t.Columns {
		a := attrs.Columns[c.Name]
		if a.Generator == nil {
			continue
		}
		g := *a.Generator
		if g.Start == "" {
			g.Start = "1"
			if strings.HasPrefix(g.Increment, "-") {
				g.Start = "-1"
			}
		}
		var err error
		switch d.Name() {
		case "Oracle":
			err = prepareOracleGenerator(ctx, d, db, t, c.Name, g, attrs)
		case "PostgreSQL", "SQL Server":
			if !c.Identity && !(d.Name() == "PostgreSQL" && c.HasDefault) {
				return fmt.Errorf("target %s.%s column %s is missing its identity declaration", t.Schema, t.Name, c.Name)
			}
			err = verifyNativeGenerator(ctx, d, db, t, c.Name, g, c.Identity)
		default:
			err = fmt.Errorf("unsupported generator on %s", d.Name())
		}
		if err != nil {
			return fmt.Errorf("target %s.%s column %s generator: %w", t.Schema, t.Name, c.Name, err)
		}
	}
	return nil
}

func verifyNativeGenerator(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, col string, g initialddl.Generator, identity bool) error {
	var start, increment, minVal, maxVal string
	var cycle bool
	if d.Name() == "SQL Server" {
		err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(50),c.seed_value),CONVERT(varchar(50),c.increment_value) FROM sys.identity_columns c JOIN sys.tables t ON t.object_id=c.object_id JOIN sys.schemas s ON s.schema_id=t.schema_id WHERE s.name=@p1 AND t.name=@p2 AND c.name=@p3`, t.Schema, t.Name, col).Scan(&start, &increment)
		if err != nil {
			return err
		}
	} else {
		tbl := d.QuoteIdent(t.Schema) + "." + d.QuoteIdent(t.Name)
		query := `SELECT seqstart::text,seqincrement::text,seqcycle,seqmin::text,seqmax::text FROM pg_sequence WHERE seqrelid=pg_get_serial_sequence($1,$2)::regclass`
		if !identity {
			// Ownership alone does not prove this column still uses its serial sequence.
			query += ` AND EXISTS (SELECT 1 FROM pg_attribute a JOIN pg_attrdef v ON v.adrelid=a.attrelid AND v.adnum=a.attnum WHERE a.attrelid=$1::regclass AND a.attname=$2 AND pg_get_expr(v.adbin,v.adrelid)=format('nextval(%L::regclass)',seqrelid::regclass::text))`
		}
		err := db.QueryRowContext(ctx, query, tbl, col).Scan(&start, &increment, &cycle, &minVal, &maxVal)
		if err != nil {
			return err
		}
	}
	if start != g.Start || increment != g.Increment || cycle != g.Cycle || g.Min != "" && g.Min != minVal || g.Max != "" && g.Max != maxVal {
		return fmt.Errorf("existing identity definition differs (start %s, increment %s, cycle %t, bounds %s..%s)", start, increment, cycle, minVal, maxVal)
	}
	return alignNativeAllocator(ctx, d, db, t, col, g)
}

func oracleAllocatorNames(t *TargetTable, col string) (string, string) {
	digest := sha256.Sum256([]byte(t.Schema + "\x00" + t.Name + "\x00" + col))
	suffix := fmt.Sprintf("%x", digest[:10])
	return "TBC_S_" + suffix, "TBC_T_" + suffix
}

func prepareOracleGenerator(ctx context.Context, d Dialect, db *sql.DB, t *TargetTable, col string, g initialddl.Generator, attrs initialddl.Attributes) error {
	seqName, trigName := oracleAllocatorNames(t, col)
	quote := d.QuoteIdent
	seq := quote(t.Schema) + "." + quote(seqName)
	tbl := quote(t.Schema) + "." + quote(t.Name)
	trig := quote(t.Schema) + "." + quote(trigName)
	// Oracle DDL commits implicitly. After each create (including a
	// concurrent creator), verify the actual dictionary object.
	verifySeq := func() error {
		var step, minVal, maxVal, cycle string
		var cache int
		err := db.QueryRowContext(ctx, "SELECT INCREMENT_BY,MIN_VALUE,MAX_VALUE,CYCLE_FLAG,CACHE_SIZE FROM ALL_SEQUENCES WHERE SEQUENCE_OWNER=:1 AND SEQUENCE_NAME=:2", t.Schema, seqName).Scan(&step, &minVal, &maxVal, &cycle, &cache)
		if err != nil {
			return err
		}
		if step != g.Increment || (cycle == "Y") != g.Cycle || cache != 0 || g.Min != "" && minVal != g.Min || g.Max != "" && maxVal != g.Max {
			return fmt.Errorf("sequence %s exists with different options", seq)
		}
		return nil
	}
	start := g.Start
	if g.Next != "" {
		start = g.Next
	}
	if !g.Cycle {
		agg := "MAX"
		if strings.HasPrefix(g.Increment, "-") {
			agg = "MIN"
		}
		var extreme sql.NullString
		if err := db.QueryRowContext(ctx, "SELECT "+agg+"("+quote(col)+") FROM "+tbl).Scan(&extreme); err != nil {
			return err
		}
		floor, err := allocationFloor(start, g.Increment, extreme)
		if err != nil {
			return err
		}
		start = floor
	}
	if err := verifySeq(); errors.Is(err, sql.ErrNoRows) {
		opts := " START WITH " + start + " INCREMENT BY " + g.Increment + " NOCACHE"
		if g.Min != "" {
			opts += " MINVALUE " + g.Min
		}
		if g.Max != "" {
			opts += " MAXVALUE " + g.Max
		}
		if g.Cycle {
			opts += " CYCLE"
		}
		if err := createAndVerify(ctx, db, "CREATE SEQUENCE "+seq+opts, verifySeq); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	// Check for other sequence-dependent INSERT triggers before adding one.
	var others int
	args := []any{t.Schema, t.Name, t.Schema}
	var allowed []string
	for _, column := range t.Columns {
		if attrs.Columns[column.Name].Generator == nil {
			continue
		}
		_, n := oracleAllocatorNames(t, column.Name)
		args = append(args, n)
		allowed = append(allowed, ":"+strconv.Itoa(len(args)))
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ALL_TRIGGERS g WHERE g.TABLE_OWNER=:1 AND g.TABLE_NAME=:2 AND g.STATUS='ENABLED' AND g.TRIGGERING_EVENT LIKE '%INSERT%' AND (g.OWNER<>:3 OR g.TRIGGER_NAME NOT IN (`+strings.Join(allowed, ",")+`)) AND EXISTS (SELECT 1 FROM ALL_DEPENDENCIES d WHERE d.OWNER=g.OWNER AND d.NAME=g.TRIGGER_NAME AND d.TYPE='TRIGGER' AND d.REFERENCED_TYPE='SEQUENCE')`, args...).Scan(&others); err != nil {
		return err
	}
	if others != 0 {
		return fmt.Errorf("table %s already has another sequence-dependent insert trigger", tbl)
	}
	body := "BEGIN IF :NEW." + quote(col) + " IS NULL THEN SELECT " + seq + ".NEXTVAL INTO :NEW." + quote(col) + " FROM SYS.DUAL; END IF; END;"
	verifyTrigger := func() error {
		var owner, table, kind, event, status, valid, actual string
		err := db.QueryRowContext(ctx, `SELECT g.TABLE_OWNER,g.TABLE_NAME,g.TRIGGER_TYPE,g.TRIGGERING_EVENT,g.STATUS,o.STATUS,g.TRIGGER_BODY FROM ALL_TRIGGERS g JOIN ALL_OBJECTS o ON o.OWNER=g.OWNER AND o.OBJECT_NAME=g.TRIGGER_NAME AND o.OBJECT_TYPE='TRIGGER' WHERE g.OWNER=:1 AND g.TRIGGER_NAME=:2`, t.Schema, trigName).Scan(&owner, &table, &kind, &event, &status, &valid, &actual)
		if err != nil {
			return err
		}
		if owner != t.Schema || table != t.Name || kind != "BEFORE EACH ROW" || event != "INSERT" || status != "ENABLED" || valid != "VALID" || strings.TrimSpace(actual) != body {
			return fmt.Errorf("trigger %s is invalid or has a different definition", trig)
		}
		return nil
	}
	if err := verifyTrigger(); errors.Is(err, sql.ErrNoRows) {
		if err := createAndVerify(ctx, db, "CREATE TRIGGER "+trig+" BEFORE INSERT ON "+tbl+" FOR EACH ROW "+body, verifyTrigger); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if g.Cycle {
		return nil
	}
	// Oracle 11g has no RESTART WITH. Keep the declared increment constant:
	// a cancelled batch merely consumes values and the next run resumes at
	// the dictionary position. Initial CREATE starts directly at the floor.
	floor, _ := new(big.Int).SetString(start, 10)
	stride, ok := new(big.Int).SetString(g.Increment, 10)
	if !ok || stride.Sign() == 0 || floor == nil {
		return fmt.Errorf("invalid Oracle sequence allocation bounds")
	}
	for {
		var last string
		if err := db.QueryRowContext(ctx, "SELECT LAST_NUMBER FROM ALL_SEQUENCES WHERE SEQUENCE_OWNER=:1 AND SEQUENCE_NAME=:2", t.Schema, seqName).Scan(&last); err != nil {
			return err
		}
		pos, ok := new(big.Int).SetString(last, 10)
		if !ok {
			return fmt.Errorf("invalid Oracle sequence boundary %q", last)
		}
		gap := new(big.Int).Sub(floor, pos)
		if gap.Sign()*stride.Sign() <= 0 {
			return nil
		}
		gap.Abs(gap)
		step := new(big.Int).Abs(stride)
		// Round up to the next whole allocation.
		gap.Add(gap, new(big.Int).Sub(step, big.NewInt(1)))
		count := gap.Quo(gap, step)
		batch := int64(4096)
		if count.Cmp(big.NewInt(batch)) < 0 {
			batch = count.Int64()
		}
		if _, err := db.ExecContext(ctx, "DECLARE n NUMBER; BEGIN FOR i IN 1..:1 LOOP SELECT "+seq+".NEXTVAL INTO n FROM SYS.DUAL; END LOOP; END;", batch); err != nil {
			return err
		}
	}
}

func createAndVerify(ctx context.Context, db *sql.DB, stmt string, verify func() error) error {
	_, execution := db.ExecContext(ctx, stmt)
	if err := verify(); err != nil {
		if execution != nil {
			return execution
		}
		return err
	}
	return nil
}

// compareAllocation orders exact allocator values along their direction.
func compareAllocation(a, b, step string) (int, error) {
	x, ok := new(big.Int).SetString(a, 10)
	y, okY := new(big.Int).SetString(b, 10)
	inc, okStep := new(big.Int).SetString(step, 10)
	if !ok || !okY || !okStep || inc.Sign() == 0 {
		return 0, fmt.Errorf("invalid allocation values %q, %q, %q", a, b, step)
	}
	return x.Cmp(y) * inc.Sign(), nil
}

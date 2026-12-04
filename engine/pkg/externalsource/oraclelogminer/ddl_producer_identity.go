// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"unicode"

	"github.com/pingcap/ticdc/pkg/errors"
)

type ddlProducerObject struct {
	Name, Kind          string
	ID, DataID, Version uint64
}

// This pins current metadata and original physical identities. It does not
// prove absence of a disable/restore interval: public capture must also reject
// control mutations in native redo before accepting each catalog fence.
type ddlProducerIdentity struct {
	Version                                  int
	Database, Resetlogs, Owner, StartSCN     uint64
	Charset, NCharset, Configuration, Layout string
	Objects                                  []ddlProducerObject
	AuditSegments                            []ddlAuditSegment  `json:",omitempty"`
	ECol                                     *ddlProducerObject `json:",omitempty"`
}

func ddlIdentityDigest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

func (p ddlCatalogProducer) identityConfiguration() (string, error) {
	statements, err := p.statements()
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(statements)
	if err != nil {
		return "", errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle DDL producer configuration")
	}
	return ddlIdentityDigest(data), nil
}

func (id ddlProducerIdentity) validate(p ddlCatalogProducer) error {
	config, err := p.identityConfiguration()
	if err != nil {
		return err
	}
	if id.Version != 1 || id.Database == 0 || id.Resetlogs == 0 || id.Owner == 0 || id.StartSCN == 0 || id.Configuration != config || (id.Charset != "AL32UTF8" && id.Charset != "ZHS16GBK") || id.NCharset != "AL16UTF16" || len(id.Objects) != 7 {
		return errSchema("Oracle DDL producer requires its original database and control identity")
	}
	digest, err := hex.DecodeString(id.Layout)
	if err != nil || len(digest) != sha256.Size {
		return errSchema("Oracle DDL producer layout digest is invalid")
	}
	table, sequence, trigger := p.names()
	expected := []ddlProducerObject{{Name: p.gateName(), Kind: "TABLE"}, {Name: table, Kind: "TABLE"}, {Name: sequence, Kind: "SEQUENCE"}, {Name: p.longReaderName(), Kind: "FUNCTION"}, {Name: trigger, Kind: "TRIGGER"}}
	seen := map[uint64]bool{}
	for i, obj := range id.Objects {
		if obj.ID == 0 || seen[obj.ID] || (obj.Kind == "TABLE" && obj.DataID == 0) || i < 5 && (obj.Name != expected[i].Name || obj.Kind != expected[i].Kind) || i >= 5 && (obj.Kind != "INDEX" || !strings.HasPrefix(obj.Name, p.Owner+".")) {
			return errSchema("Oracle DDL producer control identities are incomplete or duplicated")
		}
		seen[obj.ID] = true
	}
	if err := id.validateAuditSegments(p); err != nil {
		return err
	}
	return id.validateECol(p)
}

// captureIdentity is only for a freshly installed producer, before any capture
// state exists. Restart callers must load the original pin and use verifyIdentity.
func (p ddlCatalogProducer) captureIdentity(ctx context.Context, conn *sql.Conn) (ddlProducerIdentity, error) {
	var id ddlProducerIdentity
	config, err := p.identityConfiguration()
	if err != nil {
		return id, err
	}
	id.Version, id.Configuration = 1, config
	var role, mode, logMode string
	if err := conn.QueryRowContext(ctx, "SELECT DBID,RESETLOGS_CHANGE#,DATABASE_ROLE,OPEN_MODE,LOG_MODE FROM V$DATABASE").Scan(&id.Database, &id.Resetlogs, &role, &mode, &logMode); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL producer database identity")
	}
	if role != "PRIMARY" || mode != "READ WRITE" || logMode != "ARCHIVELOG" {
		return id, errUnsupported("Oracle native DDL producer requires an archive-log read-write primary")
	}
	if err := conn.QueryRowContext(ctx, "SELECT USER_ID FROM DBA_USERS WHERE USERNAME=:1", p.Owner).Scan(&id.Owner); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control owner identity")
	}
	var grants int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_SYS_PRIVS WHERE GRANTEE=:1 AND PRIVILEGE='SELECT ANY DICTIONARY'", p.Owner).Scan(&grants); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "verify Oracle DDL direct dictionary privilege")
	}
	if grants != 1 {
		return id, errSchema("Oracle DDL producer lost its direct dictionary privilege")
	}
	for _, item := range []struct {
		name string
		dest *string
	}{{"NLS_CHARACTERSET", &id.Charset}, {"NLS_NCHAR_CHARACTERSET", &id.NCharset}} {
		if err := conn.QueryRowContext(ctx, "SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER=:1", item.name).Scan(item.dest); err != nil {
			return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL producer character set")
		}
	}
	table, sequence, trigger := p.names()
	for _, item := range []struct{ name, kind string }{{p.gateName(), "TABLE"}, {table, "TABLE"}, {sequence, "SEQUENCE"}, {p.longReaderName(), "FUNCTION"}, {trigger, "TRIGGER"}} {
		object, err := p.readIdentityObject(ctx, conn, item.name, item.kind)
		if err != nil {
			return id, err
		}
		id.Objects = append(id.Objects, object)
	}
	statements, _ := p.statements()
	for _, item := range []struct{ name, kind, definition string }{{p.longReaderName(), "FUNCTION", p.longReaderStatement()}, {trigger, "TRIGGER", statements[len(statements)-1]}} {
		if err := p.verifyDefinition(ctx, conn, item.name, item.kind, item.definition); err != nil {
			return id, err
		}
	}
	var enabled, triggerType, event, base, action string
	if err := conn.QueryRowContext(ctx, "SELECT STATUS,TRIGGER_TYPE,TRIGGERING_EVENT,BASE_OBJECT_TYPE,ACTION_TYPE FROM DBA_TRIGGERS WHERE OWNER=:1 AND TRIGGER_NAME=:2", p.Owner, strings.Split(trigger, ".")[1]).Scan(&enabled, &triggerType, &event, &base, &action); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL trigger wiring")
	}
	if strings.TrimSpace(enabled) != "ENABLED" || strings.TrimSpace(triggerType) != "BEFORE EVENT" || strings.TrimSpace(event) != "DDL" || strings.TrimSpace(base) != "DATABASE" || strings.TrimSpace(action) != "PL/SQL" {
		return id, errSchema(fmt.Sprintf("Oracle DDL producer trigger is disabled or has different event wiring: status=%q type=%q event=%q base=%q action=%q", enabled, triggerType, event, base, action))
	}
	var validSequence int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM DBA_SEQUENCES WHERE SEQUENCE_OWNER=:1 AND SEQUENCE_NAME=:2 AND MIN_VALUE=1 AND MAX_VALUE=9999999999999999999999999999 AND INCREMENT_BY=1 AND CYCLE_FLAG='N' AND ORDER_FLAG='N' AND CACHE_SIZE=0 AND LAST_NUMBER>=1", p.Owner, strings.Split(sequence, ".")[1]).Scan(&validSequence); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL sequence attributes")
	}
	if validSequence != 1 {
		return id, errSchema("Oracle DDL producer sequence attributes changed")
	}
	layouts := []string{}
	for i, name := range []string{p.gateName(), table} {
		layout, index, err := p.readControlLayout(ctx, conn, name, i == 1, id.Charset)
		if err != nil {
			return id, err
		}
		layouts = append(layouts, layout)
		id.Objects = append(id.Objects, index)
	}
	id.Layout = ddlIdentityDigest([]byte(strings.Join(layouts, "\n")))
	id.AuditSegments, err = p.readAuditSegments(ctx, conn)
	if err != nil {
		return id, err
	}
	id.ECol, err = p.readEColIdentity(ctx, conn)
	if err != nil {
		return id, err
	}
	if err := conn.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&id.StartSCN); err != nil {
		return id, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL identity boundary")
	}
	if err := id.validate(p); err != nil {
		return id, err
	}
	return id, nil
}

func (p ddlCatalogProducer) verifyIdentity(ctx context.Context, conn *sql.Conn, expected ddlProducerIdentity) error {
	if err := expected.validate(p); err != nil {
		return err
	}
	current, err := p.captureIdentity(ctx, conn)
	if err != nil {
		return err
	}
	if current.StartSCN < expected.StartSCN {
		return errSchema("Oracle DDL producer identity boundary moved backwards")
	}
	current.StartSCN = expected.StartSCN
	if !reflect.DeepEqual(current, expected) {
		return errSchema("Oracle DDL producer physical identity or control layout changed")
	}
	return nil
}

func (p ddlCatalogProducer) readIdentityObject(ctx context.Context, conn *sql.Conn, name, kind string) (ddlProducerObject, error) {
	out := ddlProducerObject{Name: name, Kind: kind}
	var status string
	err := conn.QueryRowContext(ctx, `SELECT O.OBJECT_ID,NVL(O.DATA_OBJECT_ID,0),NVL(X.SPARE2,0),O.STATUS
 FROM DBA_OBJECTS O JOIN SYS.OBJ$ X ON X.OBJ#=O.OBJECT_ID
 WHERE O.OWNER=:1 AND O.OBJECT_NAME=:2 AND O.OBJECT_TYPE=:3 AND O.SUBOBJECT_NAME IS NULL`, p.Owner, strings.Split(name, ".")[1], kind).Scan(&out.ID, &out.DataID, &out.Version, &status)
	if err != nil {
		return out, errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL control object identity")
	}
	if status != "VALID" {
		return out, errSchema("Oracle DDL control object is invalid")
	}
	return out, nil
}

func ddlDefinitionHeader(header, owner string) string {
	header = strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(header)), "CREATE ")
	header = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || r == '"' {
			return -1
		}
		return r
	}, header)
	return strings.Replace(header, owner+".", "", 1)
}

func (p ddlCatalogProducer) verifyDefinition(ctx context.Context, conn *sql.Conn, name, kind, expected string) error {
	rows, err := conn.QueryContext(ctx, "SELECT LINE,TEXT FROM DBA_SOURCE WHERE OWNER=:1 AND NAME=:2 AND TYPE=:3 ORDER BY LINE", p.Owner, strings.Split(name, ".")[1], kind)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL stored definition")
	}
	defer rows.Close()
	var source strings.Builder
	line := 0
	for rows.Next() {
		var ordinal int
		var text string
		if err := rows.Scan(&ordinal, &text); err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode Oracle DDL stored definition")
		}
		line++
		if ordinal != line || len(text) > len(expected)+512-source.Len() {
			return errSchema("Oracle DDL stored definition is incomplete or exceeds its expected size")
		}
		source.WriteString(text)
	}
	if err := rows.Err(); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read Oracle DDL stored definition lines")
	}
	actualParts, wantParts := strings.SplitN(strings.TrimRight(source.String(), "\r\n"), "\n", 2), strings.SplitN(expected, "\n", 2)
	if line == 0 || len(actualParts) != 2 || len(wantParts) != 2 || ddlDefinitionHeader(actualParts[0], p.Owner) != ddlDefinitionHeader(wantParts[0], p.Owner) || actualParts[1] != strings.TrimRight(wantParts[1], "\r\n") {
		return errSchema("Oracle DDL stored definition differs from the configured producer")
	}
	return nil
}

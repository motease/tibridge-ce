// Copyright 2026 TenSafe, Inc.
// Licensed under Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pingcap/ticdc/pkg/errors"
)

// DDLCatalog is frozen inside the source DDL transaction, never reconstructed
// from today's catalog when replaying older WAL. Native OIDs and attribute
// numbers distinguish renames from drop/create at the same name.
type DDLCatalog struct {
	Namespaces []DDLNamespace
	Tables     []DDLTable
}

type DDLNamespace struct {
	Name string
	OID  uint32
}
type DDLColumn struct {
	Column
	Number     int16
	Collation  string
	Default    string
	Generated  string
	Identity   string
	HasMissing bool
	Missing    json.RawMessage `json:",omitempty"`
}
type DDLIndex struct {
	OID                                 uint32
	Name                                string
	Primary, Unique, Valid, Ready, Live bool
	Method                              string
	Keys                                []int16
	KeyCount                            int
	Options                             []int16
	Predicate, Expressions              string
	Collations                          []string
	OperatorClasses                     []string
	DefaultOperators                    []bool
}
type DDLConstraint struct {
	OID        uint32
	Kind       string
	Deferred   bool
	Definition string
}
type DDLTable struct {
	Table
	Kind, Persistence, Identity string
	Partition, RLS, ForcedRLS   bool
	Inherits                    int
	Triggers, Rules             int
	Columns                     []DDLColumn
	Indexes                     []DDLIndex
	Constraints                 []DDLConstraint
}
type DDLMessage struct {
	Version      int
	Binding, Tag string
	Catalog      DDLCatalog
	Rewrite      bool `json:",omitempty"`
}

// DDLProducer owns a NEW control schema and three database event triggers. Its
// immutable definition is regenerated and verified on reconnect. Installation
// never replaces or adopts existing objects. New ordinary business tables get
// REPLICA IDENTITY FULL in their CREATE transaction, before any DML can commit.
// DDL transactions must use READ COMMITTED; all DDL is serialized by a native
// transaction advisory lock so one complete namespace snapshot cannot be stale
// relative to another committed DDL transaction.
type DDLProducer struct {
	Control    string
	Namespaces []string
	Binding    string
	MaxBytes   int
}

var ddlIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

func (p DDLProducer) validate() error {
	if !ddlIdentifier.MatchString(p.Control) || strings.HasPrefix(strings.ToLower(p.Control), "pg_") || len(p.Binding) != 64 || p.MaxBytes < 1024 || len(p.Namespaces) == 0 || len(p.Namespaces) > 64 {
		return errUnsupported("PostgreSQL DDL producer requires a new control schema, SHA256 binding, namespaces and bounded messages")
	}
	if _, err := hex.DecodeString(p.Binding); err != nil {
		return errUnsupported("invalid PostgreSQL DDL producer binding")
	}
	seen := map[string]bool{}
	for _, ns := range p.Namespaces {
		if !ddlIdentifier.MatchString(ns) || strings.HasPrefix(strings.ToLower(ns), "pg_") || ns == "information_schema" || ns == p.Control || seen[ns] {
			return errUnsupported("invalid or duplicate PostgreSQL DDL namespace")
		}
		seen[ns] = true
	}
	return nil
}

func (p DDLProducer) Prefix() string {
	sum := sha256.Sum256([]byte(p.Control + ":" + p.Binding))
	return "ticdc.ddl." + hex.EncodeToString(sum[:])
}
func (p DDLProducer) triggerName(event string) string {
	sum := sha256.Sum256([]byte(p.Control + ":" + p.Binding))
	return "ticdc_ddl_" + hex.EncodeToString(sum[:12]) + "_" + event
}
func ddlLiteral(s string) string {
	return "E'" + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), "'", "''") + "'"
}
func ddlQualified(schema, name string) string { return pgx.Identifier{schema, name}.Sanitize() }

func (p DDLProducer) definitions() (string, string, string, string) {
	names := append([]string(nil), p.Namespaces...)
	sort.Strings(names)
	values := make([]string, len(names))
	for i, n := range names {
		values[i] = ddlLiteral(n)
	}
	scope := "ARRAY[" + strings.Join(values, ",") + "]::text[]"
	// All OIDs are explicitly bigint: jsonb_build_object emits bare OID values
	// as strings, which would otherwise lose the wire contract with Go uint32.
	catalog := `SELECT jsonb_build_object(
 'Namespaces',COALESCE((SELECT jsonb_agg(jsonb_build_object('Name',n.nspname,'OID',n.oid::bigint) ORDER BY n.nspname) FROM pg_namespace n WHERE n.nspname=ANY(` + scope + `)),'[]'::jsonb),
 'Tables',COALESCE((SELECT jsonb_agg(jsonb_build_object(
 'Schema',n.nspname,'Name',c.relname,'OID',c.oid::bigint,'Kind',c.relkind::text,'Persistence',c.relpersistence::text,'Identity',c.relreplident::text,
 'Partition',c.relispartition,'RLS',c.relrowsecurity,'ForcedRLS',c.relforcerowsecurity,
 'Inherits',(SELECT count(*) FROM pg_inherits h WHERE h.inhrelid=c.oid OR h.inhparent=c.oid),
 'Triggers',(SELECT count(*) FROM pg_trigger g WHERE g.tgrelid=c.oid AND NOT g.tgisinternal AND g.tgenabled<>'D'),
 'Rules',(SELECT count(*) FROM pg_rewrite r WHERE r.ev_class=c.oid),
 'Columns',COALESCE((SELECT jsonb_agg(jsonb_build_object(
  'Name',a.attname,'OID',a.atttypid::bigint,'Mod',a.atttypmod,'Type',format_type(a.atttypid,a.atttypmod),
  'Kind',ascii(t.typtype::text),'Category',ascii(t.typcategory::text),'Nullable',NOT a.attnotnull,'Number',a.attnum,
  'HasMissing',a.atthasmissing,'Missing',to_jsonb(a.attmissingval),'Collation',COALESCE(coll.collname,''),'Default',COALESCE(pg_get_expr(d.adbin,d.adrelid),''),'Generated',a.attgenerated::text,'Identity',a.attidentity::text)
 ORDER BY a.attnum) FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
 LEFT JOIN pg_collation coll ON coll.oid=a.attcollation LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),'[]'::jsonb),
 'Indexes',COALESCE((SELECT jsonb_agg(jsonb_build_object('OID',i.indexrelid::bigint,'Name',ic.relname,
 'Primary',i.indisprimary,'Unique',i.indisunique,'Valid',i.indisvalid,'Ready',i.indisready,'Live',i.indislive,
 'Method',am.amname,'Keys',to_jsonb(i.indkey::smallint[]),'KeyCount',i.indnkeyatts,'Options',to_jsonb(i.indoption::smallint[]),
 'Predicate',COALESCE(pg_get_expr(i.indpred,i.indrelid),''),'Expressions',COALESCE(pg_get_expr(i.indexprs,i.indrelid),''),
 'Collations',to_jsonb(ARRAY(SELECT COALESCE(coll.collname,'') FROM unnest(i.indcollation::oid[]) WITH ORDINALITY v(oid,ord) LEFT JOIN pg_collation coll ON coll.oid=v.oid ORDER BY v.ord)),
 'OperatorClasses',to_jsonb(ARRAY(SELECT ns.nspname||'.'||op.opcname FROM unnest(i.indclass::oid[]) WITH ORDINALITY v(oid,ord) JOIN pg_opclass op ON op.oid=v.oid JOIN pg_namespace ns ON ns.oid=op.opcnamespace ORDER BY v.ord)),
 'DefaultOperators',to_jsonb(ARRAY(SELECT op.opcdefault FROM unnest(i.indclass::oid[]) WITH ORDINALITY v(oid,ord) JOIN pg_opclass op ON op.oid=v.oid ORDER BY v.ord))) ORDER BY i.indexrelid)
 FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid JOIN pg_am am ON am.oid=ic.relam WHERE i.indrelid=c.oid),'[]'::jsonb),
 'Constraints',COALESCE((SELECT jsonb_agg(jsonb_build_object('OID',k.oid::bigint,'Kind',k.contype::text,'Deferred',k.condeferrable,
 'Definition',pg_get_constraintdef(k.oid,true)) ORDER BY k.oid) FROM pg_constraint k WHERE k.conrelid=c.oid OR k.confrelid=c.oid),'[]'::jsonb)
 ) ORDER BY c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=ANY(` + scope + `) AND c.relkind NOT IN ('i','I','t')),'[]'::jsonb))`
	// A start trigger precedes object locks. The same lock is available to the
	// bootstrap caller to establish one event-producer/catalog/slot generation.
	start := `BEGIN PERFORM pg_advisory_xact_lock(hashtextextended(` + ddlLiteral(p.Prefix()) + `,0)); END`
	emit := `DECLARE frozen jsonb; previous jsonb; payload text; obj record; nested boolean; rewritten boolean;
 BEGIN
 IF current_setting('transaction_isolation')<>'read committed' THEN
  RAISE EXCEPTION 'ordered PostgreSQL DDL capture requires READ COMMITTED';
 END IF;
 SELECT nesting INTO STRICT nested FROM ` + ddlQualified(p.Control, "state") + ` WHERE binding=` + ddlLiteral(p.Binding) + `;
 IF nested THEN RETURN; END IF;
 IF TG_TAG='CREATE TABLE' THEN
  UPDATE ` + ddlQualified(p.Control, "state") + ` SET nesting=true WHERE binding=` + ddlLiteral(p.Binding) + `;
  FOR obj IN SELECT c.oid,n.nspname,c.relname FROM pg_event_trigger_ddl_commands() d
   JOIN pg_class c ON d.classid='pg_class'::regclass AND c.oid=d.objid JOIN pg_namespace n ON n.oid=c.relnamespace
   WHERE n.nspname=ANY(` + scope + `) AND c.relkind='r' AND c.relreplident<>'f'
  LOOP EXECUTE format('ALTER TABLE %I.%I REPLICA IDENTITY FULL',obj.nspname,obj.relname); END LOOP;
  UPDATE ` + ddlQualified(p.Control, "state") + ` SET nesting=false WHERE binding=` + ddlLiteral(p.Binding) + `;
 END IF;
 SELECT ` + ddlQualified(p.Control, "catalog") + `() INTO frozen;
 SELECT catalog,rewrite INTO STRICT previous,rewritten FROM ` + ddlQualified(p.Control, "state") + ` WHERE binding=` + ddlLiteral(p.Binding) + ` FOR UPDATE;
 IF frozen=previous AND NOT rewritten THEN RETURN; END IF;
 payload:=jsonb_build_object('Version',1,'Binding',` + ddlLiteral(p.Binding) + `,'Tag',TG_TAG,'Catalog',frozen,'Rewrite',rewritten)::text;
 IF octet_length(payload)>` + fmt.Sprint(p.MaxBytes) + ` THEN RAISE EXCEPTION 'ordered PostgreSQL DDL catalog exceeds message byte budget'; END IF;
 PERFORM pg_logical_emit_message(true,` + ddlLiteral(p.Prefix()) + `,payload);
 UPDATE ` + ddlQualified(p.Control, "state") + ` SET catalog=frozen,rewrite=false WHERE binding=` + ddlLiteral(p.Binding) + `;
 END`
	rewrite := `BEGIN
 IF EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=pg_event_trigger_table_rewrite_oid() AND n.nspname=ANY(` + scope + `)) THEN
  UPDATE ` + ddlQualified(p.Control, "state") + ` SET rewrite=true WHERE binding=` + ddlLiteral(p.Binding) + `;
 END IF; END`
	return catalog, start, emit, rewrite
}

// DDLProducerIdentity belongs in immutable capture bootstrap state. Checking
// definitions alone cannot distinguish a dropped and recreated producer.
type DDLProducerIdentity struct {
	Namespace, Owner, State, Catalog, Lock, Emit, StartTrigger, EndTrigger, Rewrite, RewriteTrigger uint32
}
type DDLProducerBootstrap struct {
	Catalog  DDLCatalog
	Identity DDLProducerIdentity
}

func (p DDLProducer) identity(ctx context.Context, tx pgx.Tx) (DDLProducerIdentity, error) {
	var identity DDLProducerIdentity
	err := tx.QueryRow(ctx, `SELECT n.oid,n.nspowner,c.oid,cat.oid,lock.oid,emit.oid,s.oid,e.oid,rw.oid,rwt.oid
 FROM pg_namespace n
 JOIN pg_class c ON c.relnamespace=n.oid AND c.relname='state' AND c.relkind='r' AND c.relpersistence='p' AND c.relowner=n.nspowner AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
 JOIN pg_proc cat ON cat.pronamespace=n.oid AND cat.proname='catalog' AND cat.pronargs=0
 JOIN pg_proc lock ON lock.pronamespace=n.oid AND lock.proname='lock_ddl' AND lock.pronargs=0
 JOIN pg_proc emit ON emit.pronamespace=n.oid AND emit.proname='emit_ddl' AND emit.pronargs=0
 JOIN pg_proc rw ON rw.pronamespace=n.oid AND rw.proname='record_rewrite' AND rw.pronargs=0
 JOIN pg_event_trigger rwt ON rwt.evtname=$4 AND rwt.evtfoid=rw.oid
 JOIN pg_event_trigger s ON s.evtname=$2 AND s.evtfoid=lock.oid
 JOIN pg_event_trigger e ON e.evtname=$3 AND e.evtfoid=emit.oid
 WHERE n.nspname=$1 AND NOT EXISTS(SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)`, p.Control, p.triggerName("start"), p.triggerName("end"), p.triggerName("rewrite")).Scan(
		&identity.Namespace, &identity.Owner, &identity.State, &identity.Catalog, &identity.Lock, &identity.Emit, &identity.StartTrigger, &identity.EndTrigger, &identity.Rewrite, &identity.RewriteTrigger)
	if err != nil {
		return DDLProducerIdentity{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "read PostgreSQL DDL producer object identities")
	}
	return identity, nil
}

// Install atomically installs only new owned objects. The caller must retain
// this configuration and use Verify before snapshot delivery and WAL streaming.
func (p DDLProducer) Install(ctx context.Context, conn *pgx.Conn) (DDLProducerBootstrap, error) {
	var bootstrap DDLProducerBootstrap
	if err := p.validate(); err != nil {
		return bootstrap, err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return bootstrap, errors.WrapError(errors.ErrExternalSourceFeed, err, "begin PostgreSQL DDL producer installation")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	query, start, emit, rewrite := p.definitions()
	qcontrol := pgx.Identifier{p.Control}.Sanitize()
	if _, err = tx.Exec(ctx, `CREATE SCHEMA `+qcontrol+`; REVOKE ALL ON SCHEMA `+qcontrol+` FROM PUBLIC;
 CREATE TABLE `+ddlQualified(p.Control, "state")+` (binding text PRIMARY KEY,catalog jsonb NOT NULL,nesting boolean NOT NULL DEFAULT false,rewrite boolean NOT NULL DEFAULT false);
 CREATE FUNCTION `+ddlQualified(p.Control, "catalog")+`() RETURNS jsonb LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS `+ddlLiteral(query)+`;
 CREATE FUNCTION `+ddlQualified(p.Control, "lock_ddl")+`() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS `+ddlLiteral(start)+`;
 CREATE FUNCTION `+ddlQualified(p.Control, "emit_ddl")+`() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS `+ddlLiteral(emit)+`;
 CREATE FUNCTION `+ddlQualified(p.Control, "record_rewrite")+`() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS `+ddlLiteral(rewrite)+`;
 REVOKE ALL ON ALL FUNCTIONS IN SCHEMA `+qcontrol+` FROM PUBLIC;
 INSERT INTO `+ddlQualified(p.Control, "state")+` (binding,catalog) SELECT `+ddlLiteral(p.Binding)+`,`+ddlQualified(p.Control, "catalog")+`();
 CREATE EVENT TRIGGER `+pgx.Identifier{p.triggerName("start")}.Sanitize()+` ON ddl_command_start EXECUTE FUNCTION `+ddlQualified(p.Control, "lock_ddl")+`();
 CREATE EVENT TRIGGER `+pgx.Identifier{p.triggerName("end")}.Sanitize()+` ON ddl_command_end EXECUTE FUNCTION `+ddlQualified(p.Control, "emit_ddl")+`();
 ALTER EVENT TRIGGER `+pgx.Identifier{p.triggerName("start")}.Sanitize()+` ENABLE ALWAYS;
 CREATE EVENT TRIGGER `+pgx.Identifier{p.triggerName("rewrite")}.Sanitize()+` ON table_rewrite EXECUTE FUNCTION `+ddlQualified(p.Control, "record_rewrite")+`();
 ALTER EVENT TRIGGER `+pgx.Identifier{p.triggerName("rewrite")}.Sanitize()+` ENABLE ALWAYS;
 ALTER EVENT TRIGGER `+pgx.Identifier{p.triggerName("end")}.Sanitize()+` ENABLE ALWAYS;`); err != nil {
		return bootstrap, errors.WrapError(errors.ErrExternalSourceFeed, err, "install dedicated PostgreSQL DDL producer")
	}
	var data []byte
	if err = tx.QueryRow(ctx, `SELECT catalog::text FROM `+ddlQualified(p.Control, "state")+` WHERE binding=$1`, p.Binding).Scan(&data); err != nil {
		return bootstrap, errors.WrapError(errors.ErrExternalSourceFeed, err, "read initial PostgreSQL DDL catalog")
	}
	if err = json.Unmarshal(data, &bootstrap.Catalog); err != nil {
		return bootstrap, errors.WrapError(errors.ErrExternalSourceFeed, err, "decode initial PostgreSQL DDL catalog")
	}
	if len(bootstrap.Catalog.Namespaces) != len(p.Namespaces) {
		return bootstrap, errUnsupported("PostgreSQL DDL namespaces must exist before installation")
	}
	bootstrap.Identity, err = p.identity(ctx, tx)
	if err != nil {
		return DDLProducerBootstrap{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return DDLProducerBootstrap{}, errors.WrapError(errors.ErrExternalSourceFeed, err, "commit PostgreSQL DDL producer installation")
	}
	return bootstrap, nil
}

// Verify checks the exact immutable function bodies, event wiring, always-on
// mode, owner and current frozen baseline. It never repairs or adopts objects.
func (p DDLProducer) Verify(ctx context.Context, conn *pgx.Conn, expected DDLProducerIdentity) error {
	if err := p.validate(); err != nil {
		return err
	}
	if expected.Namespace == 0 || expected.Owner == 0 || expected.State == 0 || expected.Catalog == 0 || expected.Lock == 0 || expected.Emit == 0 || expected.StartTrigger == 0 || expected.EndTrigger == 0 || expected.Rewrite == 0 || expected.RewriteTrigger == 0 {
		return errUnsupported("PostgreSQL DDL verification requires the original producer identity")
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "begin PostgreSQL DDL producer verification")
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", p.Prefix()); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "serialize PostgreSQL DDL producer verification")
	}
	query, start, emit, rewrite := p.definitions()
	for _, def := range []struct{ name, body, language, result string }{{"catalog", query, "sql", "jsonb"}, {"lock_ddl", start, "plpgsql", "event_trigger"}, {"emit_ddl", emit, "plpgsql", "event_trigger"}, {"record_rewrite", rewrite, "plpgsql", "event_trigger"}} {
		var ok bool
		err := tx.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(p.prosrc=$3 AND p.prosecdef AND p.proconfig=ARRAY['search_path=pg_catalog']::text[]
   AND l.lanname=$4 AND p.prorettype=$5::regtype AND p.prokind='f' AND p.pronargs=0 AND p.provolatile='v' AND p.proparallel='u' AND r.rolsuper AND p.proowner=n.nspowner)
   FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang JOIN pg_roles r ON r.oid=p.proowner
   WHERE n.nspname=$1 AND p.proname=$2`, p.Control, def.name, def.body, def.language, def.result).Scan(&ok)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "verify PostgreSQL DDL producer function")
		}
		if !ok {
			return errSchema("PostgreSQL DDL producer definition or owner changed")
		}
	}
	for _, event := range []struct{ suffix, event, function string }{{"start", "ddl_command_start", "lock_ddl"}, {"end", "ddl_command_end", "emit_ddl"}, {"rewrite", "table_rewrite", "record_rewrite"}} {
		var ok bool
		err := tx.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(e.evtevent=$2 AND e.evtenabled='A' AND e.evttags IS NULL AND e.evtowner=p.proowner)
   FROM pg_event_trigger e JOIN pg_proc p ON p.oid=e.evtfoid JOIN pg_namespace n ON n.oid=p.pronamespace
   WHERE e.evtname=$1 AND n.nspname=$3 AND p.proname=$4`, p.triggerName(event.suffix), event.event, p.Control, event.function).Scan(&ok)
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "verify PostgreSQL DDL event wiring")
		}
		if !ok {
			return errSchema("PostgreSQL DDL event trigger was disabled or rebound")
		}
	}
	var ok bool
	err = tx.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(binding=$1 AND NOT nesting AND NOT rewrite AND catalog=`+ddlQualified(p.Control, "catalog")+`()) FROM `+ddlQualified(p.Control, "state"), p.Binding).Scan(&ok)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "verify PostgreSQL DDL frozen baseline")
	}
	if !ok {
		return errSchema("PostgreSQL DDL producer baseline or binding changed")
	}
	identity, err := p.identity(ctx, tx)
	if err != nil {
		return err
	}
	if identity != expected {
		return errSchema("PostgreSQL DDL producer objects were replaced")
	}
	return nil
}

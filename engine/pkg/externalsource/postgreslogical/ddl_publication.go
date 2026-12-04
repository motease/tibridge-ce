// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/pingcap/ticdc/pkg/errors"
)

// VerifyDDLPublication requires schema membership, rather than today's expanded
// table list, so future CREATE TABLE commits remain in the same WAL stream.
// Namespace and origin identities must come from the immutable bootstrap.
// It is read-only and must be repeated with producer verification on reconnect.
func VerifyDDLPublication(ctx context.Context, conn *pgx.Conn, name string, namespaces []DDLNamespace, origin Table) error {
	if name == "" || len(namespaces) == 0 || origin.OID == 0 {
		return errUnsupported("PostgreSQL DDL publication requires pinned namespaces and origin relation")
	}
	want := make(map[uint32]string, len(namespaces))
	for _, ns := range namespaces {
		if ns.OID == 0 || ns.Name == "" || want[ns.OID] != "" || ns.Name == origin.Schema {
			return errUnsupported("invalid PostgreSQL DDL publication namespace binding")
		}
		for _, prior := range want {
			if prior == ns.Name {
				return errUnsupported("duplicate PostgreSQL DDL publication namespace")
			}
		}
		want[ns.OID] = ns.Name
	}
	var valid bool
	var schemaJSON, relationJSON []byte
	// One SQL statement gives a consistent view of flags, explicit relations and
	// schema membership. Expanded pg_publication_tables alone loses future-table
	// membership and cannot distinguish a coincidentally identical fixed list.
	err := conn.QueryRow(ctx, `SELECT
 NOT p.puballtables AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate AND NOT p.pubviaroot,
 COALESCE((SELECT jsonb_agg(jsonb_build_object('OID',n.oid::bigint,'Name',n.nspname)) FROM pg_publication_namespace pn JOIN pg_namespace n ON n.oid=pn.pnnspid WHERE pn.pnpubid=p.oid),'[]'::jsonb),
 COALESCE((SELECT jsonb_agg(jsonb_build_object('OID',c.oid::bigint,'Schema',n.nspname,'Name',c.relname,'Filtered',r.prattrs IS NOT NULL OR r.prqual IS NOT NULL)) FROM pg_publication_rel r JOIN pg_class c ON c.oid=r.prrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE r.prpubid=p.oid),'[]'::jsonb)
 FROM pg_publication p WHERE p.pubname=$1`, name).Scan(&valid, &schemaJSON, &relationJSON)
	if err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "read PostgreSQL DDL schema publication (requires PostgreSQL 15 or later)")
	}
	if !valid {
		return errUnsupported("PostgreSQL DDL publication must publish all DML and TRUNCATE without all-tables or partition-root mode")
	}
	var actual []DDLNamespace
	if err := json.Unmarshal(schemaJSON, &actual); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode PostgreSQL DDL publication namespaces")
	}
	if len(actual) != len(want) {
		return errUnsupported("PostgreSQL DDL publication must contain exactly the pinned business schemas")
	}
	for _, ns := range actual {
		if want[ns.OID] != ns.Name {
			return errUnsupported("PostgreSQL DDL publication namespace identity changed")
		}
		delete(want, ns.OID)
	}
	var relations []struct {
		OID          uint32
		Schema, Name string
		Filtered     bool
	}
	if err := json.Unmarshal(relationJSON, &relations); err != nil {
		return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "decode PostgreSQL DDL publication relations")
	}
	if len(relations) != 1 || relations[0].OID != origin.OID || relations[0].Schema != origin.Schema || relations[0].Name != origin.Name || relations[0].Filtered {
		return errUnsupported("PostgreSQL DDL publication requires only the exact unfiltered origin as an explicit table")
	}
	return nil
}

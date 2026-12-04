// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package postgreslogical

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pingcap/ticdc/pkg/errors"
)

// WithBootstrap holds the producer's DDL fence while the caller validates the
// publication, creates an exported slot, materializes its snapshot and durably
// saves the initial catalog/layout. The connection must be dedicated, outside
// a transaction and must not already hold this session advisory lock.
// A session lock is deliberate: an open source transaction could make logical
// slot creation wait for that very transaction, deadlocking bootstrap.
// Business DML remains concurrent and is bounded by the exported slot snapshot.
func (p DDLProducer) WithBootstrap(ctx context.Context, conn *pgx.Conn, expected DDLProducerIdentity, prepare func(DDLCatalog) error) (result error) {
	if err := p.validate(); err != nil {
		return err
	}
	if prepare == nil || conn.PgConn().TxStatus() != 'I' {
		return errUnsupported("PostgreSQL DDL bootstrap requires a callback and an idle dedicated connection")
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended($1,0))", p.Prefix()); err != nil {
		// Cancellation may race with acquisition. Closing the dedicated connection
		// releases any session lock whose successful acquisition was not observed.
		_ = conn.Close(context.Background())
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "fence PostgreSQL DDL bootstrap")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released bool
		err := conn.QueryRow(cleanup, "SELECT pg_advisory_unlock(hashtextextended($1,0))", p.Prefix()).Scan(&released)
		if err != nil || !released {
			_ = conn.Close(cleanup)
			if result == nil {
				if err != nil {
					result = errors.WrapError(errors.ErrExternalSourceFeed, err, "release PostgreSQL DDL bootstrap fence")
				} else {
					result = errUnsupported("PostgreSQL DDL bootstrap fence was lost")
				}
			}
		}
	}()
	if err := p.Verify(ctx, conn, expected); err != nil {
		return err
	}
	var data []byte
	if err := conn.QueryRow(ctx, "SELECT catalog::text FROM "+ddlQualified(p.Control, "state")+" WHERE binding=$1", p.Binding).Scan(&data); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "read fenced PostgreSQL DDL bootstrap catalog")
	}
	var catalog DDLCatalog
	if err := json.Unmarshal(data, &catalog); err != nil {
		return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode fenced PostgreSQL DDL bootstrap catalog")
	}
	return prepare(catalog)
}

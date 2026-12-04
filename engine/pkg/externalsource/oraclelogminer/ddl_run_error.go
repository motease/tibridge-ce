// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"context"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/sijms/go-ora/v2/network"
)

// go-ora can surface its wire cancellation instead of ctx.Err(). Translate
// only that error when our context actually ended; unrelated failures and
// server-side cancellation without a local cancel retain their disposition.
func classifyOrderedDDLError(ctx context.Context, err error) error {
	var oracleError *network.OracleError
	if ctx.Err() != nil && errors.As(err, &oracleError) && oracleError.ErrCode == 1013 {
		return ctx.Err()
	}
	return ClassifyError(err)
}

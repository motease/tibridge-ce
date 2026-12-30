// Copyright 2026 TenSafe, Inc.
// Modified by TenSafe for TiBridge Community Edition.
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
	"net/url"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/util"
)

const (
	defaultWorkerCount = 16
	maxWorkerCount     = 1024
	defaultMaxTxnRow   = 256
	maxMaxTxnRow       = 2048
	defaultMaxRetry    = 8

	// URI parameters TiCDC reads; the rest go to the database driver.
	paramWorkerCount = "worker-count"
	paramMaxTxnRow   = "max-txn-row"
	paramTimeZone    = "time-zone"
	paramMaxRetry    = "max-retry"
	paramDDLPolicy   = "ddl-policy"
	// IncrementalParam selects the existing-baseline policy for a native
	// TiDB feed. It must survive the handoff to the independent TiCDC server.
	IncrementalParam = "tibridge-incremental"

	// DDLPolicyAuto changes the target to follow upstream DDLs.
	DDLPolicyAuto = "auto"
	// DDLPolicyManual leaves the target to the operator and waits for it.
	DDLPolicyManual = "manual"
)

// Options are the choices of the code that creates a sink, as opposed to
// the operator's, which are in the sink URI.
type Options struct {
	IgnoreTargetColumns map[string][]string
	// ValidateTarget checks source-native constraints unavailable in a target carrier.
	ValidateTarget func(*TargetTable) error
	// CarrierIsTarget tells that the row types of the events were made
	// from the target table (externalsource.CarrierTableInfo): a value goes
	// to its column as the target parses it, without checking upstream
	// types against target types.
	CarrierIsTarget bool
	// ForceReplicate is the changefeed force-replicate setting.
	ForceReplicate bool
	// WallClockTimeZone tells that wall-clock time values are in the
	// time-zone of the sink URI, UTC by default, as the external source
	// appliers write them, instead of in the TiCDC server time zone.
	WallClockTimeZone bool
}

// Config configures the SQL target sink.
type Config struct {
	IgnoreTargetColumns map[string][]string
	WorkerCount         int
	// MaxTxnRow bounds the rows one downstream transaction writes.
	MaxTxnRow int
	// MaxRetry bounds the attempts of one transaction that fails with a
	// retryable error.
	MaxRetry int
	// AutoDDL makes the target follow upstream DDLs; without it the sink
	// waits until the operator has changed the target.
	AutoDDL bool
	// IncrementalOnly never resolves a duplicate by deleting a conflicting
	// target row. Existing feeds retain their original policy.
	IncrementalOnly bool
	// OracleStrict rejects identity columns and non-NULL empty values in
	// the Oracle types covered by the strict dialect.
	OracleStrict bool
	// TimeZone is the session time zone. TiCDC decodes TIMESTAMP values in
	// the time zone of the server, so the target reads them in the same one.
	TimeZone *time.Location
	// ClusterID and ChangefeedID key the bookkeeping rows.
	ClusterID    string
	ChangefeedID string
}

// NewConfig reads the TiCDC parameters of a sink URI and returns the URI
// that is left for the driver.
func NewConfig(sinkURI *url.URL, changefeedID string, opts Options) (*Config, *url.URL, error) {
	cfg := &Config{IgnoreTargetColumns: opts.IgnoreTargetColumns,
		WorkerCount:  defaultWorkerCount,
		MaxTxnRow:    defaultMaxTxnRow,
		MaxRetry:     defaultMaxRetry,
		ClusterID:    config.GetGlobalServerConfig().ClusterID,
		ChangefeedID: changefeedID,
	}
	var err error
	if cfg.OracleStrict, err = config.OracleStrictMode(sinkURI); err != nil {
		return nil, nil, err
	}
	query, err := url.ParseQuery(sinkURI.RawQuery)
	if err != nil {
		return nil, nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs("malformed SQL target query options")
	}
	if values, ok := query[IncrementalParam]; ok {
		if len(values) != 1 || values[0] != "true" || len(query[paramDDLPolicy]) != 1 ||
			query.Get(paramDDLPolicy) != DDLPolicyManual || opts.CarrierIsTarget {
			return nil, nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
				IncrementalParam + "=true requires manual DDL and native source types")
		}
		cfg.IncrementalOnly = true
	}
	if cfg.WorkerCount, err = intParam(query, paramWorkerCount, cfg.WorkerCount, 1, maxWorkerCount); err != nil {
		return nil, nil, err
	}
	if cfg.MaxTxnRow, err = intParam(query, paramMaxTxnRow, cfg.MaxTxnRow, 1, maxMaxTxnRow); err != nil {
		return nil, nil, err
	}
	if cfg.MaxRetry, err = intParam(query, paramMaxRetry, cfg.MaxRetry, 1, 1000); err != nil {
		return nil, nil, err
	}
	switch policy := query.Get(paramDDLPolicy); policy {
	case "", DDLPolicyAuto:
		cfg.AutoDDL = true
	case DDLPolicyManual:
	default:
		return nil, nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
			paramDDLPolicy + "=" + policy + " must be " + DDLPolicyAuto + " or " + DDLPolicyManual)
	}

	if opts.WallClockTimeZone {
		cfg.TimeZone = time.UTC
		if name := query.Get(paramTimeZone); name != "" {
			if cfg.TimeZone, err = util.GetTimezone(name); err != nil {
				return nil, nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, paramTimeZone+" "+name)
			}
		}
		return cfg, driverURI(sinkURI, query), nil
	}
	serverTZ := config.GetGlobalServerConfig().TZ
	tz, err := util.GetTimezone(serverTZ)
	if err != nil {
		return nil, nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, "server time zone "+serverTZ)
	}
	if name := query.Get(paramTimeZone); name != "" {
		uriTZ, err := util.GetTimezone(name)
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, paramTimeZone+" "+name)
		}
		if uriTZ.String() != tz.String() {
			return nil, nil, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
				"the time zone of the TiCDC server (" + tz.String() + ") and the sink-uri (" +
					uriTZ.String() + ") differ; TiCDC decodes TIMESTAMP values in the server time zone")
		}
	}
	cfg.TimeZone = tz
	return cfg, driverURI(sinkURI, query), nil
}

// driverURI removes the parameters TiCDC reads from a sink URI.
func driverURI(sinkURI *url.URL, query url.Values) *url.URL {
	for _, key := range []string{paramWorkerCount, paramMaxTxnRow, paramTimeZone, paramMaxRetry, paramDDLPolicy, config.OracleStrictParam, IncrementalParam} {
		query.Del(key)
	}
	u := *sinkURI
	u.RawQuery = query.Encode()
	return &u
}

func intParam(query url.Values, key string, def, lo, hi int) (int, error) {
	s := query.Get(key)
	if s == "" {
		return def, nil
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, errors.WrapError(errors.ErrSQLTargetInvalidConfig, err, key+"="+s)
	}
	if v < lo || v > hi {
		return 0, errors.ErrSQLTargetInvalidConfig.GenWithStackByArgs(
			key + "=" + s + " is out of range [" + strconv.Itoa(lo) + ", " + strconv.Itoa(hi) + "]")
	}
	return v, nil
}

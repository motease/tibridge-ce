// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"slices"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

const journalColumnEncoding = "base64-column-values-v1"

// journalRows preserves arbitrary column bytes, including non-UTF8 text and
// BLOBs. The object envelope deliberately differs from the legacy row array:
// older binaries fail to decode it instead of replaying base64 as column data.
// Legacy arrays remain readable; bytes already lost by a legacy writer cannot
// be recovered from that journal.
type journalRows []externalsource.RowChange

func (rows journalRows) MarshalJSON() ([]byte, error) {
	encoded, err := transformJournalRows(rows, false)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(struct {
		Encoding string                     `json:"encoding"`
		Values   []externalsource.RowChange `json:"values"`
	}{Encoding: journalColumnEncoding, Values: encoded})
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "encode Oracle journal row values")
	}
	return data, nil
}

func (rows *journalRows) UnmarshalJSON(data []byte) error {
	raw := bytes.TrimSpace(data)
	var values []externalsource.RowChange
	if len(raw) > 0 && (raw[0] == '[' || bytes.Equal(raw, []byte("null"))) {
		if err := json.Unmarshal(raw, &values); err != nil {
			return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode legacy Oracle journal rows")
		}
		*rows = values
		return nil
	}
	var envelope struct {
		Encoding string          `json:"encoding"`
		Values   json.RawMessage `json:"values"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle journal row envelope")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("Oracle journal row envelope has trailing data")
	}
	if envelope.Encoding != journalColumnEncoding || envelope.Values == nil {
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("Oracle journal row envelope has unsupported encoding or missing values")
	}
	if err := json.Unmarshal(envelope.Values, &values); err != nil {
		return errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle journal row values")
	}
	decoded, err := transformJournalRows(values, true)
	if err != nil {
		return err
	}
	*rows = decoded
	return nil
}

func transformJournalRows(rows []externalsource.RowChange, decode bool) ([]externalsource.RowChange, error) {
	out := slices.Clone(rows)
	for i, row := range out {
		out[i].Before, out[i].After = slices.Clone(row.Before), slices.Clone(row.After)
		for _, columns := range [][]externalsource.Column{out[i].Before, out[i].After} {
			for k, col := range columns {
				if !decode {
					columns[k].Value = base64.StdEncoding.EncodeToString([]byte(col.Value))
					continue
				}
				value, err := base64.StdEncoding.Strict().DecodeString(col.Value)
				if err != nil {
					return nil, errors.WrapError(errors.ErrExternalSourceCheckpoint, err, "decode Oracle journal column bytes")
				}
				if base64.StdEncoding.EncodeToString(value) != col.Value {
					return nil, errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("Oracle journal column value is not canonical base64")
				}
				columns[k].Value = string(value)
			}
		}
	}
	return out, nil
}

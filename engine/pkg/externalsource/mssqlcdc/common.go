// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.
package mssqlcdc

import (
	"encoding/binary"
	"unicode/utf16"

	"github.com/pingcap/ticdc/pkg/errors"
)

// CommonNVarChar decodes SQL Server UTF-16LE bytes without replacement. Common
// capture explicitly SELECTs CONVERT(varbinary(max), nvarchar_column), because
// the driver's ordinary string decoder can replace unpaired surrogates.
func CommonNVarChar(value any) (string, error) {
	b, ok := value.([]byte)
	if !ok || len(b)%2 != 0 {
		return "", errors.ErrExternalSourceConvertValue.GenWithStackByArgs("invalid common SQL Server UTF-16 byte image")
	}
	units := make([]uint16, len(b)/2)
	for i := range units {
		units[i] = binary.LittleEndian.Uint16(b[2*i:])
	}
	for i := 0; i < len(units); i++ {
		u := units[i]
		if u >= 0xd800 && u <= 0xdbff {
			if i+1 >= len(units) || units[i+1] < 0xdc00 || units[i+1] > 0xdfff {
				return "", errors.ErrExternalSourceConvertValue.GenWithStackByArgs("unpaired SQL Server UTF-16 surrogate")
			}
			i++
		} else if u >= 0xdc00 && u <= 0xdfff {
			return "", errors.ErrExternalSourceConvertValue.GenWithStackByArgs("unpaired SQL Server UTF-16 surrogate")
		}
	}
	return string(utf16.Decode(units)), nil
}

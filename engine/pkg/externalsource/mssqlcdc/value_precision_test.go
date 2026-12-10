// Copyright 2026 TenSafe, Inc.

package mssqlcdc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestValueRejectsNonzeroSeventhDigit(t *testing.T) {
	loc := time.FixedZone("+05:45", 5*3600+45*60)
	at := time.Date(2026, 12, 10, 12, 0, 0, 123456700, loc)
	for _, name := range []string{"datetime2", "datetimeoffset", "time"} {
		t.Run(name, func(t *testing.T) {
			col := &Column{Name: "PRECISE_TIME", DataType: name, Scale: 7}
			_, err := Value(col, at, time.UTC)
			require.ErrorContains(t, err, "PRECISE_TIME")
			require.ErrorContains(t, err, ".1234567")
			require.ErrorContains(t, err, "manual confirmation required")

			whole, err := Value(col, at.Truncate(time.Microsecond), time.UTC)
			require.NoError(t, err)
			require.Contains(t, whole, ".123456")
			exact, err := ExactValue(col, at, time.UTC)
			require.NoError(t, err)
			require.Contains(t, exact, ".1234567")
		})
	}
}

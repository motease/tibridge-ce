// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package oraclelogminer

import "go.etcd.io/bbolt"

// MaxDDLBusinessBytes is the hard business-window limit. Native DDL metadata
// keeps its independent catalog window and retained-history budgets.
const MaxDDLBusinessBytes = 32 << 20

func (j *journal) ddlBusinessByteLimit(catalogBytes int) int {
	if j.ddlBusinessMaxBytes > 0 {
		return j.ddlBusinessMaxBytes
	}
	return min(catalogBytes, MaxDDLBusinessBytes)
}

// Check serialized retained state before materializing or publishing any prefix.
// The writer enforces the same shared open/committed bound in its atomic save.
func (j *journal) checkDDLBusinessByteLimit(catalogBytes int) error {
	limit := j.ddlBusinessByteLimit(catalogBytes)
	return j.db.View(func(tx *bbolt.Tx) error {
		used := 0
		for _, name := range [][]byte{journalBucketTxns, journalBucketCommitted} {
			if err := tx.Bucket(name).ForEach(func(_, value []byte) error {
				if len(value) > limit-used {
					return errUnsupported("Oracle ordered window exceeds its aggregate transaction budget")
				}
				used += len(value)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

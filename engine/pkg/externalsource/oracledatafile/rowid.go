// Copyright 2026 TenSafe, Inc.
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

package oracledatafile

const rowidDigits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

// ROWID is the extended ROWID of a row: data object id (6 digits), relative
// file number (3), block (6) and slot (3), in base 64, as ROWIDTOCHAR writes
// it.
func ROWID(objd uint32, rid RID) string {
	b := make([]byte, 0, 18)
	put := func(v uint64, n int) {
		for i := n - 1; i >= 0; i-- {
			b = append(b, rowidDigits[(v>>(6*uint(i)))&63])
		}
	}
	put(uint64(objd), 6)
	put(uint64(rid.File()), 3)
	put(uint64(rid.Block()), 6)
	put(uint64(rid.Slot), 3)
	return string(b)
}

// ROWID is the ROWID of the pending row.
func (p Pending) ROWID() string { return ROWID(p.Objd, p.RID) }

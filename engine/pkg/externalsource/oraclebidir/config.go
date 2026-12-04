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

// Package oraclebidir implements atomic Oracle replication with an in-transaction
// origin ledger. Both directions must capture their local ledger table.
package oraclebidir

import (
	"regexp"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
)

var identifier = regexp.MustCompile(`^[A-Z][A-Z0-9_$#]{0,29}$`)
var siteName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var regexpTimestamp = regexp.MustCompile(`^TIMESTAMP(\([0-9]\))?$`)
var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)
var commonIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$#]{0,62}$`)

// CommonIdentifier accepts explicitly quoted scalar protocol identifiers.
// Oracle target discovery continues to enforce its stricter native limits.
func CommonIdentifier(name string) bool { return commonIdentifier.MatchString(name) }

func CommonTable(name string) (string, error) {
	parts := strings.Split(name, ".")
	if len(parts) != 2 || !CommonIdentifier(parts[0]) || !CommonIdentifier(parts[1]) {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("common table requires two explicit SQL identifiers of at most 63 bytes")
	}
	return `"` + parts[0] + `"."` + parts[1] + `"`, nil
}

// Table accepts a canonical, unquoted OWNER.TABLE, including on Oracle 11g.
func Table(name string) (string, error) {
	parts := strings.Split(name, ".")
	if len(parts) != 2 || !identifier.MatchString(parts[0]) || !identifier.MatchString(parts[1]) {
		return "", errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs("bidirectional table must be uppercase OWNER.TABLE with Oracle identifiers of at most 30 bytes")
	}
	return `"` + parts[0] + `"."` + parts[1] + `"`, nil
}

// Site validates the operator's stable, case-sensitive site name.
func Site(site string) bool { return siteName.MatchString(site) }

// Marker validates a complete inserted ledger image. Unknown mutations must
// never silently turn a replicated transaction into a local transaction.
func Marker(row externalsource.RowChange) error {
	if row.Op != externalsource.OpInsert || len(row.After) != 3 {
		return errors.ErrExternalSourceFeed.GenWithStackByArgs("bidirectional origin ledger accepts only complete inserts")
	}
	values := map[string]string{}
	for _, c := range row.After {
		if c.Null || c.Raw || c.Bits {
			return errors.ErrExternalSourceFeed.GenWithStackByArgs("invalid origin ledger value")
		}
		if _, exists := values[c.Name]; exists {
			return errors.ErrExternalSourceFeed.GenWithStackByArgs("duplicate origin ledger column")
		}
		values[c.Name] = c.Value
	}
	if !digest.MatchString(values["TX_ID"]) || !digest.MatchString(values["PAYLOAD_HASH"]) || !Site(values["ORIGIN_SITE"]) {
		return errors.ErrExternalSourceFeed.GenWithStackByArgs("invalid origin ledger identity or digest")
	}
	return nil
}

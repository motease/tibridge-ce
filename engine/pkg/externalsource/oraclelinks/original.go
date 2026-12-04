// Copyright 2026 TenSafe, Inc.
// SPDX-License-Identifier: Apache-2.0
// TenSafe modified this file for TiBridge Community Edition.
package oraclelinks

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

func Invalid(message string) error {
	return errors.ErrExternalSourceInvalidConfig.GenWithStackByArgs(message)
}

func catalogError(err error, what string) error {
	if err == nil {
		return nil
	}
	return errors.WrapError(errors.ErrExternalSourceFeed, err, what)
}

var resultOwner = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

func originalClaimPath(root, owner string) (string, error) {
	if root == "" || !resultOwner.MatchString(owner) || owner == "." || owner == ".." {
		return "", Invalid("original results require a persistent state root and a valid dedicated applier name")
	}
	return filepath.Join(root, "original-results", owner+".json"), nil
}

// CheckOriginalResultReplay rejects stale native replay when a legacy Oracle
// result task owns the target. Isolated tasks also check their parent owner.
func CheckOriginalResultReplay(root, owner string) error {
	if root == "" {
		return nil
	}
	owners := []string{owner}
	if i := strings.Index(owner, ".oi."); i >= 0 {
		owners = append(owners, owner[:i])
	}
	for _, owner := range owners {
		path, err := originalClaimPath(root, owner)
		if err != nil {
			return err
		}
		if _, err := os.Lstat(path); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return catalogError(err, "check original result ownership")
		}
		return errors.ErrExternalSourceCheckpoint.GenWithStackByArgs("original function results own this target; resume the result protocol, not the old native checkpoint")
	}
	return nil
}

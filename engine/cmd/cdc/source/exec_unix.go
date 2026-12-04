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

//go:build !windows

package source

import (
	"os"
	"syscall"

	"github.com/pingcap/ticdc/pkg/errors"
)

// runTool replaces cdc with the tool, which therefore receives the signals
// and exits with its own code.
func runTool(path string, args []string) error {
	err := syscall.Exec(path, append([]string{path}, args...), os.Environ())
	return errors.WrapError(errors.ErrExternalSourceInvalidConfig, err, "run "+path)
}

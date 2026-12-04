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

// Package damengdsn builds connection strings for the go-dm driver.
package damengdsn

import "fmt"

// Format returns a go-dm connection string. go-dm parses the user info itself
// and does not URL-decode it, so reserved characters in passwords must remain
// literal instead of being encoded by net/url.
func Format(address, user, password string) string {
	return fmt.Sprintf("dm://%s:%s@%s/%s?loginEncrypt=true", user, password, address, user)
}

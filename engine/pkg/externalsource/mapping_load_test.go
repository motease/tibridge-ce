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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package externalsource

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestLoadMappingConfigRejectsUnknownFields(t *testing.T) {
	if !strictMappingFields {
		t.Skip("strict mapping fields are enforced in CE builds")
	}
	for _, testCase := range []struct {
		name    string
		content string
		field   string
	}{
		{
			name:    "top-level typo with auto-map enabled",
			content: `{"auto_map":true,"unmapped_tabels":"skip"}`,
			field:   "unmapped_tabels",
		},
		{
			name:    "unsupported row restriction",
			content: `{"tables":[{"source":"public.orders","target_schema":"sales","target_table":"orders","row_filter":"region = 1"}]}`,
			field:   "row_filter",
		},
		{
			name:    "typo in operation labels",
			content: `{"tables":[{"source":"public.orders","target_schema":"sales","target_table":"orders","exchange_type":{"values":{"udpate":"U"}}}]}`,
			field:   "udpate",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mapping.json")
			require.NoError(t, os.WriteFile(path, []byte(testCase.content), 0o600))
			cfg, err := LoadMappingConfig(path)
			require.Nil(t, cfg)
			require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
			require.ErrorContains(t, err, "unknown field")
			require.ErrorContains(t, err, testCase.field)
		})
	}
}

func TestLoadMappingConfigRequiresOneObject(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mapping.json")
	for _, content := range []string{`{"auto_map":true} {}`, `{"auto_map":true} tru`, "{\"auto_map\":true}\u00a0", `null`} {
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		cfg, err := LoadMappingConfig(path)
		require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
		if strictMappingFields {
			require.Nil(t, cfg)
			require.ErrorContains(t, err, "expected one JSON object")
		}
	}
}

func TestLoadMappingConfigEnterpriseExtensionCompatibility(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mapping.json")
	content := []byte(`{"tables":[{"source":"APP.V","target_schema":"sales","target_table":"report","oracle_argument_functions":["APP.FORMAT_REPORT"]}]}`)
	require.NoError(t, os.WriteFile(path, content, 0o600))
	cfg, err := LoadMappingConfig(path)
	if strictMappingFields {
		require.Nil(t, cfg)
		require.ErrorIs(t, err, errors.ErrExternalSourceInvalidConfig)
		require.ErrorContains(t, err, "oracle_argument_functions")
		return
	}
	require.NoError(t, err)
	require.Len(t, cfg.Tables, 1)
	require.Equal(t, "report", cfg.Tables[0].TargetTable)
}

func TestLoadMappingConfigAcceptsRouting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mapping.json")
	data := []byte(`{"tables":[{"source":"public.orders","target_schema":"sales","target_table":"orders",
		"columns":{"source_customer":"customer"},"key":["source_customer"],"ignore_columns":["comment"],
		"column_types":{"source_customer":"BIGINT"},"exchange_type":{"values":{"update":"U"}}}]}` + " \r\n\t")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	cfg, err := LoadMappingConfig(path)
	require.NoError(t, err)
	require.Len(t, cfg.Tables, 1)
	require.Equal(t, "customer", cfg.Tables[0].Columns["source_customer"])
	require.Equal(t, []string{"source_customer"}, cfg.Tables[0].Key)
	require.Equal(t, []string{"comment"}, cfg.Tables[0].IgnoreColumns)
	require.Equal(t, "BIGINT", cfg.Tables[0].ColumnTypes["source_customer"])
	require.Equal(t, "U", cfg.Tables[0].ExchangeType.Values.Update)
}

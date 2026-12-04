// Copyright 2023 PingCAP, Inc.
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

// TenSafe removed unused helpers for TiBridge Community Edition.

package schemamanager

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/glue"
)

// glueClient is a partial interface of glue client, used to mock glue client in unit test
type glueClient interface {
	GetRegistry(ctx context.Context,
		params *glue.GetRegistryInput,
		optFns ...func(*glue.Options)) (*glue.GetRegistryOutput, error)
	CreateSchema(ctx context.Context,
		params *glue.CreateSchemaInput,
		optFns ...func(*glue.Options)) (*glue.CreateSchemaOutput, error)
	RegisterSchemaVersion(ctx context.Context,
		params *glue.RegisterSchemaVersionInput,
		optFns ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error)
	GetSchemaVersion(ctx context.Context,
		params *glue.GetSchemaVersionInput,
		optFns ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error)
}

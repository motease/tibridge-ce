# Copyright 2026 TenSafe, Inc.
.DEFAULT_GOAL := build

export PACKAGE_VERSION ?= $(strip $(shell cat VERSION))
GO ?= go
ENGINE_DIR ?= engine
CE_PROTOCOL_VERSION ?= v8.5.4-release
CE_SOURCE_REVISION ?= source-review

# Resolve the Engine toolchain in its own Go module, only for Engine targets.
ENGINE_GO_VERSION = $(shell cd "$(ENGINE_DIR)" && GOWORK=off $(GO) env GOVERSION)
ce_native ce_tables test-engine: CGO_ENABLED = $(if $(filter darwin,$(shell cd "$(ENGINE_DIR)" && GOWORK=off $(GO) env GOOS)),1,0)
ENGINE_GO = cd "$(ENGINE_DIR)" && GOWORK=off CGO_ENABLED=$(CGO_ENABLED) $(GO)
ENGINE_TEST = $(ENGINE_GO) test -mod=readonly -trimpath -tags=tibridge_ce
ENGINE_BUILD = $(ENGINE_GO) build -mod=readonly -buildvcs=false -trimpath -tags=tibridge_ce -ldflags "$(CE_LDFLAGS)"
CE_LDFLAGS = -X 'github.com/pingcap/ticdc/pkg/version.ReleaseVersion=$(CE_PROTOCOL_VERSION)' \
              -X 'github.com/pingcap/ticdc/pkg/version.GitHash=$(CE_SOURCE_REVISION)' \
              -X 'github.com/pingcap/ticdc/pkg/version.GoVersion=$(ENGINE_GO_VERSION)' \
              -X 'github.com/pingcap/tidb/pkg/parser/mysql.TiDBReleaseVersion=$(CE_PROTOCOL_VERSION)' \
              -X 'github.com/pingcap/tiflow/pkg/version.ReleaseVersion=$(CE_PROTOCOL_VERSION)' \
              -X 'github.com/pingcap/tiflow/pkg/version.GitHash=$(CE_SOURCE_REVISION)'

.PHONY: build engine ce_engine ce_native ce_tables web build-ce test test-engine test-web package docker-image

build: engine web

engine ce_engine: ce_native ce_tables

ce_native:
	mkdir -p "$(ENGINE_DIR)/bin/ce"
	$(ENGINE_BUILD) -o bin/ce/cdc ./cmd/cdc

ce_tables:
	mkdir -p "$(ENGINE_DIR)/bin/ce"
	$(ENGINE_BUILD) -o bin/ce/cdc-source ./cmd/tibridge-tables

build-ce: web

web: web/frontend/node_modules/.package-lock.json
	cd web/frontend && VITE_TIBRIDGE_EDITION=ce npm run build
	mkdir -p web/dist
	cd web/backend && GOWORK=off $(GO) build -mod=readonly -tags tibridge_ce -trimpath -ldflags "-X dbnginx-web/backend/internal/api.BuildVersion=$${PACKAGE_VERSION:-development}" -o ../dist/tibridge-web ./cmd/server

web/frontend/node_modules/.package-lock.json: web/frontend/package.json web/frontend/package-lock.json
	cd web/frontend && npm ci --include=dev --no-audit --no-fund

test: test-engine test-web

test-engine:
	$(ENGINE_TEST) -run '^Test(Incremental|TargetTableCase|TargetColumnCase|MySQLBootstrap|TiDBBootstrap|InitialDDL|SQLServerLoadTable|StrictCatalog)' ./pkg/sink/sqltarget/... ./pkg/externalsource/mysqlbinlog ./pkg/externalsource/tidbbootstrap ./pkg/externalsource/app
	$(ENGINE_TEST) ./pkg/metrics ./pkg/sink/mysql -run '^TestNativeDML'
	$(ENGINE_TEST) ./pkg/externalsource/runtimeguard -run TestMySQLReplayRejectsTriggers
	$(ENGINE_TEST) -run '^TestInitial(DDL|CatalogSequenceBinding)' ./pkg/externalsource/app ./pkg/externalsource/initialddl ./pkg/sink/sqltarget ./pkg/sink/sqltarget/postgres
	$(ENGINE_TEST) ./cmd/cdc/source ./cmd/tibridge-tables ./pkg/externalsource/mysqlbinlog ./pkg/externalsource/postgreslogical ./pkg/externalsource/parallelsnapshot ./pkg/damengdriver
	$(ENGINE_TEST) ./pkg/externalsource -run '^Test(LoadMappingConfig|LiveJoin)'
	$(ENGINE_TEST) ./pkg/externalsource/mssqlcdc ./pkg/externalsource/oraclelogminer -run '^TestLiveJoin'
	$(ENGINE_TEST) \
		-run '^Test(CompareSourceObjectAdmission|OracleCompareSourceAdmission|TableIsolation(ChildArguments|JoinOwner|SnapshotConversion|JoinedRecovery|RetireRetry))$$' \
		./pkg/externalsource/mysqldiff ./pkg/externalsource/postgresdiff ./pkg/externalsource/mssqldiff \
		./pkg/externalsource/oraclediff ./pkg/externalsource/app
	$(ENGINE_TEST) \
		-run '^Test(ReadManagedOracleDictionaryIdentity|ManagedOracleDictionaryIdentity(RetriesTransport|StopsOnPermissionError)|OracleDictionary(LoadDoesNotCreateTargetState|OrdinaryAdmission|BindRefusesBareLegacyProgress|BindReadsBackImmutableRegistration|BindValidatesExistingCheckpointOwner)|ValidateManagedOracleDictionary|BindFusionSource(RestartsAfterTransportFailure|StopsOnInvalidIdentityOrHistory)|FusionRecoversRollbackAndCommitAtSameSCN|FusionDefersOrdinaryTableEmptyCommits|FusionOversizedCommit(ProductionLimit)?|FusionReadsLegacyRecord)$$' \
		./pkg/externalsource/app ./pkg/externalsource/oraclelogminer
	$(ENGINE_TEST) \
		-run '^Test(IncrementalHandoffRequiresNoSnapshot|ConcurrentSnapshotProgress|WritableTiDBClusterID|ProtectTiDBSnapshotTable(ChecksLayoutAfterOpeningTable|RejectsIncompleteCatalogVisibility)|TiDBBootstrapRejectsChangedTargetBeforeCatalog)$$' \
		./pkg/externalsource/tidbbootstrap

	$(ENGINE_TEST) -run '^TestCompositeBatchKeyWithEmbeddedNUL$$' ./pkg/sink/mysql
	$(ENGINE_TEST) -run '^TestIncremental' ./pkg/externalsource/tidbbootstrap ./pkg/sink/sqltarget ./pkg/sink/sqltarget/postgres
	$(ENGINE_TEST) -run '^Test(IncrementalCoveredSCN|ValidateIncrementalStart)$$' ./pkg/externalsource/oraclelogminer ./pkg/externalsource/mssqlcdc

test-web: web/frontend/node_modules/.package-lock.json
	cd web/frontend && npm test
	cd web/backend && GOWORK=off $(GO) test -mod=readonly -tags tibridge_ce ./... -run '^(TestLiveJoinProgressDeadline|TestLiveJoinPostgresCapacity|TestLiveJoinArchiveConflict|TestLiveJoinIsolationProgress|TestLiveJoinObjectIsolation|TestLiveJoinRecovery|TestLiveJoinConcurrentClone|TestManagedJoinPreservesExistingTarget|TestLiveJoinNativeRoutes|TestLiveJoinNativeStop|TestDynamicTableLifecycle|TestDynamicTableFailure|TestDynamicTableGuards|TestDynamicTableProgress|TestDynamicTableDisplay|TestDynamicTableCompareClone|TestDynamicTableResync|TestCommunityOrdinaryTasksWithoutLicense|TestCommunityLegacyAccessGovernance|TestCommunityReleaseEvidenceBoundary|TestCommunityLegacyConfigDrafts|TestCommunityAuditManagementBoundary|TestCommunityDataSourceMutation|TestExistingTaskIdentityRoundTripWithCredentialCollision|TestPublicJSONPreservesOnlyDeclaredIdentities|TestOpenMemoryWhenDriverEmpty|TestOpenSQLite|TestLoginSettingsTurnTheCaptchaOffAndOn|TestLoginSettingsPersist|TestCommunityRuntimePreservesActiveWorkflowHistory|TestIncrementalWriteRate|TestCommunityOracleFeatureBoundary|TestCommunityOracleTableCapabilitiesDoNotRequireViewCommands|TestPGOrderedCommitCommands|TestPGOrderedCommitGuards|TestOrdinaryTableSnapshotCommandInCE|TestCompareOutcomeUsesExitStatus|TestTableRepairUsesFrozenFiltersAndVerifiesWrites|TestCommunitySavedNonTiDBTargetOnCreate|TestMSSQLCaptureOracleMetadata|TestTargetCheckpointRowSQL|TestCheckpointMonitoringBeforeFirstStart|TestInitializeMySQLCheckpointTable|TestTaskStageProgress|TestRemoveTableAfterStructureFailure|TestStructureFailuresStopRunner|TestStructureProgressUsesCurrentPass|TestObjectDDLProgressSeparatesFailuresAndWarnings|TestVectorSetupNotice|TestSelectedTiDBVectorColumn|TestMySQLFamilyCatalogDatabaseScope|TestMySQLHyphenatedRelationNames|TestCountHyphenatedMySQLRelations|TestCachedStatisticsAfterTargetCreation|TestMySQLLargeRow|TestManagedTargetDDLQuoting|TestTargetSinkURLDialects|TestTargetAdmissionPrecreatedTables|TestTargetSourceOverlapAcrossMappings|TestTargetOwnershipUsesDatabaseNamespace|TestCommunityOracleTiDBPreflightOptions|TestCommunityOracleTiDBStartupOptions|TestNativeInitialDDLFeedIntent|TestNativeInitialDDLRecovery|TestNativeInitialDDLDefinition|TestSnapshotReadPermissions|TestOrdinarySnapshotTaskRoutes|TestSnapshotOnlyCleanExitCompletesTask|TestNativeParallelSnapshot|TestNativeTiDBRecoveryTargetCluster|TestNativeBootstrapPauseHandoff|TestNativeBootstrapPauseStatus|TestReverseEndpoints|TestReverseInternalTables|TestIncrementalPolicy|TestIncrementalPreflightRetention|TestIncrementalEdit|TestIncrementalGCRecheck|TestIncremental(TimeAndPosition|ProofAndState|DirectionReservation)|TestExternalStart(Arguments|RejectInvalid|PGCommit)|TestRollback(Sequence|RequiresFreshFullCompare|CheckNativeFeedAndConfirmations)|TestNativeMySQLTriggerPreflight|TestPendingCaptureRegistration|TestMSSQLCaptureJob217Advice|TestMSSQLCDCWaitingAndJobError|TestStopResultAfterExit|TestStopResultNativeFeed|TestStopResultRecovery|TestLogMinerProgressEvidence|TestTargetNames|TestTargetNameEdit|TestNativeWrites|TestNativeFrontier|TestNativeBootstrapRouteAndGeneration|TestNativeBootstrapReadsTSOInTransaction|TestNativeBootstrapMySQLUsesAllowedURLOptions|TestNativeBootstrapChildHandoffAndRedaction)$$'

package:
	bash deploy/package/build.sh

docker-image: package
	bash deploy/docker/build.sh

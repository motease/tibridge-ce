<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { communityEdition } from '../edition';
import { t as translate } from '../i18n';
import ProcessResourceCard, { type ProcessResources } from './ProcessResourceCard.vue';
import { computed, defineAsyncComponent, nextTick, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import { ChevronRight, CircleAlert, DatabaseZap, FileDiff, FileUp, HardDrive, Play, Plus, RefreshCw, Search, ShieldCheck, Square, Table2 } from '@lucide/vue';
import { api, getAuthToken, setAuthToken } from '../api/client';
import { isRowKey, isSyncMetadata, rowKeyBehavior, rowKeyResumes, rowKeySupported, setRowKey, ROW_KEY, buildSyncObjects, filterCatalogObjects, prepareCatalog, setCatalogSelection, targetMappingIssues } from '../sync/object-editor';
import { selfHealConfig } from '../sync/self-heal';
import RuntimePolicyEditor from './RuntimePolicyEditor.vue';
import IntelligentSync from './IntelligentSync.vue';
import { readTaskListView, saveTaskListView } from '../sync/task-list-view';
import DebugLogViewer from './DebugLogViewer.vue';
import SyncIncrementalStart from './SyncIncrementalStart.vue';
import SyncTargetNames from './SyncTargetNames.vue';
import { useCreateTargetNames, checkTargetReport, type TargetNameReport, type TargetMapping, type TargetName } from '../sync/target-names';
import SyncRollback from './SyncRollback.vue';
import SyncDiagnosticsProgress from './SyncDiagnosticsProgress.vue';
import { startRequest, type IncrementalStart } from '../sync/incremental';
import SyncRecoveryProgress from './SyncRecoveryProgress.vue';
import SyncFailureReport from './SyncFailureReport.vue';
import { structureFailureReport } from '../sync/structure-failures';
import { recoveryNeedsResync, type ResyncProgress, type StageProgress } from '../sync/recovery-progress';
import { normalizeCapturePolicies, orderedCommitDisabledReason, resetCapturePolicies, submittedPolicies } from '../sync/capture-policy';
import { defaultHandoffForm, handoffForm, handoffHeadline, handoffPayload, handoffRequirements, handoffStatusText, handoffSummary, handoffVerifyLabels, handoffWarning } from '../sync/watermark-handoff';
import type { HandoffConfig, HandoffForm, HandoffMode, HandoffStatus, HandoffVerify } from '../sync/watermark-handoff';
import type { DiscoveredCatalogObject, EditableCatalogObject } from '../sync/object-editor';
import { copyToClipboard } from '../utils/clipboard';
import { formatServiceTime, formatSystemTime } from '../utils/time';
import { publicMessage, compareName, compareNeedsStructureRepair, compareRuntimeView, connectionErrors, inactiveIntervals, intentionallyInactive, recentCreatedTasks } from '../sync/usability';
import type { CompareRuntimeProgress } from '../sync/usability';
import type { LicenseStatus, LoginSettings } from '../types';
import { activePipelineIncident, pipelineStatusLabel, currentProgressLabel, recentActivityLabel, reportedSyncRate, telemetryFreshness } from '../sync/progress-state';
import { completedSnapshotReadTotal, snapshotCompletionLabel } from '../sync/snapshot-display';
import { lifecyclePrimaryClass, lifecyclePrimaryLabel, lifecycleSecondaryLabel, stopBlockLabel, stopBlocksStart, stopNotice, taskDisplayState, type StopResult } from '../sync/task-lifecycle';
import { compareObjectKey, compareObjectScope, compareRecheckSelection, compareSelection, selectedCompareObjects } from '../sync/compare-selection';
import type { CompareObjectRef, CompareSelectionPreset } from '../sync/compare-selection';

import { hasNativeBreakdown, nativeBytes, nativeCount, nativeWriteRate, type NativeFrontier, type NativeWrites, type PipelineHealth, type ProgressActivity } from '../sync/progress-state';
import SyncPipelineNotice from './SyncPipelineNotice.vue';
import SyncObjectStatus from './SyncObjectStatus.vue';
import SyncDeleteFields from './SyncDeleteFields.vue';
import SyncTargetColumns from './SyncTargetColumns.vue';
import SyncCompareFilters from './SyncCompareFilters.vue';
import { compareFilterSummary, type CompareFilters, type CompareColumn } from '../sync/compare-filters';
import SnapshotWatchPanel from './SnapshotWatchPanel.vue';
import SyncScnPoint from './SyncScnPoint.vue';
import { successfulSCNRecoveryAge, type SCNRecoveryReport, type SCNSyncStatus } from '../sync/scn-point';
import { durationText, firstRowBlockers, snapshotWatchHeadline, snapshotWatchStalled, type SnapshotWatch } from '../sync/snapshot-watch';
import { objectStatusLabel, objectSyncDescription, type ObjectRuntimeReport } from '../sync/object-status';
import { snapshotPrerequisites, snapshotSetupSQL, oraclePermissionGroups, permissionCaptureMode, splitSetupSQL } from '../sync/permission-guide';
import { oracleGrantScript, oracleGrantScriptFileName } from '../sync/oracle-grant-script';
import { mssqlGrantScript, mssqlGrantScriptFileName } from '../sync/mssql-grant-script';
import { mysqlGrantScript, mysqlGrantScriptFileName } from '../sync/mysql-grant-script';

const MetricHistoryChart = defineAsyncComponent(() => import('./MetricHistoryChart.vue'));
const MSSQLCaptureCard = defineAsyncComponent(() => import('./MSSQLCaptureCard.vue'));
const OracleSessionCard = defineAsyncComponent(() => import('./OracleSessionCard.vue'));
const OracleSlowSQLCard = defineAsyncComponent(() => import('./OracleSlowSQLCard.vue'));
const MSSQLCaptureJobEditor = defineAsyncComponent(() => import('./MSSQLCaptureJobEditor.vue'));

type Section = 'tasks' | 'datasources' | 'compare' | 'monitor' | 'settings';
type Mode = Section | 'create' | 'detail';
type DetailTab = 'logs' | 'diagnostics' | 'progress' | 'diff' | 'preflight' | 'config' | 'rollback';

const props = defineProps<{ draftScope?: string; canManage: boolean; section: Section; routePath: string }>();
const emit = defineEmits<{ navigate: [path: string, replace?: boolean] }>();

type Engine = 'mysql' | 'postgres' | 'oracle' | 'mssql' | 'tidb';
type DataSourceType = Engine | 'dameng' | 'yashandb' | 'oceanbase';
type Kind = 'table' | 'view';
type OracleFlashback = 'auto' | 'on' | 'off';
interface Endpoint { address: string; database?: string; service?: string; pdb?: string; pdb_service?: string; user: string; password?: string; instance?: string }
interface SyncObject { exchange_type?: { column?: string; soft_delete?: boolean }; source: string; kind: Kind; target_schema: string; target_table: string; key?: string[]; snapshot_key?: string[]; columns?: Record<string, string>; ignore_columns?: string[]; ignore_target_columns?: string[]; oracle_argument_functions?: string[]; column_types?: Record<string, string>; watermark?: string }
type CaptureMode = 'log' | 'watermark' | 'hybrid' | 'snapshot';
interface WatermarkConfig extends HandoffConfig { poll_interval_seconds: number; max_poll_interval_seconds: number; safety_lag_seconds: number; whole_read_interval_seconds: number; full_compare_max_rows: number; open_txn_max_wait_minutes: number; full_compare_interval_hours: number; fingerprint?: 'auto' | 'on' | 'off'; snapshot_from?: string; snapshot_to?: string }
interface Task { first_started_at?: string; quality_report_id?: string; intelligent_sync?: { enabled: boolean; paused?: boolean }; scn_sync?: SCNSyncStatus; compare_filters?: CompareFilters; last_compare_selection?: { filters?: CompareFilters; from?: string; to?: string }; capture_mode?: CaptureMode; watermark?: WatermarkConfig; compare_from?: string; compare_to?: string; compare_recent_days?: number; object_failure_policy?: 'stop' | 'isolate'; tidb_time_zone?: string; tidb_cdc_address?: string; tidb_pd_address?: string; tidb_changefeed_id?: string; id: string; name: string; engine: Engine; source_data_source_id?: string; target_data_source_id?: string; source: Endpoint; target: Endpoint; objects: SyncObject[]; state: string; error?: string; compare?: string; compare_interval_minutes?: number; compare_daily_time?: string; exact_numbers?: boolean; test_only?: boolean; compare_started_at?: string; compare_current_kind?: Kind; compare_completed_kinds?: number; compare_total_kinds?: number; compare_objects?: CompareObjectRef[]; last_compared_at?: string; last_compare_trigger?: 'manual' | 'scheduled' | 'repair' | 'recheck' | 'schema-repair'; last_compare_objects?: CompareObjectRef[]; compare_scope?: 'full' | 'quick'; last_compare_scope?: 'full' | 'quick'; next_compare_at?: string; created_at?: string; keep_alive?: boolean; auto_resume?: boolean; restart_count?: number; last_started_at?: string; last_restart_at?: string; last_exit_reason?: string; next_restart_at?: string; error_stuck_minutes: number; snapshot_speed: SnapshotSpeed; snapshot_concurrency: SnapshotConcurrency; snapshot_slice_rows?: number; schema_recovery: 'off' | 'follow'; schema_recovery_target: 'archive' | 'overwrite'; schema_recovery_fallback_minutes?: number; self_heal_mode?: 'off' | 'auto' | 'legacy'; self_heal_interval_minutes?: number; mssql_retire_owned_cdc?: boolean; mssql_added_columns?: 'follow' | 'stop'; target_table_mode: TargetTableMode; target_table_ddl?: string; allow_default_loss?: boolean; logminer_duty?: number; logminer_max_delay_seconds?: number; logminer_lag_seconds?: number; logminer_continuous?: boolean; oracle_flashback?: OracleFlashback; logminer_txn_state?: boolean; shared_capture?: SharedCaptureStatus; oracle_query_timeout_minutes?: number; oracle_read_timeout_minutes?: number; preflight_timeout_minutes?: number; pprof_kind?: Kind; pprof_addr?: string; datafile?: { dir: string; completed_at?: string; uncommitted?: string } }
interface SharedCaptureStatus { mode?: 'shared' | 'independent'; kind?: 'view' | 'table' | 'fusion'; generation?: string; stream?: string; reason?: string; tables?: string[]; updated_at?: string }
interface DataSource { id: string; name: string; type: DataSourceType; endpoint: Endpoint; primary_data_source_id?: string; enabled: boolean; password_set: boolean; created_at: string; updated_at: string; references: string[]; test_status?: string; tested_at?: string; test_error?: string }
interface AddedTable { object: SyncObject; state: string; error?: string; phase?: string; rows_read?: number; can_discard?: boolean }
interface Task { can_add_table?: boolean; added_tables?: AddedTable[] }
interface Task { can_edit_incremental_start?: boolean; can_edit_target_names?: boolean; incremental?: IncrementalStart; reverse_of?: string }
interface Task { pg_ordered_commit?: boolean; mysql_failover_server_uuids?: string; can_remove_failed_table?: boolean; target_engine?: Engine; resync_pending?: boolean; resync_progress?: ResyncProgress; stop_requested_at?: string; stop_result?: StopResult; full_sync_only?: boolean; full_sync_reason?: string; view_full_sync_reason?: string }
type CatalogObject = EditableCatalogObject;
interface PDBInfo { name: string; open_mode: string }
interface Check { name: string; ok: boolean; detail: string; level?: 'warning'; failure_kind?: string; sql?: string }
interface TiDBClusterServiceInfo { instance: string; status_address: string }
interface TiDBNativeInfo { ticdc_version: string; architecture: string; upstream_id?: number; pd_endpoints?: string[]; source_pd_endpoints?: string[]; registered_ticdc?: TiDBClusterServiceInfo[]; source_version: string; source_cluster_id?: number; pd_discovery_source?: string }
interface Preflight { status?: 'not_run' | 'running' | 'passed' | 'failed'; checked_at?: string; checks: Check[]; advice: string[]; tidb_native?: TiDBNativeInfo; fallback_mode?: 'snapshot'; fallback_reason?: string }
interface MetricSet { cpu?: string; memory?: string; io?: string; instance?: string }
interface MetricsConfig { url: string; status: 'disabled' | 'healthy' | 'unavailable'; error?: string }
interface MetricsConfigChange extends MetricsConfig { change: 'applied' | 'recovered' }
interface MetricTarget { job: string; instance: string; health: string; last_error?: string; last_scrape?: string; last_scrape_duration_seconds?: number }
interface MetricTargets { status: 'disabled' | 'unavailable' | 'empty' | 'healthy' | 'degraded'; up: number; down: number; targets: MetricTarget[]; error?: string }
interface HostMetric { job: string; instance: string; health: string; cpu: string; memory: string; io: string; method: 'oracle_sql' | 'prometheus'; error?: string; warning?: string }
interface HostMetrics { status: string; hosts: HostMetric[]; error?: string }
interface DatabaseInstanceLoad {
  key: string;
  role: 'source' | 'target';
  engine: Engine | 'tidb';
  address: string;
  detail: string;
  taskIDs: string[];
  taskNames: string[];
  endpoints: Endpoint[];
  probe?: HostMetric;
  load: MetricSet | HostMetric | null;
}
interface CaptureUsage { task_id: string; task_name: string; applier_name: string; source_table: string; capture_instance: string; state: string; start_lsn: string; detail?: string; updated_at: string }
interface OracleSession { instance: number; sid: number; serial: number; status: string; owner: string; owner_task?: string; task_id?: string; coordinator?: string; machine: string; program: string; process: string; module?: string; logon_time: string; call_seconds: number; event?: string; wait_class?: string; sql_id?: string; sql_text?: string; operation?: string; target?: string; done?: number; total?: number; units?: string; remaining_seconds?: number; kill_sql?: string }
interface OracleSessionReport { user: string; host: string; all_nodes: boolean; sessions: OracleSession[]; collected_at: string; px_error?: string; stop_check?: { state: string; detail: string; sessions: number; active: number; parallel: number } }
interface OracleSlowSQL { instance: number; sql_id: string; plan_hash_value: number; module: string; executions: number; elapsed_seconds: number; elapsed_per_exec: number; cpu_seconds: number; buffer_gets_per_exec: number; disk_reads_per_exec: number; rows_per_exec: number; first_load_time?: string; last_active_time?: string; sql_text: string; running: number }
interface OracleSlowSQLReport { user: string; modules: string[]; all_nodes: boolean; min_seconds: number; limit: number; statements: OracleSlowSQL[]; collected_at: string }
interface OracleSQLText { sql_id: string; text: string; length: number; truncated: boolean }
interface CaptureReport { source_address: string; source_database: string; tables: { source_table: string; usages: CaptureUsage[]; waiting: boolean; advice?: string }[]; collected_at: string }
interface RecoveryCapability { pg_ordered_commit_ready?: boolean; runtime_policy_ready?: boolean; watermark_handoff_ready?: boolean; watermark_view_handoff_ready?: boolean; object_isolation_ready?: boolean; internal_retry_ready: boolean; schema_recovery_ready: boolean; schema_recovery_fallback_ready?: boolean; self_heal_ready?: boolean; self_heal_mode_ready?: boolean; snapshot_speed_ready?: boolean; snapshot_parallel_ready?: boolean; snapshot_only_parallel_ready?: boolean; mssql_retire_owned_cdc_ready?: boolean; mssql_added_columns_ready?: boolean; view_plan_cache_ready?: boolean; oracle_query_timeout_ready?: boolean; oracle_read_timeout_ready?: boolean; view_refresh_budget_ready?: boolean; view_catch_up_budget_ready?: boolean; view_initialization_budget_ready?: boolean; view_target_cache_ready?: boolean; errors: string[] }
interface OracleCapabilities { target_engines?: Engine[]; table_sync_ready: boolean; view_sync_ready: boolean; view_multiple_redo_threads_ready?: boolean; compare_ready: boolean; errors?: string[]; view_limits?: string[]; mssql_table_sync_ready: boolean; mssql_view_sync_ready: boolean; mssql_compare_ready: boolean; mssql_errors?: string[]; table_snapshot_ready?: boolean; tidb_bootstrap_parallel_ready?: boolean; watermark_ready?: boolean; watermark_errors?: string[]; datafile_snapshot_ready?: boolean; datafile_view_snapshot_ready?: boolean; datafile_load_ready?: boolean; datafile_compare_ready?: boolean; datafile_roots?: string[]; recovery?: Partial<Record<Engine, RecoveryCapability>> }
interface DiagnosticFinding { kind: string; severity: string; code: string; view?: string; reason?: string; message: string; advice: string; last_seen_at?: string; count: number }
interface Diagnostics { state: string; status: 'healthy' | 'warning' | 'error' | 'pending'; findings: DiagnosticFinding[] }
interface Checkpoint { source?: string; applier_name?: string; kind: string; position_file: string; position_offset: number; commit_seq: number; source_commit_time?: string; source_position_time?: string; sync_lag_seconds?: number; updated_at: string }
interface Phase extends Pick<ProgressActivity, 'total_snapshot_rows_written' | 'total_change_rows_written'> { objects_done?: number; objects?: number; objects_planned?: number; objects_reading?: number; slowest_object?: string; slowest_elapsed_seconds?: number; scope?: 'all' | 'view'; view?: string; recorded_at?: string; capture_started_at?: string; capture_stopped?: boolean; incremental_ready?: boolean; inflight_txns?: number; snapshot_complete?: boolean; phase: ProgressActivity['phase']; table?: string; rows_read?: number; total_rows?: number; estimated_rows?: number; percent_estimated?: boolean; percent_unknown?: boolean; percent?: number; rows_per_second?: number; window_rows_per_second?: number; written_snapshot_rows?: number; written_change_rows?: number; written_rows_per_second?: number; window_seconds?: number; checkpoint_position?: string; base_changes?: number; candidate_inputs?: number; candidates?: number; view_keys?: number; upserts?: number; deletes?: number; affected_rows?: number; probe_dropped?: number; held_views?: number; view_scn?: string; view_commit_time?: string; held_txns?: number; local_keys?: number; verified_keys?: number; verify_mismatches?: number; whole_state_reads?: number; full_view_reads?: number; partition_reads?: number; view_read_rows?: number; global_view_reads?: number; partition_limit_reads?: number; partition_baseline_reads?: number; later_scn_reads?: number; resolve_seconds?: number; read_seconds?: number; source_seconds?: number; target_lookups?: number; target_state_reads?: number; target_state_rows?: number; target_state_seconds?: number }
interface Progress { native_frontier?: NativeFrontier; stages?: StageProgress; snapshot_watch?: Record<string, SnapshotWatch>; handoff?: HandoffStatus | null; object_status?: ObjectRuntimeReport; state: string; checkpoints: Checkpoint[]; last_progress: Record<string, string>; phases?: Record<string, Phase>; checkpoint_error?: string }
interface CompareProgress { log: string; files: string[]; objects?: CompareObjectRef[] | null; status?: string; trigger?: 'manual' | 'scheduled' | 'repair' | 'recheck' | 'schema-repair'; started_at?: string; finished_at?: string; current_kind?: Kind; completed_kinds?: number; total_kinds?: number; runtime_progress?: CompareRuntimeProgress | null; view_clock_refresh_minutes?: number }
interface ObjectStatistics { native_writes?: NativeWrites; write_counters_partial?: boolean; counts_stale?: boolean; source: string; kind: Kind; target: string; source_rows: number | null; target_rows: number | null; full_synced_rows: number | null; native_snapshot_rows?: number; incremental_synced_rows: number | null; difference_rows: number | null; state: string; status: string; error?: string }
interface TaskStatistics { native_writes?: NativeWrites; write_counters_partial?: boolean; write_count_since?: string; write_count_at?: string; counts_stale?: boolean; task_id: string; state: string; status: string; collected_at: string; source_rows: number | null; target_rows: number | null; full_synced_rows: number | null; incremental_synced_rows: number | null; difference_rows: number | null; lag_seconds?: number | null; count_type?: string; deferred_reason?: string; next_sample_at?: string; cached?: boolean; semantics?: Record<string, string>; objects: ObjectStatistics[] }
interface StatisticsSummary { write_counters_partial?: boolean; task_count: number; available_tasks: number; object_count: number; table_count: number; view_count: number; source_rows: number | null; target_rows: number | null; full_synced_rows: number | null; incremental_synced_rows: number | null; difference_rows: number | null; partial: boolean; collected_at: string }
interface TaskProcessMetric { pid?: number; up: boolean; resources?: ProcessResources }
interface TaskTelemetry { native_writes?: NativeWrites; snapshot_watch?: Record<string, SnapshotWatch>; object_status?: ObjectRuntimeReport; pipeline_health?: Record<string, PipelineHealth>; task_id: string; engine: Engine; state: string; collected_at: string; processes: Record<string, TaskProcessMetric>; checkpoints: Checkpoint[]; phases: Record<string, Phase>; log_errors: Record<string, number>; log_warnings: Record<string, number>; view_verify_mismatches?: Record<string, number>; log_age_seconds: Record<string, number>; progress_age_seconds?: Record<string, number>; checkpoint_error?: string; keep_alive: boolean; auto_resume: boolean; restart_count: number; restart_streak: number; last_restart_at?: string; last_exit_reason?: string; next_restart_at?: string }
interface MetricHistoryPoint { incremental_bytes?: number; incremental_bytes_per_second?: number; write_counters_partial?: boolean; write_count_since?: string; collector_rss_bytes?: number; collector_heap_bytes?: number; collector_cpu_percent?: number; collector_gc_cpu_percent?: number; collected_at: string; state: string; phase?: string; throughput_rows_per_second: number; incremental_rows_per_second?: number; lag_seconds?: number; sync_lag_seconds?: number; source_rows?: number; target_rows?: number; full_synced_rows?: number; incremental_synced_rows?: number; difference_rows?: number; source_cpu_percent?: number; source_memory_percent?: number; source_io_mib_per_second?: number; target_cpu_percent?: number; target_memory_percent?: number; target_io_mib_per_second?: number; process_up: number; process_total: number; log_errors: number; log_warnings: number; restart_count: number }
interface TaskMetricHistory { task_id: string; range: HistoryRange; from: string; to: string; sample_seconds: number; retention_days: number; available_points: number; points: MetricHistoryPoint[] }
interface ResyncPlan { challenge: string; expires_at: string; task_id: string; task_name: string; target_address: string; target_database?: string; target_objects: string[]; confirmation_text: string; reset_action?: string }
type HistoryRange = '1h' | '6h' | '24h' | '7d';
type SnapshotSpeed = 'low' | 'medium' | 'high';
type SnapshotConcurrency = 1 | 2 | 4 | 8;
type TargetTableMode = 'auto' | 'existing' | 'managed';
interface MetricChartSeries { name: string; color: string; data: Array<number | null>; axis?: 0 | 1; dashed?: boolean }

const apiBase = import.meta.env.VITE_API_BASE ?? '';
const oracleDefaults = {
  address: import.meta.env.VITE_ORACLE_ADDRESS ?? '',
  service: import.meta.env.VITE_ORACLE_SERVICE ?? '',
  pdb: import.meta.env.VITE_ORACLE_PDB ?? '',
};
const engineMeta: Record<Engine, { label: string; address: string; database: string; note: string }> = {
  tidb: { label: 'TiDB', address: 'tidb-host:4000', database: '数据库（可选）', note: '固定 TSO 全量快照接续原生 TiCDC 增量；当前支持同名基表。' },
  oracle: { label: 'Oracle', address: 'oracle-host:1521', database: 'CDB / PDB', note: communityEdition ? '从一致性快照接续普通表增量。' : '从一致性快照接续增量变更；支持表和带唯一键的视图。' },
  mysql: { label: 'MySQL', address: 'mysql-host:3306', database: '数据库（可选）', note: '从一致性快照接续增量变更；可跨 Schema 选择对象。' },
  postgres: { label: 'PostgreSQL', address: 'postgres-host:5432', database: '数据库', note: '从一致性快照接续增量变更；数据库名必填。' },
  mssql: { label: 'SQL Server', address: 'sqlserver-host:1433', database: '数据库', note: communityEdition ? '从一致性快照接续普通表增量，支持断点恢复。' : '从一致性快照接续增量变更；支持表、视图和断点恢复。' },
};
const engineOptions: Engine[] = ['oracle', 'mysql', 'postgres', 'mssql', 'tidb'];
const dataSourceOptions = [
  ...engineOptions.map(value => ({ value, label: engineMeta[value].label })),
  ...(communityEdition ? [] : [
    { value: 'dameng', label: '达梦' },
    { value: 'yashandb', label: '崖山' },
    { value: 'oceanbase', label: 'OceanBase MySQL 租户' },
  ]),
];
function isTaskDataSource(type: DataSourceType): type is Engine {
  return engineOptions.includes(type as Engine);
}
function canConfigureDataSource(type: DataSourceType) {
  return !communityEdition || isTaskDataSource(type);
}
const historyRanges: Array<{ value: HistoryRange; label: string }> = [{ value: '1h', label: '1 小时' }, { value: '6h', label: '6 小时' }, { value: '24h', label: '24 小时' }, { value: '7d', label: '7 天' }];
class SyncAPIError extends Error {
  constructor(message: string, readonly status: number) { super(message); }
}
async function syncAPI<T>(path: string, method = 'GET', data?: unknown): Promise<T> {
  const response = await fetch(`${apiBase}/api/ticdc${path}`, {
    method,
    headers: { 'Content-Type': 'application/json', ...(getAuthToken() ? { Authorization: `Bearer ${getAuthToken()}` } : {}) },
    body: data === undefined ? undefined : JSON.stringify(data),
  });
  if (response.status === 401) {
    setAuthToken('');
    window.location.reload();
    throw new Error('登录状态已过期，正在重新连接');
  }
  if (!response.ok) {
    const text = await response.text();
    let message = text || `HTTP ${response.status}`;
    try { message = JSON.parse(text).error || message; } catch { /* plain text error */ }
    throw new SyncAPIError(message, response.status);
  }
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

const mode = ref<Mode>(props.section);
const createStep = ref<1 | 2 | 3>(1);
const tasks = ref<Task[]>([]);
const taskListMode = computed(() => mode.value === 'tasks');
const panelRoot = ref<HTMLElement>();
const taskListHeading = ref<HTMLHeadingElement>();
const newTaskButton = ref<HTMLButtonElement>();
const taskSearchInput = ref<HTMLInputElement>();
type TaskListFocus = {action: 'new'} | {action: 'progress' | 'logs'; id: string};
let taskListFocus: TaskListFocus | undefined;
const restoredTaskList = readTaskListView(props.draftScope);
const emptyTaskList = computed(() => tasksLoaded.value && !tasks.value.length && currentTaskPage.value?.total === 0 && !taskQuickFilter.value && !taskFiltersActive.value && !taskPageError.value);
function openTaskCreation() {
  if (!props.canManage) return;
  taskListFocus = {action: 'new'};
  emit('navigate', '/sync/tasks/new');
}
function openTaskListDetail(id: string, action: 'progress' | 'logs') {
  taskListFocus = {action, id};
  void openDetail(id, action);
}
const dataSources = ref<DataSource[]>([]);
const dataSourceReadState = ref<'loading' | 'ready' | 'failed'>('loading');
let dataSourceReadID = 0, appliedDataSourceReadID = 0, settledDataSourceReadID = 0;
const editingDataSourceID = ref('');
const editingSource = computed(() => dataSources.value.find(item => item.id === editingDataSourceID.value));
const dataSourceFormOpen = ref(false);
const dataSourceDialog = ref<HTMLElement | null>(null);
let dataSourceReturnFocus: HTMLElement | null = null;
const dataSourceSearch = ref('');
const dataSourceTypeFilter = ref('all');
const dataSourceProbeReceipt = ref<{ id: string; revision: string; previousTestedAt?: string; outcome: 'connected' | 'unconfirmed'; detail?: string }>();
const dataSourcePage = ref(1);
const dataSourcePageSize = 10;
const taskKindFilter = ref(restoredTaskList.kind);
const dataSourceTaskFilter = ref(restoredTaskList.source);
const createRoot = ref<HTMLElement | null>(null);
const sourceValidationAttempted = ref(false);
const targetValidationAttempted = ref(false);
const deleteCandidate = ref<{ kind: 'task' | 'datasource'; id: string; name: string } | null>(null);
const deleteDialog = ref<HTMLElement | null>(null);
let deleteReturnFocus: HTMLElement | null = null;
interface RuntimeInfo { web_version: string; web_revision?: string; web_modified?: boolean; ticdc_version: string; ticdc_revision?: string; ticdc_error?: string; source_version?: string; source_revision?: string; source_error?: string; viewcdc_revision?: string; viewcdc_error?: string; timezone: string; utc_offset: string; server_time: string }
const runtimeInfo = ref<RuntimeInfo | null>(null);
const runtimeVersionCards = computed(() => {
  const info = runtimeInfo.value;
  if (!info) return [];
  const webRevision = info.web_revision
    ? `${info.web_revision.slice(0, 12)}${info.web_modified ? '（含本地修改）' : ''}`
    : '';
  const webBuildVersion = info.web_version && info.web_version !== 'development' ? info.web_version : '';
  const engine = (label: string, compatibility: string, version?: string, revision?: string, error?: string) => {
    const build = revision?.slice(0, 12);
    return {
      label,
      value: communityEdition && (version || (build && !error)) ? 'TiBridge Engine CE' : version || error || '未知',
      detail: communityEdition
        ? [version && `${compatibility} 兼容版本 ${version}`, build && `构建 ${build}`].filter(Boolean).join(' · ')
        : build,
    };
  };
  return [
    {
      label: communityEdition ? 'Web 控制台' : 'Web 版本',
      value: communityEdition ? ['TiBridge Web CE', webBuildVersion].filter(Boolean).join(' ') : info.web_version,
      detail: communityEdition && !webBuildVersion ? ['开发构建', webRevision].filter(Boolean).join(' · ') : webRevision,
    },
    engine(communityEdition ? 'TiDB 同步引擎' : 'TiCDC 版本', 'TiCDC', info.ticdc_version, info.ticdc_revision, info.ticdc_error),
    engine(communityEdition ? '外部源同步引擎' : '外部源引擎 cdc-source', 'cdc-source', info.source_version, info.source_revision, info.source_error),
  ];
});
const runtimeError = ref('');
const metricsConfigLoading = ref(false);
const metricsConfigReadFailed = ref(false);
const metricsCandidateError = ref('');

const tasksLoaded = ref(false);
const taskLoadError = ref('');
const catalog = ref<CatalogObject[]>([]);
const objectEditorOpen = ref(false);
// Changing the View keys of a started task in place.
const addingTable = ref(false);
const objectEditCatalog = ref<CatalogObject[]>([]);
const objectEditFilter = ref('');
const objectEditSchema = ref('');
const pdbs = ref<PDBInfo[]>([]);
const preflight = ref<Preflight | null>(null);
const taskPreflight = ref<Preflight | null>(null);
const pendingPreflights = ref(new Set<string>());
const preflightRequests = new Map<string, Promise<Preflight>>();
const taskPreflightLoading = computed(() => pendingPreflights.value.has(selectedID.value));
const metrics = ref<{ source: MetricSet; target: MetricSet; ticdc?: TaskTelemetry } | null>(null);
const taskTelemetry = ref<TaskTelemetry[]>([]);
const telemetryClock = ref(Date.now());
const telemetryRefreshFailed = ref(false);
const telemetryLoading = ref(false);
let telemetryRequestID = 0;
const captureReport = ref<CaptureReport | null>(null);
const captureError = ref('');
const captureLoading = ref(false);
const oracleSessions = ref<OracleSessionReport | null>(null);
const oracleSessionsError = ref('');
const oracleSessionsLoading = ref(false);
let captureRequestID = 0;
let oracleSessionsRequestID = 0;
const oracleSlowSQL = ref<OracleSlowSQLReport | null>(null);
const oracleSlowSQLError = ref('');
const oracleSlowSQLLoading = ref(false);
let oracleSlowSQLRequestID = 0;
const historyReceipt = ref<{ scope: string; data: TaskMetricHistory }>();
const historyFailure = ref<{ scope: string; detail: string }>();
const pendingHistoryScope = ref('');
const historyRange = ref<HistoryRange>('1h');
let historyRequestID = 0;
let metricsRequestID = 0;
let statisticsRequestID = 0;
const pendingStatistics = new Set<string>();
const metricsConfig = ref<MetricsConfig | null>(null);
const metricTargets = ref<MetricTargets | null>(null);
const license = ref<LicenseStatus | null>(null);
const licenseInput = ref<HTMLInputElement | null>(null);
const hostMetrics = ref<HostMetrics | null>(null);
const capabilities = ref<OracleCapabilities | null>(null);
const capabilitiesLoading = ref(false);
let capabilitiesRequest: Promise<void> | undefined;
const availableTargetEngines = computed(() => engineOptions.filter(engine => engine === 'tidb' || capabilities.value?.target_engines?.includes(engine)));
const capabilityError = ref('');
function engineReadiness(ready: boolean | undefined) {
  if (capabilitiesLoading.value) return { label: '检测中', tone: '' };
  if (ready === true) return { label: '就绪', tone: 'ok' };
  if (ready === false) return { label: '不可用', tone: 'bad' };
  if (capabilityError.value) return { label: '检测失败', tone: 'bad' };
  return { label: '待检测', tone: '' };
}
const ordinaryTableReadiness = computed(() => [
  { engine: 'oracle', label: 'Oracle', sync: engineReadiness(capabilities.value?.table_sync_ready), compare: engineReadiness(capabilities.value?.compare_ready) },
  { engine: 'mssql', label: 'SQL Server', sync: engineReadiness(capabilities.value?.mssql_table_sync_ready), compare: engineReadiness(capabilities.value?.mssql_compare_ready) },
]);
const metricsURL = ref('');
const passwordForm = reactive({ currentPassword: '', newPassword: '', confirmPassword: '' });
// The login captcha, switched on the settings page; null when the account
// may not read the login settings.
const loginSettings = ref<LoginSettings | null>(null);
const captchaSwitching = ref(false);
const detailText = ref('');
const compareLog = ref<HTMLElement | null>(null);
const diffPreview = ref<{ taskID: string; taskName: string; name: string; text: string; loading: boolean; error: string } | null>(null);
const diffPreviewDialog = ref<HTMLElement | null>(null);
let diffPreviewRequestID = 0;
let diffPreviewReturnFocus: HTMLElement | null = null;
const progress = ref<Progress | null>(null);
const statistics = ref<TaskStatistics | null>(null);
const snapshotReadRows = computed(() => {
  const stages = progress.value?.stages;
  const stats = statistics.value;
  if (stats?.full_synced_rows === 0 && stats.write_count_since === stages?.write_count_since) {
    return completedSnapshotReadTotal(stats.objects, stages);
  }
});
const scnRecovery = ref<SCNRecoveryReport>();
let statisticsSuccessKey = '', exactStatisticsTask = '';
function updateSCNRecovery(report: SCNRecoveryReport) {
  if (report.taskID !== metricsTask.value?.id) return;
  scnRecovery.value = report;
  const key = `${report.taskID}:${report.status.last_success_at || ''}`;
  if (mode.value === 'detail' && detailTab.value === 'progress' && report.status.state === 'completed' && report.status.last_success_at && key !== statisticsSuccessKey) {
    statisticsSuccessKey = key;
    void loadStatistics(true);
  }
}
const selectedSCNStatus = computed(() => scnRecovery.value?.taskID === metricsTask.value?.id ? scnRecovery.value?.status : undefined);
const currentIncrementalRows = computed(() => !statistics.value?.write_count_since && selectedSCNStatus.value?.counters ? (statistics.value?.incremental_synced_rows || 0) + selectedSCNStatus.value.counters.written : statistics.value?.incremental_synced_rows);
function objectIncrementalRows(item: ObjectStatistics) {
  const extra = statistics.value?.write_count_since ? undefined : selectedSCNStatus.value?.counters?.objects?.[item.source];
  return extra === undefined ? item.incremental_synced_rows : (item.incremental_synced_rows || 0) + extra;
}
const statisticsSummary = ref<StatisticsSummary | null>(null);
const statisticsError = ref('');
const statisticsPage = ref(1);
const statisticsPageSize = 8;
const diagnostics = ref<Diagnostics | null>(null);
const diffFiles = ref<string[]>([]);
const compareProgress = ref<CompareProgress | null>(null);
const compareRuntime = computed(() => compareRuntimeView(compareProgress.value?.runtime_progress, compareProgress.value?.status));
const selectedID = ref('');
const repairCandidate = ref<Task | null>(null);
const compareCandidate = ref<Task | null>(null);
const compareOptions = computed(() => displayedObjects(compareCandidate.value));
const compareHasViews = computed(() => compareOptions.value.some(object => object.kind === 'view'));
const compareDialog = ref<HTMLElement>();
let compareReturnFocus: HTMLElement | null = null;
const compareRecheck = ref(false);
const compareMissingCount = ref(0);
const filterCandidate = ref<Task | null>(null);
const compareSelectedKeys = ref<Set<string>>(new Set());
const compareObjectSearch = ref('');
const compareObjectKind = ref<'all' | Kind>('all');
const cloneCandidate = ref<Task | null>(null);
const cloneForm = reactive({ name: '', targetSchema: '' });
const cloneError = ref('');
interface BaselineCandidate {
  task_id: string; task_name: string; state: string; mode: string; target_objects: string[];
  can_resume: boolean; can_reset: boolean; reason: string; fingerprint?: string;
  points: { kind: string; position: string }[];
}
const baselineRecovery = ref<{ task: Record<string, unknown>; candidates: BaselineCandidate[] } | null>(null);
const baselineHasActions = computed(() => baselineRecovery.value?.candidates.some(candidate => candidate.can_resume || candidate.can_reset));
const resyncCandidate = ref<Task | null>(null);
const resyncPlan = ref<ResyncPlan | null>(null);
const resyncStage = ref<1 | 2>(1);
const resyncImpactConfirmed = ref(false);
const resyncFinalConfirmed = ref(false);
const resyncConfirmationText = ref('');
const detailTab = ref<DetailTab>('logs');
const taskDetailScope = computed(() => mode.value === 'detail' ? selectedID.value : '');
const detailRead = ref({ ready: false, pending: false, error: '' });
let detailReadID = 0;
let detailTaskVersion = 0;
const search = ref(restoredTaskList.search);
const statusFilter = ref(restoredTaskList.state);
const taskQuickFilter = ref<TaskQuickFilter>();
const taskQuickLimit = ref(10);
const lastTaskPage = ref<{ query: string; filters: string; items: Task[]; total: number }>();
const taskPageFailure = ref<{ query: string; detail: string }>();
const pendingTaskPageQuery = ref('');
const lastComparePage = ref<{ query: string; filters: string; items: Task[]; total: number }>();
const comparePageFailure = ref<{ query: string; detail: string }>();
const pendingComparePageQuery = ref('');
let taskListRequestID = 0;
let compareListRequestID = 0;
const taskPage = ref(restoredTaskList.page);
const taskPageSize = ref(restoredTaskList.pageSize);
const compareSearch = ref('');
const comparePage = ref(1);
const comparePageSize = ref(10);
const catalogFilter = ref('');
const catalogSchema = ref('');
const catalogKind = ref<'all' | Kind>('all');
const showSystemObjects = ref(false);
const busy = ref('');
const error = ref('');
const errorDialog = ref<HTMLDialogElement>();
let actionTrigger: HTMLElement | null = null;
// Submitting disables the focused button before an asynchronous error can open the dialog.
watch(busy, action => {
  if (action) actionTrigger = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  else if (!error.value) actionTrigger = null;
}, { flush: 'sync' });
watch(error, message => {
  const dialog = errorDialog.value;
  if (!dialog) return;
  if (message && !dialog.open) dialog.showModal();
  else if (!message && dialog.open) {
    dialog.close();
    if (document.activeElement === document.body && actionTrigger?.isConnected) {
      actionTrigger.focus({ preventScroll: true });
    }
    actionTrigger = null;
  }
}, { flush: 'post' });
const success = ref('');
const taskFormDefaults = {
  incrementalOnly: false,
  id: '', name: '', engine: 'oracle' as Engine, targetEngine: 'tidb' as Engine,
  sourceDataSourceID: '', targetDataSourceID: '', tidbCDCAddress: '', tidbPDAddress: '', tidbTimeZone: 'UTC', mysqlFailoverUUIDs: '',
  sourceAddress: oracleDefaults.address, sourceDatabase: '', sourceService: oracleDefaults.service, sourcePDB: oracleDefaults.pdb, sourcePDBService: '', sourceUser: '', sourcePassword: '', sourceInstance: '',
  targetAddress: '', targetUser: '', targetPassword: '', targetSchema: '', targetSchemaDefault: '', targetInstance: '', targetDatabase: '', targetService: '', compareInterval: 0, compareDailyTime: '02:00', exactNumbers: true,
  pgOrderedCommit: false, snapshotConsistent: false, objectFailurePolicy: 'stop' as 'stop' | 'isolate', errorStuckMinutes: 0, snapshotSpeed: 'medium' as SnapshotSpeed, snapshotConcurrency: 1 as SnapshotConcurrency, snapshotSliceRows: '' as '' | number, schemaRecovery: 'off' as 'off' | 'follow', schemaRecoveryTarget: 'archive' as 'archive' | 'overwrite', schemaRecoveryFallbackMinutes: 0, selfHealMode: 'off' as 'off' | 'auto' | 'legacy', selfHealIntervalMinutes: 30, mssqlRetireOwnedCDC: false, mssqlAddedColumns: 'follow' as 'follow' | 'stop',
  targetTableMode: 'auto' as TargetTableMode, targetTableDDL: '', logminerDuty: 0.1, logminerMaxDelaySeconds: 5, logminerLagSeconds: 5, logminerContinuous: true, oracleFlashback: 'auto' as OracleFlashback, logminerTxnState: false, oracleQueryTimeoutMinutes: 30, oracleReadTimeoutMinutes: 6, preflightTimeoutMinutes: 10, pprofKind: '' as '' | Kind, pprofAddr: '',
  captureMode: 'log' as CaptureMode, wmPollSeconds: 2, wmMaxPollSeconds: 2, wmSafetyLagSeconds: 1, wmWholeReadSeconds: 60, wmFullCompareMaxRows: 20000, wmOpenTxnMaxWaitMinutes: 10, wmFullCompareHours: 168, wmFingerprint: 'auto' as 'auto' | 'on' | 'off', wmSnapshotPreset: 'all' as 'all' | 'year' | '30' | '90' | '365' | 'custom', wmSnapshotFrom: '', wmSnapshotTo: '', wmHandoff: 'off' as HandoffMode, wmHandoffCheckSeconds: 60, wmHandoffVerify: 'auto' as HandoffVerify,
};
const form = reactive({ ...taskFormDefaults });
const startPoint = ref<IncrementalStart>({ mode: 'current', zone: 'Asia/Shanghai', baseline_confirmed: false });
const resolvedPoint = ref<IncrementalStart | null>(null);
let resolutionVersion = 0;
watch(() => form.incrementalOnly ? [form, catalog.value, startPoint.value] : null, () => {
  if (form.incrementalOnly || resolvedPoint.value) {
    resolutionVersion++;
    resolvedPoint.value = null;
  }
}, { deep: true });
watch(() => [form.engine, form.incrementalOnly], () => {
  startPoint.value = { mode: 'current', zone: 'Asia/Shanghai', baseline_confirmed: false };
}, { flush: 'sync' });
watch(() => [form.engine, form.targetEngine, form.incrementalOnly, form.targetTableMode, form.objectFailurePolicy], () => {
  if (!form.incrementalOnly) return;
  Object.assign(form, { targetTableMode: 'existing', targetTableDDL: '', objectFailurePolicy: 'stop',
    schemaRecovery: 'off', schemaRecoveryFallbackMinutes: 0, selfHealMode: 'off', pgOrderedCommit: false,
    mssqlAddedColumns: 'stop', snapshotConcurrency: 1, tidbTimeZone: 'UTC' });
});
const sourceTableReadiness = computed(() => ordinaryTableReadiness.value.find(item => item.engine === form.engine));
const createCatalogLoading = ref(false);
const createCatalogNeedsReload = ref(false);
let createCatalogGeneration = 0;
const createCatalogSource = computed(() => {
  if (mode.value !== 'create') return null;
  return [form.engine, form.captureMode, form.sourceDataSourceID, ...Object.values(sourceEndpoint()),
    ...(form.engine === 'tidb' ? [form.tidbCDCAddress.trim(), form.tidbPDAddress.trim(), form.tidbTimeZone.trim()] : [])];
});
function clearCreateCatalog(sourceChanged = false) {
  createCatalogGeneration++;
  createCatalogNeedsReload.value = sourceChanged && (createCatalogNeedsReload.value || createCatalogLoading.value || !!preflight.value || catalog.value.length > 0);
  createCatalogLoading.value = false;
  preflight.value = null;
  catalog.value = [];
  baselineRecovery.value = null;
  catalogFilter.value = ''; catalogSchema.value = ''; catalogKind.value = 'all'; showSystemObjects.value = false;
}
watch(createCatalogSource, (current, previous) => {
  if (current && previous && current.length === previous.length && current.every((value, i) => value === previous[i])) return;
  clearCreateCatalog(!!current && !!previous);
}, { flush: 'sync' });
const dataSourceForm = reactive({ name: '', type: 'mysql' as DataSourceType, address: '', database: '', service: '', pdb: '', pdbService: '', user: '', password: '', instance: '', primaryDataSourceID: '', enabled: true });
const dataSourceSaveError = ref('');
const handoffEdit = reactive<HandoffForm>({ ...defaultHandoffForm });
const recoveryForm = reactive({ errorStuckMinutes: 0, snapshotSpeed: 'medium' as SnapshotSpeed, snapshotConcurrency: 1 as SnapshotConcurrency, snapshotSliceRows: '' as '' | number, schemaRecovery: 'off' as 'off' | 'follow', schemaRecoveryTarget: 'archive' as 'archive' | 'overwrite', schemaRecoveryFallbackMinutes: 0, selfHealMode: 'off' as 'off' | 'auto' | 'legacy', selfHealIntervalMinutes: 30, mssqlRetireOwnedCDC: false, mssqlAddedColumns: 'follow' as 'follow' | 'stop' });
const tidbTimeZoneForm = ref('UTC');
const targetTableForm = reactive({ mode: 'auto' as TargetTableMode, ddl: '', allowDefaultLoss: false });

function loadTargetTableForm(task: Task) {
  targetTableForm.mode = task.target_table_mode || 'auto';
  targetTableForm.ddl = task.target_table_ddl || '';
  targetTableForm.allowDefaultLoss = task.allow_default_loss === true;
}
const performanceForm = reactive({ logminerDuty: 0.1, logminerMaxDelaySeconds: 5, logminerLagSeconds: 5, logminerContinuous: true, oracleFlashback: 'auto' as OracleFlashback, logminerTxnState: false, oracleQueryTimeoutMinutes: 30, oracleReadTimeoutMinutes: 6, preflightTimeoutMinutes: 10, pprofKind: '' as '' | Kind, pprofAddr: '' });
const detailTabs: DetailTab[] = ['progress', 'diagnostics', 'logs', 'diff', 'preflight', 'config', 'rollback'];
const detailTabLabels: Record<DetailTab, string> = { progress: '同步进度', diagnostics: '运行诊断', logs: '运行日志', diff: '校验差异', preflight: '权限预检', config: '任务配置', rollback: '回退检查' };
let routeReady = false;

function sectionPath(section: Section) {
  return `/sync/${section === 'tasks' ? 'tasks' : section}`;
}

function navigateToSection(section: Section = props.section) {
  emit('navigate', sectionPath(section));
}

const formReturnSection = computed(() => mode.value === 'create' && new URL(props.routePath, window.location.origin).searchParams.get('from') === 'datasources' ? 'datasources' : props.section);

const settingsLinks = computed(() => [
  { id: 'overview', label: communityEdition ? '版本' : '授权与版本', path: '/sync/settings' },
  { id: 'engine', label: '引擎与指标', path: '/sync/settings?tab=engine' },
  { id: 'security', label: '登录安全', path: '/sync/settings?tab=security' },
]);
const settingsTab = computed(() => {
  const tab = new URLSearchParams(props.routePath.split('?')[1]).get('tab');
  if (tab === 'engine' || tab === 'security') return tab;
  return 'overview';
});
const monitorReturnPath = computed(() => {
  const route = new URL(props.routePath, window.location.origin);
  if (mode.value !== 'detail' || route.searchParams.get('from') !== 'monitor' || !selectedID.value) return '';
  const params = new URLSearchParams({ task: selectedID.value, range: route.searchParams.get('range') || '1h' });
  return `/sync/monitor?${params}`;
});
const syncLocation = computed(() => {
  const tasks = { parent: '同步任务', path: '/sync/tasks' };
  if (monitorReturnPath.value) return { parent: '运行监控', path: monitorReturnPath.value, current: '任务详情' };
  if (mode.value === 'detail' && props.section === 'compare') return { parent: '数据校验', path: '/sync/compare', current: '校验详情' };
  if (mode.value === 'detail' && props.section === 'tasks') return { ...tasks, current: '任务详情' };
  return null;
});

function taskDetailPath(id: string, tab: DetailTab) {
  const section = props.section === 'compare' ? 'compare' : 'tasks';
  const path = `/sync/${section}/${encodeURIComponent(id)}/${tab}`;
  if (props.section !== 'monitor' && !monitorReturnPath.value) return path;
  const range = props.section === 'monitor' ? historyRange.value : new URLSearchParams(props.routePath.split('?')[1]).get('range') || '1h';
  return `${path}?${new URLSearchParams({ from: 'monitor', range })}`;
}

function monitorRoutePath() {
  const params = new URLSearchParams();
  if (selectedID.value) params.set('task', selectedID.value);
  params.set('range', historyRange.value);
  return `/sync/monitor?${params.toString()}`;
}

function persistMonitorRoute() {
  if (props.section !== 'monitor') return;
  const path = monitorRoutePath();
  if (props.routePath !== path) emit('navigate', path, true);
}

function openTaskMonitor(id: string) {
  emit('navigate', `/sync/monitor?task=${encodeURIComponent(id)}&range=1h`);
}

let initializedCreatePath = '';
let createRouteGeneration = 0;
const manualTargetEntry = ref(false);
const prefilledSourceEntry = ref(false);
const fastTargetSelection = computed(() => prefilledSourceEntry.value && !!form.sourceDataSourceID);
async function applyPanelRoute(previousPath?: string) {
  const path = props.routePath;
  const route = new URL(path, window.location.origin);
  const parts = route.pathname.split('/').filter(Boolean);
  const area = parts[1];
  const taskID = parts[2];
  const requestedTab = parts[3];
  if (area === 'tasks' && taskID === 'new') {
    // Initial task loading reapplies the route. Preserve edits and the current
    // step when that happens after the user has already started the wizard.
    if (initializedCreatePath === path && mode.value === 'create') return;
    error.value = '';
    initializedCreatePath = path;
    const generation = ++createRouteGeneration;
    const isCurrent = () => createRouteGeneration === generation && props.routePath === path && mode.value === 'create';
    initializeCreate();
    manualTargetEntry.value = false; prefilledSourceEntry.value = false;
    const sourceID = route.searchParams.get('source');
    const targetID = route.searchParams.get('target');
    if (sourceID || targetID) {
      const loaded = await loadDataSources(isCurrent, () => { error.value = '无法读取已保存的连接，请返回后重试，或手动填写连接。'; });
      if (!isCurrent()) return;
      if (loaded) {
        const source = dataSources.value.find(item => item.id === sourceID && item.enabled && isTaskDataSource(item.type));
        const savedTarget = dataSources.value.find(item => item.id === targetID && item.enabled && isTaskDataSource(item.type));
        if (savedTarget && savedTarget.type !== 'tidb' && !capabilities.value) await loadCapabilities();
        if (!isCurrent()) return;
        const target = savedTarget && availableTargetEngines.value.includes(savedTarget.type as Engine) ? savedTarget : undefined;
        if (source) { setEngine(source.type as Engine); form.sourceDataSourceID = source.id; applySourceDataSource(); form.name = `${source.name} 同步`; }
        if (target) { setTargetEngine(target.type as Engine); form.targetDataSourceID = target.id; applyTargetDataSource(); }
        if ((sourceID && !source) || (targetID && !target)) error.value = '无法使用所选连接，请在向导中重新选择源库或目标库。';
      }
    }
    if (route.searchParams.get('capture') === 'snapshot') setCaptureMode('snapshot');
    if (route.searchParams.get('from') === 'datasources' && sourceID && form.sourceDataSourceID === sourceID && form.engine !== 'tidb' && !Object.keys(sourceStepErrors()).length) {
      prefilledSourceEntry.value = true;
      await goCreateStep(2);
      await focusCreateStep(isCurrent);
    }
    return;
  }
  error.value = '';
  initializedCreatePath = '';
  createRouteGeneration++;
  if ((area === 'tasks' || area === 'compare') && taskID) {
    if (requestedTab === 'error') {
      emit('navigate', '/' + [...parts.slice(0, 3), 'logs'].join('/') + route.search + route.hash, true);
      return;
    }
    try {
      selectedID.value = decodeURIComponent(taskID);
    } catch {
      selectedID.value = taskID;
    }
    detailTab.value = detailTabs.includes(requestedTab as DetailTab) ? requestedTab as DetailTab : area === 'compare' ? 'diff' : 'progress';
    mode.value = 'detail';
    const task = tasks.value.find(item => item.id === selectedID.value);
    if (task) {
      tidbTimeZoneForm.value = task.tidb_time_zone || 'UTC'; loadTargetTableForm(task);
      recoveryForm.errorStuckMinutes = task.error_stuck_minutes || 0;
      Object.assign(handoffEdit, handoffForm(task.watermark));
      recoveryForm.snapshotSpeed = task.snapshot_speed || 'high';
      recoveryForm.snapshotConcurrency = task.snapshot_concurrency || 1; recoveryForm.snapshotSliceRows = task.snapshot_slice_rows ?? '';
      recoveryForm.schemaRecovery = task.schema_recovery || 'off';
      recoveryForm.schemaRecoveryTarget = task.schema_recovery_target || 'archive';
      recoveryForm.schemaRecoveryFallbackMinutes = task.schema_recovery_fallback_minutes || 0;
      recoveryForm.selfHealIntervalMinutes = task.self_heal_interval_minutes || 0;
      recoveryForm.selfHealMode = task.self_heal_mode || 'legacy';
      recoveryForm.mssqlRetireOwnedCDC = !!task.mssql_retire_owned_cdc; recoveryForm.mssqlAddedColumns = task.mssql_added_columns || 'follow'; performanceForm.logminerDuty = task.logminer_duty ?? 0.1; performanceForm.logminerMaxDelaySeconds = task.logminer_max_delay_seconds ?? 5; performanceForm.logminerLagSeconds = task.logminer_lag_seconds ?? 5; performanceForm.logminerContinuous = task.logminer_continuous ?? true; performanceForm.oracleFlashback = task.oracle_flashback || 'auto'; performanceForm.logminerTxnState = !!task.logminer_txn_state; performanceForm.oracleQueryTimeoutMinutes = task.oracle_query_timeout_minutes || 30; performanceForm.oracleReadTimeoutMinutes = task.oracle_read_timeout_minutes || 6; performanceForm.preflightTimeoutMinutes = task.preflight_timeout_minutes ?? 10;

      performanceForm.pprofKind = task.pprof_kind || '';
      performanceForm.pprofAddr = task.pprof_addr || '';
    }
    if (routeReady) {
      await Promise.all([
        task ? undefined : loadTasks(),
        loadDetail(),
        loadMetrics(),
        loadTaskTelemetry(),
        loadCaptures(),
        loadOracleSessions(),
        loadOracleSlowSQL(),
      ]);
    }
    return;
  }
  if (area === 'monitor') {
    selectedID.value = route.searchParams.get('task') || '';
    const requestedRange = route.searchParams.get('range');
    historyRange.value = historyRanges.some(item => item.value === requestedRange) ? requestedRange as HistoryRange : '1h';
  }
  mode.value = props.section;
  if (!routeReady) return;
  if (props.section === 'tasks') await refreshTaskOverview();
	if (props.section === 'datasources') await loadDataSources();
  if (props.section === 'monitor') {
    if (previousPath && previousPath.split('?')[0] !== '/sync/monitor') await loadTasks();
    if (props.section === 'monitor') await refreshMonitoring();
  }
  if (props.section === 'settings') {
    if (settingsTab.value === 'engine') await loadMetricsConfig();
    else if (settingsTab.value === 'security') await loadLoginSettings();
    else if (settingsTab.value === 'overview') await Promise.all([loadLicense(), loadRuntimeInfo()]);
  }
}

watch(() => [props.section, props.routePath] as const, (_route, previous) => applyPanelRoute(previous[1]));

const recentTasks = computed(() => recentCreatedTasks(tasks.value));
const formalTaskCount = computed(() => tasks.value.filter(task => !task.test_only).length);
const testTaskCount = computed(() => tasks.value.filter(task => task.test_only).length);
const filteredDataSources = computed(() => dataSources.value.filter(item =>
  (dataSourceTypeFilter.value === 'all' || item.type === dataSourceTypeFilter.value) &&
  `${item.name} ${item.type} ${item.endpoint.address} ${item.endpoint.user}`.toLowerCase().includes(dataSourceSearch.value.trim().toLowerCase())));
const dataSourcePageCount = computed(() => Math.max(1, Math.ceil(filteredDataSources.value.length / dataSourcePageSize)));
const pagedDataSources = computed(() => filteredDataSources.value.slice((dataSourcePage.value - 1) * dataSourcePageSize, dataSourcePage.value * dataSourcePageSize));
watch([dataSourceSearch, dataSourceTypeFilter], () => { dataSourcePage.value = 1; });
watch(dataSourcePageCount, () => { dataSourcePage.value = Math.min(dataSourcePage.value, dataSourcePageCount.value); });

const taskPageFilters = computed(() => new URLSearchParams({
  page_size: String(taskPageSize.value), search: search.value.trim(), state: statusFilter.value, kind: taskKindFilter.value, data_source: dataSourceTaskFilter.value,
}).toString());
const taskPageQuery = computed(() => `${taskPageFilters.value}&page=${taskPage.value}`);
const currentTaskPage = computed(() => lastTaskPage.value?.query === taskPageQuery.value ? lastTaskPage.value : undefined);
const taskPageError = computed(() => taskPageFailure.value?.query === taskPageQuery.value ? taskPageFailure.value.detail : '');
const taskPageTotal = computed(() => lastTaskPage.value?.filters === taskPageFilters.value ? lastTaskPage.value.total : 0);
const taskPageCount = computed(() => Math.max(1, Math.ceil(taskPageTotal.value / taskPageSize.value)));
const taskPageStart = computed(() => (taskPage.value - 1) * taskPageSize.value);
const taskFiltersActive = computed(() => !!search.value.trim() || statusFilter.value !== 'all' || taskKindFilter.value !== 'all' || !!dataSourceTaskFilter.value);
function clearTaskFilters() {
  search.value = ''; statusFilter.value = 'all'; taskKindFilter.value = 'all'; dataSourceTaskFilter.value = ''; taskPage.value = 1;
}
function changeTaskPage(page: number) {
  taskPage.value = Math.min(taskPageCount.value, Math.max(1, page));
}
watch([search, statusFilter, taskPageSize, taskKindFilter, dataSourceTaskFilter], () => { taskPage.value = 1; });
// A restored page is only out of range after a successful response for its own query.
watch(currentTaskPage, page => { if (page) changeTaskPage(taskPage.value); });
watch([search, statusFilter, taskKindFilter, dataSourceTaskFilter, taskPage, taskPageSize], ([search, state, kind, source, page, pageSize]) => {
  saveTaskListView(props.draftScope, {search, state, kind, source, page, pageSize});
}, {flush: 'post'});
watch([taskListMode, currentTaskPage, emptyTaskList, taskPageError, pendingTaskPageQuery], ([active, page, empty, pageError]) => {
  if (!active || !taskListFocus || (!page && !empty && !pageError)) return;
  const origin = taskListFocus;
  taskListFocus = undefined;
  const activeElement = document.activeElement;
  if (activeElement && panelRoot.value?.contains(activeElement) && activeElement !== taskListHeading.value) return;
  if (origin.action === 'new' && newTaskButton.value && !newTaskButton.value.disabled) {
    newTaskButton.value.focus();
    return;
  }
  const row = 'id' in origin ? Array.from(panelRoot.value?.querySelectorAll<HTMLElement>('[data-task-list-row]') || [])
    .find(item => item.dataset.taskListRow === origin.id) : undefined;
  const target = row?.querySelector<HTMLElement>(`[data-task-list-action="${origin.action}"]`)
    || row?.querySelector<HTMLElement>('[data-task-list-action="progress"]') || taskSearchInput.value || taskListHeading.value;
  target?.focus();
}, {flush: 'post'});
const comparePageFilters = computed(() => new URLSearchParams({ page_size: String(comparePageSize.value), search: compareSearch.value.trim() }).toString());
const comparePageQuery = computed(() => `${comparePageFilters.value}&page=${comparePage.value}`);
const currentComparePage = computed(() => lastComparePage.value?.query === comparePageQuery.value ? lastComparePage.value : undefined);
const comparePageError = computed(() => comparePageFailure.value?.query === comparePageQuery.value ? comparePageFailure.value.detail : '');
const comparePageTotal = computed(() => lastComparePage.value?.filters === comparePageFilters.value ? lastComparePage.value.total : 0);
const comparePageCount = computed(() => Math.max(1, Math.ceil(comparePageTotal.value / comparePageSize.value)));
const comparePageStart = computed(() => (comparePage.value - 1) * comparePageSize.value);
const compareRows = computed(() => (currentComparePage.value?.items || []).map(task => ({ task, execution: taskCompareExecution(task) })));
function changeComparePage(page: number) {
  comparePage.value = Math.min(comparePageCount.value, Math.max(1, page));
}
watch([compareSearch, comparePageSize], () => { comparePage.value = 1; });
watch(comparePageCount, () => { changeComparePage(comparePage.value); });
watch([taskListMode, taskPageQuery], ([list, query], [wasList]) => {
  if (routeReady && list && (!wasList || pendingTaskPageQuery.value !== query)) void loadTaskPage();
});
watch([mode, comparePageQuery], ([panel, query]) => {
  if (routeReady && panel === 'compare' && pendingComparePageQuery.value !== query) void loadComparePage();
});
const availableSourceDataSources = computed(() => dataSources.value.filter(item => item.enabled && item.type === form.engine));
const availableTargetDataSources = computed(() => dataSources.value.filter(item => item.enabled && item.type === form.targetEngine));
const selectedTask = computed(() => tasks.value.find(t => t.id === selectedID.value));
const showRollback = computed(() => {
  const t = selectedTask.value;
  return !!t && (!!t.reverse_of || (t.engine !== 'tidb' && taskTargetEngine(t) === 'tidb' && !taskSnapshot(t) && !taskWatermark(t)));
});
const visibleTabs = computed(() => detailTabs.filter(tab => tab !== 'rollback' || showRollback.value));
const ordinaryTask = (task?: Task | null) => !!task && !task.datafile && task.objects.every(object => object.kind === 'table');
const canManageSelectedTask = computed(() => props.canManage && ordinaryTask(selectedTask.value));
const mysqlFailoverUUIDs = ref('');
watch(() => [selectedTask.value?.id, selectedTask.value?.mysql_failover_server_uuids] as const,
  ([, members]) => { mysqlFailoverUUIDs.value = members || ''; });
const selectedMySQLFailover = computed(() => !selectedTask.value?.incremental && selectedTask.value?.engine === 'mysql'
  && taskRowKeyMode(selectedTask.value) === 'log'
  && selectedTask.value.objects.every(object => object.kind === 'table'));
const mysqlFailoverEditable = computed(() => canManageSelectedTask.value && busy.value === ''
  && !['running', 'starting', 'stopping', 'pausing', 'resetting'].includes(selectedTask.value?.state || ''));
const filteredCompareObjects = computed(() => {
  const task = compareCandidate.value;
  if (!task) return [];
  const query = compareObjectSearch.value.trim().toLowerCase();
  return compareOptions.value.filter(object =>
    (compareObjectKind.value === 'all' || object.kind === compareObjectKind.value) &&
    (!query || `${object.source} ${object.target_schema}.${object.target_table}`.toLowerCase().includes(query)));
});
const selectedCompareObjectCount = computed(() => compareCandidate.value
  ? selectedCompareObjects(compareOptions.value, compareSelectedKeys.value).length
  : 0);
const selectedCompareFilters = computed<CompareFilters>(() => {
  const task = compareCandidate.value;
  return task ? Object.fromEntries(selectedCompareObjects(compareOptions.value, compareSelectedKeys.value)
    .map(object => [object.source, task.compare_filters?.[object.source] || []])) : {};
});
function displayedObjects(task?: Task | null): SyncObject[] {
  return task ? [...task.objects, ...(task.added_tables ?? []).map(entry => entry.object)] : [];
}
const progressObjects = computed(() => displayedObjects(selectedTask.value));
const addedBySource = computed(() => new Map((selectedTask.value?.added_tables ?? []).map(entry => [entry.object.source, entry])));
function canRetryTable(source: string) {
  const entry = addedBySource.value.get(source);
  return selectedTask.value?.can_add_table && entry && ['failed', 'interrupted', 'paused', 'stopped'].includes(entry.state);
}
function workerLabel(task: Task, key: string) {
  if (key !== 'table') return key;
  return task.objects.length === 1 ? task.objects[0].source : '表';
}
const statisticsPageCount = computed(() => Math.max(1, Math.ceil(progressObjects.value.length / statisticsPageSize)));
const pagedStatisticsObjects = computed(() => {
  const start = (statisticsPage.value - 1) * statisticsPageSize;
  const samples = new Map(statistics.value?.objects?.map(o => [o.source, o]));
  const runtimes = new Map(progress.value?.object_status?.objects?.map(o => [o.source, o]));
  return progressObjects.value.slice(start, start + statisticsPageSize).map(obj => {
    const sample: ObjectStatistics = samples.get(obj.source) ?? { source: obj.source, kind: obj.kind, target: obj.target_schema + '.' + obj.target_table,
      source_rows: null, target_rows: null, full_synced_rows: null, incremental_synced_rows: null, difference_rows: null, state: '', status: '' };
    const result = progress.value?.stages?.results?.[obj.source];
    const sync = objectSyncDescription(result, runtimes.get(obj.source));
    const entry = addedBySource.value.get(obj.source);
    if (entry && entry.state !== 'running') {
      sync.label = statusName(entry.state);
      sync.tone = ['failed', 'interrupted'].includes(entry.state) ? 'bad' : 'warn';
      sync.reason = entry.error || sync.reason;
    } else if (sync.tone !== 'bad' && !sync.warnings.length) {
      if (entry?.phase === 'snapshot') sync.label = addedTableStatus(entry);
      else if (entry?.phase === 'incremental' || (!entry && obj.kind === 'table' && selectedTask.value?.state === 'running' &&
        (result?.state === 'copied' || !!selectedTask.value.incremental) && !selectedTask.value.full_sync_only &&
        (progress.value?.phases?.table?.incremental_ready || progress.value?.phases?.table?.phase === 'incremental'))) {
        sync.label = '增量同步中';
        sync.tone = 'ok';
      }
    }
    return { ...sample, sync };
  });
});
function changeStatisticsPage(page: number) {
  statisticsPage.value = Math.min(statisticsPageCount.value, Math.max(1, page));
}
watch(selectedID, () => { statisticsPage.value = 1; objectEditFilter.value = ''; objectListPage.value = 1; objectEditorOpen.value = false; addingTable.value = false; objectEditCatalog.value = []; });
function resetDetailRead(taskID: string, previousID: string) {
  ++detailReadID;
  detailRead.value = { ready: false, pending: false, error: '' };
  detailText.value = '';
  diagnostics.value = null;
  compareProgress.value = null;
  diffFiles.value = [];
  if (taskID === previousID) return;
  ++detailTaskVersion;
  ++statisticsRequestID;
  progress.value = null;
  statistics.value = null;
  statisticsError.value = '';
  taskPreflight.value = null;
}
watch([taskDetailScope, detailTab], ([id], [previousID]) => resetDetailRead(id, previousID), { flush: 'sync' });
watch([selectedID, detailTab, mode], closeDiffPreview, { flush: 'sync' });
watch(detailText, async () => {
  if (mode.value !== 'detail' || detailTab.value !== 'diff') return;
  const log = compareLog.value;
  const followsLatest = !log || log.scrollHeight - log.scrollTop - log.clientHeight <= 24;
  await nextTick();
  if (followsLatest && compareLog.value) compareLog.value.scrollTop = compareLog.value.scrollHeight;
});
watch([detailTab, mode], ([tab, panel]) => { if (panel === 'detail' && tab === 'config') void loadRuntimeInfo(); });
watch(() => !!diffPreview.value, async (open) => {
  await nextTick();
  if (open) diffPreviewDialog.value?.querySelector<HTMLButtonElement>('button')?.focus();
  else if (diffPreviewReturnFocus?.isConnected) diffPreviewReturnFocus.focus();
});
watch(statisticsPageCount, () => {
  if (statisticsPage.value > statisticsPageCount.value) statisticsPage.value = statisticsPageCount.value;
});
const displayCatalog = computed(() => filterCatalogObjects(catalog.value, showSystemObjects.value));
const syncMetadata = computed(() => catalog.value.filter(o => isSyncMetadata(o.name)));
const sourceCatalogDatabase = computed(() => (form.engine === 'mysql' || form.engine === 'tidb') ? form.sourceDatabase.trim() : '');
const availableSchemas = computed(() => [...new Set(displayCatalog.value.map(o => { const parts = o.name.split('.'); return parts.length === 3 ? parts[1] : parts[0]; }))].sort());
const visibleCatalog = computed(() => displayCatalog.value.filter(o => { const parts = o.name.split('.'); const schema = parts.length === 3 ? parts[1] : parts[0]; return (!catalogSchema.value || schema === catalogSchema.value) && (catalogKind.value === 'all' || o.kind === catalogKind.value) && o.name.toLowerCase().includes(catalogFilter.value.trim().toLowerCase()); }));
const createReviewMappings = computed(() => {
  const rows = catalog.value.filter(o => o.checked).map(o => ({
    source: o.name, kind: o.kind, target_schema: o.targetSchema.trim(), target_table: o.targetTable.trim(),
  }));
  const issues = targetMappingIssues(rows);
  return rows.map((row, index) => ({ ...row, issue: issues[index] }));
});
const createReviewIssueCount = computed(() => createReviewMappings.value.filter(row => row.issue).length);
const createReviewTableCount = computed(() => createReviewMappings.value.filter(row => row.kind === 'table').length);
async function editCreateMapping(source: string, field: 'schema' | 'table') {
  if (!visibleCatalog.value.some(o => o.name === source)) {
    catalogFilter.value = ''; catalogSchema.value = ''; catalogKind.value = 'all';
    if (catalog.value.some(o => o.name === source && o.category === 'internal')) showSystemObjects.value = true;
  }
  await nextTick();
  const fields = createRoot.value?.querySelectorAll<HTMLInputElement>(`input[data-review-field="${field}"]`);
  Array.from(fields || []).find(input => input.dataset.reviewSource === source)?.focus();
}
const objectEditSchemas = computed(() => [...new Set(objectEditCatalog.value.map(o => { const parts = o.name.split('.'); return parts.length === 3 ? parts[1] : parts[0]; }))].sort());
const objectListPage = ref(1);
const objectListPageSize = 10;
const editingTaskObjects = computed(() => objectEditorOpen.value && (selectedTask.value?.state === 'stopped' && !selectedTask.value.last_started_at && !addingTable.value || addingTable.value && selectedTask.value?.can_add_table));
const objectSearchTerm = computed(() => objectEditFilter.value.trim().toLowerCase());
function matchesObjectSearch(source: string, schema: string, table: string) {
  return source.toLowerCase().includes(objectSearchTerm.value) || `${schema}.${table}`.toLowerCase().includes(objectSearchTerm.value);
}
const configuredObjects = computed(() => displayedObjects(selectedTask.value).filter(o => matchesObjectSearch(o.source, o.target_schema, o.target_table)));
const visibleObjectEditCatalog = computed(() => objectEditCatalog.value.filter(o => {
  const parts = o.name.split('.');
  const schema = parts.length === 3 ? parts[1] : parts[0];
  return (!objectEditSchema.value || schema === objectEditSchema.value)
    && matchesObjectSearch(o.name, o.targetSchema, o.targetTable);
}));
const objectListTotal = computed(() => editingTaskObjects.value ? visibleObjectEditCatalog.value.length : configuredObjects.value.length);
const objectListPageCount = computed(() => Math.max(1, Math.ceil(objectListTotal.value / objectListPageSize)));
function objectPageItems<T>(items: T[]) {
  const start = (objectListPage.value - 1) * objectListPageSize;
  return items.slice(start, start + objectListPageSize);
}
const pagedConfiguredObjects = computed(() => objectPageItems(configuredObjects.value));
const pagedObjectEditCatalog = computed(() => objectPageItems(visibleObjectEditCatalog.value));
watch([objectEditFilter, objectEditSchema, editingTaskObjects], () => { objectListPage.value = 1; });
watch(objectListPageCount, count => { objectListPage.value = Math.min(objectListPage.value, count); });
const sourceEngine = computed(() => engineMeta[form.engine]);
const targetEngineMeta = computed(() => engineMeta[form.targetEngine]);
const targetSchemaPlaceholder = computed(() => ({ oracle: 'APP', postgres: 'public', mssql: 'dbo', mysql: 'app', tidb: 'app' })[form.targetEngine]);
const formSnapshot = computed(() => form.captureMode === 'snapshot');
const formNativeTiDB = computed(() => form.engine === 'tidb' && !formSnapshot.value);
const nativeCrossTarget = computed(() => formNativeTiDB.value && form.targetEngine !== 'tidb');
function snapshotParallelReady(engine: Engine, target: Engine, snapshotOnly: boolean) {
  const caps = capabilities.value;
  if (snapshotOnly) return caps?.recovery?.[engine === 'tidb' ? 'mysql' : engine]?.snapshot_only_parallel_ready !== false;
  if (engine === 'tidb') return target === 'tidb' || caps?.tidb_bootstrap_parallel_ready !== false;
  return caps?.recovery?.[engine]?.snapshot_parallel_ready !== false;
}
const createParallelReady = computed(() => snapshotParallelReady(form.engine, form.targetEngine, formSnapshot.value));
const detailParallelReady = computed(() => {
  const task = selectedTask.value;
  return !!task && snapshotParallelReady(task.engine, taskTargetEngine(task), task.capture_mode === 'snapshot');
});
const detailSnapshotSpeed = computed(() => !!selectedTask.value);
const recoveryCapability = computed(() => capabilities.value?.recovery?.[(mode.value === 'detail' ? selectedTask.value?.engine : form.engine) || form.engine]);
const showPGOrderedCommit = computed(() => !form.incrementalOnly && form.engine === 'postgres' && form.targetEngine === 'tidb');
const pgOrderedCommitReason = computed(() => orderedCommitDisabledReason(
  form, createReviewTableCount.value, recoveryCapability.value?.pg_ordered_commit_ready,
));
watch(pgOrderedCommitReason, reason => {
  if (reason) form.pgOrderedCommit = false;
});
const isOracle = computed(() => form.engine === 'oracle');
// Watermark polling copies the tables and polls them for the rows whose
// watermark column grew: no change log, only SELECT.
const supportsWatermark = (engine: string): boolean => engine === 'oracle' || engine === 'mysql' || engine === 'postgres' || engine === 'mssql';
function captureModeSupport(captureMode: CaptureMode) {
  if (captureMode === 'log') return true;
  if (communityEdition && captureMode === 'snapshot') return capabilities.value?.table_snapshot_ready;
  if (!supportsWatermark(form.engine) || (form.targetEngine && form.targetEngine !== 'tidb')) return false;
  const watermarkReady = capabilities.value?.watermark_ready;
  if (captureMode !== 'hybrid' || watermarkReady === false) return watermarkReady;
  const handoffReady = capabilities.value?.recovery?.[form.engine]?.watermark_handoff_ready;
  if (handoffReady === false) return false;
  return watermarkReady === true ? handoffReady : undefined;
}
watch(() => captureModeSupport(form.captureMode), supported => {
  if (mode.value !== 'create' || supported !== false) return;
  setCaptureMode('log');
  error.value = '当前引擎不支持原采集方式，已切换到日志 CDC。';
});
const isDirectRead = computed(() => supportsWatermark(form.engine) && form.captureMode !== 'log');
const isWatermark = computed(() => supportsWatermark(form.engine) && (form.captureMode === 'watermark' || form.captureMode === 'hybrid'));
// Oracle view source page size; empty keeps the engine default.
const maxSnapshotSliceRows = 1000000;
const createSliceRowsActive = computed(() => form.engine === 'oracle' && isWatermark.value && form.snapshotConcurrency > 1);
const taskSliceRowsActive = (task: Task) => task.engine === 'oracle' && task.capture_mode === 'watermark' && ordinaryTask(task);
const sliceRowsHelp = 'Oracle 水位任务并行全量时使用。留空默认 1000 行，0 表示每片一次读完。';
const isHybrid = computed(() => supportsWatermark(form.engine) && form.captureMode === 'hybrid');
const taskWatermark = (task?: Task | null): boolean => task?.capture_mode === 'watermark';
const taskHybrid = (task?: Task | null): boolean => taskWatermark(task) && task?.watermark?.handoff === 'auto';
const taskSnapshot = (task?: Task | null): boolean => task?.capture_mode === 'snapshot' || !!task?.full_sync_only;
// 本地数据文件导入：不连接源库，导入完成时已逐表核对行数，暂不能运行数据校验
const taskOffline = (task?: Task | null): boolean => task?.engine === 'oracle' && task?.capture_mode === 'snapshot' && !!task?.datafile;
// 未配置源库的本地导入按导出的数据文件离线比对；引擎不支持时不能校验
const taskOfflineNoSource = (task?: Task | null): boolean => taskOffline(task) && !task?.source.address;
const taskCannotCompare = (task?: Task | null): boolean => taskOffline(task) && !task?.source.address && capabilities.value?.datafile_compare_ready === false;
// Whether an object of the create form, or of the object editor of a task,
// may be keyed by the hash of its rows.
// 本地数据文件导入的键来自导出字典，不提供整行行键
const formRowKey = (object: CatalogObject): boolean => supportsWatermark(form.engine) && rowKeySupported(form.engine, object.kind, form.captureMode);
function sharedCaptureText(task: Task): string {
  const status = task.shared_capture;
  if (status?.mode === 'shared') {
    const stream = status.stream ? `（流 ${status.stream.slice(0, 8)}…）` : '';
    return `历史采集：共享日志流 ${status.generation || ''}${stream}，覆盖 ${status.tables?.length || 0} 张表。`;
  }
  if (status?.mode === 'independent') return `历史采集：独立 LogMiner${status.reason ? ` · ${status.reason}` : ''}。`;
  return '';
}
const taskRowKeyMode = (task: Task | null | undefined): CaptureMode => taskSnapshot(task) ? 'snapshot' : taskHybrid(task) ? 'hybrid' : taskWatermark(task) ? 'watermark' : 'log';
const taskRowKey = (task: Task | null | undefined, object: CatalogObject): boolean => !!task && supportsWatermark(task.engine) &&
  rowKeySupported(task.engine, object.kind, taskRowKeyMode(task));
const rowKeyNote = (allowed: boolean): string => allowed ? '' : '当前采集方式需要唯一键';
const captureLabel = (task?: Task | null): string => task?.reverse_of ? '反向增量' : task?.incremental ? '仅增量同步' : taskSnapshot(task) ? (taskHybrid(task) ? '融合采集 · 已降级全量同步' : '全量同步') : taskHybrid(task) ? '融合采集' : taskWatermark(task) ? '水位轮询' : '日志 CDC';
const formCaptureLabel = computed(() => form.incrementalOnly ? '仅增量同步' : form.captureMode === 'snapshot' ? '全量同步（仅全量，完整拉取后结束）' : form.captureMode === 'hybrid' ? '融合采集（全量后接续日志）' : form.captureMode === 'watermark' ? '水位轮询（全量 + 查询增量）' : '日志 CDC（默认全量后持续增量）');
function selectVisibleObjects(checked: boolean) {
  setCatalogSelection(visibleCatalog.value, checked);
}
function selectVisibleEditedObjects(checked: boolean) {
  setCatalogSelection(visibleObjectEditCatalog.value, checked);
}
const metricsTask = computed(() => mode.value === 'detail' || mode.value === 'monitor' ? selectedTask.value : selectedTask.value || tasks.value[0]);
// Historical samples must not imply that the stop checkpoint was verified.
const pendingStopPoint = computed(() => metricsTask.value?.stop_result?.checkpoint_status === 'pending');
watch(() => metricsTask.value?.id, resetTaskMonitoringReports, { flush: 'sync' });
const historyScope = computed(() => mode.value === 'monitor' && metricsTask.value ? JSON.stringify([metricsTask.value.id, historyRange.value]) : '');
const metricHistory = computed(() => historyReceipt.value?.scope === historyScope.value ? historyReceipt.value.data : undefined);
const historyLoading = computed(() => !!historyScope.value && pendingHistoryScope.value === historyScope.value);
const historyError = computed(() => historyFailure.value?.scope === historyScope.value ? historyFailure.value.detail : '');
watch(historyScope, () => { ++historyRequestID; pendingHistoryScope.value = ''; }, { flush: 'sync' });
const activeHistoryRangeLabel = computed(() => historyRanges.find(item => item.value === historyRange.value)?.label || historyRange.value);
const licenseStateLabel = computed(() => {
  if (!license.value) return '正在读取';
  if (license.value.state === 'trial') return '30 天试用版';
  if (license.value.state === 'imported') return '正式授权';
  if (license.value.state === 'over_limit') return '链路数超限';
  if (license.value.state === 'expired') return '授权已到期';
  return '授权未启用';
});
const licenseTone = computed(() => license.value?.state === 'trial' ? 'warn' : license.value?.valid && license.value?.state !== 'over_limit' ? 'ok' : 'bad');
const sourceFieldErrors = computed((): Record<string, string> => sourceValidationAttempted.value ? sourceStepErrors() : {});
function sourceStepErrors(): Record<string, string> {
  const errors = connectionErrors(form, 'source');
  if (nativeCrossTarget.value && form.tidbTimeZone.trim() !== 'UTC') errors.tidbTimeZone = 'TiDB 跨库同步要求使用 UTC';
  return errors;
}
const targetFieldErrors = computed(() => targetValidationAttempted.value ? connectionErrors(form, 'target') : {});
const pausedHistoryIntervals = computed(() => inactiveIntervals(historyTimestamps.value, metricHistory.value?.points.map(point => point.state) || [], metricHistory.value?.to));
const monitoringIntentionallyInactive = computed(() => monitorTelemetryFreshness.value === 'recent' && intentionallyInactive(selectedTelemetry.value?.state));
const metricsDraftChanged = computed(() => metricsURL.value.trim() !== (metricsConfig.value?.url || ''));
const metricsConnectionState = computed(() => {
  if (metricsConfigLoading.value) return '检测中';
  if (metricsConfigReadFailed.value) return '状态暂不可用';
  switch (metricsConfig.value?.status) {
    case 'healthy': return '连接正常';
    case 'disabled': return '未配置（可选）';
    case 'unavailable': return '连接失败';
    default: return metricsConfig.value ? '状态暂不可用' : '待检测';
  }
});
const canCreatePipeline = computed(() => props.canManage);
const targetNameRequest = computed(() => {
  if (mode.value !== 'create' || createStep.value !== 3 || !form.incrementalOnly || !canCreatePipeline.value ||
      createCatalogLoading.value || !createReviewMappings.value.length || createReviewIssueCount.value) return null;
  return {
    id: form.id.trim(), name: form.name.trim(), engine: form.engine, target_engine: form.targetEngine,
    capture_mode: 'log', target_table_mode: 'existing',
    source_data_source_id: form.sourceDataSourceID || undefined, target_data_source_id: form.targetDataSourceID || undefined,
    source_override_fields: sourceOverrideFields(), target_override_fields: targetOverrideFields(),
    source: sourceEndpoint(), target: targetEndpoint(),
    tidb_cdc_address: form.engine === 'tidb' ? form.tidbCDCAddress.trim() : undefined,
    tidb_pd_address: form.engine === 'tidb' ? form.tidbPDAddress.trim() : undefined,
    tidb_time_zone: form.engine === 'tidb' ? form.tidbTimeZone.trim() : undefined,
    objects: createReviewMappings.value.map(({ source, kind, target_schema, target_table }) =>
      ({ source, kind, target_schema, target_table })),
  };
});
const createObjectsBySource = computed(() => new Map(catalog.value.map(o => [o.name, o])));
function applyCreateTarget(source: string, target?: TargetName) {
  const object = createObjectsBySource.value.get(source);
  if (!object?.checked || !target) return;
  object.targetSchema = target.target_schema;
  object.targetTable = target.target_table;
}
const { ready: createNamesReady, items: targetMatches, report: createNamesReport, error: createNamesError, retry: retryCreateNames } =
  useCreateTargetNames(targetNameRequest, input => syncAPI<TargetNameReport>('/target-names/resolve', 'POST', {
    ...input, incremental: startRequest(form.engine, startPoint.value),
  }), applyCreateTarget);
const reviewTargetRows = computed(() => {
  const rows = createReviewMappings.value.map(row => ({ ...row, match: targetMatches.value.get(row.source) }));
  if (createNamesReport.value) {
    const priority = (row: typeof rows[number]) => row.match?.status === 'exact' ? 2 : row.match?.status === 'matched' ? 1 : 0;
    rows.sort((a, b) => priority(a) - priority(b));
  }
  return rows;
});
const sourceHost = computed(() => (metricsTask.value?.source.address || oracleDefaults.address).split(':')[0]);
const tidbCollector = computed(() => metricTargets.value?.targets.find(target => /tidb/i.test(target.job)));
const oracleProbe = computed(() => hostMetrics.value?.hosts.find(host => host.method === 'oracle_sql' && (!sourceHost.value || host.instance.startsWith(sourceHost.value + ':'))) || hostMetrics.value?.hosts.find(host => host.method === 'oracle_sql'));
const sourceLoad = computed(() => taskEndpointLoad('source'));
const targetLoad = computed(() => taskEndpointLoad('target'));
const sourceLoadLabel = computed(() => metricsTask.value ? engineLabel(metricsTask.value.engine) : '源库');
const historyTimestamps = computed(() => metricHistory.value?.points.map(point => point.collected_at) || []);
const latestHistoryPoint = computed(() => {
  const points = metricHistory.value?.points || [];
  return points[points.length - 1];
});
const latestRowHistoryPoint = computed(() => {
  const points = metricHistory.value?.points || [];
  for (let index = points.length - 1; index >= 0; index -= 1) {
    if (typeof points[index].source_rows === 'number' || typeof points[index].target_rows === 'number') return points[index];
  }
  return undefined;
});
const throughputHistorySeries = computed<MetricChartSeries[]>(() => [
  { name: '同步吞吐', color: '#128b9b', data: metricsTask.value?.engine === 'tidb' ? metricHistory.value?.points.map(point => point.state === 'running' ? point.incremental_rows_per_second ?? null : null) || [] : metricHistory.value?.points.map(historicalThroughput) || [] },
  { name: '事务应用延迟', color: '#c74353', axis: 1, data: metricHistory.value?.points.map(point => point.sync_lag_seconds ?? null) || [] },
  { name: '恢复点距今', color: '#d17a21', axis: 1, data: metricHistory.value?.points.map(point => intentionallyInactive(point.state) ? null : point.lag_seconds ?? null) || [] },
  ...(metricHistory.value?.points.some(point => intentionallyInactive(point.state)) ? [{ name: '暂停/停止期间恢复点距今', color: '#8794a4', axis: 1 as const, data: metricHistory.value.points.map(point => intentionallyInactive(point.state) ? point.lag_seconds ?? null : null), dashed: true }] : []),
]);
const rowHistorySeries = computed(() => ([
  { name: '源库行数', color: '#2463a7', data: metricHistory.value?.points.map(point => point.source_rows ?? null) || [] },
  { name: `${taskTargetLabel(metricsTask.value)} 行数`, color: '#1f9362', data: metricHistory.value?.points.map(point => point.target_rows ?? null) || [] },
  { name: '全量累计写入', color: '#7b62b3', data: metricsTask.value?.incremental ? [] : metricHistory.value?.points.map(point => point.write_counters_partial || (statistics.value?.write_count_since && point.write_count_since !== statistics.value.write_count_since) ? null : point.full_synced_rows ?? null) || [] },
  { name: '增量累计写入', color: '#ca8a19', data: metricHistory.value?.points.map(point => point.write_counters_partial || (statistics.value?.write_count_since && point.write_count_since !== statistics.value.write_count_since) ? null : point.incremental_synced_rows ?? null) || [] },
  { name: '增量写入速率', color: '#128b9b', axis: 1, data: metricHistory.value?.points.map(point => metricsTask.value?.engine === 'tidb' && point.state !== 'running' ? null : point.incremental_rows_per_second ?? null) || [] },
  { name: '行数差', color: '#c74353', data: metricHistory.value?.points.map(point => point.difference_rows ?? null) || [] },
] satisfies MetricChartSeries[]).filter(series => series.data.some(value => value !== null)));
const byteHistorySeries = computed(() => ([
  { name: '增量累计写入字节数', color: '#2463a7', data: metricHistory.value?.points.map(point =>
    point.write_counters_partial || (statistics.value?.write_count_since && point.write_count_since !== statistics.value.write_count_since)
      ? null : point.incremental_bytes ?? null) || [] },
  { name: '增量写入字节速率', color: '#128b9b', axis: 1, data: metricHistory.value?.points.map(point => point.state === 'running' ? point.incremental_bytes_per_second ?? null : null) || [] },
] satisfies MetricChartSeries[]).filter(series => series.data.some(value => value !== null)));
const resourceHistorySeries = computed<MetricChartSeries[]>(() => [
  { name: '源库 CPU', color: '#168a9d', data: metricHistory.value?.points.map(point => point.source_cpu_percent ?? null) || [] },
  { name: '源库内存', color: '#66a04a', data: metricHistory.value?.points.map(point => point.source_memory_percent ?? null) || [] },
  { name: `${taskTargetLabel(metricsTask.value)} CPU`, color: '#315da8', data: metricHistory.value?.points.map(point => point.target_cpu_percent ?? null) || [] },
  { name: `${taskTargetLabel(metricsTask.value)} 内存`, color: '#7b62b3', data: metricHistory.value?.points.map(point => point.target_memory_percent ?? null) || [] },
]);
const collectorMemorySeries = computed<MetricChartSeries[]>(() => [
  { name: '采集器 RSS', color: '#168a9d', data: metricHistory.value?.points.map(p => p.collector_rss_bytes == null ? null : p.collector_rss_bytes / 1048576) || [] },
  { name: '采集器 Go 堆', color: '#66a04a', data: metricHistory.value?.points.map(p => p.collector_heap_bytes == null ? null : p.collector_heap_bytes / 1048576) || [] },
]);
const collectorCPUSeries = computed<MetricChartSeries[]>(() => [
  { name: '采集器 CPU', color: '#315da8', data: metricHistory.value?.points.map(p => p.collector_cpu_percent ?? null) || [] },
  { name: 'GC CPU', color: '#c74353', data: metricHistory.value?.points.map(p => p.collector_gc_cpu_percent ?? null) || [] },
]);
const ioHistorySeries = computed<MetricChartSeries[]>(() => [
  { name: '源库 I/O', color: '#128b9b', data: metricHistory.value?.points.map(point => point.source_io_mib_per_second ?? null) || [] },
  { name: `${taskTargetLabel(metricsTask.value)} I/O`, color: '#315da8', data: metricHistory.value?.points.map(point => point.target_io_mib_per_second ?? null) || [] },
]);
const reliabilityHistorySeries = computed<MetricChartSeries[]>(() => [
  { name: '错误', color: '#c74353', data: metricHistory.value?.points.map(point => point.log_errors) || [] },
  { name: '告警', color: '#d17a21', data: metricHistory.value?.points.map(point => point.log_warnings) || [] },
  { name: '自动恢复', color: '#7b62b3', data: metricHistory.value?.points.map(point => point.restart_count) || [] },
  { name: '存活进程', color: '#1f9362', data: metricHistory.value?.points.map(point => point.process_up) || [] },
]);
function endpointHost(address: string) {
  const value = address.trim().replace(/^\w+:\/\//, '');
  if (value.startsWith('[')) return value.slice(1, value.indexOf(']'));
  return value.includes(':') ? value.slice(0, value.lastIndexOf(':')) : value;
}
function databaseEndpointDetail(engine: Engine, endpoint: Endpoint) {
  if (engine === 'oracle') return [...new Set([endpoint.service, endpoint.pdb_service, endpoint.pdb].filter(Boolean))].join(' · ');
  return endpoint.database || '';
}
function findDatabaseProbe(item: Pick<DatabaseInstanceLoad, 'role' | 'engine' | 'address' | 'endpoints'>) {
  const hosts = hostMetrics.value?.hosts || [];
  if (item.role === 'source' && item.engine === 'oracle') {
    const oracle = hosts.find(host => host.method === 'oracle_sql' && host.instance === item.address);
    if (oracle) return oracle;
  }
  const prometheus = hosts.filter(host => host.method === 'prometheus');
  const explicitInstances = item.endpoints.map(endpoint => endpoint.instance?.trim()).filter(Boolean);
  if (explicitInstances.length) return prometheus.find(host => explicitInstances.includes(host.instance));
  const address = endpointHost(item.address).toLowerCase();
  if (!address) return undefined;
  const sameHost = prometheus.filter(host => endpointHost(host.instance).toLowerCase() === address &&
    (item.engine === 'tidb' || !/tidb/i.test(host.job)));
  return sameHost.find(host => /:9100$/.test(host.instance)) || (sameHost.length === 1 ? sameHost[0] : undefined);
}
function taskEndpointLoad(role: 'source' | 'target') {
  const task = metricsTask.value;
  if (!task) return null;
  const endpoint = task[role];
  const fallback = metrics.value?.[role];
  const probe = findDatabaseProbe({ role, engine: role === 'source' ? task.engine : taskTargetEngine(task),
    address: endpoint.address, endpoints: [endpoint] });
  if (probe?.health === 'up') return probe;
  return fallback && [fallback.cpu, fallback.memory, fallback.io].some(value => value && value !== '—') ? fallback : null;
}
const databaseInstanceLoads = computed<DatabaseInstanceLoad[]>(() => {
  const grouped = new Map<string, DatabaseInstanceLoad>();
  for (const task of tasks.value) {
    const sourceKey = `source:${task.engine}:${task.source.address.trim().toLowerCase()}`;
    let source = grouped.get(sourceKey);
    if (!source) {
      source = { key: sourceKey, role: 'source', engine: task.engine, address: task.source.address, detail: '', taskIDs: [], taskNames: [], endpoints: [], load: null };
      grouped.set(sourceKey, source);
    }
    source.taskIDs.push(task.id);
    source.taskNames.push(task.name);
    source.endpoints.push(task.source);
    source.detail = [...new Set(source.endpoints.map(endpoint => databaseEndpointDetail(task.engine, endpoint)).filter(Boolean))].join('、');

    const targetEngine = taskTargetEngine(task);
    const targetKey = `target:${targetEngine}:${task.target.address.trim().toLowerCase()}`;
    let target = grouped.get(targetKey);
    if (!target) {
      target = { key: targetKey, role: 'target', engine: targetEngine, address: task.target.address, detail: '', taskIDs: [], taskNames: [], endpoints: [], load: null };
      grouped.set(targetKey, target);
    }
    target.taskIDs.push(task.id);
    target.taskNames.push(task.name);
    target.endpoints.push(task.target);
    target.detail = [...new Set(target.endpoints.map(endpoint => databaseEndpointDetail(targetEngine, endpoint)).filter(Boolean))].join('、');
  }
  return [...grouped.values()].map(item => {
    const probe = findDatabaseProbe(item);
    const selected = metricsTask.value && item.taskIDs.includes(metricsTask.value.id);
    const fallback = selected ? (item.role === 'source' ? metrics.value?.source : metrics.value?.target) : null;
    return { ...item, probe, load: probe || (fallback?.cpu && fallback.cpu !== '—' ? fallback : null) };
  }).sort((left, right) => left.role.localeCompare(right.role) || left.address.localeCompare(right.address));
});
const sourceInstanceLoads = computed(() => databaseInstanceLoads.value.filter(item => item.role === 'source'));
const targetInstanceLoads = computed(() => databaseInstanceLoads.value.filter(item => item.role === 'target'));
function databaseLoadStatus(item: DatabaseInstanceLoad) {
  if (item.probe?.health === 'up' && item.probe.warning) return '部分指标可用';
  if (item.probe?.health === 'up') return '采集正常';
  if (item.probe) return '采集异常';
  if (item.load) return '任务指标';
  return '待配置指标';
}
function databaseLoadTone(item: DatabaseInstanceLoad) {
  if (item.probe?.health === 'up' && item.probe.warning) return 'warn';
  if (item.probe?.health === 'up' || (!item.probe && item.load)) return 'ok';
  if (item.probe) return 'bad';
  return 'muted';
}
function databaseLoadLabel(item: DatabaseInstanceLoad) {
  return item.engine === 'tidb' ? 'TiDB' : engineLabel(item.engine);
}
function databaseIOLabel(item: DatabaseInstanceLoad) {
  return item.probe?.method === 'oracle_sql' ? '数据库 I/O' : '主机磁盘 I/O';
}
// The all-task telemetry feed is refreshed more frequently on the monitor page
// than host metrics and history. Prefer it so short traffic bursts are visible
// instead of leaving the card on an older per-task metrics snapshot.
const selectedTelemetry = computed(() => {
  const id = mode.value === 'monitor' ? metricsTask.value?.id : selectedID.value;
  const local = taskTelemetry.value.find(item => item.task_id === id);
  const full = metrics.value?.ticdc;
  if (!full || full.task_id !== id) return local;
  if (!local || Date.parse(full.collected_at) > Date.parse(local.collected_at)) return full;
  return { ...full, ...local, checkpoints: full?.checkpoints || local.checkpoints };
});
const monitorTelemetryFreshness = computed(() => telemetryFreshness(selectedTelemetry.value?.collected_at, telemetryClock.value));
const monitorThroughput = computed(() => reportedSyncRate(selectedTelemetry.value, telemetryClock.value));
const isNativeCDC = computed(() => metricsTask.value?.engine === 'tidb' && !taskSnapshot(metricsTask.value));
// Keep the total and individual tables on the same sample when both are available.
const detailNativeWrites = computed(() => isNativeCDC.value
  ? statistics.value?.native_writes ?? progress.value?.stages?.native_writes ?? selectedTelemetry.value?.native_writes
  : undefined);
const monitorByteRate = computed(() => nativeWriteRate(selectedTelemetry.value, telemetryClock.value, 'bytes_per_second'));
function recentCheckpointTelemetry(id?: string) {
  const sample = metrics.value?.ticdc;
  if (sample && sample.task_id === id && telemetryFreshness(sample.collected_at, telemetryClock.value, 60) === 'recent') return sample;
  return undefined;
}
const monitorCheckpointSample = computed(() => recentCheckpointTelemetry(metricsTask.value?.id));
const monitorSyncLag = computed(() => latestCheckpointSyncLagSeconds(monitorCheckpointSample.value));
const monitorCheckpointAge = computed(() => latestCheckpointAgeSeconds(monitorCheckpointSample.value, telemetryClock.value));
const monitorSnapshotBlock = computed(() => metricsTask.value ? taskSnapshotBlockLabel(metricsTask.value) : '');
const monitorStage = computed(() => {
  const item = selectedTelemetry.value;
  if (!item || monitorTelemetryFreshness.value === 'missing') return '等待首次采集';
  const phase = ['running', 'starting'].includes(item.state)
    ? pipelineStatusLabel(item) || monitorSnapshotBlock.value || telemetryPhase(item) : statusName(item.state);
  return monitorTelemetryFreshness.value === 'stale' ? `上次：${phase}` : phase;
});
const currentCheckpointAge = computed(() => {
  const ordinary = latestCheckpointAgeSeconds(selectedTelemetry.value) ?? latestHistoryPoint.value?.lag_seconds;
  const repaired = successfulSCNRecoveryAge(metricsTask.value?.id || '', scnRecovery.value);
  return repaired === undefined ? ordinary : ordinary === undefined || ordinary === null ? repaired : Math.min(ordinary, repaired);
});
const currentSyncLag = computed(() => latestCheckpointSyncLagSeconds(selectedTelemetry.value) ?? latestHistoryPoint.value?.sync_lag_seconds);
const oraclePrerequisites = [
  '必须：数据库处于 ARCHIVELOG、目标 PDB 为 READ WRITE，并启用最小补充日志',
  '建议：启用 FORCE LOGGING，避免 NOLOGGING 装载的数据缺少可捕获的 redo',
  '必须：每张同步表启用全列补充日志',
  '必须：归档日志连续保留到同步检查点越过；RMAN 删除策略和 FRA 空间覆盖全量、停机及恢复窗口',
  '账号按版本授权：11g 非 CDB 不授予 LOGMINING/SET CONTAINER；12c+ 增加 LOGMINING；仅 CDB 公共用户增加 SET CONTAINER',
  '最小权限默认逐对象授予 SELECT，并直接授权实际使用的 V_$ 视图；不默认授予 SELECT ANY TABLE、FLASHBACK ANY TABLE、DBA 或 SYSDBA',
  '建议：逐对象 FLASHBACK 与 DBMS_FLASHBACK EXECUTE；缺少时 auto 模式读取当前数据，追平后收敛，但初始全量不能断点续传',
  '源表具有已启用的主键或非空唯一键',
  '使用 Flashback 时，实际 Undo 保留需覆盖首次全量和同步延迟；UNDO_RETENTION 本身不等于保留保证',
];
const databasePrerequisites: Record<Engine, string[]> = {
  tidb: ['部署可访问源库 PD / TiKV 的原生 TiCDC 服务，任务时区与服务 --tz 保持一致；页面只需填写服务 API 地址', '账号可读取源表和 information_schema.CLUSTER_INFO；平台自动发现 PD，每张表具有全部列非空的唯一键', '首次全量装载要求目标表为空。仅增量同步保留已有数据，请核实目标基线与起点一致。', '源端 GC 保留窗口须覆盖全量复制、暂停及故障恢复时间'],
  oracle: oraclePrerequisites,
  mysql: [
    '版本：MySQL 5.7 或 8.0+；不支持 MariaDB',
    '必须：log_bin=ON、binlog_format=ROW、binlog_row_image=FULL；MySQL 8.0+ 还需 binlog_row_metadata=FULL、binlog_row_value_options 为空；5.7 需 server_id 非 0',
    '最小全局权限：REPLICATION SLAVE/REPLICA、REPLICATION CLIENT；业务 Schema 只授 SELECT、LOCK TABLES',
    '源表具有主键或全部列非空的唯一键',
    'binlog 保留时间覆盖首次全量、可能的停机和故障恢复窗口；网络放通数据库端口',
  ],
  postgres: [
    '版本：PostgreSQL 10+；同步分区表要求 13+ 并使用 publish_via_partition_root',
    '必须：wal_level=logical，修改后重启；每个实际采集进程各预留 1 个 max_replication_slots 和 max_wal_senders 余量',
    'pg_hba.conf 使用业务库名允许捕获账号连接；逻辑复制不使用 replication 伪数据库记录',
    '最小权限：LOGIN、REPLICATION、源数据库 CONNECT、业务 Schema USAGE，以及逐表授予 SELECT；云数据库使用厂商复制角色',
    '每张同步表均为 REPLICA IDENTITY FULL；分区表的父表和每个分区都要设置',
    'publication 必须逐表 FOR TABLE，包含全部行、列和变更类型；若不预先创建，捕获账号还必须是表属主并具有数据库 CREATE',
    '复制槽会保留未消费 WAL；监控磁盘，任务废弃后删除专用复制槽和 publication；网络放通数据库端口',
  ],
  mssql: [
    '版本支持 CDC：SQL Server 2008+ Enterprise / Developer / Evaluation，或 SQL Server 2016 SP1+ Standard；Express 不支持',
    'SQL Server Agent 正在运行并设为自动启动；CDC 保留时间覆盖全量、停机和故障恢复窗口',
    '每个业务库由 sysadmin 执行一次 sys.sp_cdc_enable_db',
    '专用捕获账号在每个业务库中具有 db_owner；同步进程需要创建、检查和回收表级 CDC 捕获实例',
    'SQL Server 2019 及以前建议授予 VIEW SERVER STATE；SQL Server 2022+ 建议授予 VIEW SERVER SECURITY STATE 和 VIEW SERVER PERFORMANCE STATE',
    '同步表具有主键；无主键表在任务中配置稳定唯一键',
  ],
};
function oracleIdentifier(value: string | undefined, fallback: string) {
  return value && /^[A-Za-z_][A-Za-z0-9_$#]{0,127}$/.test(value) ? `"${value.toUpperCase()}"` : fallback;
}
function oracleSetupSQL(userValue: string | undefined, pdbValue: string | undefined, objects: Array<{ source: string; kind: Kind }>) {
  const cdb = !!pdbValue;
  const user = oracleIdentifier(userValue, cdb ? '"C##TICDC_CAPTURE_USER"' : '"TICDC_CAPTURE_USER"');
  const captureUser = userValue?.toUpperCase();
  const pdb = oracleIdentifier(pdbValue, '"YOUR_PDB"');
  const objectSQL = objects.flatMap(object => {
    const parts = object.source.split('.');
    const ownerValue = parts[parts.length - 2]?.toUpperCase();
    const owner = oracleIdentifier(parts[parts.length - 2], '"OWNER"');
    const name = oracleIdentifier(parts[parts.length - 1], '"OBJECT"');
    const grants = [
      captureUser && ownerValue === captureUser ? `-- ${user} 是 ${owner}.${name} 的所有者，无需重复 GRANT SELECT;` : `GRANT SELECT ON ${owner}.${name} TO ${user};`,
      `-- 推荐一致性读取时执行：GRANT FLASHBACK ON ${owner}.${name} TO ${user};`,
    ];
    if (object.kind === 'table') grants.unshift(`ALTER TABLE ${owner}.${name} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;`);
    else grants.unshift(`-- View ${owner}.${name} 的每张最终基表还需：全列补充日志、GRANT SELECT；推荐逐表 GRANT FLASHBACK。`);
    return grants;
  });
  const scope = cdb ? ' CONTAINER=ALL' : '';
  const corePrivileges = cdb ? 'CREATE SESSION, SET CONTAINER, LOGMINING, SELECT ANY TRANSACTION' : 'CREATE SESSION, SELECT ANY TRANSACTION';
  const requiredDictionaryViews = [
    'V_$DATABASE', 'GV_$DATABASE', 'V_$THREAD', 'GV_$TRANSACTION',
    'V_$ARCHIVED_LOG', 'V_$LOG', 'V_$LOGFILE', 'V_$LOGMNR_CONTENTS',
    'DBA_LOG_GROUPS',
  ];
  return [
    `-- 由 DBA 审核执行；当前生成的是${cdb ? '12c+ CDB 公共用户' : '非 CDB（11g 兼容）'}最小权限模板。`,
    '-- 仅当预检显示 NOARCHIVELOG 时，在维护窗口通过 SQL*Plus 执行以下四步：',
    '-- SHUTDOWN IMMEDIATE;',
    '-- STARTUP MOUNT;',
    '-- ALTER DATABASE ARCHIVELOG;',
    '-- ALTER DATABASE OPEN;',
    'ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;',
    '-- 推荐，防止 NOLOGGING 装载绕过 redo；执行前评估写入开销。',
    '-- ALTER DATABASE FORCE LOGGING;',
    '',
    '-- 账号不存在时执行；已存在则跳过。',
    cdb ? `CREATE USER ${user} IDENTIFIED BY "CHANGE_ME_STRONG_PASSWORD" CONTAINER=ALL;` : `CREATE USER ${user} IDENTIFIED BY "CHANGE_ME_STRONG_PASSWORD";`,
    `GRANT ${corePrivileges} TO ${user}${scope};`,
    ...(!cdb ? [
      '-- Oracle 12c+ 非 CDB 额外需要 LOGMINING；下面的版本判断使同一脚本在 11g 上安全跳过。',
      `BEGIN IF DBMS_DB_VERSION.VERSION >= 12 THEN EXECUTE IMMEDIATE 'GRANT LOGMINING TO ${user}'; END IF; END;`,
      '/',
    ] : []),
    `GRANT EXECUTE ON SYS.DBMS_LOGMNR TO ${user}${scope};`,
    '-- 当前引擎用 DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG，不调用 DBMS_LOGMNR_D.BUILD，因此不授予 DBMS_LOGMNR_D。',
    ...requiredDictionaryViews.map(view => `GRANT SELECT ON SYS.${view} TO ${user}${scope};`),
    '-- Oracle 10g 或缺少 V$ARCHIVED_LOG.NEXT_CHANGE# 时才使用归档定位回退：',
    `-- GRANT SELECT ON SYS.V_$LOG_HISTORY TO ${user}${scope};`,
    '-- 只有需要读取 LogMiner trace 文件大小进行诊断时才使用：',
    `-- GRANT SELECT ON SYS.V_$PARAMETER TO ${user}${scope};`,
    '',
    '-- 推荐的一致性读取权限；不是启动硬条件，oracle-flashback=auto 缺少时会改读当前数据。',
    `-- GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO ${user}${scope};`,
    '-- 不默认授予 FLASHBACK ANY TABLE；在下面按实际对象逐一授予 FLASHBACK。',
    ...(cdb ? ['-- 只有需要页面自动列出 PDB 时才需要：', `-- GRANT SELECT ON SYS.V_$PDBS TO ${user}${scope};`] : []),
    '-- 水位/融合模式如需识别长事务，再执行：',
    `-- GRANT SELECT ON SYS.V_$TRANSACTION TO ${user}${scope};`,
    '-- 只有启用 Oracle 资源指标直采时才需要：',
    `-- GRANT SELECT ON SYS.V_$SYSMETRIC TO ${user}${scope};`,
    `-- GRANT SELECT ON SYS.V_$OSSTAT TO ${user}${scope};`,
    '',
    cdb ? '-- 在目标 PDB 中执行逐对象授权与全列补充日志。' : '-- 在当前非 CDB 数据库中执行逐对象授权与全列补充日志。',
    ...(cdb ? [`ALTER SESSION SET CONTAINER = ${pdb};`] : []),
    ...(objectSQL.length ? objectSQL : [
      'ALTER TABLE "OWNER"."TABLE_NAME" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;',
      `GRANT SELECT ON "OWNER"."TABLE_NAME" TO ${user};`,
      `-- 推荐：GRANT FLASHBACK ON "OWNER"."TABLE_NAME" TO ${user};`,
    ]),
    '-- View 定义调用自定义函数时，仅按报错的函数逐个授权：',
    `-- GRANT EXECUTE ON "OWNER"."FUNCTION_NAME" TO ${user};`,
    '-- 不使用上述逐对象方案时，SELECT ANY TABLE / FLASHBACK ANY TABLE 才是兼容性备选，不属于默认最小权限。',
    '',
    '-- === 只读检查 SQL（使用采集账号执行） ===',
    '-- 版本、归档、补充日志与强制日志',
    'SELECT DBMS_DB_VERSION.VERSION AS MAJOR_VERSION, DBMS_DB_VERSION.RELEASE AS RELEASE_VERSION FROM DUAL;',
    'SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL, FORCE_LOGGING FROM V$DATABASE;',
    'SELECT THREAD#, STATUS, ENABLED FROM V$THREAD WHERE ENABLED <> \'DISABLED\' ORDER BY THREAD#;',
    ...(cdb ? ['SELECT NAME, OPEN_MODE FROM V$PDBS;'] : []),
    '-- 下列查询分别验证当前引擎直接访问的动态性能视图和数据字典。',
    'SELECT CURRENT_SCN FROM V$DATABASE;',
    'SELECT MIN(CURRENT_SCN) FROM GV$DATABASE;',
    'SELECT MIN(START_SCN) FROM GV$TRANSACTION;',
    'SELECT COUNT(*) FROM V$ARCHIVED_LOG WHERE ROWNUM = 1;',
    'SELECT COUNT(*) FROM V$LOG;',
    'SELECT COUNT(*) FROM V$LOGFILE;',
    'SELECT COUNT(*) FROM V$LOGMNR_CONTENTS WHERE 1 = 0;',
    'SELECT COUNT(*) FROM DBA_LOG_GROUPS WHERE 1 = 0;',
    '-- 所选对象可读性；WHERE 1=0 不扫描业务数据。',
    ...objects.map(object => { const parts = object.source.split('.'); return `SELECT 1 FROM ${oracleIdentifier(parts[parts.length - 2], '"OWNER"')}.${oracleIdentifier(parts[parts.length - 1], '"OBJECT"')} WHERE 1 = 0;`; }),
    '-- View 最终基表及全列补充日志核对；结果中 LOG_GROUP_TYPE 为空的表必须补齐。',
    `SELECT d.REFERENCED_OWNER AS OWNER, d.REFERENCED_NAME AS TABLE_NAME, g.LOG_GROUP_TYPE FROM ALL_DEPENDENCIES d LEFT JOIN ALL_LOG_GROUPS g ON g.OWNER=d.REFERENCED_OWNER AND g.TABLE_NAME=d.REFERENCED_NAME AND g.LOG_GROUP_TYPE='ALL COLUMN LOGGING' WHERE d.TYPE='VIEW' AND d.REFERENCED_TYPE='TABLE' AND (d.OWNER,d.NAME) IN (${objects.filter(object => object.kind === 'view').map(object => { const parts = object.source.split('.'); return `('${(parts[parts.length - 2] || '').replace(/'/g, "''").toUpperCase()}','${(parts[parts.length - 1] || '').replace(/'/g, "''").toUpperCase()}')`; }).join(', ') || "('OWNER','VIEW_NAME')"}) ORDER BY d.REFERENCED_OWNER,d.REFERENCED_NAME;`,
    '-- 条件权限检查（未启用相应能力时失败不影响同步）：',
    'SELECT COUNT(*) FROM V$TRANSACTION WHERE 1 = 0;',
    "SELECT VALUE AS undo_retention_seconds FROM V$PARAMETER WHERE NAME='undo_retention';",
  ].join('\n');
}
function safeSQLName(value: string | undefined, fallback: string) { return value && /^[A-Za-z_][A-Za-z0-9_$#-]{0,127}$/.test(value) ? value : fallback; }
function mysqlName(value: string | undefined, fallback: string) { return `\`${safeSQLName(value, fallback)}\``; }
function ansiName(value: string | undefined, fallback: string) { return `"${safeSQLName(value, fallback)}"`; }
function mssqlName(value: string | undefined, fallback: string) { return `[${safeSQLName(value, fallback)}]`; }
function mysqlSetupSQL(userValue: string | undefined, databaseValue: string | undefined, objects: Array<{ source: string; kind: Kind }>) {
  const user = safeSQLName(userValue, 'sync_capture_user');
  const schemas = [...new Set(objects.map(object => object.source.split('.')[0]).filter(Boolean))];
  if (!schemas.length && databaseValue) schemas.push(databaseValue);
  const hasView = objects.some(object => object.kind === 'view');
  const schemaPrivileges = hasView ? 'SELECT, SHOW VIEW, LOCK TABLES' : 'SELECT, LOCK TABLES';
  return [
    '-- 由 DBA 审核执行；支持 MySQL 5.7 或 8.0+，View 要求 5.7 或 8.0.13+；不支持 MariaDB。',
    '-- log_bin 和 MySQL 5.7 server_id 通常需改配置并重启；server_id 必须是实例级唯一的非 0 值。',
    '-- MySQL 8.0+：',
    "/*!80000 SET PERSIST binlog_format = 'ROW' */;",
    "/*!80000 SET PERSIST binlog_row_image = 'FULL' */;",
    "/*!80000 SET PERSIST binlog_row_metadata = 'FULL' */;",
    "/*!80000 SET PERSIST binlog_row_value_options = '' */;",
    '-- MySQL 5.7 没有 SET PERSIST：在 my.cnf 持久配置 binlog_format=ROW、binlog_row_image=FULL 和唯一非 0 server_id，然后按变更流程重启。',
    ...(hasView ? [
      '-- View 同步必须启用 GTID。GTID 需按 MySQL 官方步骤分阶段切换，不在此脚本中盲目修改。',
      '-- 最终期望：gtid_mode=ON、enforce_gtid_consistency=ON。',
    ] : []),
    `CREATE USER IF NOT EXISTS '${user}'@'%' IDENTIFIED BY 'CHANGE_ME_STRONG_PASSWORD';`,
    `GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '${user}'@'%';`,
    ...(schemas.length ? schemas.map(schema => `GRANT ${schemaPrivileges} ON ${mysqlName(schema, 'SOURCE_DB')}.* TO '${user}'@'%';`) : [`GRANT ${schemaPrivileges} ON \`SOURCE_DB\`.* TO '${user}'@'%';`]),
    '',
    '-- 只读复核',
    'SELECT VERSION();',
    "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image','binlog_row_metadata','binlog_row_value_options','gtid_mode','enforce_gtid_consistency','server_id','binlog_expire_logs_seconds','expire_logs_days');",
    `SHOW GRANTS FOR '${user}'@'%';`,
  ].join('\n');
}
function postgresCaptureName(taskID: string | undefined, kind: Kind) {
  const suffix = `${taskID || 'TASK_ID'}_${kind}`.toLowerCase().replace(/[^a-z0-9]/g, '_');
  return (`ticdc_${suffix}`).slice(0, 63);
}
function postgresSetupSQL(userValue: string | undefined, databaseValue: string | undefined, objects: Array<{ source: string; kind: Kind }>, taskID?: string) {
  const user = ansiName(userValue, 'sync_capture_user');
  const database = ansiName(databaseValue, 'SOURCE_DB');
  const relations = objects.map(object => { const parts = object.source.split('.'); return { schema: parts[parts.length - 2], name: parts[parts.length - 1], kind: object.kind }; });
  const schemas = [...new Set(relations.map(object => object.schema).filter(Boolean))];
  const tables = relations.filter(object => object.kind === 'table');
  const views = relations.filter(object => object.kind === 'view');
  const tableList = tables.map(object => `${ansiName(object.schema, 'public')}.${ansiName(object.name, 'TABLE_NAME')}`).join(', ');
  const tablePublication = postgresCaptureName(taskID, 'table');
  const viewPublication = postgresCaptureName(taskID, 'view');
  return [
    '-- 由 DBA/表属主审核执行；PostgreSQL 10+，分区表同步要求 13+。',
    "ALTER SYSTEM SET wal_level = 'logical';",
    '-- wal_level 修改后需重启。不要机械设置固定值；每个实际采集进程各需 1 个 slot 和 1 个 WAL sender 余量。',
    '-- 余量不足时，由 DBA 按“已用+本次新增采集进程+安全余量”调大 max_replication_slots / max_wal_senders 并重启。',
    `-- pg_hba.conf 示例（使用业务库名，不是 replication）：host ${databaseValue || 'SOURCE_DB'} ${userValue || 'sync_capture_user'} <SYNC_SERVER_IP>/32 scram-sha-256`,
    `CREATE ROLE ${user} WITH LOGIN REPLICATION PASSWORD 'CHANGE_ME_STRONG_PASSWORD';`,
    `GRANT CONNECT ON DATABASE ${database} TO ${user};`,
    ...(schemas.length ? schemas.map(schema => `GRANT USAGE ON SCHEMA ${ansiName(schema, 'public')} TO ${user};`) : [`GRANT USAGE ON SCHEMA "public" TO ${user};`]),
    ...relations.map(object => `GRANT SELECT ON ${ansiName(object.schema, 'public')}.${ansiName(object.name, object.kind === 'view' ? 'VIEW_NAME' : 'TABLE_NAME')} TO ${user};`),
    ...(views.length ? ['-- 以下 View 的每张最终基表还需逐表 GRANT SELECT：', ...views.map(object => `-- GRANT SELECT ON <${object.schema || 'public'}.${object.name}_BASE_TABLE> TO ${user};`)] : []),
    ...relations.map(object => `ALTER TABLE ${ansiName(object.schema, 'public')}.${ansiName(object.name, 'TABLE_NAME')} REPLICA IDENTITY FULL;`),
    '-- 分区表还要对父表和每个子分区执行 REPLICA IDENTITY FULL。',
    '',
    '-- publication 可由表属主/DBA 预先创建，这样捕获账号无需数据库 CREATE，也无需成为表属主。',
    ...(tables.length ? [
      `-- PostgreSQL 10-12（仅普通表）：CREATE PUBLICATION ${tablePublication} FOR TABLE ${tableList};`,
      `-- PostgreSQL 13+（含分区表时必须）：CREATE PUBLICATION ${tablePublication} FOR TABLE ${tableList} WITH (publish_via_partition_root = true);`,
    ] : []),
    ...(views.length ? [
      '-- View 采集进程的 publication 列出递归解析后的最终基表，不列 View 本身：',
      `-- PostgreSQL 10-12：CREATE PUBLICATION ${viewPublication} FOR TABLE <VIEW_BASE_TABLE_1>, <VIEW_BASE_TABLE_2>;`,
      `-- PostgreSQL 13+（含分区表时必须）：CREATE PUBLICATION ${viewPublication} FOR TABLE <VIEW_BASE_TABLE_1>, <VIEW_BASE_TABLE_2> WITH (publish_via_partition_root = true);`,
    ] : []),
    '-- publication 必须是 FOR TABLE，不得带行过滤或列清单，并发布当前版本支持的全部变更类型（PostgreSQL 11+ 包含 truncate）。',
    '',
    '-- 只读复核',
    'SELECT version();',
    'SHOW wal_level;',
    'SHOW max_replication_slots;',
    'SHOW max_wal_senders;',
    'SELECT count(*) AS used_slots FROM pg_replication_slots;',
    'SELECT count(*) AS used_wal_senders FROM pg_stat_replication;',
    "SELECT rolname,rolcanlogin,rolreplication FROM pg_roles WHERE rolname='" + (userValue || 'sync_capture_user').replace(/'/g, "''") + "';",
    'SELECT slot_name,active,restart_lsn FROM pg_replication_slots;',
  ].join('\n');
}
function mssqlSetupSQL(userValue: string | undefined, databaseValue: string | undefined, objects: Array<{ source: string; kind: Kind }>) {
  const user = safeSQLName(userValue, 'sync_capture_user');
  const principal = mssqlName(user, 'sync_capture_user');
  const database = mssqlName(databaseValue, 'SOURCE_DB');
  const relations = objects.map(object => { const parts = object.source.split('.'); return { schema: parts[parts.length - 2], name: parts[parts.length - 1], kind: object.kind }; });
  const schemas = [...new Set(relations.map(object => object.schema).filter(Boolean))];
  return [
    '-- 由系统管理员审核执行；密码请替换为专用强密码',
    '-- 跨库 View 请在每个基表所在数据库重复 USE、CREATE USER、db_owner、sp_cdc_enable_db 和表级 CDC 操作。',
    `IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name=N'${user}') CREATE LOGIN ${principal} WITH PASSWORD=N'CHANGE_ME_STRONG_PASSWORD', CHECK_POLICY=ON;`,
    '-- 推荐诊断权限：2019 及以前读取 Agent 与活动事务；2022+ 将服务状态和性能状态拆成两项权限。',
    `IF CONVERT(int,PARSENAME(CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')),4)) >= 16 EXEC(N'GRANT VIEW SERVER SECURITY STATE TO ${principal}; GRANT VIEW SERVER PERFORMANCE STATE TO ${principal};') ELSE EXEC(N'GRANT VIEW SERVER STATE TO ${principal};');`,
    `USE ${database};`,
    `IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name=N'${user}') CREATE USER ${principal} FOR LOGIN ${principal};`,
    `EXEC sys.sp_addrolemember N'db_owner', N'${user}';`,
    ...(schemas.length ? schemas.map(schema => `GRANT SELECT ON SCHEMA::${mssqlName(schema, 'dbo')} TO ${principal};`) : [`GRANT SELECT ON SCHEMA::[dbo] TO ${principal};`]),
    "IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id=DB_ID())=0 EXEC sys.sp_cdc_enable_db;",
    ...relations.map(object => `IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id=OBJECT_ID(N'${safeSQLName(object.schema, 'dbo')}.${safeSQLName(object.name, 'TABLE_NAME')}')) EXEC sys.sp_cdc_enable_table @source_schema=N'${safeSQLName(object.schema, 'dbo')}', @source_name=N'${safeSQLName(object.name, 'TABLE_NAME')}', @role_name=NULL, @supports_net_changes=1;`),
    '',
    '-- 只读复核',
    "SELECT CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')) AS product_version, CONVERT(varchar(128),SERVERPROPERTY('Edition')) AS edition, CONVERT(int,SERVERPROPERTY('EngineEdition')) AS engine_edition;",
    "SELECT name, is_cdc_enabled FROM sys.databases WHERE database_id=DB_ID();",
    "SELECT name, type_desc FROM sys.database_principals WHERE name=N'" + user + "';",
    "SELECT s.name AS schema_name, o.name AS object_name, o.type_desc FROM sys.objects o JOIN sys.schemas s ON s.schema_id=o.schema_id WHERE o.object_id IN (SELECT source_object_id FROM cdc.change_tables);",
  ].join('\n');
}
function watermarkSetupSQL(engine: Engine, user: string | undefined, objects: Array<{ source: string; kind: Kind }>) {
  const account = user || '<捕获用户>';
  const tables = objects.filter(object => object.kind === 'table').map(object => object.source.split('.').slice(-2).join('.'));
  const grants = tables.length ? tables.map(table => `GRANT SELECT ON ${table} TO ${account};`) : [`-- GRANT SELECT ON <schema>.<table> TO ${account};`];
  const visibility: Record<string, string> = {
    oracle: `GRANT SELECT ON V_$TRANSACTION TO ${account};`,
    mysql: `GRANT PROCESS ON *.* TO ${account};`,
    postgres: `GRANT pg_read_all_stats TO ${account};`,
    mssql: `IF CONVERT(int,PARSENAME(CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')),4)) >= 16 EXEC(N'GRANT VIEW SERVER PERFORMANCE STATE TO ${account};') ELSE EXEC(N'GRANT VIEW SERVER STATE TO ${account};');`,
  };
  const checks: Record<string, string[]> = {
    oracle: ['SELECT CURRENT_USER FROM DUAL;', 'SELECT PRIVILEGE FROM SESSION_PRIVS ORDER BY PRIVILEGE;', 'SELECT CURRENT_SCN FROM V$DATABASE;'],
    mysql: ['SELECT CURRENT_USER(), VERSION();', 'SHOW GRANTS;'],
    postgres: ['SELECT current_user, version();', 'SELECT rolcanlogin, rolreplication FROM pg_roles WHERE rolname = current_user;'],
    mssql: ["SELECT SUSER_SNAME() AS login_name, DB_NAME() AS database_name, @@VERSION AS version;", "SELECT * FROM sys.fn_my_permissions(NULL, 'DATABASE') ORDER BY permission_name;"],
  };
  return [
    '-- 水位轮询只需读取权限：不需要归档 / 补充日志、binlog、逻辑复制或 CDC。',
    ...grants,
    '-- 建议：查看未提交事务，长事务、跑批事务提交再晚也不会漏（没有时只靠安全回退时间）。',
    visibility[engine] || '',
    ...(engine === 'oracle' ? [
      '-- 建议：读取当前 SCN。没有水位列的大表按 ORA_ROWSCN 捕获，窗口上界取当前 SCN；没有该权限（也不能执行 DBMS_FLASHBACK）时',
      '-- 退到 TIMESTAMP_TO_SCN(当前-60 秒)，Oracle 11g 上可滞后数分钟，频繁修改的数据块中的行可能一直读不到。',
      `GRANT SELECT ON V_$DATABASE TO ${account};`,
    ] : []),
    '-- 建议：每个水位列（如 UPDATED_AT）建立索引，并由源库函数在每次更新时写入。',
    '',
    '-- === 只读检查 SQL（使用采集账号执行） ===',
    ...(checks[engine] || []),
  ].filter(Boolean).join('\n');
}
function setupSQL(engine: Engine, user: string | undefined, database: string | undefined, pdb: string | undefined, objects: Array<{ source: string; kind: Kind }>, captureMode: CaptureMode = 'log', taskID?: string) {
  if (captureMode === 'snapshot') return snapshotSetupSQL(engine, user, objects);
  if (captureMode === 'watermark') return watermarkSetupSQL(engine, user, objects);
  if (engine === 'tidb') return '-- TiDB 原生 TiCDC 不使用 MySQL binlog 权限。\n-- 请由管理员部署 cdc server 并开放源库 PD / TiKV 网络。\n-- 快照账号需要同步对象 SELECT 和集群目录可见性。\n\n-- === 只读检查 SQL（使用采集账号执行） ===\nSELECT VERSION(), @@tidb_current_ts;\nSELECT TYPE, INSTANCE, STATUS_ADDRESS FROM information_schema.CLUSTER_INFO;';
  if (engine === 'oracle') return oracleSetupSQL(user, pdb, objects);
  if (engine === 'mysql') return mysqlSetupSQL(user, database, objects);
  if (engine === 'postgres') return postgresSetupSQL(user, database, objects, taskID);
  return mssqlSetupSQL(user, database, objects);
}
const createSetupSQL = computed(() => setupSQL(form.engine, form.sourceUser, form.sourceDatabase, form.sourcePDB, catalog.value.filter(object => object.checked).map(object => ({ source: object.name, kind: object.kind })), form.captureMode === 'snapshot' ? 'snapshot' : form.captureMode === 'watermark' ? 'watermark' : 'log', form.id.trim()));
const selectedSetupSQL = computed(() => selectedTask.value ? setupSQL(
  selectedTask.value.engine,
  selectedTask.value.source.user,
  selectedTask.value.source.database,
  selectedTask.value.source.pdb,
  selectedTask.value.objects.map(object => ({ source: object.source, kind: object.kind })),
  permissionCaptureMode(selectedTask.value),
  selectedTask.value.id,
) : '');
// 权限检测与自动开通脚本：Oracle、SQL Server、MySQL 按任务配置生成，其他源库沿用上面的授权 SQL。
function grantScript(engine: Engine, user: string | undefined, database: string | undefined, pdb: string | undefined,
  objects: Array<{ source: string; kind: Kind }>, mode: CaptureMode, taskID: string) {
  if (mode === 'snapshot') return '';
  if (engine === 'oracle') return oracleGrantScript({ user, pdb, objects, mode, taskID });
  if (engine === 'mssql') return mssqlGrantScript({ user, database, objects, mode, taskID });
  if (engine === 'mysql') return mysqlGrantScript({ user, objects, mode, taskID });
  return '';
}
function grantScriptFileName(engine: Engine, taskID: string, user: string | undefined) {
  if (engine === 'mysql') return mysqlGrantScriptFileName(taskID, user);
  return engine === 'mssql' ? mssqlGrantScriptFileName(taskID, user) : oracleGrantScriptFileName(taskID, user);
}
const createGrantScript = computed(() => grantScript(form.engine, form.sourceUser, form.sourceDatabase, form.sourcePDB,
  catalog.value.filter(object => object.checked).map(object => ({ source: object.name, kind: object.kind })),
  form.captureMode, form.id.trim()));
const selectedGrantScript = computed(() => selectedTask.value ? grantScript(selectedTask.value.engine, selectedTask.value.source.user,
  selectedTask.value.source.database, selectedTask.value.source.pdb,
  selectedTask.value.objects.map(object => ({ source: object.source, kind: object.kind })),
  permissionCaptureMode(selectedTask.value), selectedTask.value.id) : '');
const logBundleRange = ref<'recent' | 'day' | 'all'>('recent');
async function downloadTaskLogs(id: string) {
  busy.value = 'logs-download'; error.value = '';
  const query = ({ recent: '?max_mb=200', day: '?since_hours=24', all: '' } as Record<string, string>)[logBundleRange.value];
  try {
    const response = await fetch(`${apiBase}/api/ticdc/tasks/${encodeURIComponent(id)}/logs-download${query}`, { headers: getAuthToken() ? { Authorization: `Bearer ${getAuthToken()}` } : {} });
    if (!response.ok) {
      const text = await response.text();
      let message = text || `HTTP ${response.status}`;
      try { message = JSON.parse(text).error || message; } catch { /* plain text error */ }
      throw new Error(message);
    }
    const fileName = /filename="([^"]+)"/.exec(response.headers.get('Content-Disposition') || '')?.[1] || `ticdc-task-${id}-logs.zip`;
    const url = URL.createObjectURL(await response.blob());
    const link = document.createElement('a');
    link.href = url; link.download = fileName; link.click();
    URL.revokeObjectURL(url);
    signal(`已下载 ${fileName}（密码已移除，日志已脱敏）`);
  } catch (e) { error.value = e instanceof Error ? e.message : String(e); } finally { if (busy.value === 'logs-download') busy.value = ''; }
}
function downloadSQL(sql: string, fileName: string) {
  const url = URL.createObjectURL(new Blob([sql], { type: 'application/sql;charset=utf-8' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = fileName;
  link.click();
  URL.revokeObjectURL(url);
  signal(`已下载 ${fileName}，请交给数据库管理员执行`);
}
const createSQLSections = computed(() => splitSetupSQL(createSetupSQL.value));
const selectedSQLSections = computed(() => splitSetupSQL(selectedSetupSQL.value));
const createPrerequisites = computed(() => formSnapshot.value ? snapshotPrerequisites : databasePrerequisites[form.engine]);
async function copySQLSection(sql: string, engine: Engine, label: string) {
  await copyText(sql, `${engineLabel(engine)} ${label}已复制`);
}
const backendTaskSummary = ref<{total:number;running:number;failed:number;different:number} | null>(null);
const taskQuickLabels = {running: '正常同步', recovering: '恢复中', failed: '需处理', unknown: '待采集', diff: '校验差异'} as const;
type TaskQuickFilter = keyof typeof taskQuickLabels;
const taskQuickGroups = computed(() => {
  const groups: Record<TaskQuickFilter, Task[]> = {running: [], recovering: [], failed: [], unknown: [], diff: []};
  for (const task of tasks.value) {
    const attention = taskAttention(task);
    if (attention) groups[attention].push(task);
    else if (taskDisplayState(task) === 'running') {
      const fresh = telemetryFreshness(taskTelemetryFor(task)?.collected_at, telemetryClock.value) === 'recent';
      groups[fresh && !telemetryRefreshFailed.value ? 'running' : 'unknown'].push(task);
    }
    if (task.compare === 'different') groups.diff.push(task);
  }
  return groups;
});
const taskQuickKeys = Object.keys(taskQuickLabels) as TaskQuickFilter[];
const quickTasks = computed(() => taskQuickFilter.value ? taskQuickGroups.value[taskQuickFilter.value] : []);
const stats = computed(() => ({
  running: taskQuickGroups.value.running.length, recovering: taskQuickGroups.value.recovering.length,
  failed: taskQuickGroups.value.failed.length, diff: taskQuickGroups.value.diff.length,
  all: backendTaskSummary.value?.total ?? tasks.value.length,
}));
function setTaskQuickFilter(key: TaskQuickFilter) {
  taskQuickFilter.value = taskQuickFilter.value === key ? undefined : key;
  taskQuickLimit.value = 10;
}
async function clearTaskQuickFilter() {
  const key = taskQuickFilter.value;
  taskQuickFilter.value = undefined;
  await nextTick();
  (key && panelRoot.value?.querySelector<HTMLButtonElement>(`[data-task-summary="${key}"]`) || taskSearchInput.value)?.focus();
}
const monitorAttention = computed(() => tasks.value.map(task => ({task, status: taskAttention(task), freshness: telemetryFreshness(taskTelemetryFor(task)?.collected_at, telemetryClock.value)}))
  .filter(item => item.status || item.freshness === 'stale' && taskDisplayState(item.task) === 'running')
  .sort((a, b) => Number(b.status === 'failed') - Number(a.status === 'failed') || Number(b.status === 'recovering') - Number(a.status === 'recovering')));
const aggregateThroughput = computed(() => taskTelemetry.value.reduce((total, item) => total + telemetryRate(item), 0));
const aggregateSyncedRows = computed(() => {
  const full = statisticsSummary.value?.full_synced_rows;
  const incremental = statisticsSummary.value?.incremental_synced_rows;
  return typeof full === 'number' && typeof incremental === 'number' ? (full || 0) + (incremental || 0) : null;
});
const compareStats = computed(() => ({
  all: tasks.value.length,
  equal: tasks.value.filter(t => t.compare === 'equal').length,
  different: tasks.value.filter(t => t.compare === 'different').length,
  running: tasks.value.filter(t => t.compare === 'running' || t.compare === 'repairing').length,
}));

function mappingEngine() {
  const creating = mode.value === 'create';
  const engine = creating ? form.engine : selectedTask.value?.engine;
  const snapshot = creating ? formSnapshot.value : selectedTask.value?.capture_mode === 'snapshot';
  return snapshot && engine === 'tidb' ? 'mysql' : engine;
}
function sourceEndpoint(): Endpoint {
  const endpoint: Endpoint = { address: form.sourceAddress.trim(), user: form.sourceUser.trim(), password: form.sourcePassword, instance: form.sourceInstance.trim() };
  if (form.engine === 'oracle') Object.assign(endpoint, { service: form.sourceService.trim(), pdb: form.sourcePDB.trim(), pdb_service: form.sourcePDBService.trim() });
  if (form.engine === 'mysql' || form.engine === 'postgres' || form.engine === 'mssql' || form.engine === 'tidb') endpoint.database = form.sourceDatabase.trim();
  return endpoint;
}
function targetEndpoint(): Endpoint {
  const endpoint: Endpoint = { address: form.targetAddress.trim(), user: form.targetUser.trim(), password: form.targetPassword };
  if (form.targetEngine === 'oracle') endpoint.service = form.targetService.trim();
  if (form.targetEngine === 'postgres' || form.targetEngine === 'mssql') endpoint.database = form.targetDatabase.trim();
  if (form.targetEngine === 'tidb') endpoint.instance = form.targetInstance.trim();
  return endpoint;
}
function sourceOverrideFields(): string[] {
  if (!form.sourceDataSourceID) return [];
  return form.engine === 'oracle'
    ? ['address', 'service', 'pdb', 'pdb_service', 'user', 'instance']
    : ['address', 'database', 'user', 'instance'];
}
function targetOverrideFields(): string[] {
  if (!form.targetDataSourceID) return [];
  const fields = ['address', 'user'];
  if (form.targetEngine === 'oracle') fields.push('service');
  if (form.targetEngine === 'postgres' || form.targetEngine === 'mssql') fields.push('database');
  if (form.targetEngine === 'tidb') fields.push('instance');
  return fields;
}
function engineLabel(engine: Engine) { return engineMeta[engine].label; }
function taskTargetEngine(task?: Task | null): Engine { return task?.target_engine || 'tidb'; }
function taskTargetLabel(task?: Task | null) { return engineLabel(taskTargetEngine(task)); }
function snapshotSpeedDescription(speed?: SnapshotSpeed) { return ({ low: '每批暂停 250ms，对象间暂停 2 秒，优先降低源库持续压力', medium: '每批暂停 75ms，对象间暂停 500ms，兼顾速度与源库负载', high: '不主动暂停，适合维护窗口或专用测试库' } as Record<string, string>)[speed || 'medium']; }
function sourceSummary(task: Task) {
  if (taskOffline(task)) return task.source.address ? `仅用于数据校验 · ${task.source.service || '默认 Service'} · ${task.source.pdb || '非 PDB'} · ${task.source.user}` : '未配置：导入与数据校验都只读导出目录（校验与数据文件逐行比对）';
  if (task.engine === 'oracle') return `${task.source.service || '默认 Service'} · ${task.source.pdb || '非 PDB'} · ${task.source.user}`;
  return `${task.source.database || '全部业务 Schema'} · ${task.source.user}`;
}
function statusName(state: string) { return ({ created: '未启动', starting: '启动中', running: '运行中', completed: '全量完成', paused: '已暂停', pausing: '暂停中', stopped: '已停止', stopping: '停止中', resetting: '重新同步准备中', rekeying: '修改唯一键中', interrupted: '待恢复', failed: '异常' } as Record<string, string>)[state] || state; }
function compareClass(state?: string) { return state === 'equal' ? 'equal' : state === 'different' || state?.startsWith('failed:') ? 'different' : state === 'running' || state === 'repairing' ? 'running' : ''; }
function compareSchedule(minutes?: number, dailyTime?: string) { return minutes ? minutes < 60 ? `每 ${minutes} 分钟` : minutes === 60 ? '每小时' : minutes === 1440 ? `每天 ${dailyTime || '02:00'}` : `每 ${minutes / 60} 小时` : '仅手动'; }
function formatTime(value?: string) { return formatSystemTime(value); }
function taskCompareExecution(task: Task) {
  const active = task.compare === 'running' || task.compare === 'repairing';
  if (!active && !task.last_compared_at) return undefined;
  const trigger = task.last_compare_trigger;
  const sources: Record<string, string> = { manual: '手动执行', recheck: '修复后复检', scheduled: '定时执行', repair: '差异修复', 'schema-repair': '结构修复后复检' };
  const kind = sources[trigger || ''] || '执行来源未记录';
  const scope = active ? task.compare_scope : task.last_compare_scope;
  const objects = active ? task.compare_objects : task.last_compare_objects;
  const selection = task.last_compare_selection;
  const window = selection?.from || selection?.to ? `水位 ${selection.from || '最早'} 至 ${selection.to || '最新'}` : '';
  const filters = Object.values(selection?.filters || {}).some(list => list.length) ? compareFilterSummary(selection?.filters) : '';
  return {
    time: active ? task.compare_started_at : task.last_compared_at,
    event: active ? '开始' : '完成',
    kind: [kind, trigger === 'repair' ? '' : scope === 'quick' ? '快速校验' : scope === 'full' ? '全量校验' : ''].filter(Boolean).join(' · '),
    objects: objects == null ? (selection ? '执行时的全部映射对象' : '执行对象未记录') : `${objects.length} 个对象`,
    criteria: !selection ? '执行时的条件未记录' : [filters, window].filter(Boolean).join(' · ') || '未限定字段或水位',
  };
}
function nextCompareAdvice(task: Task) {
  if (!task.compare_interval_minutes) return '按需手动执行';
  if (task.compare === 'running' || task.compare === 'repairing') return task.compare === 'repairing' ? '正在修复差异' : task.last_compare_trigger === 'scheduled' ? '定时校验执行中' : '校验执行中';
  if (task.state !== 'running' && !task.last_compared_at) return '启动同步后自动执行首次基线';
  return task.next_compare_at ? `下次 ${formatTime(task.next_compare_at)}` : '等待后台调度';
}
// offline：未配置源库的本地数据文件导入，校验对象是导出的数据文件
function compareAdvice(state?: string, offline = false, trigger?: string, target = 'TiDB') {
  if (state === 'equal') return `本次校验范围内，${offline ? '导出的数据文件' : '源库'}与 ${target} 一致`;
  if (state === 'different') return offline ? '已生成差异文件（含修复 SQL）；离线校验不自动修复，可执行修复 SQL 或重新全量同步' : '已生成差异文件；可一键修复，增量同步继续运行，修复不修改同步检查点';
  if (state === 'changing') return '校验期间数据仍在写入，建议稍后重试';
  if (state === 'running') return `正在逐行比较${offline ? '导出的数据文件' : '源库'}与 ${target}`;
  if (state === 'repairing') return `正在按源库当前值修复 ${target}`;
  if (state === 'repaired') return '修复已结束，尚未验证一致性。复检后在此查看结果。';
  if (state?.startsWith('failed:')) return state.slice('failed:'.length).trim() || `${compareName(state, trigger)}，请查看日志`;
  return '完成首次全量同步后运行一次基线校验';
}
function compareKindName(kind?: Kind) {
  const base = kind === 'view' ? '视图' : kind === 'table' ? '表' : '准备';
  return `${base} · ${compareRuntime.value.detail} · `;
}
function compareProgressPercent(item?: CompareProgress | null) {
  const runtime = compareRuntimeView(item?.runtime_progress, item?.status);
  if (runtime.determinate) return runtime.percent;
  if (!item?.total_kinds) return 0;
  return Math.min(100, Math.max(0, ((item.completed_kinds || 0) / item.total_kinds) * 100));
}
function rowCount(value: number | null | undefined) { return typeof value === 'number' ? value.toLocaleString() : '—'; }
function writeCountLabel(value: number | null | undefined, partial?: boolean) {
  return partial ? '历史计数不完整' : value == null ? '待采样' : rowCount(value);
}
function statisticsQueryCancelled(value?: string) {
  return !!value && value.split('；').every(part => /ORA-01013|context (?:canceled|deadline exceeded)|canceling statement|statement timeout/i.test(part));
}
function statisticsSampleMessage(value?: string) {
  return (value || '').split('；').map(part => {
    if (statisticsQueryCancelled(part)) {
      const endpoint = part.match(/^(源库|TiDB):/)?.[1];
      return `${endpoint ? `${endpoint}：` : ''}精确行数查询超时或已取消，暂无计数；可稍后采样`;
    }
    return publicMessage(part);
  }).join('；');
}
function durationSeconds(value: number | null | undefined) {
  if (typeof value !== 'number') return '—';
  if (value < 60) return `${Math.round(value)} 秒`;
  if (value < 3600) return `${Math.floor(value / 60)} 分 ${Math.round(value % 60)} 秒`;
  return `${Math.floor(value / 3600)} 小时 ${Math.floor((value % 3600) / 60)} 分`;
}
function recordTotal(values: Record<string, number> | undefined) { return Object.values(values || {}).reduce((sum, value) => sum + value, 0); }
function secondsSinceTaskStart(task: Task | undefined) {
  const started = Date.parse(task?.last_started_at || '');
  return Number.isFinite(started) ? Math.max(0, (Date.now() - started) / 1000) : null;
}
function telemetryInitializing(item: TaskTelemetry | undefined) {
  if (activePipelineIncident(item) || (item?.object_status?.enabled && item.object_status.running > 0)) return false;
  return item?.state === 'running' && Object.values(item.processes || {}).some(process => process.up)
    && !Object.keys(item.phases || {}).length && !item.checkpoints?.length;
}
function taskTelemetryFor(task: Task) {
  return selectedTelemetry.value?.task_id === task.id ? selectedTelemetry.value : taskTelemetry.value.find(item => item.task_id === task.id);
}
function taskObjectIncident(task: Task) { const report = taskTelemetryFor(task)?.object_status; return ['running','starting'].includes(task.state) && report?.enabled && (report.partial || !!report.error); }
function taskPipelineIncident(task: Task) { return activePipelineIncident(taskTelemetryFor(task)); }
function recentIncident(task: Task) {
  const message = taskPipelineIncident(task)?.last_error || task.last_exit_reason || task.error;
  // Full per-object details appear in the progress card directly below.
  return publicMessage(structureFailureReport(message)?.heading ?? message);
}
function taskAttention(task: Task): 'recovering' | 'failed' | undefined {
  const incident = taskPipelineIncident(task);
  if (incident?.status === 'blocked' || ['failed', 'interrupted'].includes(taskDisplayState(task))) return 'failed';
  if (incident?.status === 'recovering') return 'recovering';
  if (taskObjectIncident(task)) return 'failed';
}
function taskDestination(task: Task) {
  const targets = displayedObjects(task).map(object => [object.target_schema, object.target_table].filter(Boolean).join('.')).filter(Boolean);
  return targets.length ? `${targets[0]}${targets.length > 1 ? ` 等 ${targets.length} 个对象` : ''}` : task.target.address;
}
function openTaskCompare(id: string) {
  emit('navigate', `/sync/compare/${encodeURIComponent(id)}/diff`);
}
function taskSnapshotBlockLabel(task: Task) {
  if (!['running', 'starting'].includes(task.state)) return '';
  const item = taskTelemetryFor(task);
  const watches = Object.values(item?.snapshot_watch || {});
  if (watches.some(snapshotWatchStalled)) return '全量堵点 · 无行数推进';
  if (watches.some(watch => firstRowBlockers(watch).length > 0)) return '全量堵点 · 等待首行';
  if (watches.some(watch => watch.state === 'blocking' && watch.copying?.length)) return '全量收尾 · 等待慢对象';
  return item?.phases?.table?.phase === 'snapshot_preparing' || watches.some(watch => watch.state === 'preparing') ? '全量准备中' : '';
}
function taskSyncStatusName(task: Task) { if (taskDisplayState(task) !== task.state) return statusName(taskDisplayState(task)); return pipelineStatusLabel(taskTelemetryFor(task)) || (taskObjectIncident(task) ? objectStatusLabel(task.state, taskTelemetryFor(task)?.object_status) : '') || taskSnapshotBlockLabel(task) || objectStatusLabel(task.state, taskTelemetryFor(task)?.object_status) || statusName(task.state); }
function taskStatusName(task: Task) { return lifecyclePrimaryLabel(task, taskSyncStatusName(task)); }
function taskStatusClass(task: Task) { if (taskDisplayState(task) !== task.state) return taskDisplayState(task); const attention = taskAttention(task); return attention === 'recovering' ? 'recovering' : attention === 'failed' ? 'failed' : lifecyclePrimaryClass(task); }
function taskSecondaryStatus(task: Task) { if (taskDisplayState(task) !== task.state) return taskDisplayState(task) === 'pausing' ? '已关闭自动补差，等待本轮完成' : taskDisplayState(task) === 'paused' ? '自动补差已暂停' : task.scn_sync?.compatibility ? '兼容模式 · 自动 SCN 补差' : '首次全量已完成 · 自动 SCN 补差'; return lifecycleSecondaryLabel(task, taskSyncStatusName(task)); }
function taskCompareName(task: Task) { return (taskPipelineIncident(task) || taskTelemetryFor(task)?.object_status?.partial) && task.compare === 'equal' ? task.last_compare_trigger === 'recheck' ? '上次复检一致' : '上次校验一致' : compareName(task.compare, task.last_compare_trigger); }
function processSummary(item: TaskTelemetry | undefined) {
  const values = Object.values(item?.processes || {});
  const up = values.filter(process => process.up).length;
  const count = `${up}/${values.length}`;
  if (item?.state === 'paused') return `已暂停 · ${count}`;
  if (item?.state === 'stopped') return `已停止 · ${count}`;
  if (activePipelineIncident(item)) return `${count} 存活 · ${pipelineStatusLabel(item)}`;
  if (telemetryInitializing(item)) return `${count} 存活 · 初始化中`;
  return values.length ? `${count} ${up === values.length ? '正常' : '存活'}` : '等待启动';
}
function processStatusClass(item: TaskTelemetry | undefined) {
  if (!item || ['paused', 'stopped'].includes(item.state)) return '';
  if (activePipelineIncident(item)) return activePipelineIncident(item)?.status === 'blocked' ? 'bad' : 'warn';
  const processes = Object.values(item.processes);
  if (!processes.length || item.state === 'starting') return 'warn';
  return processes.every(process => process.up) ? 'ok' : 'bad';
}
function keepAliveSummary(item: TaskTelemetry | undefined) {
  if (!item) return '等待运行数据';
  if (item.state === 'failed' && !item.auto_resume) return '已停止自动恢复';
  const incident = activePipelineIncident(item);
  if (incident?.source_cdc) return '进程保活 · ' + pipelineStatusLabel(item);
  if (incident) return '进程保活 · 管道恢复尚未确认';
  if (item.state === 'paused') return '人工暂停';
  if (item.state === 'stopped') return '已停止';
  if (item.auto_resume && ['failed', 'interrupted'].includes(item.state)) return item.next_restart_at ? `等待自动恢复 · 历史 ${item.restart_count} 次` : '等待恢复调度';
  const processes = Object.values(item.processes);
  if (item.state === 'running' && !processes.length) return '等待工作进程';
  if (item.state === 'running' && processes.every(process => process.up)) return item.restart_count ? `保活正常 · 累计自动恢复 ${item.restart_count} 次` : '保活正常';
  return '检查子进程';
}
function telemetryRate(item: TaskTelemetry | undefined, fallback?: Record<string, Phase>) {
  if (item?.engine === 'tidb' && item.native_writes) return reportedSyncRate(item, telemetryClock.value) ?? 0;
  if (item && item.state !== 'running') return 0;
  const phases = Object.keys(item?.phases || {}).length ? item!.phases : fallback || {};
  return Object.entries(phases).reduce((sum, [kind, phase]) => {
    if (['recovering', 'blocked', 'waiting'].includes(item?.pipeline_health?.[kind]?.status || '')) return sum;
    if ((item?.progress_age_seconds?.[kind] ?? item?.log_age_seconds[kind] ?? 0) > 30 || (item?.processes[kind] && !item.processes[kind].up)) return sum;
    return sum + (phase.phase === 'snapshot' ? phase.window_rows_per_second || 0 : phase.phase === 'view_refresh' ? 0 : phase.written_rows_per_second || 0);
  }, 0);
}
function historicalThroughput(point: MetricHistoryPoint) {
  if (['paused', 'stopped', 'failed', 'interrupted', 'starting'].includes(point.state)) return 0;
  if (point.process_total > 0 && point.process_up === 0) return 0;
  return point.throughput_rows_per_second;
}
function latestCheckpointAgeSeconds(item: TaskTelemetry | undefined, now = Date.now()) {
  const timestamps = (item?.checkpoints || []).map(checkpoint => Date.parse(checkpoint.updated_at)).filter(Number.isFinite);
  return timestamps.length ? Math.max(0, (now - Math.max(...timestamps)) / 1000) : undefined;
}
function latestCheckpointSyncLagSeconds(item: TaskTelemetry | undefined) {
  const values = (item?.checkpoints || []).map(checkpoint => checkpoint.sync_lag_seconds).filter((value): value is number => typeof value === 'number');
  return values.length ? Math.max(...values) : undefined;
}
function telemetryPhase(item: TaskTelemetry | undefined, fallback?: Record<string, Phase>, fallbackCheckpoints?: Checkpoint[]) {
  if (pipelineStatusLabel(item)) return pipelineStatusLabel(item)!;
  const source = Object.keys(item?.phases || {}).length ? item!.phases : fallback || {};
  const phases = Object.entries(source).map(([kind, phase]) => {
    if (item && item.state !== 'running') return recentActivityLabel(phase);
    if (item?.processes[kind] && !item.processes[kind].up) return '工作进程未运行';
    const watch = item?.snapshot_watch?.[kind];
    // the objects are prepared before the snapshot logs any progress
    if (watch?.state === 'preparing' && phase.phase !== 'snapshot_preparing' && !phase.snapshot_complete) return snapshotWatchHeadline(watch);
    const recorded = Date.parse(phase.recorded_at || '');
    const age = Number.isFinite(recorded) ? Math.max(0, (Date.now() - recorded) / 1000) : item?.progress_age_seconds?.[kind];
    return currentProgressLabel(phase, age);
  });
  if (phases.length) return [...new Set(phases)].join(' / ');
  const preparing = item?.state === 'running' ? Object.values(item.snapshot_watch || {}).find(watch => watch.state === 'preparing') : undefined;
  if (preparing) return snapshotWatchHeadline(preparing);
  if (item?.state === 'running' && item.object_status?.enabled && item.object_status.running > 0) return item.object_status.partial ? '部分对象监听增量' : '对象增量监听';
  const checkpoints = item?.checkpoints?.length ? item.checkpoints : fallbackCheckpoints || [];
  if (checkpoints.some(point => point.position_file.startsWith('snapshot:'))) {
    if (item?.state === 'running') return '全量准备与读取';
    if (item?.state === 'paused') return '全量已暂停';
    return '全量快照待继续';
  }
  return item?.state === 'starting' ? '正在启动' : telemetryInitializing(item) ? '进程已启动，等待首次进度' : '等待进度';
}
function signal(message: string) { success.value = message; window.setTimeout(() => { if (success.value === message) success.value = ''; }, 4000); }
function fail(e: unknown) { error.value = e instanceof Error ? e.message : String(e); }
function loadCapabilities(): Promise<void> {
  if (capabilitiesRequest) return capabilitiesRequest;
  capabilitiesLoading.value = true;
  capabilitiesRequest = syncAPI<OracleCapabilities>('/capabilities').then(value => {
    capabilities.value = value;
    capabilityError.value = '';
  }).catch(e => {
    capabilities.value = null;
    capabilityError.value = e instanceof Error ? e.message : String(e);
  }).finally(() => {
    capabilitiesLoading.value = false;
    capabilitiesRequest = undefined;
  });
  return capabilitiesRequest;
}
async function loadTasks(clearError = false) {
  try { tasks.value = await syncAPI<Task[]>('/tasks/options'); if (mode.value === 'detail' && selectedID.value) { const id = selectedID.value; const full = await readTaskDetail(id); if (mode.value === 'detail' && selectedID.value === id) { const index = tasks.value.findIndex(task => task.id === id); if (index < 0) tasks.value.push(full); else tasks.value[index] = full; } } await Promise.all([taskListMode.value ? loadTaskPage() : Promise.resolve(), loadComparePage(), syncAPI<{total:number;running:number;failed:number;different:number}>('/tasks/summary').then(value => { backendTaskSummary.value = value; })]); tasksLoaded.value = true; taskLoadError.value = ''; if (clearError) error.value = ''; }
  catch (e) { taskLoadError.value = publicMessage(e instanceof Error ? e.message : String(e)); }
}
async function retryTaskList() {
  await loadTasks(true);
  if (mode.value === 'monitor' && !taskLoadError.value) await refreshMonitoring();
}
async function loadTaskPage() {
  const requestID = ++taskListRequestID;
  const query = taskPageQuery.value, filters = taskPageFilters.value;
  pendingTaskPageQuery.value = query;
  const isCurrent = () => requestID === taskListRequestID && query === taskPageQuery.value;
  try {
    const data = await syncAPI<{items: Task[]; total: number}>(`/tasks/page?${query}`);
    if (!isCurrent()) return;
    lastTaskPage.value = { query, filters, items: data.items, total: data.total };
    taskPageFailure.value = undefined;
  } catch (e) {
    if (isCurrent()) taskPageFailure.value = { query, detail: publicMessage(e instanceof Error ? e.message : String(e)) || '暂时无法读取同步任务。' };
  } finally {
    if (requestID === taskListRequestID) pendingTaskPageQuery.value = '';
  }
}
async function loadComparePage() {
  const requestID = ++compareListRequestID;
  const query = comparePageQuery.value, filters = comparePageFilters.value;
  pendingComparePageQuery.value = query;
  const isCurrent = () => requestID === compareListRequestID && query === comparePageQuery.value;
  try {
    const data = await syncAPI<{items: Task[]; total: number}>(`/tasks/page?${query}`);
    if (!isCurrent()) return;
    lastComparePage.value = { query, filters, items: data.items, total: data.total };
    comparePageFailure.value = undefined;
  } catch (e) {
    if (isCurrent()) comparePageFailure.value = { query, detail: publicMessage(e instanceof Error ? e.message : String(e)) || '请稍后重试。' };
  } finally {
    if (requestID === compareListRequestID) pendingComparePageQuery.value = '';
  }
}
async function loadDataSources(isCurrent = () => true, onError: (error: unknown) => void = fail) {
  const readID = ++dataSourceReadID;
  try {
    const sources = await syncAPI<DataSource[]>('/data-sources');
    if (!isCurrent()) return false;
    if (readID > appliedDataSourceReadID) {
      appliedDataSourceReadID = readID;
      dataSources.value = sources;
    }
    if (readID > settledDataSourceReadID) {
      settledDataSourceReadID = readID;
      dataSourceReadState.value = 'ready';
    }
    return true;
  } catch (e) {
    if (!isCurrent()) return false;
    if (readID < appliedDataSourceReadID) return true;
    if (readID > settledDataSourceReadID) {
      settledDataSourceReadID = readID;
      dataSourceReadState.value = 'failed';
    }
    onError(e);
    return false;
  }
}
function resetDataSourceForm(type: DataSourceType = 'mysql') {
  editingDataSourceID.value = '';
  dataSourceSaveError.value = '';
  Object.assign(dataSourceForm, { name: '', type, address: '', database: '', service: '', pdb: '', pdbService: '', user: '', password: '', instance: '', primaryDataSourceID: '', enabled: true });
}
function editDataSource(item: DataSource) {
  dataSourceReturnFocus = document.activeElement as HTMLElement;
  dataSourceSaveError.value = '';
  dataSourceFormOpen.value = true;
  editingDataSourceID.value = item.id;
  Object.assign(dataSourceForm, { name: item.name, type: item.type, address: item.endpoint.address, database: item.endpoint.database || '', service: item.endpoint.service || '', pdb: item.endpoint.pdb || '', pdbService: item.endpoint.pdb_service || '', user: item.endpoint.user, password: '', instance: item.endpoint.instance || '', primaryDataSourceID: item.primary_data_source_id || '', enabled: item.enabled });
}
function dataSourcePayload() {
  return { name: dataSourceForm.name.trim(), type: dataSourceForm.type, enabled: dataSourceForm.enabled, primary_data_source_id: dataSourceForm.type === 'oracle' ? dataSourceForm.primaryDataSourceID || undefined : undefined, endpoint: { address: dataSourceForm.address.trim(), database: dataSourceForm.database.trim(), service: dataSourceForm.service.trim(), pdb: dataSourceForm.pdb.trim(), pdb_service: dataSourceForm.pdbService.trim(), user: dataSourceForm.user.trim(), password: dataSourceForm.password, instance: dataSourceForm.instance.trim() } };
}
async function saveDataSource() {
  if (busy.value || !props.canManage || !dataSourceFormOpen.value) return;
  busy.value = 'data-source-save'; error.value = ''; dataSourceSaveError.value = '';
  try {
    const id = editingDataSourceID.value;
    await syncAPI<DataSource>(id ? `/data-sources/${encodeURIComponent(id)}` : '/data-sources', id ? 'PUT' : 'POST', dataSourcePayload());
    await loadDataSources();
    dataSourceFormOpen.value = false;
    resetDataSourceForm(dataSourceForm.type);
    signal(id ? '数据源已更新；现有任务继续使用创建时快照，新任务使用新配置。' : '数据源已保存，可在新建任务中直接选择。');
  } catch (e) { dataSourceSaveError.value = publicMessage(e instanceof Error ? e.message : String(e)) || '连接保存失败，请重试。'; }
  finally { busy.value = ''; }
}
function pendingDataSourceProbe(item: DataSource) {
  const receipt = dataSourceProbeReceipt.value;
  return receipt?.id === item.id && receipt.revision === item.updated_at && receipt.previousTestedAt === item.tested_at ? receipt : undefined;
}
async function testDataSource(item: DataSource) {
  if (!props.canManage || busy.value) return;
  const onDataSourcesPage = () => props.section === 'datasources';
  busy.value = `data-source-test-${item.id}`; error.value = ''; success.value = '';
  dataSourceProbeReceipt.value = undefined;
  const receipt = { id: item.id, revision: item.updated_at, previousTestedAt: item.tested_at };
  try {
    await syncAPI(`/data-sources/${encodeURIComponent(item.id)}/test`, 'POST');
    dataSourceProbeReceipt.value = { ...receipt, outcome: 'connected' };
  } catch (e) {
    dataSourceProbeReceipt.value = { ...receipt, outcome: 'unconfirmed', detail: e instanceof Error ? e.message : String(e) };
  } finally {
    // The dated result may be unavailable even after the probe completed.
    if (onDataSourcesPage()) await loadDataSources(onDataSourcesPage, () => {});
    busy.value = '';
  }
}
async function toggleDataSource(item: DataSource) {
  busy.value = `data-source-toggle-${item.id}`; error.value = '';
  try {
    await syncAPI(`/data-sources/${encodeURIComponent(item.id)}`, 'PUT', { name: item.name, type: item.type, enabled: !item.enabled, endpoint: { ...item.endpoint, password: '' } });
    await loadDataSources(); signal(item.enabled ? '数据源已停用；现有任务不受影响。' : '数据源已启用。');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function deleteDataSource(item: DataSource) {
  if (deleteCandidate.value?.kind !== 'datasource' || deleteCandidate.value.id !== item.id) { deleteReturnFocus = document.activeElement as HTMLElement; error.value = ''; deleteCandidate.value = { kind: 'datasource', id: item.id, name: item.name }; return; }
  busy.value = `data-source-delete-${item.id}`; error.value = '';
  try { await syncAPI(`/data-sources/${encodeURIComponent(item.id)}`, 'DELETE'); await loadDataSources(); deleteCandidate.value = null; signal('数据源已删除。'); }
  catch (e) { fail(e); }
  finally { busy.value = ''; }
}
function openDataSourceForm(type: DataSourceType = 'mysql') {
  dataSourceReturnFocus = document.activeElement as HTMLElement;
  resetDataSourceForm(type);
  dataSourceFormOpen.value = true;
}
function closeDataSourceForm() {
  if (busy.value === 'data-source-save') return;
  dataSourceFormOpen.value = false;
  resetDataSourceForm();
}
watch(dataSourceFormOpen, async (open) => {
  await nextTick();
  if (open) dataSourceDialog.value?.querySelector<HTMLInputElement>('input')?.focus();
  else dataSourceReturnFocus?.focus();
});
watch(deleteCandidate, async (candidate) => {
  await nextTick();
  if (candidate) deleteDialog.value?.querySelector<HTMLButtonElement>('button')?.focus();
  else if (deleteReturnFocus?.isConnected) deleteReturnFocus.focus();
});
function trapDialogFocus(event: KeyboardEvent) {
  if (event.key !== 'Tab') return;
  const root = event.currentTarget as HTMLElement;
  const controls = Array.from(root.querySelectorAll<HTMLElement>('input:not([disabled]),select:not([disabled]),button:not([disabled]),textarea:not([disabled]),[tabindex="0"]'));
  const first = controls[0]; const last = controls[controls.length - 1];
  if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus(); }
  else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus(); }
}
function useDataSource(item: DataSource, role: 'source' | 'target' = 'source') {
  if (!canCreatePipeline.value || busy.value || !item.enabled || !isTaskDataSource(item.type)) return;
  if (role === 'target' && !availableTargetEngines.value.includes(item.type)) return;
  const query = new URLSearchParams({ [role]: item.id, from: 'datasources' });
  emit('navigate', `/sync/tasks/new?${query}`);
}
function showDataSourceTasks(item: DataSource) {
  taskQuickFilter.value = undefined;
  search.value = ''; statusFilter.value = 'all'; taskKindFilter.value = 'all'; dataSourceTaskFilter.value = item.id; taskPage.value = 1;
  emit('navigate', '/sync/tasks');
}
function dataSourceTestLabel(item: DataSource) { return item.test_status === 'healthy' ? '最近检测通过' : item.test_status === 'failed' ? '最近检测失败' : '尚未检测'; }
async function confirmDeletion() {
  const candidate = deleteCandidate.value;
  if (!candidate || busy.value !== '') return;
  if (candidate.kind === 'task') { const task = tasks.value.find(item => item.id === candidate.id); if (task) await deleteTask(task); }
  else { const source = dataSources.value.find(item => item.id === candidate.id); if (source) await deleteDataSource(source); }
}
function applySourceDataSource() {
  const item = dataSources.value.find(source => source.id === form.sourceDataSourceID);
  if (!item) return;
  form.sourceAddress = item.endpoint.address; form.sourceDatabase = item.endpoint.database || ''; form.sourceService = item.endpoint.service || ''; form.sourcePDB = item.endpoint.pdb || ''; form.sourcePDBService = item.endpoint.pdb_service || ''; form.sourceUser = item.endpoint.user; form.sourcePassword = ''; form.sourceInstance = item.endpoint.instance || '';
}
function changeTargetSchema(event: Event) {
  const schema = (event.target as HTMLInputElement).value;
  const previous = form.targetSchema.trim();
  form.targetSchema = schema;
  form.targetSchemaDefault = '';
  for (const object of catalog.value) {
    const inherited = form.engine === 'tidb' ? object.name.split('.')[0] : '';
    if (object.targetSchema === (previous || inherited)) object.targetSchema = schema.trim() || inherited;
  }
}
function applyTargetDataSource() {
  const item = availableTargetDataSources.value.find(source => source.id === form.targetDataSourceID);
  const previous = form.targetSchemaDefault;
  if (!form.targetSchema.trim() || form.targetSchema === previous) {
    const schema = (item?.type === 'mysql' || item?.type === 'tidb') ? item.endpoint.database?.trim() || '' : '';
    form.targetSchema = schema;
    if (previous && previous !== schema) {
      for (const object of catalog.value) {
        if (object.targetSchema === previous) object.targetSchema = schema;
      }
    }
    form.targetSchemaDefault = schema;
  }
  if (!item) {
    if (fastTargetSelection.value) Object.assign(form, { targetAddress: '', targetUser: '', targetPassword: '', targetInstance: '', targetDatabase: '', targetService: '' });
    return;
  }
  form.targetAddress = item.endpoint.address; form.targetUser = item.endpoint.user; form.targetPassword = '';
  form.targetInstance = item.endpoint.instance || ''; form.targetDatabase = item.endpoint.database || '';
  form.targetService = item.endpoint.pdb_service || (item.endpoint.pdb ? '' : item.endpoint.service || '');
}
function resetTaskMonitoringReports() {
  ++metricsRequestID;
  ++captureRequestID;
  ++oracleSessionsRequestID;
  ++oracleSlowSQLRequestID;
  metrics.value = null;
  captureReport.value = null; captureError.value = ''; captureLoading.value = false;
  oracleSessions.value = null; oracleSessionsError.value = ''; oracleSessionsLoading.value = false;
  oracleSlowSQL.value = null; oracleSlowSQLError.value = ''; oracleSlowSQLLoading.value = false;
}
async function loadMetrics() {
  const task = metricsTask.value;
  const requestID = ++metricsRequestID;
  if (!task) { metrics.value = null; return; }
  try {
    const [result, scn] = await Promise.all([
      syncAPI<{ source: MetricSet; target: MetricSet; ticdc?: TaskTelemetry }>(`/tasks/${encodeURIComponent(task.id)}/metrics`),
      mode.value === 'monitor' && task.engine === 'oracle' ? syncAPI<{ status: SCNSyncStatus }>(`/tasks/${encodeURIComponent(task.id)}/intelligent-sync`).catch(() => undefined) : Promise.resolve(undefined),
    ]);
    if (requestID === metricsRequestID && scn) updateSCNRecovery({ taskID: task.id, status: scn.status });
    if (requestID === metricsRequestID && metricsTask.value?.id === task.id) metrics.value = result;
  } catch {
    if (requestID === metricsRequestID) metrics.value = null;
  }
}
async function retrySyncObject(source: string) {
  const task = metricsTask.value;
  if (!props.canManage || !task || !ordinaryTask(task) || busy.value) return;
  const id = task.id;
  busy.value = 'retry-object'; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(id)}/retry-object`, 'POST', { source });
    signal('已提交对象重试；以引擎状态确认为准，其他对象继续同步');
    await loadTaskTelemetry();
  } catch (e) { error.value = publicMessage((e as Error).message); }
  finally { busy.value = ''; }
}
async function loadCaptures() {
  const task = mode.value === 'detail' ? selectedTask.value : metricsTask.value;
  const requestID = ++captureRequestID;
  if (task?.engine !== 'mssql' || taskWatermark(task) || taskSnapshot(task)) { captureReport.value = null; captureError.value = ''; captureLoading.value = false; return; }
  captureLoading.value = true;
  try {
    const report = await syncAPI<CaptureReport>(`/tasks/${encodeURIComponent(task.id)}/captures`);
    if (requestID === captureRequestID) { captureReport.value = report; captureError.value = ''; }
  } catch (e) {
    if (requestID === captureRequestID) { captureReport.value = null; captureError.value = e instanceof Error ? e.message : String(e); }
  } finally { if (requestID === captureRequestID) captureLoading.value = false; }
}
async function loadOracleSessions() {
  const task = mode.value === 'detail' ? selectedTask.value : metricsTask.value;
  const requestID = ++oracleSessionsRequestID;
  if (task?.engine !== 'oracle' || !task.source?.address) { oracleSessions.value = null; oracleSessionsError.value = ''; oracleSessionsLoading.value = false; return; }
  oracleSessionsLoading.value = true;
  try {
    const report = await syncAPI<OracleSessionReport>(`/tasks/${encodeURIComponent(task.id)}/sessions`);
    if (requestID === oracleSessionsRequestID) { oracleSessions.value = report; oracleSessionsError.value = ''; }
  } catch (e) {
    if (requestID === oracleSessionsRequestID) { oracleSessions.value = null; oracleSessionsError.value = e instanceof Error ? e.message : String(e); }
  } finally { if (requestID === oracleSessionsRequestID) oracleSessionsLoading.value = false; }
}
async function loadOracleSlowSQL() {
  const task = mode.value === 'detail' ? selectedTask.value : metricsTask.value;
  const requestID = ++oracleSlowSQLRequestID;
  if (task?.engine !== 'oracle' || !task.source?.address) { oracleSlowSQL.value = null; oracleSlowSQLError.value = ''; oracleSlowSQLLoading.value = false; return; }
  oracleSlowSQLLoading.value = true;
  try {
    const report = await syncAPI<OracleSlowSQLReport>(`/tasks/${encodeURIComponent(task.id)}/slow-sql`);
    if (requestID === oracleSlowSQLRequestID) { oracleSlowSQL.value = report; oracleSlowSQLError.value = ''; }
  } catch (e) {
    if (requestID === oracleSlowSQLRequestID) { oracleSlowSQL.value = null; oracleSlowSQLError.value = e instanceof Error ? e.message : String(e); }
  } finally { if (requestID === oracleSlowSQLRequestID) oracleSlowSQLLoading.value = false; }
}
function loadOracleSQLText(sqlID: string) {
  const task = mode.value === 'detail' ? selectedTask.value : metricsTask.value;
  return syncAPI<OracleSQLText>(`/tasks/${encodeURIComponent(task?.id || '')}/slow-sql?sql_id=${encodeURIComponent(sqlID)}`);
}
async function loadTaskTelemetry() {
  const requestID = ++telemetryRequestID;
  telemetryClock.value = Date.now();
  telemetryLoading.value = true;
  try {
    const items = await syncAPI<TaskTelemetry[]>('/metrics/tasks');
    if (requestID !== telemetryRequestID) return;
    taskTelemetry.value = items;
    telemetryRefreshFailed.value = false;
  } catch {
    if (requestID === telemetryRequestID) telemetryRefreshFailed.value = true;
  } finally {
    if (requestID === telemetryRequestID) {
      telemetryClock.value = Date.now();
      telemetryLoading.value = false;
    }
  }
}
async function loadStatisticsSummary() {
  try { statisticsSummary.value = await syncAPI<StatisticsSummary>('/metrics/summary'); }
  catch { statisticsSummary.value = null; }
}
async function loadMetricHistory() {
  const task = metricsTask.value, scope = historyScope.value, selectedRange = historyRange.value;
  if (!task || !scope || historyLoading.value) return;
  const requestID = ++historyRequestID;
  pendingHistoryScope.value = scope;
  const isCurrent = () => requestID === historyRequestID && historyScope.value === scope;
  try {
    const result = await syncAPI<TaskMetricHistory>(`/tasks/${encodeURIComponent(task.id)}/history?range=${selectedRange}`);
    if (!isCurrent()) return;
    if (result?.task_id !== task.id || result.range !== selectedRange) throw new Error('返回的记录与当前任务或时间范围不一致，请重试。');
    historyReceipt.value = { scope, data: result };
    historyFailure.value = undefined;
  } catch (e) {
    if (isCurrent()) historyFailure.value = { scope, detail: e instanceof Error ? e.message : String(e) };
  } finally {
    if (isCurrent()) pendingHistoryScope.value = '';
  }
}
async function changeMetricsTask() {
  persistMonitorRoute();
  await Promise.all([loadMetrics(), loadMetricHistory(), loadCaptures(), loadOracleSessions(), loadOracleSlowSQL()]);
}
async function selectHistoryRange(value: HistoryRange) {
  if (historyRange.value === value) return;
  historyRange.value = value;
  persistMonitorRoute();
  await loadMetricHistory();
}
async function loadMetricsConfig(checkFallback = false) {
  if (metricsConfigLoading.value || (busy.value === 'metrics' && !checkFallback)) return;
  metricsConfigLoading.value = true;
  try {
    const config = await syncAPI<MetricsConfig>('/metrics/config');
    if (!metricsDraftChanged.value) metricsURL.value = config.url || '';
    metricsConfig.value = config;
    metricsConfigReadFailed.value = false;
  } catch { metricsConfigReadFailed.value = true; }
  finally { metricsConfigLoading.value = false; }
}
function loadEnvironmentMetrics(event: Event) {
  if ((event.currentTarget as HTMLDetailsElement | null)?.open) return loadMetricsConfig();
}
async function loadLoginSettings() {
  try {
    loginSettings.value = await api.loginSettings();
  } catch {
    loginSettings.value = null;
  }
}
async function switchCaptcha() {
  const current = loginSettings.value;
  if (!current || current.captchaForcedOff || captchaSwitching.value) return;
  const next = !current.captchaEnabled;
  if (!next && !window.confirm(translate('关闭后，登录只需用户名和口令，不再校验验证码。确认关闭登录验证码？'))) return;
  captchaSwitching.value = true;
  error.value = '';
  try {
    loginSettings.value = await api.updateLoginSettings(next);
    signal(next ? '已开启登录验证码' : '已关闭登录验证码');
  } catch (e) { fail(e); }
  finally { captchaSwitching.value = false; }
}
async function loadRuntimeInfo() {
  try { runtimeInfo.value = await syncAPI<RuntimeInfo>('/runtime'); runtimeError.value = ''; }
  catch { runtimeError.value = '运行环境信息暂不可用，请重试'; }
}
async function loadLicense() {
  if (communityEdition) return;
  try { license.value = await api.license(); }
  catch (e) { license.value = null; fail(e); }
}
function selectLicenseFile() {
  licenseInput.value?.click();
}
async function importLicenseFile(event: Event) {
  const input = event.target as HTMLInputElement;
  const file = input.files?.[0];
  input.value = '';
  if (!file) return;
  if (file.size > 1024 * 1024) {
    error.value = '授权文件不能超过 1 MiB';
    return;
  }
  busy.value = 'license';
  error.value = '';
  try {
    license.value = await api.importLicense(await file.text());
    signal('授权文件已导入并立即生效');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function loadMetricTargets() {
  try { metricTargets.value = await syncAPI<MetricTargets>('/metrics/targets'); }
  catch { metricTargets.value = null; }
}
async function loadHostMetrics() {
  try { hostMetrics.value = await syncAPI<HostMetrics>('/metrics/hosts'); }
  catch { hostMetrics.value = null; }
}
async function refreshMonitoring() {
  persistMonitorRoute();
  await Promise.all([loadMetrics(), loadMetricTargets(), loadHostMetrics(), loadTaskTelemetry(), loadMetricHistory(), loadCaptures(), loadOracleSessions(), loadOracleSlowSQL()]);
}
async function refreshDatabaseLoads() {
  await Promise.all([loadMetrics(), loadHostMetrics()]);
}
async function refreshTaskOverview() {
  await Promise.all([loadMetrics(), loadHostMetrics(), loadTaskTelemetry(), loadStatisticsSummary()]);
}
async function refreshDetailRuntime() {
  await Promise.all([loadMetrics(), loadTaskTelemetry(), loadCaptures(), loadOracleSessions(), loadOracleSlowSQL()]);
}
async function saveMetricsConfig() {
  if (!props.canManage || busy.value || metricsConfigLoading.value || !metricsDraftChanged.value) return;
  busy.value = 'metrics'; error.value = ''; metricsCandidateError.value = '';
  try {
    const result = await syncAPI<MetricsConfigChange>('/metrics/config', 'POST', { url: metricsURL.value.trim() });
    if (result.change !== 'applied') {
      metricsCandidateError.value = result.error || '候选地址未保存，请核对后重试。';
      await loadMetricsConfig(true);
      return;
    }
    metricsConfig.value = result;
    metricsConfigReadFailed.value = false;
    metricsURL.value = result.url;
    signal(result.status === 'disabled' ? 'Prometheus 已停用' : 'Prometheus 新地址已生效');
    await refreshMonitoring();
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function changeAdminPassword() {
  error.value = '';
  if (!passwordForm.currentPassword || !passwordForm.newPassword || !passwordForm.confirmPassword) {
    error.value = '请完整填写当前口令和新口令';
    return;
  }
  if (passwordForm.newPassword !== passwordForm.confirmPassword) {
    error.value = '两次输入的新口令不一致';
    return;
  }
  busy.value = 'password';
  try {
    await api.changePassword({ currentPassword: passwordForm.currentPassword, newPassword: passwordForm.newPassword });
    passwordForm.currentPassword = '';
    passwordForm.newPassword = '';
    passwordForm.confirmPassword = '';
    signal('管理员口令已更新');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
function setCaptureMode(captureMode: CaptureMode, incrementalOnly = false) {
  if (captureModeSupport(captureMode) !== true) return;
  form.incrementalOnly = incrementalOnly;
  form.captureMode = captureMode;
  form.wmHandoff = captureMode === 'hybrid' ? 'auto' : 'off';
  // a watermark task has no per-object isolation and no structure recovery
  normalizeCapturePolicies(form);
}
function setEngine(engine: Engine) {
  form.engine = engine;
  if (captureModeSupport(form.captureMode) === false) setCaptureMode('log');
  form.objectFailurePolicy = engine === 'oracle' && form.targetEngine === 'tidb' && capabilities.value?.recovery?.oracle?.object_isolation_ready ? 'isolate' : 'stop';
  if (engine === 'tidb') { form.targetTableMode = 'auto'; form.targetTableDDL = ''; form.schemaRecovery = 'off'; form.errorStuckMinutes = 0; form.pprofKind = ''; form.pprofAddr = ''; }
  form.sourceDataSourceID = ''; form.tidbCDCAddress = ''; form.tidbPDAddress = ''; form.tidbTimeZone = 'UTC';
  form.id = `${engine}_sync_${Date.now()}`;
  form.sourceAddress = engine === 'oracle' ? oracleDefaults.address : '';
  form.sourceDatabase = '';
  form.sourceService = engine === 'oracle' ? oracleDefaults.service : '';
  form.sourcePDB = engine === 'oracle' ? oracleDefaults.pdb : '';
  form.sourcePDBService = '';
  form.mssqlRetireOwnedCDC = false; form.mssqlAddedColumns = 'follow';
  pdbs.value = []; error.value = '';
  // the isolation default above is that of a log task
  normalizeCapturePolicies(form);
}
function setTargetEngine(engine: Engine) {
  if (form.targetEngine === engine || !availableTargetEngines.value.includes(engine)) return;
  form.targetEngine = engine;
  Object.assign(form, {
    targetDataSourceID: '', targetAddress: '', targetUser: '', targetPassword: '', targetSchema: '', targetSchemaDefault: '',
    targetInstance: '', targetDatabase: '', targetService: '',
    targetTableMode: engine === 'tidb' || form.engine === 'tidb' ? 'auto' : 'existing', targetTableDDL: '',
  });
  if (engine !== 'tidb') {
    if (!formSnapshot.value) setCaptureMode('log', form.incrementalOnly);
    Object.assign(form, { objectFailurePolicy: 'stop', schemaRecovery: 'off', selfHealMode: 'off' });
  }
  targetValidationAttempted.value = false;
  manualTargetEntry.value = false;
  clearCreateCatalog(true);
}
function initializeCreate() {
  clearCreateCatalog();
  sourceValidationAttempted.value = false; targetValidationAttempted.value = false;
  Object.assign(form, taskFormDefaults);
  setEngine(taskFormDefaults.engine);
  // a new task starts as a log task, whatever the last one was, with the
  // defaults of the watermark settings
  resetCapturePolicies(form);
  form.selfHealMode = 'off';
  if (form.engine === 'oracle' && capabilities.value?.recovery?.oracle?.object_isolation_ready) form.objectFailurePolicy = 'isolate';
  Object.assign(form, { wmPollSeconds: 2, wmMaxPollSeconds: 2, wmSafetyLagSeconds: 1, wmWholeReadSeconds: 60, wmFullCompareMaxRows: 20000,
    wmOpenTxnMaxWaitMinutes: 10, wmFullCompareHours: 168, wmFingerprint: 'auto', wmSnapshotPreset: 'all', wmSnapshotFrom: '', wmSnapshotTo: '', ...defaultHandoffForm });
  normalizeCapturePolicies(form);
  createStep.value = 1;
  mode.value = 'create';
}
async function focusCreateStep(isCurrent: () => boolean) {
  await nextTick();
  if (isCurrent()) createRoot.value?.querySelector<HTMLHeadingElement>('.sync-step-heading h2')?.focus();
}
async function goCreateStep(step: 1 | 2 | 3) {
  error.value = '';
  const sourceErrors = sourceStepErrors();
  if (formNativeTiDB.value) {
    if (!validNativeTimeZone(form.tidbTimeZone)) sourceErrors.tidbTimeZone = '请填写 Asia/Shanghai、UTC 等明确时区';
    for (const [field, value] of [['tidbCDCAddress', form.tidbCDCAddress], ...(form.tidbPDAddress.trim() ? [['tidbPDAddress', form.tidbPDAddress]] : [])]) {
      try {
        for (const address of (field === 'tidbPDAddress' ? value.split(',') : [value])) {
          const u = new URL(address.trim());
          if (!['http:', 'https:'].includes(u.protocol) || u.username || u.password || u.search || u.hash || !['', '/'].includes(u.pathname)) throw new Error();
        }
      } catch { sourceErrors[field] = '请填写 http(s)://host:port；多个 PD 用英文逗号分隔'; }
    }
  }
  const targetErrors = connectionErrors(form, 'target');
  let firstField = '';
  let validationMessage = '';
  if (step > 1 && Object.keys(sourceErrors).length) {
    sourceValidationAttempted.value = true; createStep.value = 1; firstField = Object.keys(sourceErrors)[0];
    validationMessage = '请补齐标出的源库连接信息';
  } else if (step > 2 && !availableTargetEngines.value.includes(form.targetEngine)) {
    createStep.value = 2;
    validationMessage = '当前服务不支持所选目标库，请重新选择';
  } else if (step > 2 && Object.keys(targetErrors).length) {
    targetValidationAttempted.value = true; createStep.value = 2; firstField = Object.keys(targetErrors)[0];
    if (fastTargetSelection.value) manualTargetEntry.value = true;
    validationMessage = '请补齐标出的目标库连接信息';
  } else { createStep.value = step; }
  if (firstField) {
    await nextTick();
    createRoot.value?.querySelector<HTMLInputElement>(`[data-field="${firstField}"]`)?.focus();
  }
  if (validationMessage) error.value = validationMessage;
}
watch(() => [form.sourceDataSourceID, form.sourceAddress, form.sourceDatabase, form.sourceService, form.sourceUser, form.sourcePassword], () => { pdbs.value = []; });
async function discoverPDBs() {
  if (busy.value) return;
  const generation = createCatalogGeneration;
  busy.value = 'pdbs'; error.value = ''; pdbs.value = [];
  try {
    const result = await syncAPI<PDBInfo[]>('/oracle/pdbs', 'POST', { engine: form.engine, tidb_cdc_address: form.engine === 'tidb' && !formSnapshot.value ? form.tidbCDCAddress.trim() : undefined, tidb_pd_address: form.engine === 'tidb' && !formSnapshot.value ? form.tidbPDAddress.trim() : undefined, tidb_time_zone: form.engine === 'tidb' && !formSnapshot.value ? form.tidbTimeZone.trim() : undefined, source_data_source_id: form.sourceDataSourceID, source_override_fields: sourceOverrideFields(), source: sourceEndpoint() });
    if (generation !== createCatalogGeneration) return;
    pdbs.value = result;
    signal(pdbs.value.length ? `发现 ${pdbs.value.length} 个 PDB` : '未发现可见的 PDB，可手动填写');
  } catch (e) { if (generation === createCatalogGeneration) fail(e); }
  finally { busy.value = ''; }
}
async function discover() {
  if (!props.canManage || mode.value !== 'create' || createCatalogLoading.value || busy.value) return;
  if (captureModeSupport(form.captureMode) !== true) {
    error.value = '请确认当前引擎支持所选采集方式后再加载对象。';
    return;
  }
  const generation = createCatalogGeneration;
  createCatalogLoading.value = true;
  preflight.value = null;
  error.value = '';
  try {
    const engine = form.engine;
    const sourceRequest = { engine, capture_mode: formSnapshot.value ? 'snapshot' : isWatermark.value ? 'watermark' : undefined, tidb_cdc_address: engine === 'tidb' && !formSnapshot.value ? form.tidbCDCAddress.trim() : undefined, tidb_pd_address: engine === 'tidb' && !formSnapshot.value ? form.tidbPDAddress.trim() : undefined, tidb_time_zone: engine === 'tidb' && !formSnapshot.value ? form.tidbTimeZone.trim() : undefined, source_data_source_id: form.sourceDataSourceID, source_override_fields: sourceOverrideFields(), source: sourceEndpoint() };
    const result = await syncAPI<Preflight>('/preflight', 'POST', sourceRequest);
    if (generation !== createCatalogGeneration) return;
    preflight.value = result;
    if (formNativeTiDB.value) {
      const bindingCheck = result.checks.find(check => check.name === 'TiDB 原生 TiCDC 与 PD');
      if (!bindingCheck?.ok) throw new Error(bindingCheck?.detail || 'TiDB 原生服务与源库绑定核对失败');
    }
    const objects = await syncAPI<DiscoveredCatalogObject[]>('/catalog', 'POST', sourceRequest);
    if (generation !== createCatalogGeneration) return;
    catalog.value = prepareCatalog(communityEdition ? objects.filter(object => object.kind === 'table') : objects, [], form.targetSchema.trim(), engine, !communityEdition);
    if (engine === 'tidb') for (const object of catalog.value) { const parts = object.name.split('.'); object.targetSchema = form.targetSchema.trim() || parts[0]; object.targetTable = parts[1]; }
    else if (form.incrementalOnly) for (const object of catalog.value) object.targetTable = object.name.split('.').pop() || '';
    catalogFilter.value = ''; catalogSchema.value = ''; catalogKind.value = 'all'; showSystemObjects.value = false;
    createCatalogNeedsReload.value = false;
    if (!objects.some(item => item.selectable !== false)) signal('连接成功，但没有可同步的业务对象');
  } catch (e) {
    if (generation === createCatalogGeneration) fail(e);
  } finally {
    if (generation === createCatalogGeneration) createCatalogLoading.value = false;
  }
}
async function createTask(resolveOnly = false) {
  if (!canCreatePipeline.value || mode.value !== 'create' || busy.value || createCatalogLoading.value || !createReviewMappings.value.length || createReviewIssueCount.value) return;
  if (form.incrementalOnly && !createNamesReady.value) return;
  if (captureModeSupport(form.captureMode) !== true) {
    error.value = '请确认当前引擎支持所选采集方式后再创建任务。';
    return;
  }
  if (!availableTargetEngines.value.includes(form.targetEngine)) {
    error.value = '当前服务不支持所选目标库，请重新选择';
    return;
  }
  const generation = createCatalogGeneration;
  busy.value = 'create'; error.value = '';
  try {
    for (const budget of [form.preflightTimeoutMinutes]) {
      if (!Number.isInteger(Number(budget)) || Number(budget) < 1 || Number(budget) > 120) throw new Error('预检预算必须为 1-120 分钟');
    }
    if (formNativeTiDB.value && !validNativeTimeZone(form.tidbTimeZone)) throw new Error('请填写明确的同步时区');
    if (form.targetTableMode === 'managed' && !form.targetTableDDL.trim()) throw new Error('系统执行建表 SQL 需要填写目标库的 CREATE TABLE 语句');
    if (nativeCrossTarget.value && form.tidbTimeZone.trim() !== 'UTC') throw new Error('TiDB 跨库同步要求任务和原生 TiCDC 服务均使用 UTC');
    if (form.engine === 'tidb' && form.schemaRecovery === 'follow') throw new Error('TiDB 原生链路不使用外部源自动重建策略');
    if (!formSnapshot.value && form.engine === 'oracle' && capabilities.value && !capabilities.value.table_sync_ready) throw new Error('当前 TiCDC 程序尚不支持 Oracle 表同步');
    if (!formSnapshot.value && form.engine === 'mssql' && capabilities.value && !capabilities.value.mssql_table_sync_ready) throw new Error('当前 TiCDC 程序尚不支持 SQL Server 表同步');
    if (generation !== createCatalogGeneration) return;
    const objects: SyncObject[] = buildSyncObjects(catalog.value, form.engine, form.captureMode === 'snapshot' ? 'snapshot' : isWatermark.value ? 'watermark' : 'log', false);
    if (objects.some(object => object.kind !== 'table')) throw new Error('TiBridge CE 仅支持普通表');

    if (form.engine === 'oracle' && (form.captureMode === 'log' || isHybrid.value) && (!(Number(form.logminerDuty) > 0 && Number(form.logminerDuty) <= 1) || !Number.isFinite(Number(form.logminerDuty)))) throw new Error('增量采集占空比必须大于 0 且不超过 1');
    if (form.engine === 'oracle' && (form.captureMode === 'log' || isHybrid.value) && (!(Number(form.logminerMaxDelaySeconds) > 0 && Number(form.logminerMaxDelaySeconds) <= 3600) || !Number.isFinite(Number(form.logminerMaxDelaySeconds)))) throw new Error('采集最长等待时间必须大于 0 且不超过 3600 秒');
    if (form.engine === 'oracle' && (!Number.isInteger(Number(form.oracleReadTimeoutMinutes)) || Number(form.oracleReadTimeoutMinutes) < 1 || Number(form.oracleReadTimeoutMinutes) > 120)) throw new Error('日志采集读取等待时间必须为 1-120 分钟');
    if (form.engine === 'oracle' && (!Number.isInteger(Number(form.oracleQueryTimeoutMinutes)) || Number(form.oracleQueryTimeoutMinutes) < 1 || Number(form.oracleQueryTimeoutMinutes) > 120)) throw new Error('读取等待时间必须为 1-120 分钟');
    if (form.engine === 'oracle' && (form.captureMode === 'log' || isHybrid.value) && (!(Number(form.logminerLagSeconds) > 0 && Number(form.logminerLagSeconds) <= 3600) || !Number.isFinite(Number(form.logminerLagSeconds)))) throw new Error('日志安全等待时间必须大于 0 且不超过 3600 秒');
    if (form.pprofKind && !form.pprofAddr.trim()) throw new Error('启用运行时分析时请填写本机诊断地址');
    if (form.pprofKind && !objects.some(object => object.kind === form.pprofKind)) throw new Error(`任务没有${form.pprofKind === 'view' ? '视图' : '表'}同步进程，无法启用对应的运行时分析`);
    if (!formNativeTiDB.value && !formSnapshot.value && recoveryCapability.value?.internal_retry_ready === false) throw new Error('当前 TiCDC 程序不支持进程内自动恢复，请先更新 TiCDC');
    if (!form.incrementalOnly && !formSnapshot.value && recoveryCapability.value?.snapshot_speed_ready === false) throw new Error('当前 TiCDC 程序不支持全量同步限速，请先更新 TiCDC');
    if (form.schemaRecovery === 'follow' && recoveryCapability.value?.schema_recovery_ready === false) throw new Error('当前 TiCDC 程序不支持结构变化自动恢复，请先更新 TiCDC');
    if (form.schemaRecovery === 'follow' && Number(form.schemaRecoveryFallbackMinutes) > 0 && recoveryCapability.value?.schema_recovery_fallback_ready === false) throw new Error('当前 TiCDC 程序不支持持续失败兜底，请先更新 TiCDC');
    if (form.selfHealMode !== 'off' && (form.selfHealMode === 'auto' || form.schemaRecovery === 'follow') && Number(form.selfHealIntervalMinutes) > 0 && recoveryCapability.value?.self_heal_ready === false) throw new Error('当前 TiCDC 程序不支持数据漂移自愈，请先更新 TiCDC');
    const watermark: WatermarkConfig | undefined = isWatermark.value ? { poll_interval_seconds: Number(form.wmPollSeconds), max_poll_interval_seconds: Number(form.wmMaxPollSeconds), safety_lag_seconds: Number(form.wmSafetyLagSeconds), whole_read_interval_seconds: Number(form.wmWholeReadSeconds), full_compare_max_rows: Number(form.wmFullCompareMaxRows), open_txn_max_wait_minutes: Number(form.wmOpenTxnMaxWaitMinutes), full_compare_interval_hours: Number(form.wmFullCompareHours), fingerprint: form.wmFingerprint, snapshot_from: snapshotPresetFrom() || undefined, snapshot_to: form.wmSnapshotPreset === 'custom' ? form.wmSnapshotTo.trim() || undefined : undefined } : undefined;
    if (watermark) {
      const handoff = handoffPayload(form);
      if ('error' in handoff) throw new Error(handoff.error);
      Object.assign(watermark, handoff.config);
    }
    if (watermark && Object.values(watermark).some(value => typeof value === 'number' && (!Number.isInteger(value) || value < 0))) throw new Error('水位轮询参数必须是非负整数');
    if (watermark?.snapshot_from && watermark.snapshot_to && watermark.snapshot_from.replace('T', ' ') > watermark.snapshot_to.replace('T', ' ')) throw new Error('全量开始时间不能晚于截止时间');
    if (watermark && (watermark.poll_interval_seconds < 1 || watermark.max_poll_interval_seconds < watermark.poll_interval_seconds)) throw new Error('轮询间隔至少 1 秒，且空闲最长间隔不能小于轮询间隔');
    if (form.snapshotConcurrency > 1 && !createParallelReady.value) throw new Error('当前引擎不支持此任务的全量并行读取，请选择 1 路或更新引擎');
    const payload = {
      pg_ordered_commit: form.pgOrderedCommit && !pgOrderedCommitReason.value,
      mysql_failover_server_uuids: !form.incrementalOnly && form.engine === 'mysql' && form.captureMode === 'log' ? form.mysqlFailoverUUIDs.trim() || undefined : undefined, snapshot_consistent: !communityEdition && form.engine === 'oracle' && form.captureMode === 'snapshot' && form.snapshotConsistent, capture_mode: form.captureMode === 'snapshot' ? 'snapshot' : isWatermark.value ? 'watermark' : undefined, watermark, id: form.id.trim(), name: form.name.trim(), engine: form.engine, target_engine: form.targetEngine === 'tidb' ? undefined : form.targetEngine, object_failure_policy: submittedPolicies(form).objectFailurePolicy, tidb_cdc_address: form.engine === 'tidb' && !formSnapshot.value ? form.tidbCDCAddress.trim() : undefined, tidb_pd_address: form.engine === 'tidb' && !formSnapshot.value ? form.tidbPDAddress.trim() : undefined, tidb_time_zone: form.engine === 'tidb' && !formSnapshot.value ? form.tidbTimeZone.trim() : undefined, source_data_source_id: form.sourceDataSourceID || undefined, target_data_source_id: form.targetDataSourceID || undefined, source_override_fields: sourceOverrideFields(), target_override_fields: targetOverrideFields(), source: sourceEndpoint(), target: targetEndpoint(), objects, compare_interval_minutes: Number(form.compareInterval) || 0, compare_daily_time: Number(form.compareInterval) === 1440 ? form.compareDailyTime : '', exact_numbers: form.exactNumbers, error_stuck_minutes: Number(form.errorStuckMinutes) || 0, snapshot_speed: form.snapshotSpeed, snapshot_concurrency: form.snapshotConcurrency, snapshot_slice_rows: createSliceRowsActive.value && form.snapshotSliceRows !== '' ? form.snapshotSliceRows : undefined, schema_recovery: submittedPolicies(form).schemaRecovery, schema_recovery_target: form.schemaRecoveryTarget, schema_recovery_fallback_minutes: submittedPolicies(form).schemaRecovery === 'follow' ? Number(form.schemaRecoveryFallbackMinutes) || 0 : 0, ...selfHealConfig(form.engine, form.captureMode, form.selfHealMode, submittedPolicies(form).schemaRecovery, Number(form.selfHealIntervalMinutes)), mssql_retire_owned_cdc: !formSnapshot.value && form.engine === 'mssql' && form.mssqlRetireOwnedCDC, mssql_added_columns: form.engine === 'mssql' ? (!formSnapshot.value && form.targetEngine === 'tidb' ? form.mssqlAddedColumns : 'stop') : undefined, target_table_mode: form.targetTableMode, target_table_ddl: form.targetTableMode === 'existing' ? '' : form.targetTableDDL.trim(), logminer_duty: form.engine === 'oracle' ? Number(form.logminerDuty) : undefined, logminer_max_delay_seconds: form.engine === 'oracle' ? Number(form.logminerMaxDelaySeconds) : undefined, logminer_lag_seconds: form.engine === 'oracle' ? Number(form.logminerLagSeconds) : undefined, logminer_continuous: form.engine === 'oracle' ? form.logminerContinuous : undefined, oracle_flashback: form.engine === 'oracle' ? form.oracleFlashback : undefined, logminer_txn_state: form.engine === 'oracle' && form.logminerTxnState ? true : undefined, oracle_query_timeout_minutes: form.engine === 'oracle' ? Number(form.oracleQueryTimeoutMinutes) : undefined, oracle_read_timeout_minutes: form.engine === 'oracle' ? Number(form.oracleReadTimeoutMinutes) : undefined, preflight_timeout_minutes: Number(form.preflightTimeoutMinutes), pprof_kind: form.pprofKind, pprof_addr: form.pprofKind ? form.pprofAddr.trim() : '' };
    if (form.incrementalOnly) {
      if (preflight.value?.fallback_mode === 'snapshot') throw new Error('增量条件不足，不能降级为全量。');
      if (resolveOnly) {
        resolvedPoint.value = null;
        const version = ++resolutionVersion;
        const point = await syncAPI<IncrementalStart>('/incremental/resolve', 'POST', {
          ...payload, capture_mode: 'log', incremental: startRequest(form.engine, startPoint.value),
        });
        if (version === resolutionVersion && generation === createCatalogGeneration && form.incrementalOnly)
          resolvedPoint.value = { ...point, baseline_confirmed: false };
        return;
      }
      if (!resolvedPoint.value?.baseline_confirmed || !resolvedPoint.value.resolved) throw new Error('请先解析起点并确认目标基线。');
      Object.assign(payload, { capture_mode: 'log', incremental: resolvedPoint.value });
    }
    const candidates = formSnapshot.value || form.incrementalOnly ? [] : await syncAPI<BaselineCandidate[]>('/tasks/baselines', 'POST', payload);
    if (generation !== createCatalogGeneration) return;
    if (candidates.length) {
      baselineRecovery.value = { task: payload, candidates };
      return;
    }
    const task = await syncAPI<Task>('/tasks', 'POST', payload);
    await loadTasks();
    if (generation !== createCatalogGeneration) return;
    form.sourcePassword = ''; form.targetPassword = '';
    signal(form.incrementalOnly ? '仅增量任务已创建，启动时将复核起点和目标表。' : formSnapshot.value ? '全量任务已创建，启动时将检查所选表的读取权限和目标表准备方式。' : '任务已创建。启动时只做权限与键列检查；空键和重复键完整扫描请手动触发。'); await openDetail(task.id, 'preflight');
  } catch (e) {
    if (generation === createCatalogGeneration) {
      if (form.incrementalOnly && form.engine === 'tidb' && resolvedPoint.value?.baseline_confirmed) resolvedPoint.value = null;
      fail(e);
    }
  }
  finally { busy.value = ''; }
}
async function chooseBaseline(candidate: BaselineCandidate, reset: boolean) {
  const recovery = baselineRecovery.value;
  if (!recovery || busy.value || (reset ? !candidate.can_reset : !candidate.can_resume)) return;
  const generation = createCatalogGeneration;
  busy.value = 'baseline-recovery'; error.value = '';
  try {
    const created = await syncAPI<Task>('/tasks/from-baseline', 'POST', { task: recovery.task, origin_task_id: candidate.task_id, action: reset ? 'reset' : 'continue', fingerprint: candidate.fingerprint });
    await loadTasks();
    if (generation !== createCatalogGeneration) return;
    baselineRecovery.value = null;
    form.sourcePassword = ''; form.targetPassword = '';
    if (reset) {
      await openDetail(created.id, 'preflight');
      await openResyncDialog(created);
    } else {
      signal('新任务已创建，基线与恢复点已独立导入；请启动任务继续同步。');
      await openDetail(created.id, 'preflight');
    }
  } catch (e) { if (generation === createCatalogGeneration) fail(e); }
  finally { busy.value = ''; }
}
function cloneTask(task: Task) {
  cloneForm.name = `${task.name} 副本`;
  cloneForm.targetSchema = task.objects[0]?.target_schema || '';
  cloneError.value = '';
  cloneCandidate.value = task;
}
function closeCloneDialog() {
  if (!busy.value.startsWith('clone-')) cloneCandidate.value = null;
}
async function confirmCloneTask() {
  const task = cloneCandidate.value;
  const name = cloneForm.name.trim();
  const targetSchema = cloneForm.targetSchema.trim();
  if (!task || !name || !targetSchema || busy.value !== '') return;
  cloneError.value = '';
  busy.value = `clone-${task.id}`; error.value = '';
  try {
    const id = `${task.engine}_sync_${Date.now()}`;
    const created = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/clone`, 'POST', { id, name, target_schema: targetSchema });
    cloneCandidate.value = null;
    await loadTasks();
    signal('任务已克隆，连接与策略使用原任务快照；请重新确认同步对象。');
    await openDetail(created.id, 'config');
    await openObjectEditor();
  } catch (e) {
    if (cloneCandidate.value) cloneError.value = e instanceof Error ? e.message : String(e);
    else fail(e);
  }
  finally { busy.value = ''; }
}
async function readTaskDetail(id: string): Promise<Task> {
  const task = await syncAPI<Task>(`/tasks/${encodeURIComponent(id)}`);
  if (task.id !== id) throw new Error('任务详情标识与请求不一致，请刷新页面并确认管理端已更新。');
  return task;
}

const editStartID = ref('');
const editStartPanel = ref<HTMLElement>();
const editPoint = ref<IncrementalStart>({ mode: 'current', baseline_confirmed: false });
const editPreview = ref<IncrementalStart | null>(null);
const canEditStart = computed(() => canManageSelectedTask.value && selectedTask.value?.can_edit_incremental_start);
const canEditTargetNames = computed(() => canManageSelectedTask.value && selectedTask.value?.can_edit_target_names);
const editNamesID = ref('');
const editNamesPanel = ref<HTMLElement>();
const editNamesReport = ref<TargetNameReport>();
const startErrorTask = ref('');
const namesErrorTask = ref('');
watch(taskDetailScope, () => { cancelStartEdit(); cancelTargetNames(); startErrorTask.value = ''; namesErrorTask.value = ''; });
watch(canEditTargetNames, allowed => { if (!allowed) cancelTargetNames(); });
watch(error, message => { if (!message) { startErrorTask.value = ''; namesErrorTask.value = ''; } }, { flush: 'sync' });

function cancelTargetNames() {
  editNamesID.value = '';
  editNamesReport.value = undefined;
}

async function submitTargetNames(objects: TargetMapping[], proof?: string) {
  const task = selectedTask.value;
  const id = editNamesID.value;
  if (!task || !id || task.id !== id || taskDetailScope.value !== id || !canEditTargetNames.value || busy.value) return;
  const save = proof !== undefined;
  if (save && (!proof || proof !== editNamesReport.value?.proof || editNamesReport.value.unresolved)) return;
  busy.value = save ? 'target-names-save' : 'target-names-preview';
  error.value = '';
  try {
    const path = `/tasks/${encodeURIComponent(id)}/${busy.value}`;
    if (!save) {
      const report = await syncAPI<TargetNameReport>(path, 'POST', { objects });
      if (taskDetailScope.value !== id || editNamesID.value !== id) return;
      editNamesReport.value = checkTargetReport(report, task.objects);
      return;
    }
    await syncAPI<Task>(path, 'POST', { objects, proof });
    if (taskDetailScope.value !== id || editNamesID.value !== id) return;
    cancelTargetNames();
    taskPreflight.value = null;
    await loadTasks();
    if (taskDetailScope.value === id) signal('目标映射已保存，增量起点未变，任务未启动。');
  } catch (e) {
    if (taskDetailScope.value === id && editNamesID.value === id) fail(e);
  } finally { busy.value = ''; }
}

async function openTargetNames() {
  if (!canEditTargetNames.value || busy.value || !taskDetailScope.value) return;
  cancelStartEdit();
  editNamesID.value = taskDetailScope.value;
  const pending = submitTargetNames([]);
  await nextTick();
  editNamesPanel.value?.scrollIntoView({ block: 'nearest' });
  await pending;
}

function cancelStartEdit() {
  editStartID.value = '';
  editPreview.value = null;
}
async function openStartEdit() {
  const task = selectedTask.value;
  if (!task || !canEditStart.value || busy.value) return;
  cancelTargetNames();
  error.value = '';
  editStartID.value = task.id;
  editPoint.value = { mode: 'current', zone: 'Asia/Shanghai', baseline_confirmed: false };
  editPreview.value = null;
  await nextTick();
  editStartPanel.value?.scrollIntoView({ block: 'nearest' });
  editStartPanel.value?.querySelector('select')?.focus({ preventScroll: true });
}

async function submitStartEdit(save: boolean) {
  const id = editStartID.value;
  if (!id || busy.value || !canEditStart.value || taskDetailScope.value !== id) return;
  const data = save ? editPreview.value : startRequest('tidb', editPoint.value);
  if (!data || (save && !data.baseline_confirmed)) return;
  editPreview.value = null;
  busy.value = 'incremental-start';
  error.value = '';
  try {
    const action = save ? 'incremental-start' : 'incremental-preview';
    const point = await syncAPI<IncrementalStart>(`/tasks/${encodeURIComponent(id)}/${action}`, 'POST', data);
    if (editStartID.value !== id) return;
    if (!save) {
      editPreview.value = { ...point, baseline_confirmed: false };
      return;
    }
    cancelStartEdit();
    taskPreflight.value = null;
    await loadTasks();
    if (taskDetailScope.value === id) signal('增量起点已保存，任务未启动。');
  } catch (e) {
    if (editStartID.value === id) fail(e);
  } finally { busy.value = ''; }
}

async function saveTargetTableConfig(apply = false) {
  const task = selectedTask.value;
  if (!task) return;
  busy.value = apply ? 'target-tables-apply' : 'target-tables'; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/target-tables`, 'POST', {
      mode: targetTableForm.mode,
      ddl: targetTableForm.mode === 'existing' ? '' : targetTableForm.ddl.trim(),
      allow_default_loss: targetTableForm.mode === 'auto' && !targetTableForm.ddl.trim() && targetTableForm.allowDefaultLoss,
    });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    if (selectedTask.value?.id === updated.id) loadTargetTableForm(updated);
    if (apply) {
      await syncAPI(`/tasks/${encodeURIComponent(task.id)}/prepare-target-tables`, 'POST');
      signal(updated.target_table_ddl?.trim()
        ? '已执行用户建表 SQL，可在权限预检中核对目标表'
        : '已从源库目录补建缺失目标表，可在权限预检中核对');
      taskPreflight.value = null;
    } else {
      signal(updated.target_table_mode === 'managed'
        ? '已保存建表 SQL，任务首次启动或重新全量时执行'
        : '目标表准备方式已保存，下次启动生效');
    }
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}

async function openDetail(id: string, tab: DetailTab = 'logs') { selectedID.value = id; mode.value = 'detail'; detailTab.value = tab; emit('navigate', taskDetailPath(id, tab)); const version = detailTaskVersion; const isCurrent = () => taskDetailScope.value === id && version === detailTaskVersion; let full: Task; try { full = await readTaskDetail(id); } catch (e) { if (isCurrent()) fail(e); return; } if (!isCurrent()) return; const taskIndex = tasks.value.findIndex(task => task.id === id); if (taskIndex < 0) tasks.value.push(full); else tasks.value[taskIndex] = full; const task = full; if (task) { recoveryForm.errorStuckMinutes = task.error_stuck_minutes || 0; recoveryForm.snapshotSpeed = task.snapshot_speed || 'high'; recoveryForm.snapshotConcurrency = task.snapshot_concurrency || 1; recoveryForm.snapshotSliceRows = task.snapshot_slice_rows ?? ''; recoveryForm.schemaRecovery = task.schema_recovery || 'off'; recoveryForm.schemaRecoveryTarget = task.schema_recovery_target || 'archive'; recoveryForm.mssqlRetireOwnedCDC = !!task.mssql_retire_owned_cdc; recoveryForm.mssqlAddedColumns = task.mssql_added_columns || 'follow'; tidbTimeZoneForm.value = task.tidb_time_zone || 'UTC'; loadTargetTableForm(task); performanceForm.logminerDuty = task.logminer_duty ?? 0.1; performanceForm.logminerMaxDelaySeconds = task.logminer_max_delay_seconds ?? 5; performanceForm.logminerLagSeconds = task.logminer_lag_seconds ?? 5; performanceForm.logminerContinuous = task.logminer_continuous ?? true; performanceForm.oracleFlashback = task.oracle_flashback || 'auto'; performanceForm.logminerTxnState = !!task.logminer_txn_state; performanceForm.oracleQueryTimeoutMinutes = task.oracle_query_timeout_minutes || 30; performanceForm.oracleReadTimeoutMinutes = task.oracle_read_timeout_minutes || 6; performanceForm.preflightTimeoutMinutes = task.preflight_timeout_minutes ?? 10; performanceForm.pprofKind = task.pprof_kind || ''; performanceForm.pprofAddr = task.pprof_addr || ''; } await loadDetail(); await Promise.all([loadMetrics(), loadCaptures()]); }
function tableCount(task: Task) {
  return task.objects.length + (task.added_tables?.length || 0);
}
function addedTableStatus(table: AddedTable) {
  if (table.state !== 'running') return statusName(table.state);
  if (table.phase === 'incremental') return '增量同步中';
  if (table.phase === 'snapshot') return `全量同步中 · 已读取 ${(table.rows_read || 0).toLocaleString()} 行`;
  return '运行中，等待进度';
}
function selectAddedTable(object: CatalogObject) {
  for (const item of objectEditCatalog.value) item.checked = item === object;
}
async function manageAddedTable(source: string, discard = false) {
  const task = selectedTask.value;
  if (!task || !canManageSelectedTask.value || busy.value) return;
  if (!addedBySource.value.has(source)) return;
  if (discard && !window.confirm(translate(`取消添加 ${source}？保留源表和目标表。`))) return;
  busy.value = 'manage-table'; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(task.id)}/${discard ? 'discard-table' : 'retry-table'}`, 'POST', { source });
  } catch (e) { fail(e); }
  finally { await loadTasks(); busy.value = ''; }
}
async function openObjectEditor(add = false) {
  const task = selectedTask.value;
  if (!canManageSelectedTask.value || !task || (add && !task.can_add_table)) return;
  addingTable.value = add;
  busy.value = 'objects-catalog'; error.value = '';
  try {
    const discovered = await syncAPI<DiscoveredCatalogObject[]>(`/tasks/${encodeURIComponent(task.id)}/catalog`);
    if (selectedTask.value?.id !== task.id) return;
    const existing = new Set(displayedObjects(task).map(o => o.source.toLowerCase()));
    const available = add ? discovered.filter(o => o.kind === 'table' && !existing.has(o.name.toLowerCase())) : discovered;
    objectEditCatalog.value = prepareCatalog(available, add ? [] : task.objects, task.objects[0]?.target_schema || '', task.engine, !communityEdition);
  } catch (e) {
    if (selectedTask.value?.id !== task.id) return;
    if (add) { fail(e); return; }
    objectEditCatalog.value = prepareCatalog([], task.objects, task.objects[0]?.target_schema || '', task.engine, !communityEdition);
    const reason = e instanceof Error ? e.message : String(e);
    error.value = `源库目录刷新失败，已加载当前配置；暂时只能修改或移除已有对象：${reason}`;
  } finally { busy.value = ''; }
  objectEditFilter.value = ''; objectEditSchema.value = ''; objectEditorOpen.value = true;
}
const canRemoveFailedTable = computed(() => canManageSelectedTask.value && selectedTask.value?.can_remove_failed_table);

async function removeFailedTable(source: string) {
  const task = selectedTask.value;
  if (!task || !canRemoveFailedTable.value || busy.value || task.objects.length < 2) return;
  if (!window.confirm(translate(`从任务中移除 ${source}？源表和目标表都会保留，继续同步时将跳过这张表。`))) return;
  busy.value = 'objects-remove'; error.value = '';
  try {
    const updated = await syncAPI<Task>('/tasks/' + encodeURIComponent(task.id) + '/objects', 'POST', { remove_source: source });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    if (selectedID.value === task.id) {
      ++statisticsRequestID;
      statistics.value = null;
      progress.value = null;
      taskPreflight.value = null;
      signal('已移除 ' + source + '。启动同步后将处理剩余 ' + updated.objects.length + ' 个对象。');
    }
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}

async function saveObjectEditor() {
  const task = selectedTask.value;
  if (!canManageSelectedTask.value || !task) return;
  busy.value = 'objects-save'; error.value = '';
  try {
    const objects: SyncObject[] = buildSyncObjects(objectEditCatalog.value, task.engine, task.capture_mode === 'snapshot' ? 'snapshot' : taskWatermark(task) ? 'watermark' : 'log', taskOffline(task));
    if (addingTable.value) {
      if (!task.can_add_table || objects.length !== 1) throw new Error('请在运行中的任务里选择一张新表');
      const source = objects[0].source;
      try {
        await syncAPI(`/tasks/${encodeURIComponent(task.id)}/add-table`, 'POST', { object: objects[0] });
        signal('已启动新增表同步，原表继续运行');
      } finally {
        await loadTasks();
        if (selectedTask.value?.id === task.id && selectedTask.value.added_tables?.some(t => t.object.source === source)) {
          objectEditorOpen.value = false;
          objectEditFilter.value = '';
        }
      }
      return;
    }
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/objects`, 'POST', { objects });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    objectEditorOpen.value = false;
    ++statisticsRequestID;
    statistics.value = null;
    statisticsError.value = '';
    taskPreflight.value = null;
    signal('同步对象已保存；任务保持停止，未执行源库或 TiDB DDL');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function saveTiDBTimeZone() {
  const task = selectedTask.value;
  if (!task || task.engine !== 'tidb') return;
  if (!validNativeTimeZone(tidbTimeZoneForm.value)) { error.value = '请填写明确的 IANA 时区，例如 Asia/Shanghai 或 UTC'; return; }
  busy.value = 'tidb-time-zone'; error.value = '';
  try {
    const changed = (task.tidb_time_zone || 'UTC') !== tidbTimeZoneForm.value.trim();
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/tidb-time-zone`, 'POST', { tidb_time_zone: tidbTimeZoneForm.value.trim() });
    tasks.value = tasks.value.map(item => item.id === updated.id ? updated : item);
    tidbTimeZoneForm.value = updated.tidb_time_zone || 'UTC';
    success.value = changed ? '时区已保存；已有恢复点的任务请确认重新全量同步后再运行' : '同步时区已保存';
  } catch (e) { fail(e); } finally { busy.value = ''; }
}
function validNativeTimeZone(zone: string) {
  const value = zone.trim();
  if (!value || ['local','system'].includes(value.toLowerCase())) return false;
  try { new Intl.DateTimeFormat('zh-CN', { timeZone: value }); return true; } catch { return false; }
}
async function saveRecoveryConfig() {
  const task = selectedTask.value;
  if (!task) return;
  busy.value = 'recovery'; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/recovery`, 'POST', {
      error_stuck_minutes: Number(recoveryForm.errorStuckMinutes) || 0,
      schema_recovery: recoveryForm.schemaRecovery,
      schema_recovery_target: recoveryForm.schemaRecoveryTarget,
      schema_recovery_fallback_minutes: recoveryForm.schemaRecovery === 'follow' ? Number(recoveryForm.schemaRecoveryFallbackMinutes) || 0 : 0,
      ...selfHealConfig(selectedTask.value!.engine, taskRowKeyMode(selectedTask.value), recoveryForm.selfHealMode, recoveryForm.schemaRecovery, Number(recoveryForm.selfHealIntervalMinutes)),
      mssql_retire_owned_cdc: task.engine === 'mssql' && recoveryForm.mssqlRetireOwnedCDC,
      mssql_added_columns: task.engine === 'mssql' ? recoveryForm.mssqlAddedColumns : undefined,
    });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    signal('自动恢复配置已保存，下次启动生效');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function saveMySQLFailover() {
  const task = selectedTask.value;
  if (!task || !mysqlFailoverEditable.value) return;
  busy.value = 'mysql-failover';
  error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/mysql-failover`, 'POST', {
      server_uuids: mysqlFailoverUUIDs.value.trim(),
    });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    signal('MySQL 主备续跑设置已保存，下次启动生效');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function savePerformanceConfig() {
  const task = selectedTask.value;
  if (!task) return;
  const logminerDuty = Number(performanceForm.logminerDuty);
  const logminerMaxDelay = Number(performanceForm.logminerMaxDelaySeconds);
  const logminerLag = Number(performanceForm.logminerLagSeconds);
  const oracleQueryTimeout = Number(performanceForm.oracleQueryTimeoutMinutes);
  const oracleReadTimeout = Number(performanceForm.oracleReadTimeoutMinutes);
  for (const budget of [performanceForm.preflightTimeoutMinutes]) {
    if (!Number.isInteger(Number(budget)) || Number(budget) < 1 || Number(budget) > 120) { error.value = '预检预算必须为 1-120 分钟'; return; }
  }
  if (task.engine === 'oracle' && (!(logminerDuty > 0 && logminerDuty <= 1) || !Number.isFinite(logminerDuty))) { error.value = '增量采集占空比必须大于 0 且不超过 1'; return; }
  if (task.engine === 'oracle' && (!(logminerMaxDelay > 0 && logminerMaxDelay <= 3600) || !Number.isFinite(logminerMaxDelay))) { error.value = '采集最长等待时间必须大于 0 且不超过 3600 秒'; return; }
  if (task.engine === 'oracle' && (!Number.isInteger(oracleReadTimeout) || oracleReadTimeout < 1 || oracleReadTimeout > 120)) { error.value = '日志采集读取等待时间必须为 1-120 分钟'; return; }
  if (task.engine === 'oracle' && (!Number.isInteger(oracleQueryTimeout) || oracleQueryTimeout < 1 || oracleQueryTimeout > 120)) { error.value = '读取等待时间必须为 1-120 分钟'; return; }
  if (task.engine === 'oracle' && (!(logminerLag > 0 && logminerLag <= 3600) || !Number.isFinite(logminerLag))) { error.value = '日志安全等待时间必须大于 0 且不超过 3600 秒'; return; }
  if (performanceForm.pprofKind && !performanceForm.pprofAddr.trim()) { error.value = '启用运行时分析时请填写监听地址'; return; }
  busy.value = 'performance'; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/performance`, 'POST', {
      logminer_duty: task.engine === 'oracle' ? logminerDuty : undefined,
      logminer_max_delay_seconds: task.engine === 'oracle' ? logminerMaxDelay : undefined,
      logminer_lag_seconds: task.engine === 'oracle' ? logminerLag : undefined,
      logminer_continuous: task.engine === 'oracle' ? performanceForm.logminerContinuous : undefined,
      oracle_flashback: task.engine === 'oracle' ? performanceForm.oracleFlashback : undefined,
      logminer_txn_state: task.engine === 'oracle' ? performanceForm.logminerTxnState : undefined,
      oracle_query_timeout_minutes: task.engine === 'oracle' ? oracleQueryTimeout : undefined,
      oracle_read_timeout_minutes: task.engine === 'oracle' ? oracleReadTimeout : undefined,
      preflight_timeout_minutes: Number(performanceForm.preflightTimeoutMinutes),
      pprof_kind: performanceForm.pprofKind,
      pprof_addr: performanceForm.pprofKind ? performanceForm.pprofAddr.trim() : '',
    });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    signal('性能与诊断配置已保存，下次启动生效');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function saveHandoff() {
  const task = selectedTask.value;
  if (!task) return;
  const handoff = handoffPayload(handoffEdit);
  if ('error' in handoff) { fail(new Error(handoff.error)); return; }
  busy.value = 'watermark-handoff'; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/watermark-handoff`, 'POST', handoff.config);
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    signal('日志接管设置已保存，下次启动生效');
    await loadDetail();
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function saveSnapshotSpeed() {
  const task = selectedTask.value;
  if (!task) return;
  const wasRunning = task.state === 'running';
  busy.value = 'snapshot-speed'; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/snapshot-speed`, 'POST', { speed: recoveryForm.snapshotSpeed, concurrency: recoveryForm.snapshotConcurrency, slice_rows: taskSliceRowsActive(task) ? (recoveryForm.snapshotSliceRows === '' ? -1 : recoveryForm.snapshotSliceRows) : undefined });
    const index = tasks.value.findIndex(item => item.id === updated.id);
    if (index >= 0) tasks.value[index] = updated;
    signal(wasRunning ? '速度策略已保存并下发，任务保持运行；实时策略面板显示引擎生效状态' : '全量速度与并行数已保存');
    await loadDetail();
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function loadStatistics(exact = false) {
  const taskID = selectedID.value;
  if (!taskID || exactStatisticsTask === taskID) return;
  if (exact) exactStatisticsTask = taskID;
  const requestID = ++statisticsRequestID;
  try {
    const result = await syncAPI<TaskStatistics>(`/tasks/${encodeURIComponent(taskID)}/statistics${exact ? '?refresh=exact' : ''}`);
    if (requestID === statisticsRequestID && selectedID.value === taskID) {
      const objects = displayedObjects(selectedTask.value);
      const currentMapping = result.task_id === taskID && result.objects.length === objects.length && objects.every(object =>
        result.objects.some(item => item.source === object.source && item.kind === object.kind && item.target === `${object.target_schema}.${object.target_table}`));
      statistics.value = currentMapping ? result : null;
      statisticsError.value = currentMapping ? '' : '统计数据与当前任务或对象映射不一致，请刷新页面并确认管理端已更新。';
    }
  } catch (e) {
    if (requestID === statisticsRequestID && selectedID.value === taskID) statisticsError.value = e instanceof Error ? e.message : String(e);
  } finally {
    if (exact && exactStatisticsTask === taskID) exactStatisticsTask = '';
  }
}
async function loadDetail() {
  const id = taskDetailScope.value, tab = detailTab.value;
  if (!id || (tab === 'config' && !(selectedTask.value && taskWatermark(selectedTask.value)))) return;
  const requestID = ++detailReadID;
  const isCurrent = () => requestID === detailReadID && taskDetailScope.value === id && detailTab.value === tab;
  const path = `/tasks/${encodeURIComponent(id)}`;
  detailRead.value.pending = true;
  try {
    if (tab === 'logs') {
      const result = await syncAPI<{ text: string }>(`${path}/logs`);
      if (isCurrent()) detailText.value = result.text;
    } else if (tab === 'diagnostics') {
      const result = await syncAPI<Diagnostics>(`${path}/diagnostics`);
      if (isCurrent()) diagnostics.value = result;
    } else if (tab === 'progress' || tab === 'config') {
      if (tab === 'progress' && !pendingStatistics.has(id)) {
        pendingStatistics.add(id);
        void loadStatistics().finally(() => pendingStatistics.delete(id));
      }
      const result = await syncAPI<Progress>(`${path}/progress`);
      if (isCurrent()) progress.value = result;
    } else if (tab === 'diff') {
      const result = await syncAPI<CompareProgress>(`${path}/diff`);
      if (isCurrent()) {
        compareProgress.value = result;
        detailText.value = result.log;
        diffFiles.value = result.files || [];
      }
    } else if (tab === 'preflight') await loadTaskPreflight(id);
    if (isCurrent()) detailRead.value = { ready: true, pending: false, error: '' };
  } catch (e) {
    if (isCurrent()) detailRead.value = {
      ready: detailRead.value.ready, pending: false,
      error: publicMessage(e instanceof Error ? e.message : String(e)) || '请稍后重试。',
    };
  }
}
async function loadTaskPreflight(id: string): Promise<Preflight> {
  const version = detailTaskVersion;
  let request = preflightRequests.get(id);
  if (!request) {
    pendingPreflights.value.add(id);
    request = syncAPI<Preflight>(`/tasks/${encodeURIComponent(id)}/preflight`).finally(() => {
      preflightRequests.delete(id);
      pendingPreflights.value.delete(id);
    });
    preflightRequests.set(id, request);
  }
  const result = await request;
  if (taskDetailScope.value === id && detailTaskVersion === version) taskPreflight.value = result;
  return result;
}
async function selectTab(tab: DetailTab) { detailTab.value = tab; if (selectedID.value) emit('navigate', taskDetailPath(selectedID.value, tab)); await loadDetail(); }
async function runTask(action: 'start' | 'resume' | 'pause' | 'stop' | 'compare' | 'repair', id = selectedID.value, data?: unknown) {
  if (!id) return;
  const candidate = tasks.value.find(task => task.id === id);
  if ((action === 'start' || action === 'resume') && stopBlocksStart(candidate)) {
    if (selectedID.value === id) await selectTab('progress');
    fail(new Error(stopBlockLabel(candidate?.stop_result?.reason, candidate?.state)));
    return;
  }
  if ((action === 'start' || action === 'resume') && recoveryNeedsResync(candidate) && candidate) { await openResyncDialog(candidate); return; }
  busy.value = action; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(id)}/${action}`, 'POST', data);
    if (action === 'start' || action === 'resume') {
      const confirmation = await syncAPI<Task>(`/tasks/${encodeURIComponent(id)}`);
      const pid = (confirmation as Task & {pid?: number; pids?: Record<string, number>});
      if (confirmation.state !== 'completed' && (confirmation.state !== 'running' || !(pid.pid || Object.values(pid.pids || {}).some(value => value > 0)))) throw new Error(confirmation.error || confirmation.last_exit_reason || '任务暂未进入运行状态；配置已保留，请查看启动预检结果后重试。');
    }
    if (selectedID.value !== id) { await loadTasks(); return; }
    if (['start', 'resume', 'pause', 'stop'].includes(action)) detailTab.value = 'progress';
    if (action === 'compare' || action === 'repair') detailTab.value = 'diff';
    emit('navigate', taskDetailPath(selectedID.value, detailTab.value));
    signal(({ start: '工作进程已启动，等待引擎进度', resume: '恢复进程已启动，等待引擎进度', pause: '正在暂停同步', stop: '任务停止中', compare: '校验已启动', repair: '差异修复已启动' })[action]);
    await loadTasks(); await loadDetail();
  }
  catch (e) {
    if (action === 'start' || action === 'resume') {
      await loadTasks();
      // The last verification may have become stale while the task was paused.
      if (stopBlocksStart(tasks.value.find(task => task.id === id))) {
        if (selectedID.value === id) await selectTab('progress');
        return;
      }
      if (selectedID.value === id && e instanceof Error && e.message.includes('GC 安全点') && e.message.includes('日志保留范围')) startErrorTask.value = id;
      else if (selectedID.value === id && canEditTargetNames.value && e instanceof Error &&
        /目标表|目标 Schema|目标映射|大小写/.test(e.message)) namesErrorTask.value = id;
      const result = await loadTaskPreflight(id).catch(() => null);
      if (selectedID.value === id) {
        detailTab.value = result?.status === 'failed' ? 'preflight' : 'logs';
        emit('navigate', taskDetailPath(id, detailTab.value));
        await nextTick();
      }
    }
    if (selectedID.value === id) fail(e);
  }
  finally { busy.value = ''; }
}
function taskNeedsLogs(task: Task) {
  return ['failed', 'interrupted'].includes(task.state) || ['running', 'starting'].includes(task.state) && !!taskPipelineIncident(task);
}
async function quickTaskAction(task: Task) {
  if (!props.canManage || !ordinaryTask(task) || busy.value !== '' || taskPageError.value || stopBlocksStart(task)) return;
  if ((task.state === 'completed' || task.scn_sync?.mode === 'result') && taskDisplayState(task) !== task.state) {
    const action = taskDisplayState(task) === 'running' ? 'pause' : 'resume';
    busy.value = action;
    try {
      await syncAPI(`/tasks/${encodeURIComponent(task.id)}/${action}`, 'POST');
      await loadTasks();
      signal(action === 'pause' ? '自动补差已关闭；已开始的一轮完成后暂停。' : '自动补差已恢复，首次全量基线保留。');
    } catch (e) { fail(e); }
    finally { busy.value = ''; }
    return;
  }
  const action: 'start' | 'resume' | 'pause' = task.state === 'running' ? 'pause' : ['paused', 'failed', 'interrupted'].includes(task.state) ? 'resume' : 'start';
  await openDetail(task.id, action === 'pause' ? 'progress' : 'preflight');
  await runTask(action, task.id);
}
function compareTask(task: Task, recheck = task.compare === 'repaired') {
  if (!props.canManage || !ordinaryTask(task)) return;
  const selection = compareRecheckSelection(displayedObjects(task), recheck ? task.last_compare_objects : undefined);
  compareRecheck.value = recheck;
  compareMissingCount.value = selection.missing;
  compareObjectSearch.value = '';
  compareObjectKind.value = 'all';
  compareSelectedKeys.value = selection.keys;
  compareReturnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  compareCandidate.value = task;
  void nextTick(() => compareDialog.value?.focus());
}
function setComparePreset(preset: CompareSelectionPreset) {
  if (!compareCandidate.value) return;
  compareSelectedKeys.value = compareSelection(compareOptions.value, preset);
}
function toggleCompareObject(object: SyncObject, checked: boolean) {
  const next = new Set(compareSelectedKeys.value);
  const key = compareObjectKey(object);
  if (checked) next.add(key); else next.delete(key);
  compareSelectedKeys.value = next;
}
function closeCompareDialog() {
  if (busy.value === 'compare') return;
  compareCandidate.value = null;
  compareReturnFocus?.focus();
  compareReturnFocus = null;
}
async function confirmCompareSelection() {
  const task = compareCandidate.value;
  if (!task) return;
  const objects = selectedCompareObjects(compareOptions.value, compareSelectedKeys.value);
  if (!objects.length) {
    fail(new Error('请选择至少一个源表'));
    return;
  }
  compareCandidate.value = null;
  compareReturnFocus = null;
  if (mode.value !== 'detail' || selectedID.value !== task.id || detailTab.value !== 'diff') await openDetail(task.id, 'diff');
  await runTask('compare', task.id, { objects });
}
async function repairTask(task: Task) {
  if (!['running', 'paused', 'stopped', 'completed'].includes(task.state)) {
    fail(new Error('当前任务状态不支持差异修复'));
    return;
  }
  repairCandidate.value = task;
}
async function repairTargetStructure(task: Task) {
  if (selectedID.value !== task.id) await openDetail(task.id, 'diff');
  busy.value = 'repair-target-structure'; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(task.id)}/repair-target-structure`, 'POST');
    signal('已从源库目录补建缺失目标表，正在重新校验');
    detailTab.value = 'diff';
    emit('navigate', taskDetailPath(task.id, 'diff'));
    await loadTasks(); await loadDetail();
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function confirmRepair() {
  const task = repairCandidate.value;
  if (!task) return;
  repairCandidate.value = null;
  await openDetail(task.id, 'diff');
  await runTask('repair');
}
function closeResyncDialog() {
  if (busy.value === 'resync') return;
  resyncCandidate.value = null;
  resyncPlan.value = null;
  resyncStage.value = 1;
  resyncImpactConfirmed.value = false;
  resyncFinalConfirmed.value = false;
  resyncConfirmationText.value = '';
}
const resyncStateAllowed = (task: Task) => ['paused', 'stopped', 'failed', 'interrupted', 'completed'].includes(task.state);
async function openResyncDialog(task: Task) {
  if (!resyncStateAllowed(task)) {
    fail(new Error('请先暂停或停止同步任务，或等待故障任务退出，再重新全量同步'));
    return;
  }
  busy.value = 'resync-plan'; error.value = '';
  try {
    const plan = await syncAPI<ResyncPlan>(`/tasks/${encodeURIComponent(task.id)}/resync-plan`, 'POST');
    resyncCandidate.value = task;
    resyncPlan.value = plan;
    resyncStage.value = 1;
    resyncImpactConfirmed.value = false;
    resyncFinalConfirmed.value = false;
    resyncConfirmationText.value = '';
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
function continueResyncConfirmation() {
  if (resyncImpactConfirmed.value) resyncStage.value = 2;
}
async function confirmResync() {
  const task = resyncCandidate.value;
  const plan = resyncPlan.value;
  if (!task || !plan || !resyncFinalConfirmed.value || resyncConfirmationText.value !== plan.confirmation_text) return;
  busy.value = 'resync'; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(task.id)}/resync`, 'POST', { challenge: plan.challenge, confirmation_text: resyncConfirmationText.value });
    busy.value = '';
    closeResyncDialog();
    selectedID.value = task.id;
    detailTab.value = 'progress';
    emit('navigate', taskDetailPath(task.id, 'progress'));
    signal('目标表已清理，正在重新拉取全量数据并接续增量同步');
    await loadTasks();
    await loadDetail();
  } catch (e) {
    closeResyncDialog();
    fail(e);
  }
  finally { busy.value = ''; }
}
function applyCompareSettingsReceipt(updated: Task) {
  const settings = {
    compare_interval_minutes: updated.compare_interval_minutes, compare_daily_time: updated.compare_daily_time,
    compare_filters: updated.compare_filters, compare_from: updated.compare_from, compare_to: updated.compare_to,
    compare_recent_days: updated.compare_recent_days, next_compare_at: updated.next_compare_at,
  };
  const update = (task: Task) => task.id === updated.id ? { ...task, ...settings } : task;
  tasks.value = tasks.value.map(update);
  if (lastComparePage.value) lastComparePage.value = { ...lastComparePage.value, items: lastComparePage.value.items.map(update) };
  if (mode.value === 'compare') void loadComparePage();
}
async function saveCompareSchedule(task: Task, event: Event) {
  const interval = Number((event.target as HTMLSelectElement).value) || 0;
  const previous = task.compare_interval_minutes || 0;
  busy.value = `schedule-${task.id}`; error.value = '';
  try {
    const dailyTime = interval === 1440 ? (task.compare_daily_time || '02:00') : '';
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/compare-schedule`, 'POST', { interval_minutes: interval, daily_time: dailyTime });
    applyCompareSettingsReceipt(updated);
    signal(interval ? `${task.name} 已启用${compareSchedule(interval, updated.compare_daily_time)}校验；${nextCompareAdvice(updated)}` : `${task.name} 已关闭定时校验`);
  } catch (e) {
    (event.target as HTMLSelectElement).value = String(previous);
    fail(e);
    await loadTasks();
  } finally { busy.value = ''; }
}
function orderedChecks(checks?: Check[]) {
  if (!checks) return [];
  // A single grouped report can follow hundreds of successful column checks.
  const grouped = (check: Check) => !check.ok && check.detail?.includes('结构同步失败（');
  if (!checks.some(grouped)) return checks;
  return [...checks.filter(grouped), ...checks.filter(check => !grouped(check))];
}
function checkClass(check: Check) {
  return !check.ok ? 'bad' : check.level === 'warning' ? 'warn' : 'ok';
}
function checkIcon(check: Check) {
  return !check.ok ? '✕' : check.level === 'warning' ? '!' : '✓';
}
async function copyText(text: string, message = '已复制，请交给数据库管理员执行') {
  if (await copyToClipboard(text)) signal(message);
  else fail(new Error('复制失败，请手动选择 SQL 文本复制。'));
}
function snapshotPresetFrom() {
  const preset = form.wmSnapshotPreset;
  if (preset === 'all') return '';
  if (preset === 'custom') return form.wmSnapshotFrom.trim();
  const now = new Date();
  if (preset === 'year') return `${now.getFullYear()}-01-01`;
  const start = new Date(now.getFullYear(), now.getMonth(), now.getDate() - Number(preset));
  return `${start.getFullYear()}-${String(start.getMonth() + 1).padStart(2, '0')}-${String(start.getDate()).padStart(2, '0')}`;
}
const customCompareRanges = ref(new Set<string>());
async function loadCompareColumns(source: string): Promise<CompareColumn[]> {
  const task = filterCandidate.value;
  if (!task) return [];
  return syncAPI<CompareColumn[]>(`/tasks/${encodeURIComponent(task.id)}/compare-columns?source=${encodeURIComponent(source)}`);
}
async function saveCompareFilters(filters: CompareFilters) {
  const task = filterCandidate.value;
  if (!task) return;
  const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/compare-schedule`, 'POST', {
    interval_minutes: task.compare_interval_minutes || 0, daily_time: task.compare_daily_time || '', compare_filters: filters,
  });
  applyCompareSettingsReceipt(updated);
  signal(`${task.name} 校验过滤条件已保存`);
}
function comparePreset(task: Task) {
  if (customCompareRanges.value.has(task.id) || task.compare_from || task.compare_to) return 'custom';
  return task.compare_recent_days ? String(task.compare_recent_days) : 'default';
}
async function saveComparePreset(task: Task, event: Event) {
  const select = event.target as HTMLSelectElement;
  const preset = select.value;
  const next = new Set(customCompareRanges.value);
  if (preset === 'custom') {
    next.add(task.id);
    customCompareRanges.value = next;
    return;
  }
  next.delete(task.id);
  customCompareRanges.value = next;
  busy.value = `schedule-${task.id}`; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/compare-schedule`, 'POST', {
      interval_minutes: task.compare_interval_minutes || 0, daily_time: task.compare_daily_time || '',
      compare_from: '', compare_to: '', compare_recent_days: preset === 'default' ? 0 : Number(preset),
    });
    applyCompareSettingsReceipt(updated);
    signal(`${task.name} 校验范围：${compareRangeText(updated)}`);
  } catch (e) {
    select.value = comparePreset(task);
    fail(e);
    await loadTasks();
  } finally { busy.value = ''; }
}
async function saveCompareRange(task: Task, side: 'from' | 'to', event: Event) {
  const input = event.target as HTMLInputElement;
  const previous = (side === 'from' ? task.compare_from : task.compare_to) || '';
  busy.value = `schedule-${task.id}`; error.value = '';
  try {
    const body: Record<string, unknown> = { interval_minutes: task.compare_interval_minutes || 0, daily_time: task.compare_daily_time || '' };
    body[side === 'from' ? 'compare_from' : 'compare_to'] = input.value.replace('T', ' ');
    body.compare_recent_days = 0;
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/compare-schedule`, 'POST', body);
    applyCompareSettingsReceipt(updated);
    signal(`${task.name} 校验范围：${compareRangeText(updated)}`);
  } catch (e) {
    input.value = previous.replace(' ', 'T');
    fail(e);
    await loadTasks();
  } finally { busy.value = ''; }
}
function compareRangeText(task: Task) {
  if (!task.compare_from && task.compare_recent_days) return `每次校验最近 ${task.compare_recent_days} 天的数据${task.compare_to ? `，截至 ${task.compare_to}` : ''}`;
  const from = task.compare_from || task.watermark?.snapshot_from;
  if (!from && !task.compare_to) return '全部数据';
  return `水位 ${from || '最早'} ~ ${task.compare_to || '最新'}${!task.compare_from && from ? '（全量开始时间）' : ''}`;
}
async function saveCompareDailyTime(task: Task, event: Event) {
  const input = event.target as HTMLInputElement;
  const previous = task.compare_daily_time || '02:00';
  const dailyTime = input.value || previous;
  busy.value = `schedule-${task.id}`; error.value = '';
  try {
    const updated = await syncAPI<Task>(`/tasks/${encodeURIComponent(task.id)}/compare-schedule`, 'POST', { interval_minutes: 1440, daily_time: dailyTime });
    applyCompareSettingsReceipt(updated);
    signal(`${task.name} 将在每天 ${updated.compare_daily_time} 执行校验；${nextCompareAdvice(updated)}`);
  } catch (e) {
    input.value = previous;
    fail(e);
    await loadTasks();
  } finally { busy.value = ''; }
}
async function deleteTask(task: Task) {
  if (['running', 'starting', 'stopping', 'pausing'].includes(task.state)) {
    fail(new Error('请先停止任务，再删除任务'));
    return;
  }
  if (deleteCandidate.value?.kind !== 'task' || deleteCandidate.value.id !== task.id) { deleteReturnFocus = document.activeElement as HTMLElement; error.value = ''; deleteCandidate.value = { kind: 'task', id: task.id, name: task.name }; return; }
  busy.value = 'delete'; error.value = '';
  try {
    await syncAPI(`/tasks/${encodeURIComponent(task.id)}`, 'DELETE');
    selectedID.value = '';
    navigateToSection();
    await loadTasks();
    deleteCandidate.value = null; signal('任务已删除');
  } catch (e) { fail(e); }
  finally { busy.value = ''; }
}
async function readDiffFile(name: string) {
  const taskID = selectedID.value;
  if (!taskID) return;
  if (!diffPreview.value) diffPreviewReturnFocus = document.activeElement as HTMLElement;
  const requestID = ++diffPreviewRequestID;
  const preview = { taskID, taskName: selectedTask.value?.name || taskID, name, text: '', loading: true, error: '' };
  diffPreview.value = preview;
  try {
    const result = await syncAPI<{ text: string }>(`/tasks/${encodeURIComponent(taskID)}/diff-file?name=${encodeURIComponent(name)}`);
    if (requestID === diffPreviewRequestID && selectedID.value === taskID && diffPreview.value) diffPreview.value.text = result.text;
  } catch (e) {
    if (requestID === diffPreviewRequestID && diffPreview.value) diffPreview.value.error = publicMessage(e instanceof Error ? e.message : String(e));
  } finally {
    if (requestID === diffPreviewRequestID && diffPreview.value) diffPreview.value.loading = false;
  }
}
function closeDiffPreview() {
  ++diffPreviewRequestID;
  diffPreview.value = null;
}
let poller: number | undefined;
let metricsPoller: number | undefined;
let comparePoller: number | undefined;
let realtimeRefreshing = false;
let slowRefreshing = false;
let compareRefreshing = false;

function isPageVisible() {
  return document.visibilityState === 'visible';
}

async function refreshRealtimeArea() {
  if (!isPageVisible() || realtimeRefreshing) return;
  realtimeRefreshing = true;
  try {
    if (mode.value === 'tasks') await Promise.all([loadTasks(), loadTaskTelemetry()]);
    else if (mode.value === 'compare') await Promise.all([loadTasks(), loadTaskTelemetry()]);
    else if (mode.value === 'detail') {
      await Promise.all([
        loadTasks(),
        ['preflight', 'config'].includes(detailTab.value) ? Promise.resolve() : loadDetail(),
        loadTaskTelemetry(),
        selectedTask.value && ['starting', 'failed', 'interrupted', 'resetting'].includes(selectedTask.value.state) ? loadTaskPreflight(selectedTask.value.id) : Promise.resolve(),
      ]);
    } else if (mode.value === 'monitor') await loadTaskTelemetry();
  } finally {
    realtimeRefreshing = false;
  }
}

async function refreshSlowArea() {
  if (!isPageVisible() || slowRefreshing) return;
  slowRefreshing = true;
  try {
    if (mode.value === 'tasks') await refreshTaskOverview();
    else if (mode.value === 'detail') await refreshDetailRuntime();
    else if (mode.value === 'monitor') {
      await loadTasks();
      await refreshMonitoring();
    }
  } finally {
    slowRefreshing = false;
  }
}

async function refreshActiveComparison() {
  if (!isPageVisible() || compareRefreshing || mode.value !== 'detail' || detailTab.value !== 'diff') return;
  const comparisonState = compareProgress.value?.status || selectedTask.value?.compare || '';
  if (!['running', 'repairing'].includes(comparisonState)) return;
  compareRefreshing = true;
  try {
    await loadDetail();
    if (!['running', 'repairing'].includes(compareProgress.value?.status || '')) await loadTasks();
  } finally {
    compareRefreshing = false;
  }
}

function handleVisibilityChange() {
  if (!isPageVisible()) return;
  void refreshRealtimeArea();
}

onMounted(async () => {
  await applyPanelRoute();
  await loadTasks();
  routeReady = true;
  const supportingData = Promise.all([loadCapabilities(), loadLicense(), loadDataSources(), loadTaskTelemetry()]);
  await applyPanelRoute();
  await supportingData;
  document.addEventListener('visibilitychange', handleVisibilityChange);
  poller = window.setInterval(() => { void refreshRealtimeArea(); }, 8000);
  metricsPoller = window.setInterval(() => { void refreshSlowArea(); }, 30000);
  comparePoller = window.setInterval(() => { void refreshActiveComparison(); }, 2000);
});
onUnmounted(() => {
  createCatalogGeneration++;
  closeDiffPreview();
  document.removeEventListener('visibilitychange', handleVisibilityChange);
  if (poller) window.clearInterval(poller);
  if (metricsPoller) window.clearInterval(metricsPoller);
  if (comparePoller) window.clearInterval(comparePoller);
});
</script>

<template>
  <section ref="panelRoot" class="sync-panel">
    <header class="sync-head">
      <div>
        <nav v-if="syncLocation" class="sync-location" aria-label="当前位置">
          <a :href="syncLocation.path" @click.left.exact.prevent="emit('navigate', syncLocation.path)">{{ syncLocation.parent }}</a>
          <span aria-hidden="true">/</span>
          <span aria-current="page">{{ syncLocation.current }}</span>
        </nav>
        <div v-else-if="mode !== 'tasks'" class="sync-eyebrow"><DatabaseZap :size="16" /> TiBridge 多数据库同步</div>
        <h1 ref="taskListHeading" tabindex="-1">{{ mode === 'create' ? '新建同步任务' : mode === 'detail' ? selectedTask?.name || '任务详情' : mode === 'datasources' ? '连接管理' : mode === 'compare' ? '数据校验' : mode === 'monitor' ? '运行监控' : mode === 'settings' ? '系统配置' : syncLocation?.current || '同步任务' }}</h1>
        <p v-if="mode !== 'tasks' && mode !== 'detail'">{{ mode === 'create' ? '连接源库和目标库，选择要同步的普通表。' : mode === 'datasources' ? '添加和检测源库与目标库连接，供同步任务使用。' : mode === 'compare' ? '按同步任务比对源库与目标库，查看差异与最近一次校验结果。' : mode === 'settings' ? '查看平台授权和版本，管理引擎、指标与登录设置。' : '选择同步任务，查看当前阶段、延迟、运行日志和历史趋势。' }}</p>
      </div>
      <div v-if="mode === 'create' || mode === 'detail'" class="sync-actions">
        <a v-if="monitorReturnPath" :href="monitorReturnPath" class="sync-button" @click.left.exact.prevent="emit('navigate', monitorReturnPath)">返回运行监控</a>
        <button v-else class="sync-button" @click="navigateToSection(formReturnSection)">返回{{ formReturnSection === 'datasources' ? '连接管理' : formReturnSection === 'compare' ? '校验列表' : '任务列表' }}</button>
      </div>
      <div v-else-if="mode === 'datasources' && canManage" class="sync-actions">
        <button class="sync-button primary" type="button" @click="openDataSourceForm()"><Plus :size="17" aria-hidden="true" />新增连接</button>
      </div>
      <div v-else-if="taskListMode" class="sync-actions sync-index-actions">
        <span v-if="license && !license.canAddPipeline" class="sync-caption">同步链路额度已用满</span>
        <button v-if="!emptyTaskList" ref="newTaskButton" type="button" class="sync-button primary" :disabled="!canManage" :title="!canManage ? '当前账号无同步管理权限' : undefined" @click="openTaskCreation"><Plus :size="17" aria-hidden="true" />新建同步任务</button>
      </div>
    </header>
    <nav v-if="mode === 'settings'" class="sync-section-tabs" aria-label="系统配置分类">
      <a v-for="item in settingsLinks" :key="item.id" :href="item.path" :aria-current="settingsTab === item.id ? 'page' : undefined" @click.left.exact.prevent="emit('navigate', item.path)">{{ item.label }}</a>
    </nav>
    <section v-if="mode === 'monitor'" class="sync-card sync-monitor-live" aria-labelledby="sync-monitor-live-title">
      <div class="sync-card-head">
        <div><strong id="sync-monitor-live-title">任务运行状态</strong><p class="sync-caption">运行状态约每 8 秒刷新。</p></div>
        <button class="sync-link" :disabled="telemetryLoading || !metricsTask" @click="loadTaskTelemetry">{{ telemetryLoading ? '刷新中…' : '刷新状态' }}</button>
      </div>
      <div class="sync-monitor-live-body">
        <section v-if="!selectedID && monitorAttention.length" class="sync-monitor-attention" aria-label="优先查看的任务">
          <strong>优先查看</strong>
          <button v-for="item in monitorAttention.slice(0, 6)" :key="item.task.id" type="button" class="sync-monitor-attention-item" @click="openTaskMonitor(item.task.id)">
            <span><b class="sync-task-title">{{ item.task.name }}</b><small class="sync-task-target">{{ taskDestination(item.task) }}</small></span><span>{{ item.status ? taskStatusName(item.task) : '采集已过期' }}</span><ChevronRight :size="15" aria-hidden="true" />
          </button>
        </section>
        <div class="sync-history-toolbar sync-monitor-selector">
          <label>同步任务<select v-model="selectedID" @change="changeMetricsTask"><option value="">{{ tasks.length ? '选择一个同步任务' : taskLoadError ? '任务列表不可用' : tasksLoaded ? '尚无同步任务' : '正在读取任务…' }}</option><option v-if="selectedID && !metricsTask" :value="selectedID" disabled>{{ tasksLoaded && !taskLoadError ? '指定任务不可用' : '指定任务' }}</option><option v-for="task in tasks" :key="task.id" :value="task.id">{{ task.name }} · {{ taskDestination(task) }}</option></select></label>
          <span v-if="monitorTelemetryFreshness !== 'missing'" :class="{warn: monitorTelemetryFreshness === 'stale'}">
            {{ monitorTelemetryFreshness === 'stale' ? '采集已过期 · ' : '' }}最近采集 <time :datetime="selectedTelemetry?.collected_at">{{ formatTime(selectedTelemetry?.collected_at) }}</time>
          </span>
        </div>
        <template v-if="metricsTask">
          <div class="sync-history-summary sync-monitor-current">
            <article><small>{{ monitorTelemetryFreshness === 'stale' ? '最近阶段' : '当前阶段' }}</small><strong>{{ monitorStage }}</strong></article>
            <article><small>已报告吞吐</small><strong>{{ monitorThroughput === undefined ? '—' : `${monitorThroughput.toFixed(1)} 行/秒` }}</strong><small v-if="isNativeCDC && monitorByteRate != null">{{ nativeBytes(monitorByteRate) }}/s</small></article>
            <article><small>事务应用延迟</small><strong>{{ durationSeconds(monitorSyncLag) }}</strong></article>
            <article><small>恢复点距今</small><strong>{{ durationSeconds(monitorCheckpointAge) }}</strong><small v-if="monitoringIntentionallyInactive">暂停或停止期间仍会增长</small></article>
          </div>
          <p v-if="telemetryRefreshFailed || monitorTelemetryFreshness === 'stale'" class="sync-note warn" role="status">{{ telemetryRefreshFailed ? '自动采集未刷新。' : '最近采集已超过 30 秒。' }}请刷新状态，确认当前运行情况。</p>
          <p v-else-if="activePipelineIncident(selectedTelemetry) && !activePipelineIncident(selectedTelemetry)?.source_cdc" class="sync-note warn" role="status">采集或写入管道尚未恢复。<button type="button" class="sync-link" @click="openDetail(metricsTask.id, 'logs')">查看日志</button></p>
          <p v-else-if="monitorSnapshotBlock.startsWith('全量堵点')" class="sync-note warn" role="status">全量暂未推进。查看任务进度中的对象和等待原因。</p>
          <p v-else-if="selectedTelemetry && ['failed', 'interrupted'].includes(selectedTelemetry.state)" class="sync-note warn" role="status">进程已退出。<button type="button" class="sync-link" @click="openDetail(metricsTask.id, 'logs')">查看日志</button></p>
          <p v-else-if="telemetryInitializing(selectedTelemetry)" class="sync-caption">进程已启动，尚未报告首次同步进度。可查看运行日志了解初始化情况。</p>
          <div class="sync-monitor-live-actions">
            <button class="sync-button" @click="openDetail(metricsTask.id, 'progress')">查看任务进度</button>
            <button class="sync-link" @click="openDetail(metricsTask.id, 'logs')">查看运行日志</button>
            <small v-if="isNativeCDC">— 表示暂无可用数据。恢复点来自 TiCDC。</small>
            <small v-else>— 表示暂无可用数据；延迟与恢复点按目标库采样。</small>
          </div>
        </template>
        <div v-else class="sync-probe-pending" role="status">
          <template v-if="taskLoadError"><strong>无法读取任务列表</strong><span>重试后可继续查看指定任务。</span></template>
          <strong v-else-if="!tasksLoaded">正在读取任务列表…</strong>
          <template v-else-if="selectedID"><strong>指定任务不可用</strong><span>任务 {{ selectedID }} 未出现在当前列表，请重新选择任务。</span></template>
          <template v-else-if="tasks.length"><strong>选择一个任务开始查看</strong><span>监控中的指标与趋势仅针对所选任务。</span></template>
          <template v-else><strong>暂无同步任务</strong><span>创建任务后可在这里查看运行状态。</span><a href="/sync/tasks" class="sync-link" @click.left.exact.prevent="navigateToSection('tasks')">前往同步任务</a></template>
        </div>
      </div>
    </section>
    <p v-if="mode === 'detail' && selectedTask?.quality_report_id && canManage" class="sync-note">此任务源自完整版本的质控报告。</p>
    <p v-if="(mode === 'detail' || mode === 'monitor') && stopNotice(metricsTask)" class="sync-note sync-stop-notice" role="status">{{ stopNotice(metricsTask) }}</p>
    <p v-if="metricsTask && isNativeCDC && (mode === 'detail' || mode === 'monitor')" class="sync-note">TiDB 原生链路 · changefeed {{ metricsTask.tidb_changefeed_id }} · {{ metricsTask.tidb_cdc_address }} · 同步时区 {{ metricsTask.tidb_time_zone || 'UTC' }}。恢复点来自原生 TiCDC。</p>
    
    <SyncScnPoint v-if="(mode === 'monitor' || mode === 'detail' && detailTab === 'progress') && metricsTask?.engine === 'oracle' && !pendingStopPoint" :task-id="metricsTask.id" :checkpoints="selectedTelemetry?.checkpoints || (mode === 'detail' ? progress?.checkpoints : undefined)" :checkpoint-error="selectedTelemetry?.checkpoint_error || (mode === 'detail' ? progress?.checkpoint_error : undefined)" />
    <SyncObjectStatus :key="metricsTask?.id" v-if="(mode === 'monitor' || mode === 'detail' && detailTab === 'progress') && metricsTask" :report="selectedTelemetry?.object_status || (mode === 'detail' ? progress?.object_status : undefined)" :task-state="metricsTask?.state || selectedTask?.state" :can-manage="canManage && ordinaryTask(metricsTask)" :busy="busy !== ''" @retry="retrySyncObject" />
    <SnapshotWatchPanel :key="'watch-' + (metricsTask?.id || '')" v-if="(mode === 'monitor' || mode === 'detail' && detailTab === 'progress') && metricsTask" :watches="selectedTelemetry?.snapshot_watch || (mode === 'detail' ? progress?.snapshot_watch : undefined)" :task-state="metricsTask?.state || selectedTask?.state" />
    <SyncPipelineNotice v-if="mode === 'detail' || mode === 'monitor' && monitorTelemetryFreshness === 'recent' && metricsTask" :telemetry="selectedTelemetry" :last-compared-at="metricsTask?.last_compared_at" @logs="openDetail(metricsTask?.id || selectedID, 'logs')" />
    <RuntimePolicyEditor
      v-if="mode === 'detail' && detailTab === 'config' && ordinaryTask(selectedTask) && selectedTask && selectedTask.engine !== 'tidb' && (!communityEdition || recoveryCapability?.runtime_policy_ready === true)"
      :key="selectedTask.id" :task-id="selectedTask.id" :engine="selectedTask.engine" :state="selectedTask.state" :can-manage="canManageSelectedTask" @saved="loadTasks()"
    />
    <DebugLogViewer
      v-if="mode === 'detail' && detailTab === 'logs' && selectedTask && selectedTask.engine !== 'tidb'"
      :key="selectedTask.id" :task-id="selectedTask.id" :engine="selectedTask.engine" :runtime-policy-ready="recoveryCapability?.runtime_policy_ready === true"
    />
    <p v-if="success" class="sync-success">{{ publicMessage(success) }}</p>
    <p v-if="taskLoadError" class="sync-alert"><CircleAlert :size="16" />任务读取失败：{{ taskLoadError }}<span v-if="tasksLoaded">，保留上次成功读取的任务。</span><button class="sync-link" @click="retryTaskList">重试</button></p>


    <template v-if="taskListMode && !tasksLoaded && !currentTaskPage && !taskPageError">
      <div class="sync-card sync-loading">{{ taskLoadError ? '任务暂时无法读取，请重试。' : '正在读取同步任务…' }}</div>
    </template>
    <template v-else-if="taskListMode && emptyTaskList">
      <div class="sync-card sync-welcome">
        <span class="sync-welcome-icon"><DatabaseZap :size="27" aria-hidden="true" /></span>
        <h2>还没有同步任务</h2>
        <p v-if="canManage">在画布中连接数据库、选表并启动同步。</p>
        <p v-else>当前账号可以查看同步任务。</p>
        <button v-if="canManage" ref="newTaskButton" type="button" class="sync-button primary" @click="openTaskCreation"><Plus :size="17" aria-hidden="true" />新建同步任务</button>
      </div>
      <details class="sync-card sync-environment-summary" @toggle="loadEnvironmentMetrics">
        <summary>查看运行环境</summary>
        <div class="sync-onboarding-side">
          <div class="sync-card sync-readiness">
            <div class="sync-card-head"><strong>运行环境</strong><button class="sync-link" :disabled="capabilitiesLoading" @click="loadCapabilities">重新检测</button></div>
            <div v-if="communityEdition" class="sync-readiness-body">
              <p v-for="item in ordinaryTableReadiness" :key="item.engine">
                {{ item.label }} 普通表同步 <span :class="item.sync.tone">{{ item.sync.label }}</span>
                <small>核对{{ item.compare.label }}</small>
              </p>
              <small v-if="capabilityError">{{ publicMessage(capabilityError) }}</small>
              <small>这里检测本机引擎。创建任务时再检查数据库连接、权限和对象。</small>
            </div>
            <div v-else class="sync-readiness-body">
              <p><span :class="capabilities?.table_sync_ready && capabilities?.compare_ready ? 'ok' : 'bad'">{{ capabilities?.table_sync_ready && capabilities?.compare_ready ? '●' : '○' }}</span> Oracle 全链路 <small>表同步 · 校验</small></p>
              <p><span :class="capabilities?.mssql_table_sync_ready && capabilities?.mssql_compare_ready ? 'ok' : 'bad'">{{ capabilities?.mssql_table_sync_ready && capabilities?.mssql_compare_ready ? '●' : '○' }}</span> SQL Server 全链路 <small>表同步 · 校验</small></p>
              <small>创建任务时继续检查增量同步条件、权限和对象条件。</small>
            </div>
          </div>
          <div class="sync-card sync-readiness"><div class="sync-card-head"><strong>运行监控</strong><button class="sync-link" @click="navigateToSection('monitor')">查看监控 →</button></div><div class="sync-readiness-body"><p v-if="sourceHost"><span :class="oracleProbe?.health === 'up' ? (oracleProbe.warning ? 'warn' : 'ok') : 'bad'">{{ oracleProbe?.health === 'up' ? '●' : '○' }}</span> Oracle {{ sourceHost }} <small>{{ oracleProbe?.health === 'up' ? (oracleProbe.warning ? '部分指标可用' : '数据库探针正常') : oracleProbe ? '数据库探针异常' : '连接源库后检测' }}</small></p><p role="status">Prometheus <small>{{ metricsConnectionState }}</small></p><p v-if="tidbCollector"><span :class="tidbCollector.health === 'up' ? 'ok' : 'bad'">{{ tidbCollector.health === 'up' ? '●' : '○' }}</span> TiDB 主机 <small>{{ tidbCollector.health === 'up' ? '采集正常' : '采集异常' }}</small></p><small>Oracle 由管理端查询数据库视图，无需在源库服务器安装采集器；TiDB 指标由 Prometheus 提供。</small></div></div>
        </div>
      </details>
    </template>
    <template v-else-if="taskListMode">
      <div class="sync-task-summary" role="group" aria-label="同步运行摘要">
        <button v-for="key in taskQuickKeys" :key="key" v-show="key !== 'unknown' || taskQuickGroups.unknown.length || taskQuickFilter === key"
          type="button" :data-task-summary="key" :aria-pressed="taskQuickFilter === key" @click="setTaskQuickFilter(key)"><b>{{ taskQuickLabels[key] }}</b> {{ taskQuickGroups[key].length }}</button>
      </div>
      <section v-if="taskQuickFilter" class="sync-card sync-quick-tasks" aria-labelledby="sync-quick-heading">
        <div class="sync-card-head"><h2 id="sync-quick-heading">{{ taskQuickLabels[taskQuickFilter] }} · {{ quickTasks.length }} 个任务</h2><button class="sync-button" @click="clearTaskQuickFilter">返回全部任务</button></div>
        <ul v-if="quickTasks.length">
          <li v-for="task in quickTasks.slice(0, taskQuickLimit)" :key="task.id" :data-task-list-row="task.id">
            <div><strong class="sync-task-title">{{ task.name }}</strong><small class="sync-task-target">目标：{{ taskDestination(task) }}</small></div>
            <span class="sync-state" :class="taskStatusClass(task)">{{ taskQuickFilter === 'unknown' ? '待采集' : taskStatusName(task) }}</span>
            <button v-if="taskQuickFilter === 'diff'" class="sync-button" @click="openTaskCompare(task.id)">查看差异</button>
            <button v-else-if="taskNeedsLogs(task)" class="sync-button" data-task-list-action="logs" :aria-label="`查看 ${task.name} 的运行日志`" @click="openTaskListDetail(task.id, 'logs')">查看日志</button>
            <button v-else class="sync-button" data-task-list-action="progress" :aria-label="`查看 ${taskDestination(task)} 的同步进度`" @click="openTaskListDetail(task.id, 'progress')">查看任务</button>
          </li>
        </ul>
        <p v-else class="sync-caption sync-quick-empty">没有此状态的任务。</p>
        <button v-if="quickTasks.length > taskQuickLimit" class="sync-link sync-quick-empty" @click="taskQuickLimit += 10">显示更多任务</button>
      </section>
      <template v-else>
      <p v-if="dataSourceTaskFilter" class="sync-note">仅显示引用“{{ dataSources.find(item => item.id === dataSourceTaskFilter)?.name || '所选数据源' }}”的任务。<button class="sync-link" @click="dataSourceTaskFilter = ''">取消筛选</button></p><div class="sync-card"><div class="sync-card-head"><strong>同步任务</strong><div><input ref="taskSearchInput" v-model="search" placeholder="搜索任务、源库或目标库" aria-label="搜索同步任务" /><select v-model="taskKindFilter" aria-label="按任务用途筛选" class="sync-filter-select"><option value="all">全部用途</option><option value="formal">正式任务</option><option value="test">测试任务</option></select><select v-model="statusFilter" aria-label="按状态筛选任务" class="sync-filter-select"><option value="all">全部状态</option><option value="running">进程运行（含恢复）</option><option value="completed">全量完成</option><option value="paused">已暂停</option><option value="stopped">已停止</option><option value="failed">异常或恢复中</option><option value="interrupted">待恢复</option></select><button class="sync-button" @click="loadTasks(true)"><RefreshCw :size="14" /> 刷新</button></div></div>
        <div v-if="taskPageError" class="sync-read-notice" role="status">
          <span>无法读取任务列表：{{ taskPageError }}<template v-if="currentTaskPage?.items.length">。以下保留该页上次结果。</template></span>
          <button class="sync-link" :disabled="pendingTaskPageQuery === taskPageQuery" @click="loadTaskPage">{{ pendingTaskPageQuery === taskPageQuery ? '重试中…' : '重试' }}</button>
        </div>
        <p v-else-if="!currentTaskPage" class="sync-loading" role="status">正在读取当前任务列表…</p>
        <div v-if="currentTaskPage?.items.length" class="sync-table-wrap">
          <table role="table" class="sync-task-table sync-action-table">
            <thead role="rowgroup"><tr role="row"><th role="columnheader">任务</th><th role="columnheader">数据流向</th><th role="columnheader">对象</th><th role="columnheader">状态</th><th role="columnheader">校验</th><th role="columnheader">操作</th></tr></thead>
            <tbody role="rowgroup">
              <tr role="row" v-for="task in currentTaskPage.items" :key="task.id" :data-task-list-row="task.id">
                <td role="cell">
                  <button class="sync-link sync-task-name" data-task-list-action="progress" :aria-label="`查看 ${task.name} · ${taskDestination(task)} 的同步进度`" @click="openTaskListDetail(task.id, 'progress')">{{ task.name }}</button>
                  <em v-if="task.test_only" class="sync-test-badge">测试</em><em v-if="task.capture_mode || task.full_sync_only" class="sync-test-badge">{{ captureLabel(task) }}</em>
                  <small class="sync-task-target" :title="taskDestination(task)">目标：{{ taskDestination(task) }}</small>
                </td>
                <td role="cell" data-mobile-label="数据流向">{{ engineLabel(task.engine) }} → {{ taskTargetLabel(task) }}<small>{{ task.source.address }} → {{ task.target.address }}</small></td>
                <td role="cell" data-mobile-label="同步对象">{{ tableCount(task) }} 个<small>{{ tableCount(task) }} 表</small><small v-if="task.added_tables?.some(t => ['failed','interrupted'].includes(t.state))" class="bad">部分表异常</small></td>
                <td role="cell" data-mobile-label="同步状态"><span class="sync-state" :class="taskStatusClass(task)">{{ taskStatusName(task) }}</span><small v-if="taskSecondaryStatus(task)">{{ taskSecondaryStatus(task) }}</small><small v-if="taskPipelineIncident(task)">内部恢复 {{ taskPipelineIncident(task)?.retry_count }} 次</small></td>
                <td role="cell" data-mobile-label="校验状态">{{ taskCompareName(task) }}<small v-if="task.last_compared_at">上次完成 {{ formatTime(task.last_compared_at) }}</small></td>
                <td role="cell"><div class="sync-row-actions">
                  <button v-if="taskNeedsLogs(task)" class="sync-link" data-task-list-action="logs" :aria-label="`查看 ${task.name} 的运行日志`" @click="openTaskListDetail(task.id, 'logs')">查看日志</button>
                  <button v-if="taskDisplayState(task) !== 'completed'" class="sync-link" :disabled="!canManage || !ordinaryTask(task) || !!busy || !!taskPageError || stopBlocksStart(task) || ['starting','stopping','pausing','resetting','rekeying'].includes(taskDisplayState(task))" @click="quickTaskAction(task)">{{ taskDisplayState(task) === 'running' ? '暂停' : ['paused','failed','interrupted'].includes(taskDisplayState(task)) ? '恢复' : '启动' }}</button>
                  <details class="sync-more"><summary :aria-label="`${task.name} 更多操作`">更多</summary><div><button class="sync-link" @click="openTaskMonitor(task.id)">运行监控</button><button class="sync-link" @click="openTaskCompare(task.id)">数据校验</button><button v-if="!task.incremental" class="sync-link" :disabled="!canManage || !!busy || !!taskPageError" @click="cloneTask(task)">克隆并调整</button></div></details>
                </div></td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else-if="currentTaskPage && !taskPageError && !currentTaskPage.total" class="sync-empty" role="status">
          <Table2 :size="29" /><strong>{{ taskFiltersActive ? '没有匹配的任务' : '暂无同步任务' }}</strong>
          <button v-if="taskFiltersActive" class="sync-link" @click="clearTaskFilters">清除筛选</button>
          <button v-else-if="canManage" class="sync-link" @click="openTaskCreation">新建同步任务</button>
        </div>
        <nav v-if="taskPageTotal" class="sync-pagination sync-task-pagination" aria-label="同步任务分页">
          <span v-if="currentTaskPage?.items.length">共 {{ taskPageTotal }} 个任务 · 显示 {{ taskPageStart + 1 }}–{{ taskPageStart + currentTaskPage.items.length }} 项</span>
          <span v-else>第 {{ taskPage }} 页</span>
          <div>
            <label>每页 <select v-model.number="taskPageSize" aria-label="每页任务数" class="sync-filter-select"><option :value="10">10 条</option><option :value="20">20 条</option><option :value="50">50 条</option></select></label>
            <button class="sync-button" :disabled="taskPage <= 1" @click="changeTaskPage(taskPage - 1)">上一页</button>
            <label>第 <select :value="taskPage" aria-label="任务页码" class="sync-filter-select" @change="changeTaskPage(Number(($event.target as HTMLSelectElement).value))"><option v-for="page in taskPageCount" :key="page" :value="page">{{ page }}</option></select> / {{ taskPageCount }} 页</label>
            <button class="sync-button" :disabled="taskPage >= taskPageCount" @click="changeTaskPage(taskPage + 1)">下一页</button>
          </div>
        </nav>
      </div>
      </template>
      <details class="sync-card sync-monitor-details sync-overview-sampling">
        <summary>
          <span class="sync-monitor-details-label"><strong>运行汇总</strong></span>
          <span class="sync-monitor-details-action"><span>展开查看</span><span>收起</span><ChevronRight :size="15" aria-hidden="true" /></span>
        </summary>
        <div class="sync-stats sync-overview-stats">
          <article><small>正常同步 / 全部链路</small><strong class="ok">{{ stats.running }} / {{ stats.all }}</strong><span>正式 {{ formalTaskCount }} · 测试 {{ testTaskCount }}（计入授权额度）</span></article>
          <article><small>当前总吞吐</small><strong>{{ aggregateThroughput.toLocaleString(undefined, { maximumFractionDigits: 1 }) }}</strong><span>行/秒 · 所有任务实时合计</span></article>
          <article><small>累计写入</small><strong>{{ writeCountLabel(aggregateSyncedRows, statisticsSummary?.write_counters_partial) }}</strong><span>全量 {{ writeCountLabel(statisticsSummary?.full_synced_rows, statisticsSummary?.write_counters_partial) }} · 增量 {{ writeCountLabel(statisticsSummary?.incremental_synced_rows, statisticsSummary?.write_counters_partial) }}</span></article>
          <article><small>需处理 / 校验有差异</small><strong :class="stats.failed || stats.diff ? 'bad' : 'ok'">{{ stats.failed }} / {{ stats.diff }}</strong><span>另有 {{ stats.recovering }} 条正在恢复</span></article>
        </div>
      </details>
      <details class="sync-card sync-monitor-details sync-overview-sampling">
        <summary>
          <span class="sync-monitor-details-label"><strong>对象与低频采样</strong><small>覆盖 {{ statisticsSummary?.available_tasks || 0 }}/{{ stats.all }} 条链路 · 最近采集 {{ formatTime(statisticsSummary?.collected_at) }}</small></span>
          <span class="sync-monitor-details-action"><span>展开查看</span><span>收起</span><ChevronRight :size="15" aria-hidden="true" /></span>
        </summary>
        <p class="sync-caption">行数约每 30 分钟错峰采集，不额外扫描业务表。未采到显示“—”；不同采样时刻的行数差不能替代内容校验。</p>
        <div class="sync-stats"><article><small>同步对象</small><strong>{{ statisticsSummary?.object_count ?? tasks.reduce((sum, task) => sum + tableCount(task), 0) }}</strong><span>{{ statisticsSummary?.table_count ?? tasks.reduce((sum, task) => sum + task.objects.filter(object => object.kind === 'table').length, 0) }} 表</span></article><article><small>源端低频采样</small><strong>{{ statisticsSummary?.source_rows == null ? '等待采样' : rowCount(statisticsSummary.source_rows) }}</strong><span>约每 30 分钟错峰采样 · 覆盖 {{ statisticsSummary?.available_tasks ?? 0 }}/{{ statisticsSummary?.task_count ?? stats.all }} 条链路</span></article><article><small>目标端低频采样</small><strong>{{ statisticsSummary?.target_rows == null ? '等待采样' : rowCount(statisticsSummary.target_rows) }}</strong><span>与源端同批错峰采集</span></article><article><small>已采样行数差</small><strong :class="statisticsSummary?.difference_rows ? 'warn' : 'ok'">{{ rowCount(statisticsSummary?.difference_rows) }}</strong><span>覆盖已采样链路，内容差异以校验为准</span></article></div>
      </details>
      <div class="sync-lower">
        <div class="sync-card sync-instance-loads"><div class="sync-card-head"><div><strong>数据库实例负载</strong><small>源端 {{ sourceInstanceLoads.length }} 个 · 目标端 {{ targetInstanceLoads.length }} 个</small></div><button class="sync-link" @click="refreshDatabaseLoads">刷新指标</button></div>
          <div v-if="databaseInstanceLoads.length" class="sync-instance-groups">
            <section v-if="sourceInstanceLoads.length"><header><strong>源端实例</strong><span>按数据库类型和连接地址去重</span></header><div class="sync-instance-grid"><article v-for="item in sourceInstanceLoads" :key="item.key"><div class="sync-instance-meta"><span class="source">源端</span><small :class="databaseLoadTone(item)">● {{ databaseLoadStatus(item) }}</small></div><strong>{{ databaseLoadLabel(item) }} {{ item.address }}</strong><span>{{ item.detail || '默认数据库' }} · {{ item.taskIDs.length }} 条链路</span><div class="sync-instance-values"><small>CPU <b>{{ item.load?.cpu || '—' }}</b></small><small>内存 <b>{{ item.load?.memory || '—' }}</b></small><small>{{ databaseIOLabel(item) }} <b>{{ item.load?.io || '—' }}</b></small></div><p v-if="item.probe?.warning" class="sync-caption warn">{{ publicMessage(item.probe.warning) }}</p><footer><span>关联任务：{{ item.taskNames.slice(0, 3).join('、') }}</span><details v-if="item.taskNames.length > 3" class="sync-instance-tasks"><summary>查看其余 {{ item.taskNames.length - 3 }} 条链路</summary><ul><li v-for="(name, index) in item.taskNames.slice(3)" :key="item.taskIDs[index + 3]">{{ name }}</li></ul></details></footer></article></div></section>
            <section v-if="targetInstanceLoads.length"><header><strong>目标端实例</strong><span>相同数据库类型和连接地址合并展示</span></header><div class="sync-instance-grid"><article v-for="item in targetInstanceLoads" :key="item.key"><div class="sync-instance-meta"><span class="target">目标端</span><small :class="databaseLoadTone(item)">● {{ databaseLoadStatus(item) }}</small></div><strong>{{ databaseLoadLabel(item) }} {{ item.address }}</strong><span>{{ item.detail || '目标数据库' }} · {{ item.taskIDs.length }} 条链路</span><div class="sync-instance-values"><small>CPU <b>{{ item.load?.cpu || '—' }}</b></small><small>内存 <b>{{ item.load?.memory || '—' }}</b></small><small>{{ databaseIOLabel(item) }} <b>{{ item.load?.io || '—' }}</b></small></div><p v-if="item.probe?.warning" class="sync-caption warn">{{ publicMessage(item.probe.warning) }}</p><footer><span>关联任务：{{ item.taskNames.slice(0, 3).join('、') }}</span><details v-if="item.taskNames.length > 3" class="sync-instance-tasks"><summary>查看其余 {{ item.taskNames.length - 3 }} 条链路</summary><ul><li v-for="(name, index) in item.taskNames.slice(3)" :key="item.taskIDs[index + 3]">{{ name }}</li></ul></details></footer></article></div></section>
          </div>
          <div v-else class="sync-metrics-empty"><strong>尚无数据库实例</strong><span>创建同步任务后，这里会按源端和目标端地址自动汇总。</span></div>
          <p v-if="databaseInstanceLoads.length" class="sync-caption">同一连接地址只显示一次；同一主机上的多个数据库端口分别显示，主机级 CPU、内存和磁盘 I/O 会共享同一采集值。</p>
        </div>
        <div class="sync-card"><div class="sync-card-head"><strong>最近创建</strong></div><div class="sync-events"><button v-for="task in recentTasks" :key="task.id" class="sync-recent-task" @click="openDetail(task.id, 'progress')"><b>{{ task.name }}</b><span>{{ formatTime(task.created_at) }} · {{ taskStatusName(task) }}</span></button></div></div>
      </div>
    </template>

    <template v-if="mode === 'datasources'">
      <p v-if="dataSourceReadState === 'failed'" class="sync-read-notice" role="status">无法读取连接。<template v-if="dataSources.length">以下为上次读取的记录。</template> <button class="sync-link" @click="loadDataSources()">重新读取</button></p>
      <div class="sync-card sync-datasource-list">
        <div class="sync-card-head"><div><strong>已保存连接</strong><small v-if="dataSourceReadState === 'ready' || dataSources.length">{{ dataSources.length }} 个 · 最近的检测结果不等于当前连接状态</small></div></div>
        <div v-if="dataSources.length" class="sync-list-toolbar"><input v-model="dataSourceSearch" aria-label="搜索连接" placeholder="搜索名称、地址或账号" /><select v-model="dataSourceTypeFilter" aria-label="按数据库类型筛选"><option value="all">全部类型</option><option v-for="option in dataSourceOptions" :key="option.value" :value="option.value">{{ option.label }}</option></select><button class="sync-button" @click="loadDataSources()">刷新</button></div>
        <p v-if="canManage && !canCreatePipeline" class="sync-note">{{ !license?.valid ? '同步授权暂不可用，仍可管理和检测连接。' : '同步链路额度已用满，仍可管理和检测连接。' }}</p>
        <div v-if="filteredDataSources.length" class="sync-table-wrap"><table role="table" class="sync-datasource-table sync-action-table"><thead role="rowgroup"><tr role="row"><th role="columnheader">连接名称</th><th role="columnheader">数据库地址</th><th role="columnheader">账号</th><th role="columnheader">引用</th><th role="columnheader">启用与检测</th><th role="columnheader">操作</th></tr></thead><tbody role="rowgroup">
          <tr role="row" v-for="item in pagedDataSources" :key="item.id">
            <td role="cell"><b :title="item.name">{{ item.name }}</b><small>{{ item.type.toUpperCase() }}</small><small v-if="!canConfigureDataSource(item.type)">历史连接 · CE 不支持</small></td>
            <td role="cell" data-mobile-label="数据库地址">{{ item.endpoint.address }}<small>{{ item.endpoint.service || item.endpoint.database || '默认数据库' }}{{ item.endpoint.pdb ? ` · ${item.endpoint.pdb}` : '' }}</small></td>
            <td role="cell" data-mobile-label="账号">{{ item.endpoint.user }}<small>{{ item.password_set ? '密码已安全保存' : '未保存密码' }}</small></td>
            <td role="cell" data-mobile-label="引用"><button v-if="item.references.length" class="sync-link" @click="showDataSourceTasks(item)">{{ item.references.length }} 个任务</button><span v-else>0 个任务</span></td>
            <td role="cell" data-mobile-label="连接状态">
              <span class="sync-state" :class="item.enabled ? 'running' : 'stopped'">{{ item.enabled ? '已启用' : '已停用' }}</span>
              <div class="sync-probe-result" role="status" :aria-label="item.name + '的连接检测'">
                <small v-if="busy === `data-source-test-${item.id}` && !pendingDataSourceProbe(item)">正在检测…</small>
                <template v-else-if="pendingDataSourceProbe(item)">
                  <small v-if="pendingDataSourceProbe(item)?.outcome === 'connected'">本次检测通过 · 等待记录刷新</small>
                  <small v-else class="bad">本次检测结果未确认</small>
                </template>
                <template v-else>
                  <small :class="item.test_status === 'healthy' ? 'ok' : item.test_status === 'failed' ? 'bad' : ''">{{ dataSourceTestLabel(item) }}</small>
                  <small v-if="item.tested_at">{{ formatTime(item.tested_at) }}</small>
                </template>
              </div>
              <details v-if="pendingDataSourceProbe(item)?.detail" class="sync-connection-error"><summary>查看本次检测详情</summary>{{ publicMessage(pendingDataSourceProbe(item)?.detail || '') }}</details>
              <details v-else-if="item.test_error && !pendingDataSourceProbe(item) && busy !== `data-source-test-${item.id}`" class="sync-connection-error"><summary>失败原因</summary>{{ publicMessage(item.test_error) }}</details>
            </td>
            <td role="cell"><div class="sync-row-actions">
              <button v-if="canConfigureDataSource(item.type)" class="sync-link sync-source-action" :class="{recommended:item.test_status !== 'healthy'}" :disabled="!canManage || busy !== ''" :aria-label="`检测连接：${item.name}`" @click="testDataSource(item)">检测连接</button>
              <button v-if="isTaskDataSource(item.type)" class="sync-link sync-source-action" :class="{recommended:item.test_status === 'healthy' && item.enabled}" :disabled="!canCreatePipeline || !item.enabled || busy !== ''" :aria-label="`创建任务：使用 ${item.name} 作为源库`" @click="useDataSource(item)">创建任务</button>
              <details class="sync-more"><summary :aria-label="`${item.name} 更多操作`">更多</summary><div><button v-if="isTaskDataSource(item.type) && item.enabled && availableTargetEngines.includes(item.type)" class="sync-link" :disabled="!canCreatePipeline || busy !== ''" @click="useDataSource(item, 'target')">作为目标库创建任务</button><button v-if="canConfigureDataSource(item.type)" class="sync-link" :disabled="!canManage || busy !== ''" @click="editDataSource(item)">编辑连接</button><button v-if="canConfigureDataSource(item.type)" class="sync-link" :disabled="!canManage || busy !== ''" @click="toggleDataSource(item)">{{ item.enabled ? '停用' : '启用' }}</button><button class="sync-link bad" :disabled="!canManage || busy !== '' || item.references.length > 0" :title="item.references.length ? '连接被任务引用，不能删除' : '删除数据源'" @click="deleteDataSource(item)">删除</button></div></details>
            </div></td>
          </tr>
        </tbody></table></div>
        <p v-if="dataSourceReadState === 'loading' && !dataSources.length" class="sync-loading" role="status">正在读取连接…</p>
        <div v-else-if="!filteredDataSources.length && dataSourceReadState === 'ready'" class="sync-empty">
          <HardDrive :size="29" aria-hidden="true" />
          <strong>{{ dataSources.length ? '没有匹配的连接' : '先添加一个数据库连接' }}</strong>
          <span>{{ dataSources.length ? '试试其他名称、地址或数据库类型。' : '新增后可检测连接，再用于创建同步任务或质控检查。' }}</span>
          <button v-if="dataSources.length" class="sync-button" type="button" @click="dataSourceSearch = ''; dataSourceTypeFilter = 'all'">清除筛选</button>
        </div>
        <nav v-if="filteredDataSources.length" class="sync-pagination" aria-label="连接列表分页"><span>共 {{ filteredDataSources.length }} 个 · 第 {{ dataSourcePage }}/{{ dataSourcePageCount }} 页</span><div><button class="sync-button" :disabled="dataSourcePage <= 1" @click="dataSourcePage--">上一页</button><button class="sync-button" :disabled="dataSourcePage >= dataSourcePageCount" @click="dataSourcePage++">下一页</button></div></nav>
      </div>
      <details v-if="dataSources.length" class="sync-card sync-page-help"><summary>使用与修改连接</summary><p>已有任务保留创建时的连接配置。修改后，新任务使用最新配置；被任务引用的连接不能删除。</p></details>
    </template>

    <template v-if="mode === 'compare'">
      <div v-if="compareStats.all" class="sync-stats">
        <article><small>同步任务</small><strong>{{ tasksLoaded ? compareStats.all : '—' }}</strong><span>表映射任务</span></article>
        <article><small>范围内一致</small><strong class="ok">{{ tasksLoaded ? compareStats.equal : '—' }}</strong><span>最近一次校验确认的范围</span></article>
        <article><small>发现差异</small><strong class="warn">{{ tasksLoaded ? compareStats.different : '—' }}</strong><span>从任务打开差异结果</span></article>
        <article><small>校验或修复中</small><strong>{{ tasksLoaded ? compareStats.running : '—' }}</strong><span>可查看当前执行进度</span></article>
      </div>
      <div class="sync-card">
        <div class="sync-card-head"><div><strong>任务校验</strong><small>按任务选择对象。校验只读取数据，修复需单独确认。</small></div><div v-if="compareStats.all || comparePageTotal || compareRows.length || compareSearch">
          <input v-model="compareSearch" placeholder="搜索任务或数据库地址" aria-label="搜索校验任务或数据库地址" />
          <button class="sync-button" :disabled="pendingComparePageQuery === comparePageQuery" @click="loadTasks(true)"><RefreshCw :size="14" /> {{ pendingComparePageQuery === comparePageQuery ? '读取中…' : '刷新' }}</button>
        </div></div>
        <div v-if="comparePageError" class="sync-read-notice" role="status">
          <span>无法读取校验任务：{{ comparePageError }}<template v-if="compareRows.length">。以下保留该页上次结果。</template></span>
          <button class="sync-link" :disabled="pendingComparePageQuery === comparePageQuery" @click="loadComparePage">{{ pendingComparePageQuery === comparePageQuery ? '重试中…' : '重试' }}</button>
        </div>
        <p v-else-if="!currentComparePage" class="sync-loading" role="status">正在读取当前校验任务…</p>
        <div v-if="compareRows.length" class="sync-table-wrap">
          <table role="table" class="sync-compare-table sync-action-table">
            <thead role="rowgroup"><tr role="row"><th role="columnheader">同步任务</th><th role="columnheader">任务默认条件</th><th role="columnheader">校验状态</th><th role="columnheader">执行记录</th><th role="columnheader">定时计划</th><th role="columnheader">操作</th></tr></thead>
            <tbody role="rowgroup">
              <tr role="row" v-for="{ task, execution } in compareRows" :key="task.id">
                <td role="cell"><button class="sync-link sync-task-name" :aria-label="`查看 ${task.name} · ${taskDestination(task)} 的校验详情`" @click="openDetail(task.id, 'diff')">{{ task.name }}</button><small class="sync-task-target">目标：{{ taskDestination(task) }}</small><small>{{ engineLabel(task.engine) }} {{ task.source.address }} → {{ taskTargetLabel(task) }} {{ task.target.address }}</small></td>
                <td role="cell" data-mobile-label="任务默认条件">
                  {{ tableCount(task) }} 个映射对象
                  <div v-if="task.capture_mode === 'watermark' && !Object.values(task.compare_filters || {}).some(list => list.length)" class="sync-schedule-editor">
                    <select :value="comparePreset(task)" class="sync-filter-select" :aria-label="`${task.name} 下次校验的数据范围`" :disabled="!canManage || !!busy || !!comparePageError" @change="saveComparePreset(task, $event)">
                      <option value="default">{{ task.watermark?.snapshot_from ? '按全量范围（默认）' : '全部数据（默认）' }}</option><option value="1">最近 1 天</option><option value="7">最近 7 天</option><option value="30">最近 30 天</option><option value="custom">自定义</option>
                    </select>
                    <template v-if="comparePreset(task) === 'custom'">
                      <input type="datetime-local" step="1" :value="(task.compare_from || '').replace(' ', 'T')" :aria-label="`${task.name} 校验起始时间`" :disabled="!canManage || !!busy || !!comparePageError" @change="saveCompareRange(task, 'from', $event)" />
                      <input type="datetime-local" step="1" :value="(task.compare_to || '').replace(' ', 'T')" :aria-label="`${task.name} 校验截止时间`" :disabled="!canManage || !!busy || !!comparePageError" @change="saveCompareRange(task, 'to', $event)" />
                    </template>
                  </div>
                  <small v-if="task.capture_mode === 'watermark' && !Object.values(task.compare_filters || {}).some(list => list.length)">{{ compareRangeText(task) }}</small>
                  <small>{{ compareFilterSummary(task.compare_filters) }}</small>
                  <button class="sync-link" :disabled="!canManage || !!busy || !!comparePageError" @click="filterCandidate = task">编辑默认条件</button>
                </td>
                <td role="cell" data-mobile-label="校验状态">
                  <span class="sync-compare-state" :class="taskPipelineIncident(task) || taskObjectIncident(task) ? 'running' : compareClass(task.compare)">{{ taskCompareName(task) }}</span>
                  <small v-if="taskPipelineIncident(task)">恢复后重新核对一致性</small>
                  <small v-else-if="task.compare === 'different'">查看差异与修复选项</small>
                  <small v-else-if="task.compare === 'repaired'">修复已完成，等待复检</small>
                </td>
                <td role="cell" data-mobile-label="执行记录">
                  <template v-if="execution">
                    {{ execution.time ? `${execution.event}于 ${formatTime(execution.time)}` : '开始时间未记录' }}
                    <small>{{ execution.kind }}</small><small>{{ execution.objects }}</small><small>{{ execution.criteria }}</small>
                  </template>
                  <small v-else>暂无执行记录</small>
                </td>
                <td role="cell" data-mobile-label="定时计划">
                  <div class="sync-schedule-editor">
                    <select :value="task.compare_interval_minutes || 0" class="sync-filter-select" :aria-label="`${task.name} 数据校验定时计划`" :disabled="!canManage || !!busy || !!comparePageError" @change="saveCompareSchedule(task, $event)">
                      <option :value="0">仅手动</option><option :value="5">每 5 分钟</option><option :value="15">每 15 分钟</option><option :value="60">每小时</option><option :value="1440">每天</option>
                    </select>
                    <input v-if="task.compare_interval_minutes === 1440" type="time" :value="task.compare_daily_time || '02:00'" :aria-label="`${task.name} 每日校验时间`" :disabled="!canManage || !!busy || !!comparePageError" @change="saveCompareDailyTime(task, $event)" />
                  </div>
                  <small>{{ nextCompareAdvice(task) }}</small>
                </td>
                <td role="cell"><div class="sync-row-actions">
                  <button v-if="task.compare === 'running' || task.compare === 'repairing'" class="sync-link sync-live-link" @click="openDetail(task.id, 'diff')"><i />{{ task.compare === 'repairing' ? '查看修复进度' : '查看校验进度' }}</button>
                  <button v-else-if="task.compare === 'different' || task.compare?.startsWith('failed:')" class="sync-link" @click="openDetail(task.id, 'diff')">{{ task.compare === 'different' ? '查看差异' : '查看失败原因' }}</button>
                  <button v-else class="sync-link" :disabled="!canManage || !ordinaryTask(task) || !!busy || !!comparePageError || !task.objects.length || ['resetting','rekeying'].includes(task.state) || taskCannotCompare(task)" @click="compareTask(task, task.compare === 'repaired' || task.compare === 'changing')">{{ task.compare === 'repaired' ? '开始复检' : task.compare === 'changing' ? '重新校验' : '选择对象校验' }}</button>
                  <small v-if="taskCannotCompare(task)">离线校验组件不可用</small>
                </div></td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else-if="currentComparePage && !comparePageError && !currentComparePage.total" class="sync-empty" role="status">
          <FileDiff :size="29" aria-hidden="true" /><strong>{{ compareSearch.trim() ? '没有匹配的校验任务' : '暂无可校验的同步任务' }}</strong>
          <span v-if="!compareSearch.trim()">先创建同步任务，校验时会按任务中的表映射比对两端数据。</span>
          <button v-if="compareSearch.trim()" class="sync-link" @click="compareSearch = ''">清除搜索</button>
          <button v-else class="sync-link" @click="navigateToSection('tasks')">前往同步任务</button>
        </div>
        <nav v-if="comparePageTotal" class="sync-pagination sync-task-pagination" aria-label="校验任务分页">
          <span v-if="compareRows.length">共 {{ comparePageTotal }} 个任务 · 显示 {{ comparePageStart + 1 }}–{{ comparePageStart + compareRows.length }} 项</span>
          <span v-else>第 {{ comparePage }} 页</span>
          <div>
            <label>每页 <select v-model.number="comparePageSize" aria-label="每页校验任务数" class="sync-filter-select"><option :value="10">10 条</option><option :value="20">20 条</option><option :value="50">50 条</option></select></label>
            <button class="sync-button" :disabled="comparePage <= 1" @click="changeComparePage(comparePage - 1)">上一页</button>
            <label>第 <select :value="comparePage" aria-label="校验任务页码" class="sync-filter-select" @change="changeComparePage(Number(($event.target as HTMLSelectElement).value))"><option v-for="page in comparePageCount" :key="page" :value="page">{{ page }}</option></select> / {{ comparePageCount }} 页</label>
            <button class="sync-button" :disabled="comparePage >= comparePageCount" @click="changeComparePage(comparePage + 1)">下一页</button>
          </div>
        </nav>
      </div>
    </template>

    <template v-if="mode === 'monitor' && metricsTask">
      <div class="sync-card sync-history-card">
        <div class="sync-card-head">
          <div><strong>历史采样</strong><p class="sync-caption">{{ metricsTask ? `${metricsTask.name || metricsTask.id} · ` : '' }}趋势约每 30 秒记录一次；行数来自低频采样。</p></div>
          <button class="sync-link" :disabled="!metricsTask || historyLoading" @click="refreshMonitoring()">{{ historyLoading ? '加载中…' : '刷新历史与指标' }}</button>
        </div>
        <div class="sync-history-toolbar">
          <div class="sync-history-ranges" aria-label="历史时间范围"><button v-for="item in historyRanges" :key="item.value" type="button" :class="{ active: historyRange === item.value }" :aria-pressed="historyRange === item.value" @click="selectHistoryRange(item.value)">{{ item.label }}</button></div>
          <span v-if="metricHistory">已记录 {{ metricHistory.available_points.toLocaleString() }} 个点 · 展示 {{ metricHistory.points.length.toLocaleString() }} 个点 · 查询截至 {{ formatTime(metricHistory.to) }}</span>
        </div>
        <div v-if="historyError" class="sync-read-notice" role="status">
          <span>无法刷新历史指标：{{ publicMessage(historyError) }}<template v-if="metricHistory"> 以下保留当前任务和时间范围的上次查询结果。</template></span>
          <button class="sync-link" :disabled="historyLoading" @click="loadMetricHistory()">重试</button>
        </div>
        <p v-else-if="metricsTask && !metricHistory" class="sync-caption" role="status">正在读取{{ activeHistoryRangeLabel }}的历史记录…</p>
        <div v-if="latestRowHistoryPoint" class="sync-history-summary sync-history-counts">
          <article><small>已采样行数 · 源库 / {{ taskTargetLabel(metricsTask) }}</small><strong>{{ rowCount(latestRowHistoryPoint.source_rows) }} / {{ rowCount(latestRowHistoryPoint.target_rows) }}</strong></article>
          <article><small>已采样行数差</small><strong :class="latestRowHistoryPoint.difference_rows == null ? '' : latestRowHistoryPoint.difference_rows ? 'warn' : 'ok'">{{ rowCount(latestRowHistoryPoint.difference_rows) }}</strong></article>
          <article><small>历史记录时间</small><strong>{{ formatTime(latestRowHistoryPoint.collected_at) }}</strong></article>
        </div>
        <div v-else-if="metricHistory" class="sync-probe-pending"><strong>{{ metricHistory.points.length ? '该时段暂无行数采样' : '该时段暂无历史采样' }}</strong><span>实时状态仍可在上方查看。</span></div>
      </div>
      <div class="sync-card form-card sync-monitor-runtime"><div class="sync-card-head"><div><strong>进程与日志</strong><p class="sync-caption">最近采样的进程、保活和异常信息</p></div></div><div v-if="selectedTelemetry" class="sync-runtime-list"><div class="sync-runtime-row"><div><strong>{{ metricsTask?.name || selectedTelemetry.task_id }}</strong><small>{{ selectedTelemetry.engine.toUpperCase() }} · {{ pipelineStatusLabel(selectedTelemetry) || statusName(selectedTelemetry.state) }}</small></div><span :class="processStatusClass(selectedTelemetry)">{{ processSummary(selectedTelemetry) }}</span><span :class="selectedTelemetry.state === 'running' ? 'ok' : selectedTelemetry.auto_resume ? 'warn' : ''">{{ keepAliveSummary(selectedTelemetry) }}</span><button class="sync-link" :class="recordTotal(selectedTelemetry.log_errors) ? 'bad' : recordTotal(selectedTelemetry.log_warnings) ? 'warn' : 'ok'" @click="openDetail(selectedTelemetry.task_id, 'diagnostics')">日志记录：错误 {{ recordTotal(selectedTelemetry.log_errors) }} · 告警 {{ recordTotal(selectedTelemetry.log_warnings) }} →</button></div></div><div v-else class="sync-probe-pending"><strong>尚无任务遥测</strong><span>创建并启动同步任务后显示进程、检查点、吞吐和日志状态。</span></div></div>

      <MSSQLCaptureCard v-if="metricsTask?.engine === 'mssql'" :report="captureReport" :error="captureError" :loading="captureLoading" @refresh="loadCaptures" />
      <OracleSessionCard :key="`monitor-session-${metricsTask?.id}`" v-if="metricsTask?.engine === 'oracle' && metricsTask.source?.address" :report="oracleSessions" :error="oracleSessionsError" :loading="oracleSessionsLoading" :load-text="loadOracleSQLText" @refresh="loadOracleSessions" />
      <OracleSlowSQLCard :key="`monitor-sql-${metricsTask?.id}`" v-if="metricsTask?.engine === 'oracle' && metricsTask.source?.address" :report="oracleSlowSQL" :error="oracleSlowSQLError" :loading="oracleSlowSQLLoading" :load-text="loadOracleSQLText" @refresh="loadOracleSlowSQL" />
      <div v-if="metricHistory?.points.length" class="sync-card sync-history-card sync-primary-trends">
        <div class="sync-card-head"><div><strong>核心同步趋势</strong><p class="sync-caption">吞吐、事务延迟、恢复点、数据量和行数差</p></div><span class="sync-caption">{{ metricsTask?.name || metricHistory.task_id }} · {{ activeHistoryRangeLabel }} · 历史数据保留 {{ metricHistory.retention_days }} 天</span></div>
        <p class="sync-caption sync-checkpoint-note">事务应用延迟是从源事务提交到恢复点持久化的耗时，源库空闲时不会继续增长；恢复点距今表示最后一次持久化时间，可结合进程状态判断链路是否停滞。灰色背景与虚线表示人工暂停/停止期间，恢复点年龄增长属预期。行数来自低频、非同一事务时刻的采样，持续写入时的短暂差值不等同于校验差异。</p>
        <div class="sync-history-grid"><MetricHistoryChart :key="`throughput-${metricHistory.task_id}-${metricHistory.range}`" title="同步吞吐与延迟" :timestamps="historyTimestamps" :series="throughputHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="行/秒" secondary-unit="秒" :inactive-regions="pausedHistoryIntervals" /><MetricHistoryChart :key="`rows-${metricHistory.task_id}-${metricHistory.range}`" title="数据量与写入" :timestamps="historyTimestamps" :series="rowHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="行" secondary-unit="行/秒" />
          <MetricHistoryChart v-if="isNativeCDC && byteHistorySeries.length" :key="`bytes-${metricHistory.task_id}-${metricHistory.range}`" title="增量写入字节数（估算）" :timestamps="historyTimestamps" :series="byteHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="B" secondary-unit="B/s" :inactive-regions="pausedHistoryIntervals" />
        </div>
      </div>
      <details v-if="metricHistory?.points.length" class="sync-card sync-monitor-details">
        <summary>
          <span class="sync-monitor-details-label"><strong>资源与稳定性趋势</strong><small>CPU、内存、I/O、错误与自动恢复</small></span>
          <span class="sync-monitor-details-action"><span>展开查看</span><span>收起</span><ChevronRight :size="15" aria-hidden="true" /></span>
        </summary>
        <div class="sync-history-grid sync-secondary-trends"><MetricHistoryChart :key="`collector-memory-${metricHistory.task_id}-${metricHistory.range}`" title="采集器 RSS / Go 堆" :timestamps="historyTimestamps" :series="collectorMemorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="MiB" /><MetricHistoryChart :key="`collector-cpu-${metricHistory.task_id}-${metricHistory.range}`" title="采集器 CPU / GC CPU（100% 为一核）" :timestamps="historyTimestamps" :series="collectorCPUSeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="%" /><MetricHistoryChart :key="`resource-${metricHistory.task_id}-${metricHistory.range}`" title="源库与目标库 CPU / 内存" :timestamps="historyTimestamps" :series="resourceHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="%" /><MetricHistoryChart :key="`io-${metricHistory.task_id}-${metricHistory.range}`" title="源库与目标库 I/O" :timestamps="historyTimestamps" :series="ioHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="MiB/s" /><MetricHistoryChart :key="`reliability-${metricHistory.task_id}-${metricHistory.range}`" title="错误、告警与自动恢复" :timestamps="historyTimestamps" :series="reliabilityHistorySeries" :window-from="metricHistory.from" :window-to="metricHistory.to" unit="次 / 个" /></div>
      </details>
      <details class="sync-card sync-monitor-details">
        <summary>
          <span class="sync-monitor-details-label"><strong>采集与运行环境</strong><small>Oracle 探针、Prometheus 目标和当前负载</small></span>
          <span class="sync-monitor-details-action"><span>展开查看</span><span>收起</span><ChevronRight :size="15" aria-hidden="true" /></span>
        </summary>
        <div class="sync-monitor-detail-body">
          <section class="sync-monitor-detail-section"><div class="sync-card-head"><strong>Oracle 数据库探针</strong><button class="sync-link" @click="loadHostMetrics">刷新指标</button></div><p class="sync-caption">管理端直接查询 Oracle 动态性能视图，不需要在 Oracle 服务器安装采集器。</p><div v-if="oracleProbe" class="sync-probe"><div><span :class="oracleProbe.health === 'up' ? (oracleProbe.warning ? 'warn' : 'ok') : 'bad'">{{ oracleProbe.health === 'up' ? (oracleProbe.warning ? '● 部分指标可用' : '● 采集正常') : '● 采集异常' }}</span><strong>{{ oracleProbe.instance }}</strong></div><p v-if="oracleProbe.error" class="sync-caption">{{ publicMessage(oracleProbe.error) }}</p><p v-if="oracleProbe.warning" class="sync-caption warn">{{ publicMessage(oracleProbe.warning) }}</p><div v-if="oracleProbe.health === 'up'" class="sync-probe-values"><span>主机 CPU <b>{{ oracleProbe.cpu }}</b></span><span>主机内存 <b>{{ oracleProbe.memory }}</b></span><span>Oracle 数据库 I/O <b>{{ oracleProbe.io }}</b></span></div></div><div v-else class="sync-probe-pending"><strong>等待 Oracle 连接</strong><span>创建同步任务并保存源库账号后，管理端可用该连接读取指标。</span><button v-if="!tasks.length" class="sync-link" @click="openTaskCreation">配置 Oracle 源库 →</button></div></section>
          <section class="sync-monitor-detail-section"><div class="sync-card-head"><strong>任务关联负载</strong><button class="sync-link" @click="refreshDatabaseLoads">刷新指标</button></div><p class="sync-caption">{{ metricsTask ? `${sourceLoadLabel} ${metricsTask.source.address} → ${taskTargetLabel(metricsTask)} ${metricsTask.target.address}` : '创建任务后可同时查看源库和目标库。' }}</p><div v-if="sourceLoad || targetLoad" class="sync-resource-grid"><div><strong>{{ sourceLoadLabel }} 源库</strong><span>主机 CPU {{ sourceLoad?.cpu || '—' }} · 主机内存 {{ sourceLoad?.memory || '—' }}</span><small>{{ metricsTask?.engine === 'oracle' ? 'Oracle 数据库' : '主机磁盘' }} I/O {{ sourceLoad?.io || '—' }}</small></div><div><strong>{{ taskTargetLabel(metricsTask) }} 目标库</strong><span>主机 CPU {{ targetLoad?.cpu || '—' }} · 主机内存 {{ targetLoad?.memory || '—' }}</span><small>主机磁盘 I/O {{ targetLoad?.io || '—' }}</small></div></div><div v-else class="sync-probe-pending"><strong>暂无可用指标</strong><span>{{ metricsTask?.engine === 'oracle' ? '检查 Oracle 探针与 Prometheus 采集状态。' : '配置对应的 Prometheus 实例后显示主机负载。' }}</span></div></section>
          <section class="sync-monitor-detail-section sync-monitor-targets"><div class="sync-card-head"><strong>Prometheus 采集目标</strong><button class="sync-link" @click="loadMetricTargets">刷新状态</button></div><p class="sync-caption">{{ metricTargets?.status === 'healthy' ? 'Prometheus 抓取正常' : metricTargets?.status === 'degraded' ? '部分采集目标异常' : metricTargets?.status === 'disabled' ? '先配置 Prometheus 地址' : metricTargets?.status === 'empty' ? 'Prometheus 尚无采集目标' : metricTargets?.status === 'unavailable' ? 'Prometheus 不可用' : '正在读取采集状态' }} · 正常 {{ metricTargets?.up || 0 }} · 异常 {{ metricTargets?.down || 0 }}</p><p v-if="metricTargets?.error" class="sync-caption">{{ publicMessage(metricTargets.error) }}</p><div v-if="metricTargets?.targets?.length" class="sync-targets"><div v-for="target in metricTargets.targets" :key="`${target.job}:${target.instance}`" class="sync-target"><span :class="target.health === 'up' ? 'ok' : 'bad'">{{ target.health === 'up' ? '● 正常' : '● 异常' }}</span><strong>{{ target.job }}</strong><span>{{ target.instance }}</span><small>{{ target.last_error ? publicMessage(target.last_error) : (target.last_scrape ? `最近抓取 ${formatTime(target.last_scrape)}` : '等待首次抓取') }}</small></div></div></section>
        </div>
      </details>
    </template>

    <template v-if="mode === 'settings'">
      <div class="sync-settings-layout">
        <div v-if="!communityEdition && settingsTab === 'overview'" class="sync-card sync-license-card">
          <div class="sync-license-main">
            <span class="sync-license-icon" :class="licenseTone"><ShieldCheck :size="25" /></span>
            <div><small>产品授权</small><h2>{{ licenseStateLabel }}</h2><p>{{ license?.message || '正在读取本机授权状态…' }}</p></div>
          </div>
          <div class="sync-license-facts">
            <article><small>有效期至</small><strong class="sync-license-date">{{ license?.expiresAt ? formatTime(license.expiresAt) : '—' }}</strong><span v-if="license?.valid">剩余 {{ license.daysRemaining }} 天</span><span v-else>需更新授权</span></article>
            <article><small>授权同步链路</small><strong>{{ license?.managedPipelines ?? 0 }} / {{ license?.maxPipelines ?? 0 }}</strong><span>正式和隔离测试任务均计额度；暂停或停止仍占用，删除后释放</span></article>
            <article><small>授权对象</small><strong>{{ license?.customer || '试用授权' }}</strong><span>{{ license?.licenseId || '—' }}</span></article>
          </div>
          <div class="sync-license-action">
            <input ref="licenseInput" type="file" accept=".license,.lic,.json,application/json" hidden @change="importLicenseFile" />
            <button class="sync-button primary" :disabled="!canManage || busy !== ''" @click="selectLicenseFile"><FileUp :size="15" />{{ busy === 'license' ? '导入中…' : license?.source === 'imported' ? '更新授权文件' : '导入授权文件' }}</button>
            <span>到期不停止运行中的同步；仅限制新建、启动和修复。校验失败不会替换当前授权。</span>
          </div>
        </div>
        <div v-if="settingsTab === 'engine'" class="sync-card form-card sync-settings-primary">
          <div class="sync-card-head"><strong>Prometheus 连接</strong><button class="sync-link" :disabled="metricsConfigLoading || busy === 'metrics'" @click="loadMetricsConfig()">检测当前连接</button></div>
          <p class="sync-note" role="status"><strong>{{ metricsConfigReadFailed ? '上次读取的地址' : '当前生效地址' }}：</strong>{{ metricsConfig?.url || '—' }} · {{ metricsConnectionState }}</p>
          <p v-if="metricsConfig?.error && !metricsConfigReadFailed" class="sync-alert"><CircleAlert :size="15" />{{ publicMessage(metricsConfig.error) }}</p>
          <div class="sync-form"><label>新地址<input v-model="metricsURL" :disabled="!canManage || busy === 'metrics'" placeholder="http://prometheus-host:9090" @input="metricsCandidateError = ''" /></label><div class="sync-monitor-config"><span v-if="metricsDraftChanged" class="sync-caption">尚未保存</span><button class="sync-button primary" :disabled="!canManage || busy !== '' || metricsConfigLoading || !metricsDraftChanged" @click="saveMetricsConfig">{{ busy === 'metrics' ? '正在应用…' : metricsURL.trim() ? '检测并保存' : '停用 Prometheus' }}</button></div></div>
          <p v-if="metricsCandidateError" class="sync-alert" role="alert"><CircleAlert :size="15" />地址未保存，原配置继续使用。{{ publicMessage(metricsCandidateError) }}</p>
          <p class="sync-caption">新地址检测成功后立即生效；清空地址并停用后，将停止读取 Prometheus 指标。</p>
        </div>
        <div v-if="settingsTab === 'overview'" class="sync-card sync-runtime-info"><div class="sync-card-head"><strong>版本与服务时区</strong><button class="sync-link" @click="loadRuntimeInfo">重新读取</button></div><p v-if="runtimeError" class="sync-alert">{{ runtimeError }}</p><dl v-if="runtimeInfo">
            <div v-for="card in runtimeVersionCards" :key="card.label"><dt>{{ card.label }}</dt><dd>{{ card.value }}<small v-if="card.detail">{{ card.detail }}</small></dd></div>
            <div><dt>定时任务使用的时区</dt><dd>{{ runtimeInfo.timezone }} · UTC{{ runtimeInfo.utc_offset }}<small>服务时间 {{ formatServiceTime(runtimeInfo.server_time, runtimeInfo.timezone) }}。其余页面时间按当前设备时区显示</small></dd></div></dl><p v-else-if="!runtimeError" class="sync-caption">正在读取运行环境…</p></div>
        <div v-if="settingsTab === 'security' && loginSettings" class="sync-card form-card sync-settings-login">
          <div class="sync-card-head"><strong>登录安全</strong><span class="sync-caption">对所有登录生效</span></div>
          <div class="sync-login-setting">
            <div>
              <strong>登录验证码</strong>
              <small v-if="loginSettings.captchaForcedOff">服务以 -disable-captcha 或 DBNGINX_WEB_DISABLE_CAPTCHA 启动，已强制关闭；去掉后才能在此开启</small>
              <small v-else>{{ loginSettings.captchaEnabled ? '已开启：登录需输入图形验证码' : '已关闭：登录只需用户名和口令' }}<template v-if="loginSettings.updatedBy">；最近由 {{ loginSettings.updatedBy }} 于 {{ loginSettings.updatedAt }} 修改</template></small>
            </div>
            <button type="button" class="sync-switch" role="switch" :aria-checked="loginSettings.captchaEnabled && !loginSettings.captchaForcedOff" aria-label="登录验证码" :class="{ on: loginSettings.captchaEnabled && !loginSettings.captchaForcedOff }" :disabled="!canManage || captchaSwitching || loginSettings.captchaForcedOff" @click="switchCaptcha"><i /></button>
          </div>
        </div>
        <div v-if="settingsTab === 'security'" class="sync-card form-card sync-settings-account">
          <div class="sync-card-head"><strong>管理员口令</strong><span class="sync-caption">当前登录账号</span></div>
          <form class="sync-form sync-password-form" @submit.prevent="changeAdminPassword">
            <label>当前口令<input v-model="passwordForm.currentPassword" type="password" autocomplete="current-password" /></label>
            <label>新口令<input v-model="passwordForm.newPassword" type="password" autocomplete="new-password" placeholder="至少 10 位，包含大小写字母和数字" /></label>
            <label>确认新口令<input v-model="passwordForm.confirmPassword" type="password" autocomplete="new-password" /></label>
            <div class="sync-password-action"><span>平台使用单管理员模式，不提供角色和账号体系配置。</span><button class="sync-button primary" type="submit" :disabled="busy !== ''">{{ busy === 'password' ? '更新中…' : '更新口令' }}</button></div>
          </form>
        </div>
      </div>
    </template>

    <section v-if="mode === 'create'">
      <div ref="createRoot" class="sync-create-layout">
        <nav class="sync-stepper" aria-label="新建同步任务步骤">
          <button :class="{ active: createStep === 1, done: createStep > 1 }" :aria-current="createStep === 1 ? 'step' : undefined" @click="goCreateStep(1)"><span>01</span><strong>{{ sourceEngine.label }} 源库</strong></button>
          <button :class="{ active: createStep === 2, done: createStep > 2 }" :aria-current="createStep === 2 ? 'step' : undefined" @click="goCreateStep(2)"><span>02</span><strong>{{ availableTargetEngines.length > 1 ? targetEngineMeta.label + ' 目标库' : '目标数据库' }}</strong></button>
          <button :class="{ active: createStep === 3 }" :aria-current="createStep === 3 ? 'step' : undefined" @click="goCreateStep(3)"><span>03</span><strong>对象与确认</strong></button>
        </nav>

        <div v-if="createStep === 1" class="sync-card form-card">
          <div class="sync-step-heading"><div><small>步骤 1 / 3</small><h2 tabindex="-1">连接源数据库</h2><p>优先选择已保存连接；临时手填时补齐必填字段。</p></div><DatabaseZap :size="26" /></div>
          <div class="sync-engine-picker"><button v-for="engine in engineOptions" :key="engine" :class="{ active: form.engine === engine }" type="button" @click="setEngine(engine)"><strong>{{ engineMeta[engine].label }}</strong><small>{{ engineMeta[engine].note }}</small></button></div>
          <div v-if="supportsWatermark(form.engine) || communityEdition" class="sync-engine-picker sync-capture-picker" role="radiogroup" aria-label="采集方式">
            <button type="button" role="radio" :aria-checked="form.captureMode === 'log' && !form.incrementalOnly" :class="{ active: form.captureMode === 'log' && !form.incrementalOnly }" @click="setCaptureMode('log')">
              <strong>全量加增量同步</strong><small>全量初始化后继续同步增量，含删除</small>
            </button>
            <button type="button" role="radio" :aria-checked="form.incrementalOnly" :class="{ active: form.incrementalOnly }" @click="setCaptureMode('log', true)">
              <strong>仅增量同步</strong><small>保留已有数据，在选择对象后核实起点</small>
            </button>
            <button v-if="captureModeSupport('watermark') === true" type="button" role="radio" :aria-checked="form.captureMode === 'watermark'" :class="{ active: form.captureMode === 'watermark' }" @click="setCaptureMode('watermark')">
              <strong>水位轮询</strong><small>仅需查询权限：全量后继续按水位轮询增量</small>
            </button>
            <button v-if="captureModeSupport('hybrid') === true" type="button" role="radio" :aria-checked="form.captureMode === 'hybrid'" :class="{ active: form.captureMode === 'hybrid' }" @click="setCaptureMode('hybrid')">
              <strong>融合采集</strong><small>{{ form.engine === 'oracle' ? '固定 SCN 全量期间缓存增量，全量落盘后按序回放；备库无需连接主库' : '水位负责全量，达到边界后自动切换日志 CDC 增量' }}</small>
            </button>
            <button v-if="captureModeSupport('snapshot') === true" type="button" role="radio" :aria-checked="form.captureMode === 'snapshot'" :class="{ active: form.captureMode === 'snapshot' }" @click="setCaptureMode('snapshot')">
              <strong>全量同步</strong><small>仅执行一次全量；只需所选对象查询权限，checkpoint 持久化后完成</small>
            </button>
          </div>
          <p v-if="captureModeSupport(form.captureMode) === undefined" class="sync-note" role="status">
            暂未确认引擎是否支持所选采集方式。<button type="button" class="sync-link" :disabled="capabilitiesLoading" @click="loadCapabilities">重新检测</button>
          </p>

          <p v-if="isHybrid" class="sync-note"><strong>融合采集先确认所选表可以直接读取，再检查日志 CDC 权限。</strong> Oracle、SQL Server、MySQL、PostgreSQL 的增量条件不满足时自动降级为仅全量；对象本身不可读时才阻止启动。</p>
          <p v-if="form.sourceDataSourceID" class="sync-connection-banner" role="status"><strong>已使用保存连接：{{ dataSources.find(item => item.id === form.sourceDataSourceID)?.name }}</strong><span>{{ form.sourcePassword ? '密码已为本任务单独填写。' : '账号、地址和密码均已带入；密码框留空即可继续。' }}</span></p><div class="sync-form">
            <label>任务名称<input v-model="form.name" data-field="name" :aria-invalid="!!sourceFieldErrors.name" :aria-describedby="sourceFieldErrors.name ? 'error-name' : undefined" placeholder="例如：订单库同步" /><small v-if="sourceFieldErrors.name" id="error-name" class="sync-field-error" role="alert">{{ sourceFieldErrors.name }}</small></label>

            <label>使用已保存的 {{ sourceEngine.label }} 连接<select aria-label="已保存的源库连接" v-model="form.sourceDataSourceID" @change="applySourceDataSource"><option value="">临时手填连接</option><option v-for="item in availableSourceDataSources" :key="item.id" :value="item.id">{{ item.name }} · {{ item.endpoint.address }}</option></select><small>选择连接后自动带入账号和地址；修改下方字段只影响本任务。</small></label>
            <label>{{ sourceEngine.label }} 地址<input v-model="form.sourceAddress" data-field="sourceAddress" :aria-invalid="!!sourceFieldErrors.sourceAddress" :aria-describedby="sourceFieldErrors.sourceAddress ? 'error-sourceAddress' : undefined" :placeholder="sourceEngine.address" /><small v-if="sourceFieldErrors.sourceAddress" id="error-sourceAddress" class="sync-field-error" role="alert">{{ sourceFieldErrors.sourceAddress }}</small></label>
            <label v-if="isOracle">CDB Root / 非 CDB Service<input v-model="form.sourceService" data-field="sourceService" :aria-invalid="!!sourceFieldErrors.sourceService" :aria-describedby="sourceFieldErrors.sourceService ? 'error-sourceService' : undefined" placeholder="ORCLCDB" /><small v-if="sourceFieldErrors.sourceService" id="error-sourceService" class="sync-field-error" role="alert">{{ sourceFieldErrors.sourceService }}</small></label>
            <label v-else>{{ sourceEngine.database }}<input v-model="form.sourceDatabase" data-field="sourceDatabase" :aria-invalid="!!sourceFieldErrors.sourceDatabase" :aria-describedby="sourceFieldErrors.sourceDatabase ? 'error-sourceDatabase' : undefined" :placeholder="form.engine === 'postgres' ? 'appdb' : form.engine === 'mssql' ? 'BusinessDB' : '留空可浏览所有业务 Schema'" /><small v-if="sourceFieldErrors.sourceDatabase" id="error-sourceDatabase" class="sync-field-error" role="alert">{{ sourceFieldErrors.sourceDatabase }}</small></label>
            <label>源库用户<input v-model="form.sourceUser" data-field="sourceUser" :aria-invalid="!!sourceFieldErrors.sourceUser" :aria-describedby="sourceFieldErrors.sourceUser ? 'error-sourceUser' : undefined" placeholder="ticdc" /><small v-if="sourceFieldErrors.sourceUser" id="error-sourceUser" class="sync-field-error" role="alert">{{ sourceFieldErrors.sourceUser }}</small></label>
            <label>源库密码<input v-model="form.sourcePassword" data-field="sourcePassword" :aria-invalid="!!sourceFieldErrors.sourcePassword" :aria-describedby="sourceFieldErrors.sourcePassword ? 'error-sourcePassword' : undefined" type="password" autocomplete="new-password" :placeholder="form.sourceDataSourceID ? '留空使用数据源密码；填写则仅覆盖本任务' : '必填'" /><small v-if="form.sourceDataSourceID && !form.sourcePassword" class="sync-saved-password">已使用保存的密码，无需再次输入。</small><small v-if="sourceFieldErrors.sourcePassword" id="error-sourcePassword" class="sync-field-error" role="alert">{{ sourceFieldErrors.sourcePassword }}</small></label>
            <label v-if="isOracle">PDB（可选）<input v-model="form.sourcePDB" list="oracle-pdb-options" placeholder="ORCLPDB1" /><datalist id="oracle-pdb-options"><option v-for="pdb in pdbs" :key="pdb.name" :value="pdb.name">{{ pdb.open_mode }}</option></datalist></label>
          </div>

          <div v-if="!form.incrementalOnly && form.engine === 'mysql' && form.captureMode === 'log'" class="sync-form">
            <label>主备实例 UUID（可选）<input v-model="form.mysqlFailoverUUIDs" autocomplete="off" />
              <small>启用 GTID 主备续跑时填写主备实例的 server_uuid，以逗号分隔，源库地址使用主库入口。</small>
            </label>
          </div>
          <div v-if="formNativeTiDB" class="sync-form"><label>原生 TiCDC 服务地址<input v-model="form.tidbCDCAddress" data-field="tidbCDCAddress" placeholder="http://ticdc-host:8300" /><small>任务时区须与服务 --tz 一致；暂停任务会同时暂停此服务中的 changefeed。</small></label><label>同步时区<input v-model="form.tidbTimeZone" :disabled="form.incrementalOnly" data-field="tidbTimeZone" list="sync-native-timezones" :aria-invalid="!!sourceFieldErrors.tidbTimeZone" :aria-describedby="sourceFieldErrors.tidbTimeZone ? 'error-tidbTimeZone' : undefined" placeholder="Asia/Shanghai 或 UTC" /><small v-if="sourceFieldErrors.tidbTimeZone" id="error-tidbTimeZone" class="sync-field-error" role="alert">{{ sourceFieldErrors.tidbTimeZone }}</small><small v-if="form.incrementalOnly">仅增量模式下，原生 TiCDC 服务必须使用 UTC。</small><small v-else>全量复制、原生增量和数据校验统一使用此时区；已有 Asia/Shanghai 服务请选择 Asia/Shanghai。</small></label><datalist id="sync-native-timezones"><option value="Asia/Shanghai" /><option value="UTC" /></datalist></div><p v-if="form.engine === 'tidb' && !form.incrementalOnly" class="sync-note">平台从源库 CLUSTER_INFO 自动发现 PD。全量和后续增量均使用任务中的目标 Schema 和表名。首次装载要求目标表为空。原生增量计数未接入，页面不会推算写入行数。</p>
          <div v-if="isOracle" class="sync-inline-actions"><button class="sync-button" :disabled="!canManage || busy !== ''" @click="discoverPDBs">{{ busy === 'pdbs' ? '读取中…' : '读取 PDB 列表' }}</button><span>若无法读取，可直接填写 PDB 名称。</span></div>
          <details class="sync-advanced"><summary>高级选项</summary><div class="sync-form"><label>任务 ID<input v-model="form.id" /></label><label v-if="isOracle">PDB Service<input v-model="form.sourcePDBService" placeholder="默认自动推导" /></label><label v-if="form.engine === 'tidb'">源库 PD 地址（仅兜底）<input v-model="form.tidbPDAddress" data-field="tidbPDAddress" placeholder="通常留空；多个地址用英文逗号分隔" /><small>默认从源库 CLUSTER_INFO 自动获取。仅当登记的是容器、K8s 或 NAT 内部地址且平台无法访问时填写；填写后仍核对集群身份。</small></label><label>主机 Prometheus 实例<input v-model="form.sourceInstance" placeholder="source-host:9100" /></label></div><p v-if="isOracle" class="sync-caption">保存源库连接后，管理端使用数据库视图读取 Oracle 负载，无需安装主机采集器。</p><p v-else class="sync-caption">主机指标通过已配置的 Prometheus 采集；数据库连接只用于目录、预检和同步。</p></details>

          <div class="sync-step-footer"><button class="sync-button primary" @click="goCreateStep(2)">下一步：目标数据库 →</button></div>
        </div>

        <div v-else-if="createStep === 2" class="sync-card form-card">
          <div class="sync-step-heading"><div><small>步骤 2 / 3</small><h2 tabindex="-1">连接目标数据库</h2><p>选择写入数据的目标库和连接。</p></div><HardDrive :size="26" /></div>
          <div class="sync-engine-picker" role="group" aria-label="目标数据库类型">
            <button v-for="engine in availableTargetEngines" :key="engine" type="button" :aria-pressed="form.targetEngine === engine" :class="{ active: form.targetEngine === engine }" @click="setTargetEngine(engine)"><strong>{{ engineMeta[engine].label }}</strong></button>
          </div>
          <div v-if="fastTargetSelection" class="sync-connection-banner">
            <strong>源库已选：{{ dataSources.find(item => item.id === form.sourceDataSourceID)?.name }}</strong>
            <span>{{ sourceEngine.label }} · {{ form.sourceAddress }}</span>
            <button type="button" class="sync-link" @click="goCreateStep(1)">修改源库与采集方式</button>
          </div>
          <p v-if="form.targetDataSourceID && !fastTargetSelection" class="sync-connection-banner" role="status"><strong>已使用保存连接：{{ dataSources.find(item => item.id === form.targetDataSourceID)?.name }}</strong><span>{{ form.targetPassword ? '此任务将使用当前输入的密码。' : '留空密码则沿用保存的凭据。' }}</span></p>
          <div class="sync-form">
            <template v-if="fastTargetSelection && availableTargetDataSources.length">
              <label>已保存的目标库连接<select aria-label="已保存的目标库连接" v-model="form.targetDataSourceID" @change="applyTargetDataSource"><option value="">选择 {{ targetEngineMeta.label }} 连接</option><option v-for="item in availableTargetDataSources" :key="item.id" :value="item.id">{{ item.name }} · {{ item.endpoint.address }}</option></select></label>
              <button type="button" class="sync-link sync-manual-target" :aria-expanded="manualTargetEntry" @click="manualTargetEntry = !manualTargetEntry">{{ manualTargetEntry ? '收起目标连接参数' : '手动填写或调整连接' }}</button>
            </template>
            <template v-if="!fastTargetSelection || manualTargetEntry || !availableTargetDataSources.length">
              <label v-if="!fastTargetSelection">使用已保存的目标库连接<select aria-label="已保存的目标库连接" v-model="form.targetDataSourceID" @change="applyTargetDataSource"><option value="">临时手填连接</option><option v-for="item in availableTargetDataSources" :key="item.id" :value="item.id">{{ item.name }} · {{ item.endpoint.address }}</option></select><small>选择连接后自动带入账号和地址；修改下方字段只影响本任务。</small></label>
              <label>{{ targetEngineMeta.label }} 地址<input v-model="form.targetAddress" data-field="targetAddress" :aria-invalid="!!targetFieldErrors.targetAddress" :aria-describedby="targetFieldErrors.targetAddress ? 'error-targetAddress' : undefined" :placeholder="targetEngineMeta.address" /><small v-if="targetFieldErrors.targetAddress" id="error-targetAddress" class="sync-field-error" role="alert">{{ targetFieldErrors.targetAddress }}</small></label>
              <label v-if="form.targetEngine === 'oracle'">目标 PDB / 非 CDB Service<input v-model="form.targetService" data-field="targetService" :aria-invalid="!!targetFieldErrors.targetService" :aria-describedby="targetFieldErrors.targetService ? 'error-targetService' : undefined" placeholder="例如 FREEPDB1" /><small v-if="targetFieldErrors.targetService" id="error-targetService" class="sync-field-error" role="alert">{{ targetFieldErrors.targetService }}</small></label>
              <label v-if="form.targetEngine === 'postgres' || form.targetEngine === 'mssql'">目标数据库名<input v-model="form.targetDatabase" data-field="targetDatabase" :aria-invalid="!!targetFieldErrors.targetDatabase" :aria-describedby="targetFieldErrors.targetDatabase ? 'error-targetDatabase' : undefined" placeholder="例如 app" /><small v-if="targetFieldErrors.targetDatabase" id="error-targetDatabase" class="sync-field-error" role="alert">{{ targetFieldErrors.targetDatabase }}</small></label>
              <label>目标库用户<input v-model="form.targetUser" data-field="targetUser" :aria-invalid="!!targetFieldErrors.targetUser" :aria-describedby="targetFieldErrors.targetUser ? 'error-targetUser' : undefined" placeholder="sync_user" /><small v-if="targetFieldErrors.targetUser" id="error-targetUser" class="sync-field-error" role="alert">{{ targetFieldErrors.targetUser }}</small></label>
              <label>目标库密码<input v-model="form.targetPassword" data-field="targetPassword" :aria-invalid="!!targetFieldErrors.targetPassword" :aria-describedby="targetFieldErrors.targetPassword ? 'error-targetPassword' : undefined" type="password" autocomplete="new-password" :placeholder="form.targetDataSourceID ? '留空使用数据源密码；填写则仅覆盖本任务' : '可留空'" /><small v-if="form.targetDataSourceID && !form.targetPassword" class="sync-saved-password">已使用保存的密码，无需再次输入。</small><small v-if="targetFieldErrors.targetPassword" id="error-targetPassword" class="sync-field-error" role="alert">{{ targetFieldErrors.targetPassword }}</small></label>
            </template>
            <label>目标 Schema<input :value="form.targetSchema" @input="changeTargetSchema" data-field="targetSchema" :aria-invalid="!!targetFieldErrors.targetSchema" :aria-describedby="targetFieldErrors.targetSchema ? 'error-targetSchema' : undefined" :placeholder="formNativeTiDB ? '留空沿用源 Schema' : targetSchemaPlaceholder" /><small v-if="form.engine === 'tidb'">{{ form.targetTableMode === 'existing' ? '请按对象映射预建兼容的目标表。' : '目标使用任务中的 Schema 和表名映射。' }}</small><small v-if="targetFieldErrors.targetSchema" id="error-targetSchema" class="sync-field-error" role="alert">{{ targetFieldErrors.targetSchema }}</small></label>
          </div>
          <div v-if="form.incrementalOnly" class="sync-note">仅增量任务保留已有数据，不建表、不清空目标。请确认目标基线与起点一致。</div>
          <div v-else class="sync-note">{{ form.captureMode === 'snapshot' ? '仅复制一次全量数据。' : '首次全量复制完成后接续增量。' }} 再次启动沿用恢复点。</div>
          <p v-if="nativeCrossTarget && !form.incrementalOnly" class="sync-note">首次全量需使用兼容的空目标表。任务和原生 TiCDC 服务均须使用 UTC。</p>
          <section class="sync-target-table-setup">
            <div class="sync-card-head"><div><strong>目标表准备方式</strong><small>选择首次启动时如何准备目标表</small></div></div>
            <div class="sync-target-table-options">
              <label v-if="!form.incrementalOnly" :class="{ active: form.targetTableMode === 'auto' }"><input v-model="form.targetTableMode" type="radio" value="auto" /><strong>TiCDC 自动建表</strong><span>推荐</span><small>按任务中的表名和字段映射创建缺少的目标表。</small></label>
              <label :class="{ active: form.targetTableMode === 'existing' }"><input v-model="form.targetTableMode" type="radio" value="existing" /><strong>使用已有表</strong><span>DBA 管理</span><small>启动前校验已有目标表及映射字段。</small></label>
              <template v-if="!form.incrementalOnly"><label :class="{ active: form.targetTableMode === 'managed' }"><input v-model="form.targetTableMode" type="radio" value="managed" /><strong>系统执行建表 SQL</strong><span>预置 DDL</span><small>首次启动或重新全量时执行保存的 SQL。请在 SQL 中包含所有映射目标表。</small></label></template>
            </div>
            <p v-if="!(formNativeTiDB && form.targetEngine === 'tidb') && form.targetTableMode === 'auto' && !form.targetTableDDL.trim()" class="sync-caption">
              如果目标库无法保留列默认值，启动预检会列出受影响的列并暂停建表。可在任务配置中调整字段映射或填写建表 SQL。
            </p>
            <label v-if="form.targetTableMode !== 'existing'" class="sync-ddl-editor">预置目标库建表 SQL<textarea v-model="form.targetTableDDL" spellcheck="false" placeholder="使用目标库方言，填写包含目标 Schema 和表名的 CREATE 语句。" /><small>自动建表可留空。填写 SQL 后按所填语句准备目标表，目标列和主键须与映射匹配。</small></label>
          </section>
          <component v-if="!form.incrementalOnly" :is="fastTargetSelection ? 'details' : 'div'" :class="{ 'sync-advanced': fastTargetSelection }">
            <summary v-if="fastTargetSelection">速度与恢复选项</summary>
          <div class="sync-recovery-form">
            <div><header><small>全量复制</small><strong>全量同步速度</strong></header><select v-model="form.snapshotSpeed" :disabled="recoveryCapability?.snapshot_speed_ready === false"><option value="low">低速（生产推荐）</option><option value="medium">中速（默认）</option><option value="high">高速（维护窗口）</option></select><small class="sync-setting-help">{{ snapshotSpeedDescription(form.snapshotSpeed) }}</small></div>
            <div><header><small>全量复制</small><strong>并行读取数</strong></header><select v-model.number="form.snapshotConcurrency"><option :value="1">1 路（默认，逐个对象）</option><option v-for="n in [2, 4, 8]" :key="n" :value="n" :disabled="!createParallelReady">{{ n }} 路</option></select><small class="sync-setting-help">全量阶段最多同时使用这么多路读取源表。调高路数会增加源库的并发读取压力。</small><small v-if="!createParallelReady" class="sync-setting-help">当前引擎仅支持 1 路。</small></div>

            <div v-if="createSliceRowsActive"><header><small>全量复制</small><strong>每页行数</strong></header><input v-model.number="form.snapshotSliceRows" type="number" min="0" :max="maxSnapshotSliceRows" step="100" placeholder="默认 1000" aria-label="全量每页行数" /><small class="sync-setting-help">{{ sliceRowsHelp }}</small></div>
            <div v-if="form.targetEngine === 'tidb' && form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')" class="sync-recovery-option"><header><small>逐对象错误处理</small><strong>初始化失败隔离</strong></header><select v-model="form.objectFailurePolicy"><option value="stop">停止整个任务（兼容旧版本）</option><option value="isolate" :disabled="recoveryCapability?.object_isolation_ready !== true">隔离失败对象，继续同步其余对象</option></select><small>需要支持对象隔离的新引擎。失败对象保留原因，可修复后单独重试；已有检查点的旧任务请克隆。当前支持 Oracle 普通表。选择系统执行建表 SQL 时，整批 SQL 执行成功后才逐表检查。</small><small v-if="recoveryCapability?.object_isolation_ready !== true">当前引擎尚未通过对象隔离能力探测。</small></div><div v-if="form.engine !== 'tidb' || !formSnapshot"><header><small>运行故障</small><strong>同步服务自动恢复</strong></header><select v-model.number="form.errorStuckMinutes" :disabled="!formNativeTiDB && recoveryCapability?.internal_retry_ready === false"><option :value="0">持续重试（推荐）</option><option :value="30">连续 30 分钟无进展后退出</option><option :value="60">连续 60 分钟无进展后退出</option></select><small class="sync-setting-help">短时断连自动重试；进程退出后由后台保活恢复。</small></div>
            <div v-if="form.targetEngine === 'tidb' && form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')"><header><small>增量阶段</small><strong>自动自愈</strong></header><select v-model="form.selfHealMode" :disabled="recoveryCapability?.self_heal_mode_ready !== true" aria-label="自动自愈模式"><option value="off">关闭（默认）</option><option value="auto">按条件自动执行</option><option v-if="form.selfHealMode === 'legacy'" value="legacy">沿用旧任务策略</option></select><template v-if="form.selfHealMode === 'auto'"><small>定期差异校验</small><select v-model.number="form.selfHealIntervalMinutes" :disabled="recoveryCapability?.self_heal_ready === false"><option :value="0">关闭定期校验（保留延迟触发）</option><option :value="30">每 30 分钟校验</option></select></template><small class="sync-setting-help">增量阶段按条件执行 SCN 指纹补差，仅写入新增、删除和更新；全部落库后推进检查点并恢复增量。全量期间不触发，补差失败保留检查点，不自动清表重建。适用于有稳定键的 Oracle 表和 TiDB／MySQL 目标。</small><small v-if="recoveryCapability?.self_heal_mode_ready !== true">需更新 TiCDC 后才能控制自愈开关。</small></div><div v-if="form.targetEngine === 'tidb' && form.engine !== 'tidb' && (!isWatermark || isHybrid)"><header><small>结构变化</small><strong>结构恢复策略</strong></header><select v-model="form.schemaRecovery" :disabled="recoveryCapability?.schema_recovery_ready === false"><option value="off">停止并等待人工确认</option><option value="follow">自动重新全量并接续增量</option></select><small v-if="form.schemaRecovery === 'off'" class="sync-setting-help">发现表结构变化时停止，避免未经确认覆盖目标表。</small><template v-else><small>TiDB 目标表处理</small><select v-if="form.targetTableMode !== 'existing'" v-model="form.schemaRecoveryTarget"><option value="archive">重命名原表并新建（推荐）</option><option value="overwrite">直接覆盖原表（不保留）</option></select><small v-else class="sync-setting-help">使用已有表：清空目标表数据、保留表结构后重新全量；源结构与目标表不再匹配时停止，等待人工调整表结构。</small><small v-if="isHybrid" class="sync-setting-help">水位同步阶段不跟随结构变化；日志接管后发现结构变化时自动重新全量。</small><small>持续失败兜底</small><select v-model.number="form.schemaRecoveryFallbackMinutes" :disabled="recoveryCapability?.schema_recovery_fallback_ready === false"><option :value="0">关闭</option><option :value="10">同一位置持续失败 10 分钟后重新全量</option><option :value="30">同一位置持续失败 30 分钟后重新全量</option><option :value="60">同一位置持续失败 60 分钟后重新全量</option></select><small class="sync-setting-help">增量在同一检查点反复失败且重新全量可越过时（源端无法解码的变更、日志缺失、快照不可读），按上述目标表处理方式重建并接续增量，24 小时内最多一次。</small><template v-if="form.selfHealMode !== 'auto'"><small>数据漂移自愈</small><select v-model.number="form.selfHealIntervalMinutes" :disabled="form.selfHealMode === 'off' || recoveryCapability?.self_heal_ready === false"><option :value="0">关闭</option><option :value="30">开启（推荐，每 30 分钟比对）</option></select><small class="sync-setting-help">旧任务策略：确认数据漂移后按结构恢复策略处理。新任务建议选择 SCN 指纹补差自愈。</small></template></template></div>
          </div>
          <div v-if="form.targetEngine === 'tidb' && form.engine === 'mssql' && (form.captureMode === 'log' || form.captureMode === 'hybrid')" class="sync-recovery-form"><div><header><small>SQL Server 表同步</small><strong>加列处理</strong></header><select v-model="form.mssqlAddedColumns" :disabled="recoveryCapability?.mssql_added_columns_ready === false"><option value="follow">自动跟随加列（默认）</option><option value="stop" :disabled="form.schemaRecovery === 'follow'">加列时停止，人工处理</option></select><small class="sync-setting-help">自动跟随时由平台统一回收无人使用的旧 CDC 捕获实例。人工停止需关闭结构自动恢复。</small></div></div>
          </component>
          <p v-if="form.schemaRecovery === 'follow'" class="sync-caption">{{ form.schemaRecoveryTarget === 'archive' ? '目标表会重命名为 _old_ 后缀后重建，请预留归档与新快照空间。' : '目标表会被直接删除并重建，不保留旧表；适合已确认无需回退的场景。' }} 任务内对象须使用同一个专用 TiDB Schema。</p>
          <p v-if="recoveryCapability?.errors?.length" class="sync-caption bad">{{ publicMessage(recoveryCapability.errors.join('；')) }}</p>
          <details class="sync-advanced"><summary>高级选项</summary><fieldset class="sync-parameter-group"><legend>校验与监控</legend><div class="sync-form"><label v-if="form.targetEngine === 'tidb'">TiDB Prometheus 实例<input v-model="form.targetInstance" placeholder="tidb-host:9100" /></label><label>定时数据校验<select v-model.number="form.compareInterval"><option :value="0">关闭，手动校验</option><option :value="5">每 5 分钟</option><option :value="15">每 15 分钟</option><option :value="60">每小时</option><option :value="1440">每天固定时间</option></select></label><label v-if="form.compareInterval === 1440">每天执行时间<input v-model="form.compareDailyTime" type="time" /><small>按管理服务所在操作系统时区执行</small></label></div></fieldset><fieldset class="sync-parameter-group" v-if="form.engine === 'oracle'"><legend>源库读取与采集</legend><div class="sync-form"><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">日志采集读取等待（分钟）<input v-model.number="form.oracleReadTimeoutMinutes" type="number" min="1" max="120" step="1" :disabled="recoveryCapability?.oracle_read_timeout_ready === false" /><small>默认 6 分钟，范围 1-120；用于增量日志采集，包括融合模式接管后的日志读取。</small></label><label><span>常规预检预算（分钟）</span><input v-model.number="form.preflightTimeoutMinutes" type="number" min="1" max="120" step="1" /><small>默认 10 分钟，用于权限与对象目录检查；启动准备单独使用同样预算。</small></label><label v-if="form.engine === 'oracle'">全量/校验读取等待（分钟）<input v-model.number="form.oracleQueryTimeoutMinutes" type="number" min="1" max="120" step="1" :disabled="recoveryCapability?.oracle_query_timeout_ready === false" /><small>默认 30 分钟；包含全量和校验的单次网络读取等待。复杂查询首次返回行可能很慢；调大可避免超时重试，不会使查询变快。</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">增量采集占空比<input v-model.number="form.logminerDuty" type="number" min="0.001" max="1" step="0.001" /><small>默认 0.1；追平后按源库采集耗时控制频率，1 表示每轮采集</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">采集最长等待（秒）<input v-model.number="form.logminerMaxDelaySeconds" type="number" min="0.1" max="3600" step="0.1" /><small>默认 5 秒；限制相邻采集窗口之间的最长等待</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">日志安全等待 lag（秒）<input v-model.number="form.logminerLagSeconds" type="number" min="0.1" max="3600" step="0.1" /><small>默认 5 秒，建议不低于 5 秒；连续挖掘若遇到晚于 lag 写入的日志会停止并提示调大此值</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">Oracle 按 SCN 读取（闪回）<select v-model="form.oracleFlashback"><option value="auto">自动（auto，默认）</option><option value="on">强制开启（on）</option><option value="off">关闭（off，读当前值）</option></select><small v-if="form.oracleFlashback === 'off'">读当前值，可减少备库闪回等待；追平前可能出现中间状态，全量中断需重拷。融合采集在日志接管后生效。</small><small v-else>自动模式在有权限时按 SCN 读取；强制开启时必须支持闪回。融合采集在日志接管后生效。</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">连续挖掘（10g–18c 单实例）<select v-model="form.logminerContinuous"><option :value="true">开启（默认）</option><option :value="false">关闭</option></select><small>追平后持续读取日志；19c 及以上和 RAC 自动使用窗口模式</small></label><label v-if="form.engine === 'oracle' && (form.captureMode === 'log' || form.captureMode === 'hybrid')">未提交事务落盘<select v-model="form.logminerTxnState"><option :value="false">关闭（默认）</option><option :value="true">开启</option></select><small>开启后采集进程把未提交事务与采集位点写入任务目录，重启从接近下游确认的位置续读，长事务不再钉住重启位点；带 LOB 列的事务仍从事务起点重读。需引擎支持 --logminer-txn-state-dir。融合采集在日志接管后生效。</small></label></div></fieldset><fieldset v-if="isWatermark" class="sync-parameter-group"><legend>水位轮询</legend><div class="sync-form"><label>轮询间隔（秒）<input v-model.number="form.wmPollSeconds" type="number" min="1" max="3600" step="1" /><small>默认 2 秒；有变化的表多久探测一次水位列最大值（只读索引一端）</small></label><label>空闲最长间隔（秒）<input v-model.number="form.wmMaxPollSeconds" type="number" min="1" max="3600" step="1" /><small>默认 2 秒（不退避）；所有表每轮合并成一次探测，代价很小。调大可让空闲表逐次加倍退避，但会增加冷表延迟</small></label><label>安全回退（秒）<input v-model.number="form.wmSafetyLagSeconds" type="number" min="0" max="3600" step="1" /><small>默认 1 秒；容忍时钟误差，回退区间只重读主键和水位，不重复写入</small></label><label>未提交事务最长等待（分钟）<input v-model.number="form.wmOpenTxnMaxWaitMinutes" type="number" min="0" max="1440" step="1" /><small>默认 10 分钟；窗口停在最早未提交事务之前，超时的事务不再等待，避免遗忘的会话卡住同步；0 表示一直等待</small></label><label>小表行数上限<input v-model.number="form.wmFullCompareMaxRows" type="number" min="0" step="1000" /><small>默认 20000；不超过此行数的表检测删除，无水位列的小表整表比对</small></label><label>小表整读间隔（秒）<input v-model.number="form.wmWholeReadSeconds" type="number" min="0" max="86400" step="1" /><small>默认 60 秒；有水位列的小表只读主键找删除；0 表示只在全量时读取</small></label><label>全量校验周期（小时）<input v-model.number="form.wmFullCompareHours" type="number" min="0" max="744" step="1" /><small>默认 168（每周）；每次定时校验先做快速校验（主键在库内分段求和找删除和缺行，整行比对上次校验后水位变化的行和无水位列的小表），再整行比对每张表的下一段，本周期内滚动覆盖全表，没有一次性读整表的高峰；0 表示每次都全量</small></label><label>全量数据范围<select v-model="form.wmSnapshotPreset" class="sync-filter-select"><option value="all">全部历史（默认）</option><option value="year">今年以来</option><option value="30">最近 30 天</option><option value="90">最近 90 天</option><option value="365">最近一年</option><option value="custom">自定义起止时间</option></select><small>{{ form.wmSnapshotPreset === 'all' ? '首次全量复制全部数据' : form.wmSnapshotPreset === 'custom' ? `首次全量：[${form.wmSnapshotFrom.replace('T', ' ') || '最早'}, ${form.wmSnapshotTo.replace('T', ' ') || '全量开始时'}]（含两端），后续增量：(${form.wmSnapshotTo.replace('T', ' ') || '全量开始时'}, 最新]` : `首次全量：[${snapshotPresetFrom()}, 全量开始时]，后续增量：(全量开始时, 最新]；校验默认 [${snapshotPresetFrom()}, 最新]` }}。按水位列自己的时钟；没有时间水位列的表仍全量复制</small></label><template v-if="form.wmSnapshotPreset === 'custom'"><label>全量开始时间<input v-model="form.wmSnapshotFrom" type="datetime-local" step="1" /><small>留空表示最早</small></label><label>全量截止时间<input v-model="form.wmSnapshotTo" type="datetime-local" step="1" /><small>留空或晚于当前则到当前；截止之后的数据由第一轮增量补齐</small></label></template><label>全量校验库内指纹<select v-model="form.wmFingerprint" class="sync-filter-select"><option value="auto">自动（推荐）</option><option value="on">总是</option><option value="off">关闭</option></select><small>两端在库内对每行规范文本取 MD5 并按主键分段求和，只传摘要，摘要不同的段才逐行比对。自动：引擎按表判断，单列数值主键、列类型和字符集都能精确对齐、源库有原生哈希（Oracle 12c+、SQL Server、MySQL、PostgreSQL{{ communityEdition ? '' : '、达梦' }}；Oracle 11g 不用）、目标表 ≥ 100 万行时才启用，否则逐行比对</small></label><label>日志开通后自动接管<select v-model="form.wmHandoff" class="sync-filter-select" :disabled="isHybrid || recoveryCapability?.watermark_handoff_ready === false" @change="form.captureMode = form.wmHandoff === 'auto' ? 'hybrid' : 'watermark'"><option value="off">关闭，始终水位轮询（默认）</option><option value="auto">自动交给日志 CDC</option></select><small>{{ recoveryCapability?.watermark_handoff_ready === false ? '当前 TiCDC 版本不支持，升级后可开启' : isHybrid ? '融合采集已固定开启：水位完成全量和边界覆盖后，切换到日志 CDC。' : '开启后变为融合采集；切换前补齐轮询看不到的删除和更新。' }}</small></label><template v-if="form.wmHandoff === 'auto'"><label>接管检查间隔（秒）<input v-model.number="form.wmHandoffCheckSeconds" type="number" min="5" max="3600" step="1" /><small>默认 60 秒；日志还不能用时多久再试一次，原因显示在同步进度中</small></label><label>接管前比对<select v-model="form.wmHandoffVerify" class="sync-filter-select"><option v-for="(label, value) in handoffVerifyLabels" :key="value" :value="value">{{ label }}</option></select><small>按需：有水位列的大表按主键找漏掉的删除，按数字主键或无法捕获的表整表比对；只修复差异行</small></label><p class="sync-caption">{{ handoffRequirements(form.engine) }}</p></template></div><small class="sync-setting-help">大表的删除由快速校验发现，不更新水位列的修改由全量校验发现，建议开启定时数据校验。</small></fieldset><fieldset v-if="form.engine !== 'tidb'" class="sync-parameter-group"><legend>运行诊断</legend><div class="sync-form"><label>运行时分析<select v-model="form.pprofKind"><option value="">关闭（默认）</option><option value="table">表同步进程</option></select></label><label v-if="form.pprofKind">本机诊断地址<input v-model="form.pprofAddr" placeholder="127.0.0.1:6060" /><small>仅允许 loopback 地址；一个任务只启用一个进程，避免端口冲突</small></label></div></fieldset><label v-if="form.engine === 'mssql' && (form.captureMode === 'log' || form.captureMode === 'hybrid')" class="sync-option"><input v-model="form.mssqlRetireOwnedCDC" type="checkbox" :disabled="recoveryCapability?.mssql_retire_owned_cdc_ready === false" /><span>高级：允许采集进程自行停用捕获实例（可能误停其他进程正在读取的实例；默认关闭）</span></label><label v-if="form.engine !== 'tidb'" class="sync-option"><input v-model="form.exactNumbers" type="checkbox" /><span>严格校验数值精度（默认开启）；遇到需要舍入的数值时停止同步并保留恢复点</span></label></details>
          <div class="sync-step-footer"><button class="sync-button" @click="goCreateStep(1)"><span aria-hidden="true">←</span> 上一步</button><button class="sync-button primary" @click="goCreateStep(3)">下一步：选择普通表 <span aria-hidden="true">→</span></button></div>
        </div>

        <div v-else class="sync-card form-card">

          <div class="sync-step-heading"><div><small>步骤 3 / 3</small><h2 tabindex="-1">选择普通表</h2><p>{{ sourceEngine.label }} · {{ form.sourceAddress || '源库待填写' }} → {{ targetEngineMeta.label }} · {{ form.targetAddress || '目标库待填写' }}</p></div><Table2 :size="26" /></div>
          <div v-if="formSnapshot" class="sync-note">全量复制完成后任务自动结束。</div>
          <div v-else-if="communityEdition && sourceTableReadiness" class="sync-capabilities">
            <span :class="sourceTableReadiness.sync.tone">普通表同步{{ sourceTableReadiness.sync.label }}</span>
            <span :class="sourceTableReadiness.compare.tone">数据核对{{ sourceTableReadiness.compare.label }}</span>
            <button class="sync-link" :disabled="capabilitiesLoading" @click="loadCapabilities">重新检测</button>
          </div>
          <p v-if="!formSnapshot && isOracle && (capabilityError || capabilities?.errors?.length)" class="sync-caption">{{ publicMessage(capabilityError || capabilities?.errors?.join('；')) }}</p>


          <details class="sync-oracle-guide">
            <summary><span><strong>{{ sourceEngine.label }} 开启项与授权 SQL</strong><small>交给 DBA 审核执行，任务启动前会逐项预检</small></span><b><i>展开</i><em>收起</em></b></summary>
            <div class="sync-oracle-guide-body">
              <div><strong>预检清单</strong><ol><li v-for="item in createPrerequisites" :key="item">{{ item }}</li></ol><div v-if="form.engine === 'oracle' && !formSnapshot" class="sync-permission-groups"><article v-for="group in oraclePermissionGroups" :key="group.level" :class="`level-${group.level}`"><header><strong>{{ group.label }}</strong><span>{{ group.items.length }} 项</span></header><p>{{ group.note }}</p><ul><li v-for="item in group.items" :key="item">{{ item }}</li></ul></article></div></div>
              <div class="sync-sql-sections"><section v-if="createGrantScript" class="sync-grant-script"><div class="sync-code-head"><span><strong>权限检测与自动开通脚本</strong><small>按当前对象生成，原样执行只检测，按脚本开头说明打开开关后再执行开通缺少项（Oracle 用 SYS 在 SQL*Plus，SQL Server 用 sysadmin，MySQL 用有 GRANT OPTION 的管理账号）</small></span><span><button class="sync-link" @click="copySQLSection(createGrantScript, form.engine, '权限检测与开通脚本')">复制脚本</button><button class="sync-link" @click="downloadSQL(createGrantScript, grantScriptFileName(form.engine, form.id.trim(), form.sourceUser))">下载 .sql</button></span></div><details><summary>预览脚本</summary><pre>{{ createGrantScript }}</pre></details></section><section v-if="createSQLSections.grantSQL"><div class="sync-code-head"><span><strong>配置与最小授权 SQL</strong><small>由 DBA 审核后执行</small></span><button class="sync-link" @click="copySQLSection(createSQLSections.grantSQL, form.engine, '配置与授权 SQL')">复制授权 SQL</button></div><pre>{{ createSQLSections.grantSQL }}</pre></section><section v-if="createSQLSections.checkSQL"><div class="sync-code-head"><span><strong>只读检查 SQL</strong><small>使用采集账号执行，不修改源库</small></span><button class="sync-link" @click="copySQLSection(createSQLSections.checkSQL, form.engine, '只读检查 SQL')">复制检查 SQL</button></div><pre>{{ createSQLSections.checkSQL }}</pre></section></div>
            </div>
          </details>
          <p v-if="form.engine === 'mssql'" class="sync-caption">启动前自动检查增量同步条件、数据库调度服务、数据库权限、表键；未满足时直接给出修复提示。</p>
          <p v-if="form.engine === 'mssql' && (capabilityError || capabilities?.mssql_errors?.length)" class="sync-caption">{{ publicMessage(capabilityError || capabilities?.mssql_errors?.join('；')) }}</p>

          <div class="sync-inline-actions">
            <button class="sync-button" :disabled="!canManage || busy !== '' || createCatalogLoading" @click="discover"><Search :size="14" /> {{ createCatalogLoading ? '正在读取库表…' : '连接并加载对象' }}</button>
            <span>自动检查源库连接与基础权限。</span>
          </div>

          <p v-if="createCatalogNeedsReload && !createCatalogLoading" class="sync-note" role="status">来源或采集方式已变更。请重新加载对象，再选择需要同步的普通表。</p>
          <div v-if="preflight" class="sync-checks"><p v-if="!form.incrementalOnly && preflight.fallback_mode === 'snapshot'" class="sync-note warn"><strong>将仅执行全量，完成后结束，不进入日志增量。</strong> {{ publicMessage(preflight.fallback_reason) }}</p><div v-for="check in orderedChecks(preflight.checks)" :key="check.name" class="sync-preflight-check" :class="checkClass(check)">
            {{ checkIcon(check) }} {{ publicMessage(check.name) }}：
            <SyncFailureReport v-if="!check.ok" :message="check.detail" />
            <template v-else>{{ publicMessage(check.detail) }}</template>
            <span v-if="check.sql" class="sync-check-sql"><code>{{ check.sql }}</code><button type="button" class="sync-link" @click="copyText(check.sql)">复制 SQL</button></span>
          </div><small>{{ publicMessage(preflight.advice.join('；')) }}</small></div>
          <div v-if="catalog.length" class="sync-catalog">
            <div class="sync-catalog-filters"><input v-model="catalogFilter" placeholder="搜索 Schema 或表" /><select v-if="sourceCatalogDatabase" disabled aria-label="源数据库"><option>{{ sourceCatalogDatabase }}</option></select><select v-else v-model="catalogSchema"><option value="">全部 Schema</option><option v-for="schema in availableSchemas" :key="schema" :value="schema">{{ schema }}</option></select><label v-if="catalog.some(o => o.category === 'internal')" class="sync-system-toggle"><input v-model="showSystemObjects" type="checkbox" />显示系统对象</label></div>
            <div class="sync-catalog-toolbar"><span>表 {{ displayCatalog.filter(o => o.kind === 'table').length }} · 已选择 {{ catalog.filter(o => o.checked).length }}</span>
              <small v-if="syncMetadata.length">同步内部表已选 {{ syncMetadata.filter(o => o.checked).length }} / {{ syncMetadata.length }}，需单独勾选。</small>
              <div><button class="sync-link" :disabled="!visibleCatalog.some(o => o.selectable && !isSyncMetadata(o.name))" @click="selectVisibleObjects(true)">选中筛选结果</button><button class="sync-link" :disabled="!visibleCatalog.some(o => o.checked)" @click="selectVisibleObjects(false)">取消筛选结果</button></div></div>
            <div class="sync-objects"><div v-for="object in visibleCatalog" :key="object.name" class="sync-object" :class="{ 'sync-object-internal': object.category === 'internal' }"><label class="sync-check"><input v-model="object.checked" type="checkbox" :disabled="!object.selectable" /> <span>{{ object.name }}</span><em v-if="object.category === 'internal'" class="sync-system-badge">系统对象</em><small>表</small></label><p v-if="object.reason" class="sync-internal-reason">{{ object.reason }}</p><template v-if="object.checked"><div class="sync-object-fields"><input v-model="object.targetSchema" data-review-field="schema" :data-review-source="object.name" aria-label="目标 Schema" placeholder="目标 Schema" /><input v-model="object.targetTable" data-review-field="table" :data-review-source="object.name" aria-label="目标表" placeholder="目标表" /><input v-if="!formSnapshot && (form.engine === 'mssql' || isDirectRead)" v-model="object.key" :readonly="isRowKey(object.key)" aria-label="表键覆盖" placeholder="无主键时填写唯一键（可选）" /><input v-if="isWatermark" v-model="object.watermark" aria-label="水位列" placeholder="水位列（留空自动识别）" /></div><label v-if="!formSnapshot && (formRowKey(object) || isRowKey(object.key))" class="sync-check sync-row-key"><input type="checkbox" :checked="isRowKey(object.key)" @change="setRowKey(object, ($event.target as HTMLInputElement).checked)" /> <span>无可靠唯一键（键列有空值或重复）：按整行内容生成行键 {{ ROW_KEY }}，{{ rowKeyBehavior(form.captureMode) }}</span><small v-if="isRowKey(object.key) && rowKeyNote(formRowKey(object))" class="sync-field-error">{{ rowKeyNote(formRowKey(object)) }}</small></label><input v-if="!formSnapshot && isRowKey(object.key) && rowKeyResumes(form.captureMode)" v-model="object.snapshotKey" class="sync-snapshot-key" aria-label="断点续传列" placeholder="断点续传列（可选，逗号分隔；可重复、可为空）" title="全量按这些列排序复制，中断或暂停后从最后写完的位置继续；不填则中断后重读整个对象。不能是被忽略的列或大字段" /><component :is="mappingEngine() !== 'tidb' ? 'details' : 'div'" :class="mappingEngine() !== 'tidb' ? 'sync-object-advanced sync-canvas-object-settings' : 'sync-object-settings-inline'">
                <summary v-if="mappingEngine() !== 'tidb'">{{ formSnapshot ? '高级设置 · 目标字段' : '高级设置 · 删除策略、目标字段' }}</summary>
                <SyncDeleteFields v-if="!formSnapshot" :object="object" :engine="mappingEngine()" />
                <SyncTargetColumns :object="object" :engine="mappingEngine()" />
                
              </component><details v-if="mappingEngine() !== 'tidb'" class="sync-object-advanced"><summary>字段映射与类型（可选）</summary><div class="sync-object-mapping"><label>列改名<textarea v-model="object.columnsText" placeholder="SOURCE_COL=target_col&#10;每行一个映射" /></label><label>忽略源列<textarea v-model="object.ignoredColumnsText" placeholder="LEGACY_COL, UNSUPPORTED_COL" /></label><label>目标列类型<textarea v-model="object.columnTypesText" placeholder="AMOUNT=DECIMAL(18,2)&#10;每行一个映射" /></label></div><p>列名均填写 {{ sourceEngine.label }} 源列名；不支持的类型请忽略该列，类型覆盖不能改变源类型是否可采集。</p></details></template></div><p v-if="!visibleCatalog.length" class="sync-caption">没有符合筛选条件的对象。</p></div>
            <p v-if="isWatermark" class="sync-caption">水位列留空时按名称自动识别（如 UPDATE_TIME、UPDATED_AT、LAST_MODIFIED；SQL Server 优先 rowversion），找不到时数字主键只捕获新增，小表整表比对，大表只做全量。</p>
          </div>
          <p v-else class="sync-caption">先连接 {{ sourceEngine.label }}，再勾选要复制的表。</p>

          <label v-if="!communityEdition && form.engine === 'oracle' && form.captureMode === 'snapshot'" class="sync-check"><input v-model="form.snapshotConsistent" type="checkbox" />建立可供 CDC 接续的一致性 SCN 基线<small>固定 SCN 读取，需要 Flashback 和日志预检权限；全量完成后保存统一基线凭据。</small></label>
          <section v-if="showPGOrderedCommit" class="sync-ordered-commit">
            <label>
              <input v-model="form.pgOrderedCommit" type="checkbox" role="switch"
                :disabled="!!pgOrderedCommitReason" aria-describedby="ordered-commit-help" />
              <strong>按源端事务顺序提交</strong>
            </label>
            <p id="ordered-commit-help" class="sync-caption">
              {{ pgOrderedCommitReason || '单表增量写入按 PostgreSQL 提交顺序生效。开启后不拆分事务，大事务可能占用更多内存并增加延迟。' }}
            </p>
          </section>
          <section v-if="createReviewMappings.length" class="sync-create-review" aria-labelledby="sync-create-review-title">
            <header>
              <h3 id="sync-create-review-title">创建前确认</h3>
              <span>{{ createReviewTableCount }} 张表</span>
            </header>
            <dl>
              <div><dt>源库</dt><dd>{{ `${sourceEngine.label} · ${form.sourceAddress}${form.sourceDatabase ? ` / ${form.sourceDatabase}` : ''}` }}</dd></div>
              <div><dt>目标库</dt><dd>{{ targetEngineMeta.label }} · {{ form.targetAddress }}</dd></div>
              <div><dt>同步模式</dt><dd>{{ form.incrementalOnly ? '仅增量同步' : preflight?.fallback_mode === 'snapshot' ? '仅全量（当前源库未满足增量条件）' : formNativeTiDB ? 'TiDB 原生 CDC（全量后持续增量）' : form.captureMode === 'log' ? '日志 CDC（默认全量后持续增量）' : formCaptureLabel }}</dd></div>
              <div><dt>建表方式</dt><dd>{{ form.targetTableMode === 'existing' ? '使用已有表' : form.targetTableDDL.trim() ? '使用已填写的建表 SQL' : '根据源对象自动建表' }}</dd></div>
              <div v-if="formNativeTiDB"><dt>同步时区</dt><dd>{{ form.tidbTimeZone }}</dd></div>
              <div v-if="!form.incrementalOnly"><dt>全量并行读取数</dt><dd>{{ form.snapshotConcurrency }} 路</dd></div>
              <div v-if="showPGOrderedCommit && !formSnapshot"><dt>按源端事务顺序提交</dt><dd>{{ form.pgOrderedCommit ? '开启' : '关闭' }}</dd></div>
              <div v-if="!form.incrementalOnly"><dt>全量速度</dt><dd>{{ form.snapshotSpeed === 'low' ? '低速（生产推荐）' : form.snapshotSpeed === 'medium' ? '中速' : '高速（维护窗口）' }}</dd></div>
              <div v-if="!formSnapshot"><dt>结构变化</dt><dd>{{ form.engine === 'tidb' ? '由原生 TiCDC 同步支持的 DDL' : form.schemaRecovery === 'off' ? '停止并等待确认' : form.schemaRecoveryTarget === 'archive' ? '自动重拉，归档原目标表' : '自动重拉，直接覆盖目标表' }}</dd></div>
            </dl>
            <div v-if="targetNameRequest" class="sync-name-summary" role="status">
              <span v-if="createNamesError" class="sync-field-error">{{ createNamesError }}</span>
              <span v-else-if="createNamesReport">已核对 {{ createNamesReport.items.length }} 张目标表，校正 {{ createNamesReport.changed }} 张，待处理 {{ createNamesReport.unresolved }} 张。</span>
              <span v-else>正在识别目标表…</span>
              <button v-if="createNamesReport || createNamesError" type="button" class="sync-link" :disabled="!!busy" @click="retryCreateNames">重新识别目标表</button>
            </div>
            <div class="sync-review-mappings" role="region" aria-label="已选对象的源表和目标表" tabindex="0">
              <table>
                <thead><tr><th scope="col">源对象</th><th scope="col">目标表</th><th scope="col">操作</th></tr></thead>
                <tbody>
                  <tr v-for="row in reviewTargetRows" :key="row.source">
                    <th scope="row"><span translate="no">{{ row.source }}</span><small>表</small></th>
                    <td>
                      <span v-if="row.issue !== 'missing'" translate="no">{{ row.target_schema }}.{{ row.target_table }}</span>
                      <small v-if="row.match?.status === 'matched'" class="sync-name-matched">已校正大小写</small>
                      <small v-else-if="row.match?.status === 'missing'" class="sync-field-error">未找到目标表，请检查映射和权限。</small>
                      <select v-else-if="row.match?.status === 'ambiguous'" :disabled="!!busy" class="sync-name-choice"
                        :aria-label="`选择 ${row.source} 的目标表`" :value="-1"
                        @change="applyCreateTarget(row.source, row.match?.candidates?.[Number(($event.target as HTMLSelectElement).value)])">
                        <option disabled :value="-1">存在多个匹配，请选择目标表</option>
                        <option v-for="(candidate, index) in row.match.candidates" :key="index" :value="index" translate="no">
                          {{ candidate.target_schema }}.{{ candidate.target_table }}
                        </option>
                      </select>
                      <small v-if="row.issue" class="sync-field-error">{{ row.issue === 'duplicate' ? '与其他源对象共用目标表' : !row.target_schema ? '目标 Schema 未填写' : '目标表未填写' }}</small>
                    </td>
                    <td><button type="button" class="sync-link" :aria-label="`修改 ${row.source} 的目标映射`" @click="editCreateMapping(row.source, !row.target_schema ? 'schema' : 'table')">修改</button></td>
                  </tr>
                </tbody>
              </table>
            </div>
            <p v-if="createReviewIssueCount" id="sync-create-mapping-error" class="sync-field-error" role="status">请先修正 {{ createReviewIssueCount }} 处目标映射，再创建任务。</p>
            <SyncIncrementalStart v-if="form.incrementalOnly" v-model="startPoint" v-model:resolved="resolvedPoint"
              :engine="form.engine" :disabled="!!busy || !!createReviewIssueCount || createCatalogLoading" :resolve-disabled="!createNamesReady" @resolve="createTask(true)" />
            <p v-if="!form.incrementalOnly && form.targetEngine !== 'tidb' && form.targetTableMode === 'existing'">启动前请在目标库预建与上方映射对应的兼容空表。</p>
            <p>任务创建后保持停止，启动时检查权限与键列。</p>
          </section>
          <div class="sync-step-footer">
            <button class="sync-button" @click="goCreateStep(2)">← 上一步</button>
            <button class="sync-button primary" :disabled="!canCreatePipeline || busy !== '' || createCatalogLoading || !createReviewMappings.length || createReviewIssueCount > 0 || (form.incrementalOnly && (!createNamesReady || !resolvedPoint?.baseline_confirmed))" :aria-describedby="createReviewIssueCount ? 'sync-create-mapping-error' : undefined" @click="createTask()">{{ busy === 'create' ? '创建中…' : '创建同步任务' }}</button>
          </div>
        </div>
      </div>
    </section>


    <template v-if="mode === 'detail' && selectedTask">
      <nav class="sync-context-links" aria-label="当前任务的相关页面">
        <span>目标：{{ taskDestination(selectedTask) }}</span>
        <button v-if="!monitorReturnPath" type="button" class="sync-link" @click="openTaskMonitor(selectedTask.id)">运行监控</button>
        <button v-if="section !== 'compare'" type="button" class="sync-link" @click="openTaskCompare(selectedTask.id)">数据校验</button>
        <template v-else>
          <button type="button" class="sync-link" @click="emit('navigate', `/sync/tasks/${encodeURIComponent(selectedTask.id)}/progress`)">同步进度</button>
          <button v-if="canManageSelectedTask && selectedTask.objects.length && !taskCannotCompare(selectedTask)" type="button" class="sync-link" :disabled="!!busy" @click="filterCandidate = selectedTask">编辑默认条件</button>
        </template>
        <button v-if="section === 'compare' && canManageSelectedTask && selectedTask.objects.length && !taskCannotCompare(selectedTask) && !['resetting','rekeying'].includes(selectedTask.state) && !['running','repairing'].includes(selectedTask.compare || '')" type="button" class="sync-button" :disabled="!!busy" @click="compareTask(selectedTask)">选择对象校验</button>
      </nav>
      <section v-if="section !== 'compare' && detailTab === 'progress' && taskAttention(selectedTask)" class="sync-card sync-task-next" aria-label="排查建议">
        <div><strong>{{ taskStatusName(selectedTask) }}</strong>
          <p v-if="taskPipelineIncident(selectedTask)?.last_error || selectedTask.last_exit_reason || selectedTask.error"><b>最近异常：</b>{{ recentIncident(selectedTask) }}</p>
          <p>{{ taskAttention(selectedTask) === 'recovering' ? '系统正在恢复。先查看最近异常和重试进展，确认同步是否恢复。' : '先查看诊断，确认受影响的对象与失败原因。' }}</p>
        </div>
        <button type="button" class="sync-button" @click="selectTab('diagnostics')">查看运行诊断</button>
      </section>
      <div class="sync-stats detail-stats"><article><small>当前阶段</small><strong>{{ taskStatusName(selectedTask) }}</strong><span>{{ taskSecondaryStatus(selectedTask) || (selectedTask.error ? publicMessage(selectedTask.error.split('\n')[0]) : selectedTask.id) }}</span></article><article><small>同步对象</small><strong>{{ tableCount(selectedTask) }}</strong><span>同步表</span></article><article><small>最近校验结果</small><strong>{{ taskCompareName(selectedTask) }}</strong><span>{{ selectedTask.last_compared_at ? formatTime(selectedTask.last_compared_at) : '尚未校验' }}</span></article></div>
      <div class="sync-card form-card"><div class="sync-card-head"><strong>{{ selectedTask.source.address || (taskOffline(selectedTask) ? '本地数据文件' : '') }} → {{ selectedTask.target.address }}</strong><div v-if="ordinaryTask(selectedTask)" class="sync-task-actions"><button v-if="selectedTask.state !== 'running' && selectedTask.state !== 'completed'" class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || !!editNamesID || stopBlocksStart(selectedTask) || ['starting','stopping','pausing','resetting','rekeying'].includes(selectedTask.state)" @click="runTask(['paused','failed','interrupted'].includes(selectedTask.state) ? 'resume' : 'start')"><Play :size="14" /> {{ recoveryNeedsResync(selectedTask) ? '重新全量并继续' : ['paused','failed','interrupted'].includes(selectedTask.state) ? '恢复同步' : '启动同步' }}</button><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || selectedTask.state !== 'running'" @click="runTask('pause')"><Square :size="14" /> 暂停同步</button><button class="sync-button" :disabled="!canManageSelectedTask || busy !== '' || !['running','failed','interrupted'].includes(selectedTask.state)" @click="runTask('stop')">停止</button><button class="sync-button" :disabled="!canManageSelectedTask || busy !== '' || taskCannotCompare(selectedTask) || ['resetting','rekeying'].includes(selectedTask.state) || ['running', 'repairing'].includes(selectedTask.compare || '')" v-if="detailTab !== 'diff' || compareProgress?.status !== 'repaired'" :title="taskCannotCompare(selectedTask) ? '当前 TiCDC 不支持按导出的数据文件离线校验，请升级引擎；导入完成时已逐表核对行数' : taskOffline(selectedTask) && !selectedTask.source.address ? '与导出目录中的数据文件逐行比对，不连接源库' : ''" @click="compareTask(selectedTask)"><FileDiff :size="14" /> {{ selectedTask.compare === 'running' ? '校验进行中' : selectedTask.compare === 'repairing' ? '修复中' : selectedTask.compare === 'repaired' ? '开始复检' : '运行数据校验' }}</button><details class="sync-more sync-danger-actions"><summary class="sync-button">更多操作</summary><div><button v-if="!selectedTask.incremental" class="sync-button danger" :disabled="!canManageSelectedTask || busy !== '' || !resyncStateAllowed(selectedTask)" :title="resyncStateAllowed(selectedTask) ? '' : '请先暂停或停止同步任务'" @click="openResyncDialog(selectedTask)"><RefreshCw :size="14" /> 重新全量同步</button><button v-if="!['running','starting','stopping','pausing','resetting','rekeying'].includes(selectedTask.state)" class="sync-button danger" :disabled="!canManageSelectedTask || busy !== ''" @click="deleteTask(selectedTask)">删除任务</button></div></details></div></div><div class="sync-tabs"><button v-for="item in visibleTabs" :key="item" :class="{ active: detailTab === item }" @click="selectTab(item)">{{ item === 'rollback' && !selectedTask.reverse_of ? '创建反向增量' : detailTabLabels[item] }}</button></div>
      <p v-if="selectedTask.incremental" class="sync-note">
        <strong>{{ captureLabel(selectedTask) }}</strong> · <span>起始位点</span> <code>{{ selectedTask.incremental.resolved }}</code>
        <span v-if="selectedTask.incremental.time"> · {{ selectedTask.incremental.time }} {{ selectedTask.incremental.zone }}</span>
        <span v-if="selectedTask.incremental.slot"> · {{ selectedTask.incremental.slot }}</span>
        <button v-if="canEditTargetNames && detailTab !== 'config' && !editNamesID && !editStartID" type="button" class="sync-link" :disabled="!!busy" @click="openTargetNames">重新识别目标表</button>
        <button v-if="canEditStart && !editStartID && !editNamesID" type="button" class="sync-link" :disabled="!!busy" @click="openStartEdit">修改增量起点</button>
        <button v-if="selectedTask.reverse_of" type="button" class="sync-link" @click="openDetail(selectedTask.reverse_of, 'progress')">查看正向任务</button>
      </p>
      <section v-if="editNamesID === selectedTask.id && canEditTargetNames" ref="editNamesPanel">
        <SyncTargetNames :objects="selectedTask.objects" :report="editNamesReport" :busy="!!busy"
          @preview="submitTargetNames" @save="submitTargetNames" @cancel="cancelTargetNames" />
      </section>
      <section v-if="editStartID === selectedTask.id && canEditStart" ref="editStartPanel" class="sync-start-editor">
        <strong>修改增量起点</strong>
        <p class="sync-caption">请先停写并核对两端数据。新起点之前的变更不会补传，保存后需手动启动。</p>
        <SyncIncrementalStart v-model="editPoint" v-model:resolved="editPreview" engine="tidb" editing
          :reverse="!!selectedTask.reverse_of" :disabled="!!busy" @resolve="submitStartEdit(false)" />
        <div class="sync-start-actions">
          <button type="button" class="sync-button" :disabled="!!busy" @click="cancelStartEdit">取消</button>
          <button type="button" class="sync-button primary" :disabled="!!busy || !editPreview?.baseline_confirmed" @click="submitStartEdit(true)">保存增量起点</button>
        </div>
      </section>
      <p v-if="!selectedTask.incremental && selectedTask.engine === 'postgres' && (!selectedTask.target_engine || selectedTask.target_engine === 'tidb') && !selectedTask.full_sync_only && (!selectedTask.capture_mode || selectedTask.capture_mode === 'log')" class="sync-caption">
        按源端事务顺序提交 · {{ selectedTask.pg_ordered_commit ? '已开启，增量事务不拆分' : '已关闭' }}
      </p>
      <p v-if="sharedCaptureText(selectedTask)" class="sync-note">{{ publicMessage(sharedCaptureText(selectedTask)) }}</p>
      <div v-if="detailRead.error" class="sync-read-notice" role="status">
        <span>无法读取{{ detailTabLabels[detailTab] }}：{{ detailRead.error }}<template v-if="detailRead.ready">。以下保留上次成功读取的内容。</template></span>
        <button class="sync-link" :disabled="detailRead.pending" @click="loadDetail">{{ detailRead.pending ? '重试中…' : '重试' }}</button>
      </div>
      <template v-if="!detailRead.ready && detailTab !== 'preflight' && detailTab !== 'config'">
        <p v-if="!detailRead.error" class="sync-loading" role="status">正在读取{{ detailTabLabels[detailTab] }}…</p>
      </template>
      <template v-else-if="detailTab === 'preflight'"><p v-if="taskPreflightLoading" class="sync-note" role="status">正在读取最近一次启动预检结果，不会重新查询源库。</p><div v-if="taskPreflight && !taskPreflightLoading" class="sync-checks"><p v-if="taskPreflight.status === 'not_run'" class="sync-note">尚未执行启动预检。点击启动或恢复时会执行预检。</p><p v-else class="sync-caption">最近一次启动预检：{{ taskPreflight.status === 'running' ? '进行中' : taskPreflight.status === 'passed' ? (taskPreflight.fallback_mode === 'snapshot' ? '仅全量预检通过，日志增量不可用' : '已通过') : '未通过' }} · {{ formatTime(taskPreflight.checked_at) }}。此处为历史结果，下次启动会按当前配置重新校验。</p><p v-if="taskPreflight.fallback_mode === 'snapshot'" class="sync-note warn"><strong>本次仅执行全量，完成后结束，不进入日志增量。</strong> {{ publicMessage(taskPreflight.fallback_reason) }}</p><div v-for="check in orderedChecks(taskPreflight.checks)" :key="check.name" class="sync-preflight-check" :class="checkClass(check)">
            {{ checkIcon(check) }} {{ publicMessage(check.name) }}：
            <SyncFailureReport v-if="!check.ok" :message="check.detail" />
            <template v-else>{{ publicMessage(check.detail) }}</template>
            <span v-if="check.sql" class="sync-check-sql"><code>{{ check.sql }}</code><button type="button" class="sync-link" @click="copyText(check.sql)">复制 SQL</button></span>
          </div><small>{{ publicMessage((taskPreflight.advice || []).join('；')) }}</small></div><details class="sync-oracle-guide"><summary><span><strong>{{ engineLabel(selectedTask.engine) }} 开启项与授权 SQL</strong><small>失败项处理清单与当前任务专用 SQL</small></span><b><i>展开</i><em>收起</em></b></summary><div class="sync-oracle-guide-body"><div><strong>预检清单</strong><ol><li v-for="item in (selectedTask.capture_mode === 'snapshot' ? snapshotPrerequisites : databasePrerequisites[selectedTask.engine])" :key="item">{{ item }}</li></ol><div v-if="selectedTask.engine === 'oracle' && selectedTask.capture_mode !== 'snapshot'" class="sync-permission-groups"><article v-for="group in oraclePermissionGroups" :key="group.level" :class="`level-${group.level}`"><header><strong>{{ group.label }}</strong><span>{{ group.items.length }} 项</span></header><p>{{ group.note }}</p><ul><li v-for="item in group.items" :key="item">{{ item }}</li></ul></article></div></div><div class="sync-sql-sections"><section v-if="selectedGrantScript" class="sync-grant-script"><div class="sync-code-head"><span><strong>权限检测与自动开通脚本</strong><small>按当前对象生成，原样执行只检测，按脚本开头说明打开开关后再执行开通缺少项（Oracle 用 SYS 在 SQL*Plus，SQL Server 用 sysadmin，MySQL 用有 GRANT OPTION 的管理账号）</small></span><span><button class="sync-link" @click="copySQLSection(selectedGrantScript, selectedTask.engine, '权限检测与开通脚本')">复制脚本</button><button class="sync-link" @click="downloadSQL(selectedGrantScript, grantScriptFileName(selectedTask.engine, selectedTask.id, selectedTask.source.user))">下载 .sql</button></span></div><details><summary>预览脚本</summary><pre>{{ selectedGrantScript }}</pre></details></section><section v-if="selectedSQLSections.grantSQL"><div class="sync-code-head"><span><strong>配置与最小授权 SQL</strong><small>由 DBA 审核后执行</small></span><button class="sync-link" @click="copySQLSection(selectedSQLSections.grantSQL, selectedTask.engine, '配置与授权 SQL')">复制授权 SQL</button></div><pre>{{ selectedSQLSections.grantSQL }}</pre></section><section v-if="selectedSQLSections.checkSQL"><div class="sync-code-head"><span><strong>只读检查 SQL</strong><small>使用采集账号执行，不修改源库</small></span><button class="sync-link" @click="copySQLSection(selectedSQLSections.checkSQL, selectedTask.engine, '只读检查 SQL')">复制检查 SQL</button></div><pre>{{ selectedSQLSections.checkSQL }}</pre></section></div></div></details></template><template v-else-if="detailTab === 'rollback'"><SyncRollback v-if="showRollback" :key="selectedTask.id" :data-sources="dataSources" :source-state="dataSourceReadState" :task="selectedTask" :can-manage="canManageSelectedTask" :api="syncAPI" @open="openDetail($event, 'preflight')" @compare="openTaskCompare(selectedTask.id)" /></template><template v-else-if="detailTab === 'config'"><div class="sync-config-view"><div><small>{{ engineLabel(selectedTask.engine) }} 源库</small><strong>{{ selectedTask.source.address || '未配置' }}</strong><span>{{ sourceSummary(selectedTask) }}</span></div><div><small>{{ taskTargetLabel(selectedTask) }} 目标库</small><strong>{{ selectedTask.target.address }}</strong><span>{{ selectedTask.target.user }} · {{ tableCount(selectedTask) }} 个映射对象</span></div><div v-if="taskWatermark(selectedTask)"><small>采集方式</small><strong>{{ captureLabel(selectedTask) }}</strong><span>每 {{ selectedTask.watermark?.poll_interval_seconds }} 秒探测（空闲最长 {{ selectedTask.watermark?.max_poll_interval_seconds }} 秒）· 安全回退 {{ selectedTask.watermark?.safety_lag_seconds }} 秒 · 未提交事务最长等待 {{ selectedTask.watermark?.open_txn_max_wait_minutes }} 分钟 · 小表 ≤ {{ selectedTask.watermark?.full_compare_max_rows }} 行每 {{ selectedTask.watermark?.whole_read_interval_seconds }} 秒整读 · {{ selectedTask.watermark?.full_compare_interval_hours ? `定时快速校验，整行比对每 ${selectedTask.watermark?.full_compare_interval_hours} 小时滚动覆盖全表` + ({ auto: '，全量校验指纹自动', on: '，全量校验总用库内指纹', off: '，全量校验逐行比对' } as Record<string, string>)[selectedTask.watermark?.fingerprint || 'auto'] : '定时校验每次全量' }}{{ selectedTask.watermark?.snapshot_from || selectedTask.watermark?.snapshot_to ? `；首次全量：[${selectedTask.watermark?.snapshot_from || '最早'}, ${selectedTask.watermark?.snapshot_to || '全量开始时'}]，后续增量：(${selectedTask.watermark?.snapshot_to || '全量开始时'}, 最新]，校验：${compareRangeText(selectedTask)}` : '' }}；水位列：{{ selectedTask.objects.map(o => `${o.source}=${o.watermark || '自动'}`).join('，') }}</span></div><div v-if="taskWatermark(selectedTask)" class="sync-handoff"><small>日志接管</small><strong>{{ handoffHeadline(selectedTask.watermark, progress?.handoff) }}</strong><span v-if="progress?.handoff?.detail && selectedTask.watermark?.handoff === 'auto' && progress.handoff.state === 'waiting'">原因：{{ progress.handoff.detail }}</span><span>{{ handoffSummary(selectedTask.watermark, selectedTask.engine) }}</span><div class="sync-form"><label>日志开通后自动接管<select v-model="handoffEdit.wmHandoff" class="sync-filter-select" aria-label="日志开通后自动接管"><option value="off">关闭</option><option value="auto" :disabled="selectedTask.objects.some(object => object.kind === 'view') && recoveryCapability?.watermark_view_handoff_ready !== true">自动交给日志 CDC</option></select></label><label v-if="handoffEdit.wmHandoff === 'auto'">接管检查间隔（秒）<input v-model.number="handoffEdit.wmHandoffCheckSeconds" type="number" min="5" max="3600" step="1" /></label><label v-if="handoffEdit.wmHandoff === 'auto'">接管前比对<select v-model="handoffEdit.wmHandoffVerify" class="sync-filter-select"><option v-for="(label, value) in handoffVerifyLabels" :key="value" :value="value">{{ label }}</option></select></label></div><small v-if="handoffEdit.wmHandoff === 'auto'">{{ handoffRequirements(selectedTask.engine) }}</small><small v-if="handoffWarning(handoffEdit, progress?.handoff)" class="sync-field-error">{{ handoffWarning(handoffEdit, progress?.handoff) }}</small><button class="sync-button" :disabled="!canManageSelectedTask || busy !== '' || ['starting','running','stopping','pausing','resetting'].includes(selectedTask.state)" :title="['starting','running','stopping','pausing','resetting'].includes(selectedTask.state) ? '请先暂停或停止任务' : ''" @click="saveHandoff">{{ busy === 'watermark-handoff' ? '保存中…' : '保存日志接管设置' }}</button></div><div v-if="selectedTask.engine === 'oracle' && !taskWatermark(selectedTask)"><small>对象初始化失败处理</small><strong>{{ selectedTask.object_failure_policy === 'isolate' ? '隔离失败对象，继续同步其余对象' : '停止整个任务（兼容旧版本）' }}</strong><span>{{ selectedTask.object_failure_policy === 'isolate' ? '失败对象在同步进度和监控中单独展示，修复后可重试' : '已有检查点的任务若要启用隔离，请克隆为新任务' }}</span></div><div><small>安全与校验</small><strong>{{ selectedTask.exact_numbers === true ? '严格数值精度' : selectedTask.exact_numbers === false ? '允许数值舍入' : '平台默认精度策略' }}</strong><span>{{ selectedTask.compare_interval_minutes ? `每 ${selectedTask.compare_interval_minutes} 分钟自动校验` : '手动运行数据校验' }}</span></div></div><section v-if="!selectedTask.incremental" class="sync-target-table-editor"><div class="sync-card-head"><div><strong>目标表准备方式</strong><small>首次启动与重新全量时生效</small></div><span class="sync-caption">暂停或停止任务后可修改</span></div><div class="sync-target-table-options compact"><label :class="{ active: targetTableForm.mode === 'auto' }"><input v-model="targetTableForm.mode" type="radio" value="auto" :disabled="['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" /><strong>TiCDC 自动建表</strong><small>缺失目标表由同步组件创建</small></label><label :class="{ active: targetTableForm.mode === 'existing' }"><input v-model="targetTableForm.mode" type="radio" value="existing" :disabled="['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" /><strong>使用已有表</strong><small>仅校验，不改结构</small></label><label :class="{ active: targetTableForm.mode === 'managed' }"><input v-model="targetTableForm.mode" type="radio" value="managed" :disabled="['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" /><strong>系统执行建表 SQL</strong><small>完全使用用户 SQL</small></label></div>
          <label v-if="!(selectedTask.engine === 'tidb' && selectedTask.capture_mode !== 'snapshot' && taskTargetEngine(selectedTask) === 'tidb') && targetTableForm.mode === 'auto' && !targetTableForm.ddl.trim()" class="sync-danger-check">
            <input v-model="targetTableForm.allowDefaultLoss" type="checkbox"
              :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" />
            <span>允许此任务有损转换默认值。自动建表时可能跳过文本默认值、将空字符串转为 NULL，或将 UTC 时间改为会话时间。</span>
          </label>
          <label v-if="targetTableForm.mode !== 'existing'" class="sync-ddl-editor">预置目标库建表 SQL<textarea v-model="targetTableForm.ddl" spellcheck="false" :disabled="['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" placeholder="使用目标库方言，填写包含目标 Schema 和表名的 CREATE 语句。" /><small>允许 CREATE DATABASE / SCHEMA / TABLE / INDEX。自动建表可留空，填写 SQL 后以所填语句为准。</small></label><div class="sync-inline-actions"><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" @click="saveTargetTableConfig(false)">{{ busy === 'target-tables' ? '保存中…' : '保存准备方式' }}</button><button v-if="(selectedTask.engine !== 'tidb' || selectedTask.capture_mode === 'snapshot') && targetTableForm.mode !== 'existing' && (taskTargetEngine(selectedTask) === 'tidb' || targetTableForm.ddl.trim())" class="sync-button" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" @click="saveTargetTableConfig(true)">{{ busy === 'target-tables-apply' ? '执行中…' : '保存并准备目标表' }}</button></div></section><div v-if="selectedTask.engine !== 'tidb' || selectedTask.capture_mode !== 'snapshot'" class="sync-recovery-editor"><div class="sync-card-head"><strong>自动恢复</strong><span class="sync-caption">暂停或停止任务后可修改</span></div><div class="sync-recovery-form"><div><small>连接与运行故障</small><strong>同步服务自动恢复</strong><select v-model.number="recoveryForm.errorStuckMinutes"><option :value="0">持续重试（推荐）</option><option :value="30">30 分钟无进展后退出</option><option :value="60">60 分钟无进展后退出</option></select></div><div v-if="selectedTask.engine === 'oracle' && (taskRowKeyMode(selectedTask) === 'log' || taskRowKeyMode(selectedTask) === 'hybrid')"><header><small>增量阶段</small><strong>自动自愈</strong></header><select v-model="recoveryForm.selfHealMode" :disabled="recoveryCapability?.self_heal_mode_ready !== true" aria-label="自动自愈模式"><option value="off">关闭（默认）</option><option value="auto">按条件自动执行</option><option v-if="recoveryForm.selfHealMode === 'legacy'" value="legacy">沿用旧任务策略</option></select><template v-if="recoveryForm.selfHealMode === 'auto'"><small>定期差异校验</small><select v-model.number="recoveryForm.selfHealIntervalMinutes" :disabled="recoveryCapability?.self_heal_ready === false"><option :value="0">关闭定期校验（保留延迟触发）</option><option :value="30">每 30 分钟校验</option></select></template><small class="sync-setting-help">增量阶段按条件执行 SCN 指纹补差，仅写入新增、删除和更新；全部落库后推进检查点并恢复增量。全量期间不触发，补差失败保留检查点，不自动清表重建。适用于有稳定键的 Oracle 表和 TiDB／MySQL 目标。</small><small v-if="recoveryCapability?.self_heal_mode_ready !== true">需更新 TiCDC 后才能控制自愈开关。</small></div><div v-if="selectedTask.engine !== 'tidb'"><small>源对象结构变化</small><strong>结构恢复</strong><select v-model="recoveryForm.schemaRecovery" :disabled="selectedTask.pg_ordered_commit"><option value="off">停止并等待人工确认</option><option value="follow" :disabled="taskWatermark(selectedTask) && !taskHybrid(selectedTask)">自动重新全量并接续增量</option></select><small v-if="taskWatermark(selectedTask) && !taskHybrid(selectedTask)">水位轮询不跟随源库结构变化，开启日志接管后才能自动重新全量。</small><small v-else-if="taskHybrid(selectedTask) && recoveryForm.schemaRecovery === 'follow'">水位同步阶段不跟随结构变化；日志接管后发现结构变化时自动重新全量。</small><template v-if="recoveryForm.schemaRecovery === 'follow'"><small>TiDB 目标表处理</small><select v-if="(selectedTask.target_table_mode || 'auto') !== 'existing'" v-model="recoveryForm.schemaRecoveryTarget"><option value="archive">重命名原表并新建（推荐）</option><option value="overwrite">直接覆盖原表（不保留）</option></select><small v-else>使用已有表：清空目标表数据、保留表结构后重新全量；源结构与目标表不再匹配时停止，等待人工调整表结构。</small><small>持续失败兜底</small><select v-model.number="recoveryForm.schemaRecoveryFallbackMinutes" :disabled="recoveryCapability?.schema_recovery_fallback_ready === false"><option :value="0">关闭</option><option :value="10">同一位置持续失败 10 分钟后重新全量</option><option :value="30">同一位置持续失败 30 分钟后重新全量</option><option :value="60">同一位置持续失败 60 分钟后重新全量</option></select><small>增量在同一检查点反复失败且重新全量可越过时（源端无法解码的变更、日志缺失、快照不可读），按目标表处理方式重建并接续增量，24 小时内最多一次。</small><template v-if="recoveryForm.selfHealMode !== 'auto'"><small>数据漂移自愈</small><select v-model.number="recoveryForm.selfHealIntervalMinutes" :disabled="recoveryForm.selfHealMode === 'off' || recoveryCapability?.self_heal_ready === false"><option :value="0">关闭</option><option :value="30">开启（推荐，每 30 分钟比对）</option></select><small>旧任务策略：确认数据漂移后按结构恢复策略处理。新任务建议选择 SCN 指纹补差自愈。</small></template></template></div></div><div v-if="selectedTask.engine === 'mssql'"><small>SQL Server 表加列</small><strong>加列处理</strong><select v-model="recoveryForm.mssqlAddedColumns"><option value="follow">自动跟随加列（默认）</option><option value="stop" :disabled="recoveryForm.schemaRecovery === 'follow'">加列时停止，人工处理</option></select><small>平台统一回收已释放且无人读取的旧 CDC 捕获实例；人工停止需关闭结构自动恢复。</small></div><details v-if="selectedTask.engine === 'mssql'" class="sync-advanced"><summary>高级：进程自行清理捕获实例</summary><label class="sync-option"><input v-model="recoveryForm.mssqlRetireOwnedCDC" type="checkbox" /><span>允许 TiCDC 进程自行停用旧实例。进程看不到其他任务的使用状态，可能误停；默认关闭。</span></label></details><p v-if="recoveryForm.schemaRecovery === 'follow'" class="sync-caption">{{ recoveryForm.schemaRecoveryTarget === 'archive' ? '目标表会先归档为 _old_ 后缀，再创建新表。' : '目标表会被直接删除并重建，不保留旧表。' }} 任务内对象必须使用同一个专用 TiDB Schema。</p><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing'].includes(selectedTask.state)" @click="saveRecoveryConfig">{{ busy === 'recovery' ? '保存中…' : '保存自动恢复配置' }}</button></div><section v-if="selectedTask.engine !== 'tidb'" class="sync-performance-editor"><div class="sync-card-head"><div><strong>性能与诊断</strong><small>调节增量采集对源库的压力；诊断端口默认关闭</small></div><span class="sync-caption">暂停或停止任务后可修改</span></div><fieldset class="sync-parameter-group"><legend>源库读取与采集</legend><div class="sync-performance-form"><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || selectedTask.watermark?.handoff === 'auto')"><span>日志采集读取等待（分钟）</span><input v-model.number="performanceForm.oracleReadTimeoutMinutes" type="number" min="1" max="120" step="1" :disabled="capabilities?.recovery?.oracle?.oracle_read_timeout_ready === false" /><small>默认 6 分钟，范围 1-120；控制日志采集的单次网络读取等待。暂停后保存，下次恢复生效。</small></label><label><span>常规预检预算（分钟）</span><input v-model.number="performanceForm.preflightTimeoutMinutes" type="number" min="1" max="120" step="1" /><small>默认 10 分钟，用于权限与对象目录检查；启动准备单独使用同样预算。</small></label><label v-if="selectedTask.engine === 'oracle'"><span>全量/校验读取等待（分钟）</span><input v-model.number="performanceForm.oracleQueryTimeoutMinutes" type="number" min="1" max="120" step="1" :disabled="capabilities?.recovery?.oracle?.oracle_query_timeout_ready === false" /><small>默认 30 分钟，范围 1-120。用于全量和校验的单次读取等待；慢查询可调大，避免反复超时重读。水位轮询使用同一读取等待；日志采集使用独立的读取等待设置。暂停后保存，下次恢复生效。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>增量采集占空比</span><input v-model.number="performanceForm.logminerDuty" type="number" min="0.001" max="1" step="0.001" /><small>默认 0.1。追平后按源库采集耗时控制频率；1 表示每轮采集。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>采集最长等待（秒）</span><input v-model.number="performanceForm.logminerMaxDelaySeconds" type="number" min="0.1" max="3600" step="0.1" /><small>默认 5 秒。限制相邻采集窗口之间的最长等待。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>日志安全等待 lag（秒）</span><input v-model.number="performanceForm.logminerLagSeconds" type="number" min="0.1" max="3600" step="0.1" /><small>默认 5 秒，建议不低于 5 秒；连续挖掘若遇到晚于 lag 写入的日志会停止并提示调大此值。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>Oracle 按 SCN 读取（闪回）</span><select v-model="performanceForm.oracleFlashback" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)"><option value="auto">自动（auto，默认）</option><option value="on">强制开启（on）</option><option value="off">关闭（off，读当前值）</option></select><small v-if="performanceForm.oracleFlashback === 'off'">读当前值，可减少备库闪回等待；追平前可能出现中间状态，全量中断需重拷。融合采集在日志接管后生效。</small><small v-else>自动模式在有权限时按 SCN 读取；强制开启时必须支持闪回。保存后下次启动生效。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>连续挖掘（10g–18c 单实例）</span><select v-model="performanceForm.logminerContinuous"><option :value="true">开启（默认）</option><option :value="false">关闭</option></select><small>追平后持续读取日志；19c 及以上和 RAC 自动使用窗口模式。</small></label><label v-if="selectedTask.engine === 'oracle' && (!taskWatermark(selectedTask) || taskHybrid(selectedTask))"><span>未提交事务落盘</span><select v-model="performanceForm.logminerTxnState"><option :value="false">关闭（默认）</option><option :value="true">开启</option></select><small>开启后采集进程把未提交事务与采集位点写入任务目录，重启从接近下游确认的位置续读，长事务不再钉住重启位点；带 LOB 列的事务仍从事务起点重读。需引擎支持 --logminer-txn-state-dir。保存后下次启动生效。</small></label></div></fieldset><fieldset v-if="form.engine !== 'tidb'" class="sync-parameter-group"><legend>运行诊断</legend><div class="sync-performance-form"><label><span>运行时分析</span><select v-model="performanceForm.pprofKind"><option value="">关闭（默认）</option><option v-if="selectedTask.objects.some(object => object.kind === 'table')" value="table">表同步进程</option></select><small>用于临时排查 CPU 和内存热点，一个任务只启用一个进程。</small></label><label v-if="performanceForm.pprofKind"><span>本机诊断地址</span><input v-model="performanceForm.pprofAddr" placeholder="127.0.0.1:6060" /><small>仅允许 loopback 地址；请确保没有其他任务占用该端口。</small></label></div></fieldset><div class="sync-inline-actions"><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" @click="savePerformanceConfig">{{ busy === 'performance' ? '保存中…' : '保存性能与诊断设置' }}</button></div></section>
    <section class="sync-object-editor-card" aria-label="同步对象">
      <div class="sync-card-head">
        <div><strong>同步对象</strong><small>重新读取源库目录，增删对象并调整目标映射、唯一键和字段规则</small></div>
        <button v-if="selectedTask.can_add_table && !editingTaskObjects" class="sync-button primary" :disabled="!canManageSelectedTask || !!busy" @click="openObjectEditor(true)">{{ busy === 'objects-catalog' ? '读取目录中…' : '动态加表' }}</button>
        <button v-if="canEditTargetNames && !editNamesID && !editStartID" type="button" class="sync-button primary" :disabled="!!busy" @click="openTargetNames">重新识别目标表</button>
        <button v-if="selectedTask.state === 'stopped' && !editingTaskObjects && !selectedTask.can_edit_target_names" class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || !!selectedTask.last_started_at" @click="openObjectEditor()">{{ busy === 'objects-catalog' ? '读取目录中…' : '编辑同步对象' }}</button>
      </div>
      <p v-if="canRemoveFailedTable" class="sync-caption">可从任务中移除有问题的表，恢复同步时将跳过该表。</p>
      <p v-else-if="selectedTask.can_add_table" class="sync-caption">每次可添加一张表。新表先通过独立连接完成全量并追赶增量，原表继续同步。符合条件的新表追平后会自动并入原进程。TiDB 源端保留独立的 changefeed，由原进程统一监控。</p>
      <p v-else-if="selectedTask.last_started_at" class="sync-caption">已启动过的任务不能直接改动原有映射。在线日志增量任务运行时可动态加表。</p>
      <p v-else-if="selectedTask.state !== 'stopped'" class="sync-caption">仅任务完全停止且无后台操作时显示编辑入口。</p>
      <p v-else class="sync-caption">保存前会检查持久化检查点并执行与启动相同的只读预检；保存不会启动任务，也不会执行源库或 TiDB DDL。</p>
      
      <div class="sync-list-toolbar">
        <input v-model="objectEditFilter" type="search" aria-label="搜索同步对象" placeholder="搜索源或目标 Schema、表名" />
        <template v-if="editingTaskObjects">
          <select v-model="objectEditSchema" aria-label="筛选源 Schema"><option value="">全部 Schema</option><option v-for="schema in objectEditSchemas" :key="schema" :value="schema">{{ schema }}</option></select>

        </template>
      </div>
      <template v-if="editingTaskObjects">
        <p v-if="addingTable" class="sync-note">请选择一张新表，核对目标映射。目标表应为空。原任务使用自定义建表 SQL 时，请先建好新表。</p>
        <div v-else class="sync-select-actions"><button class="sync-link" @click="selectVisibleEditedObjects(true)">勾选全部筛选结果</button><button class="sync-link" @click="selectVisibleEditedObjects(false)">取消全部筛选结果</button><span>已选 {{ objectEditCatalog.filter(o => o.checked).length }} / {{ objectEditCatalog.length }}</span></div>
        <div class="sync-objects"><div v-for="object in pagedObjectEditCatalog" :key="object.name" class="sync-object" :class="{ 'sync-object-internal': object.category === 'internal' }"><label class="sync-check"><input v-if="addingTable" type="radio" name="added-table" :checked="object.checked" :disabled="!object.selectable" @change="selectAddedTable(object)" /><input v-else v-model="object.checked" type="checkbox" :disabled="!object.selectable && !object.checked" /> <span>{{ object.name }}</span><em v-if="object.category === 'internal'" class="sync-system-badge">系统对象</em><small>表</small></label><p v-if="object.reason" class="sync-internal-reason">{{ object.reason }}<template v-if="object.checked">；取消选择后即可从旧任务移除，且不能再次选择</template></p><template v-if="object.checked"><div class="sync-object-fields"><input v-model="object.targetSchema" aria-label="目标 Schema" placeholder="目标 Schema" /><input v-model="object.targetTable" aria-label="目标表" placeholder="目标表" /><input v-if="object.kind === 'view' || selectedTask.engine === 'mssql' || taskWatermark(selectedTask) || taskSnapshot(selectedTask)" v-model="object.key" :readonly="isRowKey(object.key)" aria-label="表键覆盖" placeholder="无主键时填写唯一键（可选）" /><input v-if="taskWatermark(selectedTask)" v-model="object.watermark" aria-label="水位列" placeholder="水位列（留空自动识别）" /></div><label v-if="(selectedTask.capture_mode !== 'snapshot' || object.kind === 'view' || taskOffline(selectedTask)) && (taskRowKey(selectedTask, object) || isRowKey(object.key))" class="sync-check sync-row-key"><input type="checkbox" :checked="isRowKey(object.key)" @change="setRowKey(object, ($event.target as HTMLInputElement).checked)" /> <span>无可靠唯一键（键列有空值或重复）：按整行内容生成行键 {{ ROW_KEY }}，{{ rowKeyBehavior(taskRowKeyMode(selectedTask)) }}</span><small v-if="isRowKey(object.key) && rowKeyNote(taskRowKey(selectedTask, object))" class="sync-field-error">{{ rowKeyNote(taskRowKey(selectedTask, object)) }}</small></label><input v-if="isRowKey(object.key) && rowKeyResumes(taskRowKeyMode(selectedTask))" v-model="object.snapshotKey" class="sync-snapshot-key" aria-label="断点续传列" placeholder="断点续传列（可选，逗号分隔；可重复、可为空）" title="全量按这些列排序复制，中断或暂停后从最后写完的位置继续；不填则中断后重读整个对象。不能是被忽略的列或大字段" /><SyncDeleteFields v-if="selectedTask.capture_mode !== 'snapshot'" :object="object" :engine="mappingEngine()" /><SyncTargetColumns :object="object" :engine="mappingEngine()" /><details v-if="mappingEngine() !== 'tidb'" class="sync-object-advanced"><summary>字段映射与类型（可选）</summary><div class="sync-object-mapping"><label>列改名<textarea v-model="object.columnsText" placeholder="SOURCE_COL=target_col&#10;每行一个映射" /></label><label>忽略源列<textarea v-model="object.ignoredColumnsText" placeholder="LEGACY_COL, UNSUPPORTED_COL" /></label><label>目标列类型<textarea v-model="object.columnTypesText" placeholder="AMOUNT=DECIMAL(18,2)&#10;每行一个映射" /></label></div><p>列名均填写源列名；保存前会验证对象、唯一键和字段规则。</p></details></template></div><p v-if="!visibleObjectEditCatalog.length" class="sync-caption">没有符合筛选条件的对象。</p></div>

      </template>
      <div v-else-if="objectListTotal" class="sync-table-wrap">
        <table class="sync-config-object-table" aria-label="已配置的同步对象">
          <thead><tr><th>类型</th><th>源对象</th><th>目标对象</th><th>行键</th><th>删除策略</th><th v-if="canRemoveFailedTable">操作</th></tr></thead>
          <tbody>
            <tr v-for="object in pagedConfiguredObjects" :key="object.source">
              <td>表</td>
              <td><strong>{{ object.source }}</strong>
                <small v-if="addedBySource.get(object.source)?.error" class="bad">{{ publicMessage(addedBySource.get(object.source)?.error || '') }}</small>
                <button v-if="canRetryTable(object.source)" class="sync-link" :disabled="!canManageSelectedTask || !!busy" @click="manageAddedTable(object.source)">重试</button>
                <button v-if="addedBySource.get(object.source)?.can_discard" class="sync-link bad" :disabled="!canManageSelectedTask || !!busy" @click="manageAddedTable(object.source, true)">取消加表</button>
              </td>
              <td>{{ object.target_schema }}.{{ object.target_table }}</td>
              <td><small v-if="object.key?.length === 1 && isRowKey(object.key[0])">整行行键 {{ ROW_KEY }} · 无可靠唯一键，{{ rowKeyBehavior(taskRowKeyMode(selectedTask)) }}<template v-if="rowKeyResumes(taskRowKeyMode(selectedTask))"> · {{ object.snapshot_key?.length ? `断点续传列 ${object.snapshot_key.join(', ')}` : '未设断点续传列，中断后重读整个对象' }}</template></small><small v-else-if="object.key?.length">唯一键 {{ object.key.join(', ') }}</small><span v-else>—</span></td>
              <td>{{ object.exchange_type && object.exchange_type.soft_delete !== false ? '软删除 · 标记列 ' + (object.exchange_type.column || 'exchange_type') : '物理删除' }}</td>
              <td v-if="canRemoveFailedTable"><button v-if="object.kind === 'table' && !addedBySource.has(object.source)" type="button" class="sync-link danger" :disabled="!!busy || selectedTask.objects.length <= 1" :title="selectedTask.objects.length <= 1 ? '任务至少需要保留一个同步对象' : '从任务中移除此表'" @click="removeFailedTable(object.source)">从任务移除</button></td>
            </tr>
          </tbody>
        </table>
      </div>
      <p v-if="!objectListTotal" role="status" class="sync-caption">{{ objectEditFilter.trim() || editingTaskObjects ? '没有匹配的同步对象' : '暂无同步对象' }}</p>
      <nav v-else class="sync-pagination sync-task-pagination" aria-label="同步对象分页">
        <span>共 {{ objectListTotal }} 个对象 · 第 {{ objectListPage }} / {{ objectListPageCount }} 页</span>
        <div>
          <button class="sync-button" :disabled="objectListPage <= 1" @click="objectListPage--">上一页</button>
          <button class="sync-button" :disabled="objectListPage >= objectListPageCount" @click="objectListPage++">下一页</button>
        </div>
      </nav>
        <div v-if="editingTaskObjects" class="sync-step-footer"><button class="sync-button" :disabled="busy === 'objects-save'" @click="objectEditorOpen = false">取消</button><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || !objectEditCatalog.some(o => o.checked)" @click="saveObjectEditor">{{ busy === 'objects-save' ? '预检并保存中…' : addingTable ? '添加并启动同步' : '预检并保存同步对象' }}</button></div>
    </section>
</template><template v-else-if="detailTab === 'diagnostics'"><div class="sync-diagnostics"><ProcessResourceCard :processes="selectedTelemetry?.processes" /><p class="sync-caption">当前任务：{{ taskStatusName(selectedTask) }}。以下记录可能来自之前的运行；结合最近发生时间与当前状态判断是否仍需处理。</p><div v-if="['failed','interrupted'].includes(selectedTask.state)" class="sync-alert"><strong>当前需要处理</strong> <SyncFailureReport :message="selectedTask.error || '任务未正常运行，请按下面建议检查。'" /></div><div class="sync-diagnostic-summary"><strong>日志诊断（含历史记录）</strong><span :class="diagnostics?.status === 'error' ? 'bad' : diagnostics?.status === 'warning' ? 'warn' : 'ok'">{{ diagnostics?.status === 'error' ? '日志曾记录错误' : diagnostics?.status === 'warning' ? '日志曾记录告警' : diagnostics?.status === 'healthy' ? '日志未发现异常' : '等待运行数据' }}</span></div><div v-for="finding in diagnostics?.findings || []" :key="`${finding.code}:${finding.view || ''}`" class="sync-finding"><strong :class="finding.severity === 'error' ? 'bad' : 'warn'">{{ publicMessage(finding.message) }}</strong><p>{{ publicMessage(finding.advice) }}</p><button class="sync-link" @click="openDetail(selectedTask.id, 'logs')">查看运行日志</button><small>日志记录 · {{ finding.count }} 次<span v-if="finding.last_seen_at"> · 最近 {{ formatTime(finding.last_seen_at) }}</span></small></div><p v-if="!diagnostics?.findings?.length" class="sync-caption">暂无需要处理的异常；可切换到运行日志查看脱敏后的详情。</p></div></template><template v-else-if="detailTab === 'progress'"><div class="sync-progress"><SyncRecoveryProgress :task="selectedTask" :native-writes="detailNativeWrites" :frontier="progress?.native_frontier" :snapshot-read-rows="snapshotReadRows" :telemetry="selectedTelemetry" :stages="progress?.stages" :phases="progress?.phases" :preflight="taskPreflight" /><SyncDiagnosticsProgress :api="syncAPI" :task="selectedTask" :progress="progress" :can-manage="canManageSelectedTask" :busy="busy !== ''" @verified="loadTasks()" /><p v-if="selectedTask.full_sync_only" class="sync-note"><strong>仅全量模式。</strong> {{ publicMessage(selectedTask.full_sync_reason || '完整拉取所选对象并持久化 checkpoint 后正常结束。') }}</p><div v-if="progress?.handoff" class="sync-live-speed"><div><small>日志接管</small><strong>{{ handoffStatusText(progress.handoff) }}</strong><span>{{ formatTime(progress.handoff.at) }}{{ progress.handoff.state === 'waiting' && progress.handoff.detail ? `；原因：${progress.handoff.detail}` : '' }}</span></div></div><div v-if="!selectedTask.incremental" class="sync-live-speed"><div><small>全量同步速度</small><strong>{{ ({ low: '低速', medium: '中速', high: '高速' } as Record<string,string>)[recoveryForm.snapshotSpeed] }}</strong><span>重新全量或快照复制期间可随时降低源库压力</span></div><template><select v-model="recoveryForm.snapshotSpeed" aria-label="全量同步速度"><option value="low">低速（生产推荐）</option><option value="medium">中速（默认）</option><option value="high">高速（维护窗口）</option></select><button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['starting','stopping','pausing','resetting'].includes(selectedTask.state) || (detailSnapshotSpeed ? recoveryCapability?.snapshot_speed_ready === false : selectedTask.state === 'running') || (recoveryForm.snapshotConcurrency > 1 && !detailParallelReady)" @click="saveSnapshotSpeed">{{ busy === 'snapshot-speed' ? '切换中…' : selectedTask.state === 'running' ? '立即应用' : '保存' }}</button></template></div><div v-if="selectedTelemetry" class="sync-runtime-grid"><article><small>{{ selectedTask.object_failure_policy === 'isolate' ? '同步协调进程' : '同步工作进程' }}</small><strong :class="processStatusClass(selectedTelemetry)">{{ processSummary(selectedTelemetry) }}</strong><small v-if="selectedTask.added_tables?.length">{{ tableCount(selectedTask) }} 张表</small><small v-else>{{ selectedTask.objects.filter(object => object.kind === 'table').length }} 表；{{ selectedTask.object_failure_policy === 'isolate' ? '正常同类对象共用采集，重试对象独立补全' : '同类对象共用一个进程' }}</small></article><article><small>后台保活</small><strong :class="activePipelineIncident(selectedTelemetry) ? 'bad' : selectedTelemetry?.state === 'running' ? 'ok' : selectedTelemetry?.auto_resume ? 'warn' : ''">{{ keepAliveSummary(selectedTelemetry) }}</strong></article><article><small>{{ ['running', 'starting'].includes(selectedTelemetry.state) ? '当前阶段' : '最近阶段' }}</small><strong>{{ telemetryPhase(selectedTelemetry, progress?.phases, progress?.checkpoints) }}</strong></article><article>
          <small>近期吞吐</small>
          <strong v-if="selectedTask.engine === 'tidb'">{{ monitorThroughput == null ? '—' : `${monitorThroughput.toFixed(1)} 行/秒` }}</strong>
          <strong v-else>{{ telemetryRate(selectedTelemetry, progress?.phases).toFixed(1) }} 行/秒</strong>
          <small v-if="isNativeCDC && monitorByteRate != null">{{ nativeBytes(monitorByteRate) }}/s</small>
        </article><article><small>保留日志</small><strong :class="recordTotal(selectedTelemetry.log_errors) ? 'bad' : recordTotal(selectedTelemetry.log_warnings) ? 'warn' : 'ok'">错误 {{ recordTotal(selectedTelemetry.log_errors) }} · 告警 {{ recordTotal(selectedTelemetry.log_warnings) }}</strong></article></div><p v-if="selectedTelemetry?.checkpoint_error" class="sync-alert">检查点采集失败：{{ publicMessage(selectedTelemetry.checkpoint_error) }}</p><p v-if="telemetryInitializing(selectedTelemetry)" class="sync-caption" role="status">工作进程已启动<span v-if="selectedTask.last_started_at">，已等待 {{ durationSeconds(secondsSinceTaskStart(selectedTask)) }}</span>，尚未报告首次复制进度。目标建表和源端读取可能耗时较长；请结合运行日志观察，避免反复启动。</p><div class="sync-volume-head"><div><strong>动态数据量</strong><small>吞吐和累计写入量秒级更新；目标唯一行数使用低频精确采样</small></div><button class="sync-link" @click="loadStatistics(true)">立即精确采样</button></div><div v-if="statistics" class="sync-volume-grid"><article><small>源库当前行数</small><strong>{{ rowCount(statistics.source_rows) }}</strong></article><article><small>目标唯一行数</small><strong>{{ rowCount(statistics.target_rows) }}</strong></article><article><small>{{ snapshotReadRows == null ? '全量累计写入量' : '全量快照读取量' }}</small><strong class="ok">{{ selectedTask.incremental ? '已跳过' : snapshotReadRows == null ? writeCountLabel(statistics.full_synced_rows, statistics.write_counters_partial) : rowCount(snapshotReadRows) }}</strong></article>
        <article><small>增量累计写入量</small><strong>{{ detailNativeWrites ? nativeCount(detailNativeWrites.rows, detailNativeWrites.partial) : writeCountLabel(currentIncrementalRows, statistics.write_counters_partial) }}</strong></article>
        <article v-if="isNativeCDC"><small>增量累计写入字节数</small><strong>{{ nativeBytes(detailNativeWrites?.bytes, detailNativeWrites?.partial) }}</strong></article>
        <article><small>最近采样行数差</small><strong :class="statistics.difference_rows ? 'warn' : 'ok'">{{ rowCount(statistics.difference_rows) }}</strong></article><article><small>事务应用延迟</small><strong>{{ durationSeconds(currentSyncLag) }}</strong></article><article><small>恢复点距今</small><strong>{{ durationSeconds(currentCheckpointAge ?? statistics.lag_seconds) }}</strong><small v-if="selectedSCNStatus?.last_success_at">含已成功的 SCN 补差</small></article></div><p v-if="selectedSCNStatus?.counters" class="sync-caption">SCN 补差累计写入 {{ rowCount(selectedSCNStatus.counters.written) }} 行、删除 {{ rowCount(selectedSCNStatus.counters.deleted) }} 行。<template v-if="!statistics?.write_count_since">写入量已计入增量累计写入。</template>最近成功 {{ formatTime(selectedSCNStatus.last_success_at) }}。恢复点距今按成功持久化时间计算，不代表源库事务延迟。</p><p v-if="statistics?.deferred_reason" class="sync-caption">{{ statistics.deferred_reason }}<span v-if="statistics.next_sample_at"> · 下次尝试 {{ formatTime(statistics.next_sample_at) }}</span></p><p v-if="statistics && isNativeCDC" class="sync-caption" role="status">
          <span v-if="detailNativeWrites?.stale" class="warn">增量统计暂不可用，仅显示上次有效累计值。 </span>
          <span v-if="detailNativeWrites?.partial" class="warn">历史计数不完整，≥ 表示已记录的写入下限。 </span>
          <span v-if="!hasNativeBreakdown(detailNativeWrites)">暂无逐表增删改记录。 </span>
          <span v-else-if="detailNativeWrites?.table_partial && !detailNativeWrites.partial" class="warn">逐表和增删改计数仅覆盖部分历史，合计可能小于任务累计值。 </span>
          <span v-if="detailNativeWrites?.sampled_at">增量采样 {{ formatTime(detailNativeWrites.sampled_at) }} · </span>
          行数采样 {{ statistics.collected_at ? formatTime(statistics.collected_at) : '等待首次采样' }}。累计写入包含新增、更新和删除，行数差仅比较当前行数。
          <span v-if="detailNativeWrites?.bytes != null">字节数由 TiCDC 按已提交的行变更估算。</span>
        </p>
        <p v-else-if="statistics" class="sync-caption"><template v-if="statistics.write_count_since && statistics.write_count_since !== selectedTask.first_started_at">这条旧任务的精确提交记录自 {{ formatTime(statistics.write_count_since) }} 保存。 </template>统计类型：{{ statistics.count_type === 'exact' ? '精确' : '缓存' }}；累计写入量记录目标库每次提交的行变更，重试或断点恢复后可能大于目标唯一行数；目标唯一行数来自目标库 COUNT，后台约每 30 分钟错峰采样；全量写入完成或切换到日志增量后提前刷新，每 30 秒最多采样一条链路 · 最近采集 {{ statistics.collected_at ? formatTime(statistics.collected_at) : '等待首次采样' }}{{ statistics.cached ? ' · 缓存快照' : '' }}。如需即时准确值，可点击“立即精确采样”；当前行数差只比较 COUNT，内容一致性请运行数据校验。</p><p v-if="statistics?.counts_stale" class="sync-caption warn" role="status">样本已过期，待更新：受影响对象正在或已完成复制或增量交接，旧行数不再用于计算差异。待全量写入完成且校验等操作结束后，后台将错峰重新采样；采样失败时退避重试。</p><p v-if="statisticsError" class="sync-alert">数据量统计暂不可用：{{ publicMessage(statisticsError) }}</p><div v-if="progressObjects.length" class="sync-volume-table"><table><thead><tr><th>对象</th><th>对象同步说明</th><th>源库当前</th><th>目标唯一行数</th><th v-if="!selectedTask.incremental">{{ snapshotReadRows == null ? '全量累计写入' : '全量快照读取' }}</th>
          <template v-if="isNativeCDC"><th>新增</th><th>更新</th><th>删除</th></template>
          <th>增量累计写入</th><th>行数差</th></tr></thead><tbody><tr v-for="item in pagedStatisticsObjects" :key="item.source"><td><b>{{ item.source }}</b><small>表 → {{ item.target }}</small><small v-if="snapshotCompletionLabel(item, selectedTask)">{{ snapshotCompletionLabel(item, selectedTask) }}</small><details v-if="item.error" class="sync-statistics-note" :class="{ bad: !statisticsQueryCancelled(item.error) }"><summary>{{ statisticsSampleMessage(item.error) }}</summary><small>原始统计提示：{{ publicMessage(item.error) }}</small></details></td>
<td class="sync-object-outcome"><b :class="item.sync.tone">{{ item.sync.label }}</b>
  <small v-if="item.sync.reason">{{ publicMessage(item.sync.reason) }}</small>
  <button v-if="canRetryTable(item.source)" class="sync-link" :disabled="!canManageSelectedTask || !!busy" @click="manageAddedTable(item.source)">重试</button>
  <button v-if="addedBySource.get(item.source)?.can_discard" class="sync-link bad" :disabled="!canManageSelectedTask || !!busy" @click="manageAddedTable(item.source, true)">取消加表</button>
  <details v-if="item.sync.warnings.length"><summary>查看 {{ item.sync.warnings.length }} 项警告</summary>
    <ul><li v-for="warning in item.sync.warnings" :key="warning">{{ publicMessage(warning) }}</li></ul>
  </details>
</td><td>{{ rowCount(item.source_rows) }}</td><td>{{ rowCount(item.target_rows) }}<small v-if="item.counts_stale" class="warn">样本已过期，待更新</small></td><td v-if="!selectedTask.incremental">{{ snapshotReadRows != null ? rowCount(item.native_snapshot_rows) : item.full_synced_rows == null ? '暂无逐表记录' : writeCountLabel(item.full_synced_rows, item.write_counters_partial) }}</td>
          <template v-if="isNativeCDC">
            <td>{{ nativeCount(item.native_writes?.inserted_rows, item.native_writes?.partial || detailNativeWrites?.table_partial) }}</td>
            <td>{{ nativeCount(item.native_writes?.updated_rows, item.native_writes?.partial || detailNativeWrites?.table_partial) }}</td>
            <td>{{ nativeCount(item.native_writes?.deleted_rows, item.native_writes?.partial || detailNativeWrites?.table_partial) }}</td>
            <td>{{ nativeCount(item.native_writes?.rows, item.native_writes?.partial || detailNativeWrites?.table_partial) }}</td>
          </template>
          <td v-else>{{ item.incremental_synced_rows == null ? '暂无逐表记录' : writeCountLabel(objectIncrementalRows(item), item.write_counters_partial) }}</td><td :class="item.difference_rows ? 'warn' : 'ok'">{{ rowCount(item.difference_rows) }}</td></tr></tbody></table><div v-if="progressObjects.length > statisticsPageSize" class="sync-pagination"><span>共 {{ progressObjects.length }} 个对象 · 第 {{ statisticsPage }} / {{ statisticsPageCount }} 页</span><div><button class="sync-link" :disabled="statisticsPage <= 1" @click="changeStatisticsPage(statisticsPage - 1)">上一页</button><button class="sync-link" :disabled="statisticsPage >= statisticsPageCount" @click="changeStatisticsPage(statisticsPage + 1)">下一页</button></div></div></div><p v-if="progress?.checkpoint_error" class="sync-alert">{{ publicMessage(progress.checkpoint_error) }}</p><div class="sync-progress-grid"><div v-for="(phase, kind) in progress?.phases || {}" :key="kind" class="sync-progress-item"><strong v-if="selectedTask.added_tables?.length">{{ workerLabel(selectedTask, String(kind)) }} · {{ recentActivityLabel(phase) }}</strong><strong v-else>表 · 最近活动：{{ recentActivityLabel(phase) }}</strong><span v-if="phase.recorded_at" class="sync-caption">报告于 {{ formatTime(phase.recorded_at) }}</span><template v-if="phase.phase === 'snapshot'"><span>{{ phase.table || '当前对象' }} · 已复制 {{ (phase.rows_read || 0).toLocaleString() }} 行<template v-if="(phase.total_rows || 0) > 0"> / 共 {{ phase.total_rows?.toLocaleString() }} 行</template><template v-else-if="(phase.estimated_rows || 0) > 0"> / 约 {{ phase.estimated_rows?.toLocaleString() }} 行（统计信息估算）</template> · 全量平均 {{ phase.rows_per_second || 0 }} 行/秒 · 近期窗口 {{ phase.window_rows_per_second ?? '不可确定' }} 行/秒 · 目标持久写入 {{ phase.written_rows_per_second ?? '不可确定' }} 行/秒</span><template v-if="(phase.total_rows || 0) > 0 || phase.percent_estimated"><div class="sync-progress-track"><i :style="{ width: `${Math.min(100, Math.max(0, phase.percent || 0))}%` }"></i></div><span>{{ phase.percent_estimated ? '约 ' : '' }}{{ (phase.percent || 0).toFixed(1) }}%</span></template><span v-else class="sync-caption">总行数尚未确定；按已复制行数展示进度</span><span v-if="(phase.objects || 0) > 0">对象已完成 {{ phase.objects_done || 0 }} / {{ phase.objects }} · 读取中 {{ phase.objects_reading || 0 }}<template v-if="phase.objects_planned"> · 已规划 {{ phase.objects_planned }}</template><template v-if="phase.slowest_object"> · 用时最长：{{ phase.slowest_object }}（{{ durationText(phase.slowest_elapsed_seconds) }}）</template></span></template><template v-else-if="!isNativeCDC && (phase.phase === 'incremental' || phase.phase === 'writing')"><span>最近持久写入窗口 {{ phase.written_rows_per_second ?? '不可确定' }} 行/秒 · {{ pendingStopPoint ? '断点待确认' : phase.checkpoint_position ? '恢复点已保存' : '等待变更' }}</span></template></div><div v-for="point in progress?.checkpoints || []" :key="point.source || point.applier_name || point.kind" class="sync-progress-item"><strong v-if="selectedTask.added_tables?.length">{{ workerLabel(selectedTask, point.source || point.kind) }} · 检查点</strong><strong v-else>表检查点</strong><span>{{ pendingStopPoint ? '断点待确认' : '恢复点已持久化' }}</span><span>事务应用延迟 {{ durationSeconds(point.sync_lag_seconds) }} · 更新时间 {{ formatTime(point.updated_at) }}</span></div></div><p v-if="!pendingStopPoint && !progress?.checkpoints?.length" class="sync-caption">尚无已提交检查点；全量快照期间请查看下方实时进度。</p><pre class="sync-log">{{ Object.entries(progress?.last_progress || {}).map(([kind, line]) => `[${kind}] ${publicMessage(line)}`).join('\n') || '暂无进度日志' }}</pre></div></template><template v-else-if="detailTab === 'diff'"><p v-if="compareProgress && (compareProgress.status === 'running' || compareProgress.status === 'repairing')" class="sync-note" role="status"><strong>{{ selectedTask.state === 'running' ? '同步监听仍在运行。' : '同步监听当前未运行。' }}</strong> {{ selectedTask.state === 'running' ? '校验与增量采集并行，校验期间发生的并发变化可能标记为 CHANGING。' : '校验期间提交的源端变化会保留在日志中；恢复同步后从现有检查点继续追赶。' }}</p><p v-else-if="compareProgress && selectedTask.state === 'stopped'" class="sync-note warn" role="status"><strong>{{ compareProgress.status === 'repaired' ? '修复已结束，同步监听仍处于停止状态。' : '校验已结束，同步监听仍处于停止状态。' }}</strong> 点击上方“启动同步”后，将从现有检查点继续捕获校验期间的变化。</p><div v-if="compareProgress && (compareProgress.status === 'running' || compareProgress.status === 'repairing')" class="sync-compare-progress" aria-live="polite"><div class="sync-compare-progress-head"><span class="sync-live-state"><i></i>{{ compareName(compareProgress.status, compareProgress.trigger) }}</span><small>{{ compareObjectScope(tableCount(selectedTask), compareProgress.objects) }} · 每 2 秒自动刷新</small></div><div class="sync-compare-progress-meta"><div><small>当前阶段</small><strong>{{ compareKindName(compareProgress.current_kind) }}{{ compareProgress.status === 'repairing' ? '差异修复' : '数据比对' }}</strong></div><div><small>阶段进度</small><strong>{{ compareProgress.completed_kinds || 0 }} / {{ compareProgress.total_kinds || 0 }} 完成</strong></div><div><small>已用时</small><strong>{{ compareProgress.started_at ? durationSeconds(Math.max(0, (Date.now() - Date.parse(compareProgress.started_at)) / 1000)) : '—' }}</strong><small>开始于 {{ formatTime(compareProgress.started_at) }}</small></div></div><p v-if="!compareProgress.completed_kinds" class="sync-caption">当前对象尚未完成；正在规划分片或等待引擎首条进度。新版本会持续显示读取行数，旧版本由后台每 10 秒写入存活日志。大表查询和排序可能耗时较长，不需要反复点击校验。</p><div class="sync-compare-progress-track"><i :class="{ active: compareProgress.current_kind }" :style="{ width: `${compareProgressPercent(compareProgress)}%` }"></i></div></div><div v-else-if="compareProgress" class="sync-compare-summary"><strong>{{ compareName(compareProgress.status, compareProgress.trigger) }}</strong><span>{{ compareAdvice(compareProgress.status, taskOfflineNoSource(selectedTask), compareProgress.trigger, taskTargetLabel(selectedTask)) }}</span><small v-if="compareProgress.finished_at">{{ compareObjectScope(tableCount(selectedTask), compareProgress.objects) }} · 完成于 {{ formatTime(compareProgress.finished_at) }}</small><button v-if="selectedTask.target_table_mode !== 'managed' && compareNeedsStructureRepair(compareProgress.status)" class="sync-button primary sync-safe-repair" :disabled="!!detailRead.error || !canManageSelectedTask || busy !== '' || !['running','paused','stopped','failed','interrupted'].includes(selectedTask.state)" @click="repairTargetStructure(selectedTask)"><Table2 :size="14" /> {{ busy === 'repair-target-structure' ? '修复中…' : '修复表结构并重新校验' }}</button><button v-if="compareProgress.status === 'repaired'" class="sync-button primary sync-safe-repair" :disabled="!!detailRead.error || !canManageSelectedTask || busy !== '' || taskCannotCompare(selectedTask) || ['resetting','rekeying'].includes(selectedTask.state)" @click="compareTask(selectedTask, true)"><RefreshCw :size="14" /> 开始复检</button><button v-else-if="compareProgress.status === 'different'" class="sync-button primary sync-safe-repair" :disabled="!!detailRead.error || !canManageSelectedTask || busy !== '' || !['running','paused','stopped','completed'].includes(selectedTask.state)" @click="repairTask(selectedTask)"><FileDiff :size="14" /> 安全修复差异</button></div><div class="sync-log-head"><strong>{{ compareProgress?.status === 'repairing' ? '实时修复日志' : compareProgress?.trigger === 'repair' ? '修复日志' : compareProgress?.trigger === 'schema-repair' ? '复检日志' : '校验日志' }}</strong><small v-if="compareProgress?.status === 'running' || compareProgress?.status === 'repairing'">新日志会自动显示</small></div><pre ref="compareLog" class="sync-log sync-compare-log" aria-live="polite">{{ publicMessage(detailText) || (compareProgress?.status === 'repairing' ? '修复任务已启动，正在等待首条日志…' : compareProgress?.status === 'running' ? '校验任务已启动，正在等待首条日志…' : '暂无校验日志') }}</pre><div v-if="diffFiles.length" class="sync-files"><button v-for="file in diffFiles" :key="file" class="sync-link" @click="readDiffFile(file)">{{ file }}</button></div></template><template v-else><div v-if="detailTab === 'logs' && selectedTask" class="sync-log-head"><strong>运行日志（最近部分）</strong><span class="sync-log-download"><select v-model="logBundleRange" aria-label="下载日志范围"><option value="recent">最近 200 MB</option><option value="day">最近 24 小时</option><option value="all">全部日志（含轮转文件）</option></select><button class="sync-button" :disabled="!canManageSelectedTask || busy !== ''" :title="canManageSelectedTask ? '打包下载日志、轮转日志、对象状态、映射、脱敏后的任务配置和程序版本' : '需要同步管理权限'" @click="downloadTaskLogs(selectedTask.id)">{{ busy === 'logs-download' ? '打包中…' : '下载日志' }}</button></span></div><pre class="sync-log">{{ publicMessage(detailText) || '暂无运行日志' }}</pre></template></div></template>
    <div v-if="ordinaryTask(selectedTask) && mode === 'detail' && selectedMySQLFailover && detailTab === 'config'" class="sync-card form-card">
      <div class="sync-card-head"><strong>MySQL 主备续跑</strong></div>
      <div class="sync-form">
        <label>主备实例 UUID<input v-model="mysqlFailoverUUIDs" :disabled="!mysqlFailoverEditable" autocomplete="off" />
          <small>以逗号分隔。已有任务首次启用时，在原实例上启动以核验原检查点。</small>
        </label>
      </div>
      <div class="sync-inline-actions"><button class="sync-button primary" :disabled="!mysqlFailoverEditable" @click="saveMySQLFailover">保存主备配置</button></div>
    </div>
    <MSSQLCaptureJobEditor v-if="ordinaryTask(selectedTask) && mode === 'detail' && selectedTask?.engine === 'mssql' && detailTab === 'config'" :key="selectedTask.id" :task-id="selectedTask.id" :can-manage="canManageSelectedTask" />

    <MSSQLCaptureCard v-if="mode === 'detail' && selectedTask?.engine === 'mssql' && ['logs','diagnostics','progress'].includes(detailTab)" :report="captureReport" :error="captureError" :loading="captureLoading" @refresh="loadCaptures" />
    <IntelligentSync v-if="ordinaryTask(selectedTask) && mode === 'detail' && ['config', 'progress'].includes(detailTab) && selectedTask?.engine === 'oracle'" :key="`scn-${selectedTask.id}`" :task-id="selectedTask.id" :can-manage="canManageSelectedTask" @saved="loadTasks()" @updated="updateSCNRecovery" />
    <OracleSessionCard :key="`detail-session-${selectedTask?.id}`" v-if="mode === 'detail' && selectedTask?.engine === 'oracle' && selectedTask.source?.address && ['logs','diagnostics','progress'].includes(detailTab)" :report="oracleSessions" :error="oracleSessionsError" :loading="oracleSessionsLoading" :load-text="loadOracleSQLText" @refresh="loadOracleSessions" />
    <OracleSlowSQLCard :key="`detail-sql-${selectedTask?.id}`" v-if="mode === 'detail' && selectedTask?.engine === 'oracle' && selectedTask.source?.address && ['logs','diagnostics','progress'].includes(detailTab)" :report="oracleSlowSQL" :error="oracleSlowSQLError" :loading="oracleSlowSQLLoading" :load-text="loadOracleSQLText" @refresh="loadOracleSlowSQL" />
    <div v-if="mode === 'detail' && selectedTask && detailTab === 'config'" class="sync-card sync-runtime-info"><div class="sync-card-head"><strong>当前安装的同步引擎</strong><button class="sync-link" @click="loadRuntimeInfo">读取版本</button></div><p v-if="runtimeInfo" class="sync-caption">TiCDC：{{ runtimeInfo.ticdc_revision?.slice(0, 12) || runtimeInfo.ticdc_version || runtimeInfo.ticdc_error || '未知' }} · cdc-source：{{ runtimeInfo.source_revision?.slice(0, 12) || runtimeInfo.source_version || runtimeInfo.source_error || '未知' }}；显示安装版本，运行任务使用的版本请核对启动日志。</p><p v-if="runtimeError" class="sync-alert">{{ runtimeError }}</p></div>
    <div v-if="mode === 'detail' && selectedTask?.engine === 'tidb' && !selectedTask.incremental && taskTargetEngine(selectedTask) === 'tidb' && detailTab === 'config'" class="sync-card sync-snapshot-speed-card">
      <div class="sync-card-head"><strong>TiDB 原生同步时区</strong><span class="sync-caption">当前配置：{{ selectedTask.tidb_time_zone || 'UTC' }}</span></div>
      <div class="sync-form"><label>同步时区<input v-model="tidbTimeZoneForm" list="sync-edit-native-timezones" aria-label="同步时区" placeholder="Asia/Shanghai 或 UTC" /><small>须与原生服务 --tz 一致；全量、增量和校验使用同一时区。</small></label><datalist id="sync-edit-native-timezones"><option value="Asia/Shanghai" /><option value="UTC" /></datalist></div>
      <p class="sync-caption">暂停或停止后可保存。已有全量或原生恢复点的任务改变时区后，须点击“重新全量同步”确认重建；直接恢复会被拒绝，避免混用两种时区。</p>
      <button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)" @click="saveTiDBTimeZone">保存同步时区</button>
    </div>
    <div v-if="mode === 'detail' && selectedTask && !selectedTask.incremental && detailTab === 'config'" class="sync-card sync-snapshot-speed-card">
      <div class="sync-card-head"><div><strong>{{ detailSnapshotSpeed ? '全量同步速度与并行数' : '全量并行读取数' }}</strong><small>首次全量、重新同步和结构恢复重新拉取时生效；增量同步不受影响</small></div><span v-if="detailSnapshotSpeed" class="sync-caption">运行中可调整速度</span></div>
      <div v-if="detailSnapshotSpeed" class="sync-snapshot-speed-options">
        <label :class="{ active: recoveryForm.snapshotSpeed === 'low' }"><input v-model="recoveryForm.snapshotSpeed" type="radio" value="low" /><strong>低速</strong><span>生产推荐</span><small>每批暂停 250ms，对象间暂停 2 秒</small></label>
        <label :class="{ active: recoveryForm.snapshotSpeed === 'medium' }"><input v-model="recoveryForm.snapshotSpeed" type="radio" value="medium" /><strong>中速</strong><span>默认</span><small>每批暂停 75ms，对象间暂停 500ms</small></label>
        <label :class="{ active: recoveryForm.snapshotSpeed === 'high' }"><input v-model="recoveryForm.snapshotSpeed" type="radio" value="high" /><strong>高速</strong><span>维护窗口</span><small>不主动暂停，源库压力最高</small></label>
      </div>
      <div class="sync-form"><label>全量并行读取数<select v-model.number="recoveryForm.snapshotConcurrency" :disabled="['running','starting','stopping','pausing','resetting'].includes(selectedTask.state)"><option :value="1">1 路（逐个对象）</option><option v-for="n in [2, 4, 8]" :key="n" :value="n" :disabled="!detailParallelReady">{{ n }} 路</option></select><small>在下一次全量开始时生效。已运行任务修改后需执行“重新全量同步”；运行中的快照不会中途改变并行策略。</small></label><label v-if="taskSliceRowsActive(selectedTask) && (selectedTask.capture_mode !== 'watermark' || recoveryForm.snapshotConcurrency > 1)">每页行数<input v-model.number="recoveryForm.snapshotSliceRows" type="number" min="0" :max="maxSnapshotSliceRows" step="100" placeholder="默认 1000" /><small>{{ sliceRowsHelp }}运行中保存会先保存恢复点，再自动续传。</small></label></div>
      <p v-if="detailSnapshotSpeed" class="sync-caption">{{ snapshotSpeedDescription(recoveryForm.snapshotSpeed) }}。{{ selectedTask.engine === 'tidb' && selectedTask.capture_mode !== 'snapshot' ? '运行中切换不重启采集，下一批快照读取生效。结构变化由原生 TiCDC 同步支持的 DDL。' : '运行中切换会先保存恢复点，再自动续传。' }}</p>
      <button class="sync-button primary" :disabled="!canManageSelectedTask || busy !== '' || ['starting','stopping','pausing','resetting'].includes(selectedTask.state) || (detailSnapshotSpeed ? recoveryCapability?.snapshot_speed_ready === false : selectedTask.state === 'running') || (recoveryForm.snapshotConcurrency > 1 && !detailParallelReady)" @click="saveSnapshotSpeed">{{ busy === 'snapshot-speed' ? '正在安全切换…' : selectedTask.state === 'running' ? '立即应用速度' : detailSnapshotSpeed ? '保存速度与并行数' : '保存并行数' }}</button>
    </div>

    <SyncCompareFilters v-if="filterCandidate" :key="filterCandidate.id" :name="`${filterCandidate.name} · 目标：${taskDestination(filterCandidate)}`" :engine="filterCandidate.engine" :objects="displayedObjects(filterCandidate)" :filters="filterCandidate.compare_filters" :load-columns="loadCompareColumns" :save="saveCompareFilters" @close="filterCandidate = null" />

    <Teleport to="body">
      <div v-if="diffPreview" class="sync-modal-backdrop" @click.self="closeDiffPreview" @keydown.esc.stop="closeDiffPreview">
        <section ref="diffPreviewDialog" class="sync-confirm-dialog sync-diff-preview-dialog" role="dialog" aria-modal="true" aria-labelledby="diff-preview-title" @keydown="trapDialogFocus">
          <header><FileDiff :size="21" /><h2 id="diff-preview-title">差异 SQL 预览</h2><button class="sync-button" @click="closeDiffPreview">关闭预览</button></header>
          <div class="sync-confirm-body">
            <p>{{ diffPreview.taskName }}</p><p class="sync-diff-preview-name">{{ diffPreview.name }}</p>
            <p v-if="diffPreview.loading" role="status">正在读取文件…</p>
            <p v-else-if="diffPreview.error" class="sync-alert" role="alert">{{ diffPreview.error }}</p>
            <pre v-else class="sync-log" tabindex="0" aria-label="差异 SQL 内容">{{ publicMessage(diffPreview.text) || '文件为空' }}</pre>
            <p>仅预览文件，不会执行 SQL；后台校验日志继续自动更新。</p>
          </div>
        </section>
      </div>
      <div v-if="dataSourceFormOpen" class="sync-modal-backdrop" @click.self="closeDataSourceForm" @keydown.esc="closeDataSourceForm">
        <form ref="dataSourceDialog" class="sync-card sync-datasource-dialog" @keydown="trapDialogFocus" role="dialog" aria-modal="true" aria-labelledby="datasource-dialog-title" @submit.prevent="saveDataSource">
          <div class="sync-card-head"><strong id="datasource-dialog-title">{{ editingDataSourceID ? '编辑连接' : '新增连接' }}</strong><button type="button" class="sync-button" data-i18n-context="dialog" :disabled="busy === 'data-source-save'" @click="closeDataSourceForm">关闭</button></div>
          <div class="sync-datasource-dialog-body">
            <p v-if="editingSource" class="sync-note">{{ editingSource.references.length ? `已有 ${editingSource.references.length} 个任务引用此连接。` : '暂无任务引用此连接。' }} 修改后的设置用于新任务，已有任务继续使用创建时的连接。<span v-if="editingSource.tested_at"> 上次检测：{{ dataSourceTestLabel(editingSource) }} · {{ formatTime(editingSource.tested_at) }}（保存后请重新检测）。</span></p>
            <div class="sync-form">
              <label>名称<input v-model="dataSourceForm.name" required :placeholder="dataSourceForm.type === 'tidb' ? '例如：订单数据仓库' : '例如：订单库'" /></label>
              <label>类型<select v-model="dataSourceForm.type"><option v-for="option in dataSourceOptions" :key="option.value" :value="option.value">{{ option.label }}</option></select></label>
              <label>地址<input v-model="dataSourceForm.address" required :placeholder="dataSourceForm.type === 'tidb' ? 'tidb-host:4000' : 'host:port'" /></label>
              <label v-if="dataSourceForm.type === 'oracle'">Service<input v-model="dataSourceForm.service" required placeholder="ORCLCDB" /></label>
              <label v-if="dataSourceForm.type === 'oracle'">PDB（可选）<input v-model="dataSourceForm.pdb" placeholder="ORCLPDB1" /></label>
              <label v-if="dataSourceForm.type === 'oracle'">PDB Service（可选）<input v-model="dataSourceForm.pdbService" placeholder="默认自动推导" /></label>
              <label v-if="dataSourceForm.type === 'oracle'">ADG 主库（备库填写）<select v-model="dataSourceForm.primaryDataSourceID"><option value="">未关联主库</option><option v-for="item in dataSources.filter(item => item.type === 'oracle' && item.id !== editingDataSourceID && !item.primary_data_source_id)" :key="item.id" :value="item.id">{{ item.name }}（{{ item.endpoint.address }}/{{ item.endpoint.service }}）</option></select><small>保存 Oracle 物理备库关联的主库信息。普通表任务按任务独立采集。</small></label>
              <label v-if="['mysql','postgres','mssql','tidb'].includes(dataSourceForm.type)">数据库{{ ['postgres','mssql'].includes(dataSourceForm.type) ? '' : '（可选）' }}<input v-model="dataSourceForm.database" :required="['postgres','mssql'].includes(dataSourceForm.type)" /></label>
              <label>用户名<input v-model="dataSourceForm.user" required /></label>
              <label>密码<input v-model="dataSourceForm.password" :required="!editingDataSourceID && dataSourceForm.type !== 'tidb'" type="password" autocomplete="new-password" :placeholder="editingDataSourceID ? '留空则沿用现有密码' : dataSourceForm.type === 'tidb' ? '按目标账号填写，可为空' : '必填'" /></label>
              <label>Prometheus 实例（可选）<input v-model="dataSourceForm.instance" placeholder="host:9100" /></label>
            </div>
            <label class="sync-option"><input v-model="dataSourceForm.enabled" type="checkbox" /><span>启用，可供新任务选择</span></label>
            <p class="sync-caption">{{ editingDataSourceID ? '留空即可沿用现有密码。' : '密码加密保存，列表不会展示。' }}</p>
          </div>
          <footer class="sync-datasource-dialog-actions"><p v-if="dataSourceSaveError" class="sync-alert" role="alert">{{ dataSourceSaveError }}</p><button class="sync-button primary" :disabled="!canManage || busy !== ''" type="submit">{{ busy === 'data-source-save' ? '保存中…' : editingDataSourceID ? '保存修改' : '保存连接' }}</button></footer>
        </form>
      </div>
      <div v-if="deleteCandidate" class="sync-modal-backdrop" @click.self="busy === '' && (deleteCandidate = null)" @keydown.esc="busy === '' && (deleteCandidate = null)">
        <section ref="deleteDialog" class="sync-confirm-dialog sync-delete-dialog" role="dialog" aria-modal="true" aria-labelledby="delete-dialog-title" aria-describedby="delete-dialog-name delete-dialog-description" @keydown="trapDialogFocus">
          <header>
            <div class="sync-confirm-icon danger" aria-hidden="true"><CircleAlert :size="21" /></div>
            <h2 id="delete-dialog-title">删除{{ deleteCandidate.kind === 'task' ? '任务' : '数据源' }}？</h2>
          </header>
          <div class="sync-confirm-body">
            <p id="delete-dialog-name"><strong>{{ deleteCandidate.name }}</strong></p>
            <p id="delete-dialog-description">{{ deleteCandidate.kind === 'task' ? '删除任务配置、恢复点副本与本地日志，源库和目标库业务数据保留。' : '连接将从数据源列表移除；被任务引用时系统会阻止删除。' }}</p>
          </div>
          <footer>
            <button class="sync-button" :disabled="busy !== ''" @click="deleteCandidate = null">取消</button>
            <button class="sync-button danger" :disabled="busy !== ''" @click="confirmDeletion">{{ busy ? '删除中…' : '确认删除' }}</button>
          </footer>
        </section>
      </div>
    </Teleport>

    <Teleport to="body">
      <div v-if="cloneCandidate" class="sync-modal-backdrop" @click.self="closeCloneDialog" @keydown.esc.stop="closeCloneDialog">
        <form class="sync-confirm-dialog sync-clone-dialog" role="dialog" aria-modal="true" aria-labelledby="clone-dialog-title" @submit.prevent="confirmCloneTask">
          <header>
            <div class="sync-confirm-icon"><DatabaseZap :size="21" /></div>
            <div><small>复用连接与策略</small><h2 id="clone-dialog-title">克隆同步任务</h2></div>
          </header>
          <div class="sync-confirm-body">
            <p>从 <strong>{{ cloneCandidate.name }}</strong> 复制配置，随后调整同步对象并重新预检。</p>
            <div class="sync-resync-objects">
              <strong>{{ tableCount(cloneCandidate) }} 个映射对象</strong>
              <ul><li v-for="object in displayedObjects(cloneCandidate)" :key="object.source">{{ object.source }} → {{ cloneForm.targetSchema.trim() || object.target_schema }}.{{ object.target_table }}</li></ul>
            </div>
            <label class="sync-confirm-input"><span>新任务名称</span><input v-model="cloneForm.name" required autofocus autocomplete="off" :disabled="busy.startsWith('clone-')" /></label>
            <label class="sync-confirm-input"><span>目标 Schema</span><input v-model="cloneForm.targetSchema" required autocomplete="off" :disabled="busy.startsWith('clone-')" /></label>
            <p v-if="cloneError" class="sync-alert" role="alert">{{ cloneError }}</p>
            <p>新任务保持停止，确认对象和映射后再启动同步。</p>
          </div>
          <footer><button type="button" class="sync-button" :disabled="busy.startsWith('clone-')" @click="closeCloneDialog">取消</button><button type="submit" class="sync-button primary" :disabled="busy !== '' || !cloneForm.name.trim() || !cloneForm.targetSchema.trim()">{{ busy.startsWith('clone-') ? '正在克隆…' : '克隆并调整对象' }}</button></footer>
        </form>
      </div>
    </Teleport>

    <Teleport to="body">
      <div v-if="compareCandidate" class="sync-modal-backdrop" @click.self="closeCompareDialog" @keydown.esc.stop="closeCompareDialog">
        <section ref="compareDialog" class="sync-confirm-dialog sync-compare-dialog" role="dialog" tabindex="-1" aria-modal="true" aria-labelledby="compare-dialog-title" @keydown="trapDialogFocus">
          <header>
            <div class="sync-confirm-icon"><FileDiff :size="21" /></div>
            <div><small>{{ compareRecheck ? '手动复检' : '手动校验' }}</small><h2 id="compare-dialog-title">{{ compareHasViews ? '选择校验对象' : '选择校验表' }}</h2></div>
          </header>
          <div class="sync-confirm-body">
            <p><strong>{{ compareCandidate.name }}</strong><br />目标：{{ taskDestination(compareCandidate) }}</p>
            <p>本次只读比对所选对象，不修改源库和目标库，也不会更改定时计划或任务默认条件。<template v-if="compareRecheck">{{ compareCandidate.last_compare_objects == null ? '上次操作覆盖了当时的全部对象，请核对现在的对象列表。' : '已预选上次操作中仍可用的对象。' }}</template></p>
            <p v-if="compareMissingCount" class="sync-note warn">上次有 {{ compareMissingCount }} 个对象已不在任务中，请核对所选范围。</p>
            <p><strong>本次使用任务默认条件：</strong>{{ compareFilterSummary(selectedCompareFilters) }}</p>
            <p v-if="compareCandidate.capture_mode === 'watermark' && !Object.values(selectedCompareFilters).some(list => list.length)">{{ compareRangeText(compareCandidate) }}</p>
            <div class="sync-compare-presets">
              <button type="button" class="sync-button" @click="setComparePreset('all')">{{ '全部表' }}</button>
              
              <button type="button" class="sync-link" @click="setComparePreset('none')">清空</button>
            </div>
            <div class="sync-compare-object-filters">
              <input v-model="compareObjectSearch" type="search" placeholder="搜索源对象或目标表" aria-label="搜索校验对象" />
              
            </div>
            <div class="sync-compare-object-list">
              <label v-for="object in filteredCompareObjects" :key="compareObjectKey(object)">
                <input type="checkbox" :checked="compareSelectedKeys.has(compareObjectKey(object))" @change="toggleCompareObject(object, ($event.target as HTMLInputElement).checked)" />
                <span><strong>{{ object.source }}</strong><small>表 → {{ object.target_schema }}.{{ object.target_table }}</small></span>
              </label>
              <p v-if="!filteredCompareObjects.length" class="sync-caption">没有匹配的同步对象。</p>
            </div>
            <p class="sync-compare-selection-summary">{{ compareObjectScope(compareOptions.length, selectedCompareObjects(compareOptions, compareSelectedKeys)) }}</p>
          </div>
          <footer><button class="sync-button" :disabled="busy === 'compare'" @click="closeCompareDialog">取消</button><button class="sync-button primary" :disabled="busy === 'compare' || selectedCompareObjectCount === 0" @click="confirmCompareSelection"><FileDiff :size="14" /> {{ compareRecheck ? '复检' : '校验' }}所选 {{ selectedCompareObjectCount }} 个对象</button></footer>
        </section>
      </div>
    </Teleport>

    <Teleport to="body">
      <div v-if="repairCandidate" class="sync-modal-backdrop" @click.self="repairCandidate = null">
        <section class="sync-confirm-dialog" role="dialog" aria-modal="true" aria-labelledby="repair-dialog-title">
          <header>
            <div class="sync-confirm-icon"><FileDiff :size="21" /></div>
            <div><small>数据一致性修复</small><h2 id="repair-dialog-title">修复 {{ taskTargetLabel(repairCandidate) }} 差异？</h2></div>
          </header>
          <div class="sync-confirm-body">
            <p>任务 <strong>{{ repairCandidate.name }}</strong> 将以源库当前数据为准修复目标库，沿用上次校验的对象和过滤条件。</p><p>{{ compareObjectScope(tableCount(repairCandidate), repairCandidate.last_compare_objects) }} · {{ compareFilterSummary(repairCandidate.last_compare_selection?.filters) }}</p>
            <p v-if="repairCandidate.last_compare_selection?.from || repairCandidate.last_compare_selection?.to">上次校验的水位范围：{{ repairCandidate.last_compare_selection?.from || '默认起点' }} 至 {{ repairCandidate.last_compare_selection?.to || '最新' }}</p>
            <div class="sync-confirm-flow"><span>{{ engineLabel(repairCandidate.engine) }}<b>{{ repairCandidate.source.address }}</b></span><i>→</i><span>{{ taskTargetLabel(repairCandidate) }}<b>{{ repairCandidate.target.address }}</b></span></div>
            <ul><li v-if="repairCandidate.state === 'running'">增量同步继续运行，不暂停或重启任务</li><li>按源库当前数据补齐缺失行、覆盖不一致行并删除多余行</li><li>修复不修改同步检查点（checkpoint）</li><li>修复完成后结束，不自动执行一致性校验</li></ul>
            <div class="sync-confirm-warning"><CircleAlert :size="17" /><span>{{ taskTargetLabel(repairCandidate) }} 中源库不存在的多余行将被删除。修复失败会保留日志，不会因修复暂停同步。</span></div>
          </div>
          <footer><button class="sync-button" @click="repairCandidate = null">取消</button><button class="sync-button primary" @click="confirmRepair"><FileDiff :size="14" /> 确认写入目标库</button></footer>
        </section>
      </div>
    </Teleport>

    <Teleport to="body">
      <div v-if="baselineRecovery" class="sync-modal-backdrop" @click.self="busy === '' && (baselineRecovery = null)">
        <section class="sync-confirm-dialog sync-resync-dialog" role="dialog" aria-modal="true" aria-labelledby="baseline-recovery-title">
          <header><h2 id="baseline-recovery-title">{{ baselineHasActions ? '选择目标表的恢复方式' : '目标表已被占用' }}</h2></header>
          <div class="sync-confirm-body">
            <p v-if="baselineHasActions">继续会创建独立任务，并复制匹配的基线和恢复凭据。启动时仍会检查恢复点。</p>
            <p v-else>请返回修改目标映射，或在同步任务列表中打开原任务。</p>
            <article v-for="candidate in baselineRecovery.candidates" :key="candidate.task_id" class="sync-resync-objects">
              <strong>{{ candidate.task_name }} · {{ candidate.task_id }}</strong>
              <span>{{ ({ hybrid: '融合模式', snapshot: '全量模式', log: 'CDC 模式', watermark: '水位模式' } as Record<string, string>)[candidate.mode] || candidate.mode }} · {{ candidate.state }}</span>
              <ul><li v-for="object in candidate.target_objects" :key="object">{{ object }}</li></ul>
              <ul v-if="candidate.points.length"><li v-for="(point, index) in candidate.points" :key="index">{{ point.kind }}：{{ point.position }}</li></ul>
              <p>{{ candidate.reason }}</p>
              <div v-if="candidate.can_resume || candidate.can_reset" class="sync-inline-actions">
                <button v-if="candidate.can_resume" class="sync-button primary" :disabled="busy !== ''" @click="chooseBaseline(candidate, false)">导入基线并创建新任务</button>
                <button v-if="candidate.can_reset" class="sync-button danger" :disabled="busy !== ''" @click="chooseBaseline(candidate, true)">清空后重新开始…</button>
              </div>
            </article>
            <p v-if="baselineRecovery.candidates.some(candidate => candidate.can_reset)">重新开始会先显示清理范围，确认后才清空目标表。</p>
          </div>
          <footer><button class="sync-button" :disabled="busy !== ''" @click="baselineRecovery = null">返回修改</button></footer>
        </section>
      </div>
      <div v-if="resyncCandidate && resyncPlan" class="sync-modal-backdrop" @click.self="closeResyncDialog">
        <section class="sync-confirm-dialog sync-resync-dialog" role="dialog" aria-modal="true" aria-labelledby="resync-dialog-title">
          <header>
            <div class="sync-confirm-icon danger"><RefreshCw :size="21" /></div>
            <div><small>高危操作 · 第 {{ resyncStage }} 次确认</small><h2 id="resync-dialog-title">重新全量同步</h2></div>
          </header>
          <div v-if="resyncStage === 1" class="sync-confirm-body">
            <p>任务 <strong>{{ resyncPlan.task_name }}</strong> 将{{ resyncPlan.reset_action || '清理目标表' }}，同时清理该任务恢复点，然后重新拉取全量数据<template v-if="resyncCandidate.capture_mode !== 'snapshot'">并自动接续增量同步</template>。</p>
            <div class="sync-confirm-flow"><span>{{ engineLabel(resyncCandidate.engine) }}<b>{{ resyncCandidate.source.address }}</b></span><i>→</i><span>{{ taskTargetLabel(resyncCandidate) }}<b>{{ resyncPlan.target_address }}<template v-if="resyncPlan.target_database"> / {{ resyncPlan.target_database }}</template></b></span></div>
            <div class="sync-resync-objects"><strong>将清理 {{ resyncPlan.target_objects.length }} 个目标表</strong><ul><li v-for="object in resyncPlan.target_objects" :key="object">{{ object }}</li></ul></div>
            <div class="sync-confirm-warning"><CircleAlert :size="17" /><span>这些目标表中的现有数据会被删除。请先确认业务已暂停使用目标表，并已完成必要备份。</span></div>
            <label class="sync-danger-check"><input v-model="resyncImpactConfirmed" type="checkbox" /><span>我已核对清理范围，理解目标表数据会被删除</span></label>
          </div>
          <div v-else class="sync-confirm-body">
            <p>最后确认：输入完整任务名称 <strong>{{ resyncPlan.confirmation_text }}</strong>。确认令牌将在 {{ formatTime(resyncPlan.expires_at) }} 失效，并且只能使用一次。</p>
            <label class="sync-confirm-input"><span>任务名称</span><input v-model="resyncConfirmationText" autocomplete="off" :placeholder="resyncPlan.confirmation_text" /></label>
            <label class="sync-danger-check"><input v-model="resyncFinalConfirmed" type="checkbox" /><span>确认立即清理目标表并重新执行同步</span></label>
            <div class="sync-confirm-warning"><CircleAlert :size="17" /><span>开始后不可撤销清理。若启动预检失败，任务会保持停止，可处理问题后再次发起。</span></div>
          </div>
          <footer v-if="resyncStage === 1"><button class="sync-button" @click="closeResyncDialog">取消</button><button class="sync-button danger" :disabled="!resyncImpactConfirmed" @click="continueResyncConfirmation">继续确认</button></footer>
          <footer v-else><button class="sync-button" :disabled="busy === 'resync'" @click="resyncStage = 1">上一步</button><button class="sync-button danger" :disabled="busy === 'resync' || !resyncFinalConfirmed || resyncConfirmationText !== resyncPlan.confirmation_text" @click="confirmResync"><RefreshCw :size="14" /> {{ busy === 'resync' ? '正在重新同步…' : '确认并重新同步' }}</button></footer>
        </section>
      </div>
    </Teleport>

    <Teleport to="body">
      <dialog ref="errorDialog" class="sync-confirm-dialog sync-error-dialog" role="alertdialog"
        aria-labelledby="sync-error-title" aria-describedby="sync-error-message" @keydown="trapDialogFocus" @cancel.prevent="error = ''">
        <header>
          <div class="sync-confirm-icon danger" aria-hidden="true"><CircleAlert :size="21" /></div>
          <h2 id="sync-error-title">错误提示</h2>
        </header>
        <div id="sync-error-message" class="sync-confirm-body">
          <SyncFailureReport :message="error"><p>{{ publicMessage(error) }}</p></SyncFailureReport>
        </div>
        <footer>
          <button type="button" class="sync-button" autofocus @click="error = ''">知道了</button>
          <button v-if="startErrorTask && startErrorTask === selectedID && canEditStart" type="button" class="sync-button primary" :disabled="!!busy" @click="openStartEdit">修改增量起点</button>
          <button v-if="namesErrorTask && namesErrorTask === selectedID && canEditTargetNames" type="button" class="sync-button primary" :disabled="!!busy" @click="openTargetNames">重新识别目标表</button>
        </footer>
      </dialog>
    </Teleport>
  </section>
</template>

<style scoped>
.sync-start-editor { padding:14px 0; color:var(--text) }
.sync-start-actions { display:flex; justify-content:flex-end; gap:10px }
.sync-note .sync-link { margin-inline-start:10px }
.sync-task-summary button{border:1px solid var(--line);border-radius:8px;background:var(--panel);color:var(--muted);padding:7px 10px;cursor:pointer}
.sync-task-summary button:hover,.sync-task-summary button[aria-pressed="true"]{border-color:var(--accent);background:var(--panel-2);color:var(--text)}
.sync-quick-tasks h2{margin:0;font-size:15px}.sync-quick-tasks ul{padding:0;margin:0;list-style:none}
.sync-quick-tasks li{display:grid;grid-template-columns:minmax(0,1fr) auto auto;align-items:center;gap:10px 16px;padding:12px 17px;overflow-wrap:anywhere}
.sync-quick-tasks li+li{border-top:1px solid var(--line)}
.sync-quick-tasks li>div{display:grid;gap:3px;min-width:0}
.sync-quick-empty{margin:12px 17px}.sync-manual-target{justify-self:start;align-self:end}.sync-task-next{padding:12px 16px;display:flex;align-items:center;justify-content:space-between;gap:12px;border-left:3px solid var(--orange)}
.sync-task-next p{margin:4px 0;color:var(--muted);overflow-wrap:anywhere}.sync-task-next button{flex-shrink:0}
@media(max-width:600px){.sync-quick-tasks li{grid-template-columns:minmax(0,1fr) auto}.sync-quick-tasks li>div{grid-column:1/-1}.sync-quick-tasks li button{justify-self:end}.sync-task-next{align-items:flex-start;flex-direction:column}}

.sync-state.recovering{color:var(--orange);background:color-mix(in srgb,var(--orange) 12%,var(--panel))}
.sync-context-links{display:flex;align-items:center;flex-wrap:wrap;gap:8px 16px;padding:10px 14px;border:1px solid var(--line);border-radius:8px;color:var(--muted);font-size:12px;overflow-wrap:anywhere}
.sync-context-links>span{margin-right:auto}.sync-monitor-attention{display:grid;gap:6px;margin-bottom:14px}
.sync-monitor-attention-item{display:grid;grid-template-columns:minmax(0,1fr) auto auto;align-items:center;text-align:left;gap:10px;width:100%;padding:8px 12px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2);color:var(--text);cursor:pointer}
.sync-monitor-attention-item:hover{border-color:var(--accent)}.sync-monitor-attention-item>span:first-child{display:grid;gap:3px;min-width:0}
.sync-compare-dialog{max-height:min(90vh,900px);display:flex;flex-direction:column}.sync-compare-dialog>.sync-confirm-body{overflow:auto;min-height:0}.sync-compare-dialog>header,.sync-compare-dialog>footer{flex-shrink:0}
.sync-object-settings-inline{display:contents}.sync-canvas-object-settings[open]>div{margin-top:8px}
.sync-button.danger{color:var(--red);border-color:color-mix(in srgb,var(--red) 45%,var(--line));background:color-mix(in srgb,var(--red) 7%,var(--panel-2))}
.sync-panel{grid-column:1/-1;display:grid;grid-template-columns:minmax(0,1fr);gap:18px;color:var(--text);min-width:0}.sync-head{display:flex;justify-content:space-between;align-items:end;gap:20px;padding:5px 0 3px}.sync-head h1{font-size:26px;margin:8px 0 5px}.sync-head p,.sync-caption{color:var(--muted);font-size:12px;margin:0}.sync-eyebrow{display:flex;align-items:center;gap:7px;color:var(--accent);font-weight:700;font-size:12px}.sync-actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.sync-button,:is(.incremental-start,.rollback,.target-names) :deep(.sync-button){display:inline-flex;align-items:center;justify-content:center;box-sizing:border-box;gap:6px;white-space:nowrap;background:var(--panel-2);border:1px solid var(--line-strong);border-radius:6px;color:var(--text);margin:0;font-family:inherit;font-size:12px;font-weight:650;line-height:18px;padding:8px 12px;min-height:36px}.sync-button.primary,:is(.rollback,.target-names) :deep(.sync-button.primary){background:var(--accent);border-color:var(--accent);color:#071b23}.sync-button:hover{filter:brightness(1.1)}.sync-link,:is(.rollback,.target-names) :deep(.sync-link){display:inline-flex;align-items:center;justify-content:center;box-sizing:border-box;gap:6px;min-height:28px;margin:0;padding:5px 0;border:0;background:none;color:var(--accent);font-family:inherit;font-size:12px;font-weight:700;line-height:18px;cursor:pointer}.sync-stats{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}.sync-stats article,.sync-card{background:var(--panel);border:1px solid var(--line);border-radius:8px}.sync-stats article{padding:17px 18px;display:grid;gap:5px;min-width:0}.sync-stats small,.sync-stats span{color:var(--muted);font-size:11px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.sync-stats strong{font-size:25px}.sync-stats strong.ok,.sync-checks .ok{color:var(--green)}.sync-stats strong.bad,.sync-checks .bad{color:var(--red)}
.sync-ordered-commit{margin:16px 0;padding:14px 16px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2)}
.sync-ordered-commit label{display:flex;align-items:center;gap:10px;font-size:14px;cursor:pointer}
.sync-ordered-commit input[role="switch"]{appearance:none;box-sizing:border-box;flex:0 0 36px;width:36px;height:20px;min-height:20px;border:0;padding:3px;margin:0;border-radius:12px;background:var(--muted);cursor:pointer}
.sync-ordered-commit input::before{content:'';display:block;width:14px;height:14px;border-radius:50%;background:white}
.sync-ordered-commit input[role="switch"]:checked{background:var(--blue)}
.sync-ordered-commit input:focus-visible{outline:2px solid var(--blue);outline-offset:3px}
.sync-ordered-commit input:checked::before{transform:translateX(16px)}
.sync-ordered-commit input:disabled{opacity:.45;cursor:not-allowed}
.sync-ordered-commit p{margin:6px 0 0 46px}
.sync-checks .warn{color:var(--orange)}
.sync-checks .sync-preflight-check{font-size:12px;margin:4px 0 9px}
.sync-note.sync-stop-notice{color:var(--orange);border-left-color:currentColor}
.sync-check-sql{display:flex;gap:8px;align-items:center;margin-top:4px}
.sync-check-sql code{font-size:11px;padding:2px 6px;border-radius:4px;background:var(--panel);color:var(--text);user-select:all}.sync-stats strong.warn{color:var(--orange)}.sync-card{min-width:0;overflow:hidden}.sync-card-head{padding:15px 17px;display:flex;justify-content:space-between;align-items:center;gap:12px;border-bottom:1px solid var(--line)}.sync-card-head>div{display:flex;gap:7px;align-items:center;flex-wrap:wrap}.sync-card-head input{height:36px;min-height:36px;font-size:12px;width:205px}.sync-table-wrap{overflow:auto}.sync-card table{width:100%;border-collapse:collapse;font-size:12px;min-width:750px}.sync-card th{text-align:left;color:var(--muted);font-size:11px;font-weight:650;background:var(--panel-2);padding:12px 15px}.sync-card td{padding:15px;border-top:1px solid var(--line);white-space:nowrap}.sync-card td b,.sync-card td small{display:block}.sync-card td small{margin-top:4px;color:var(--muted);font-size:11px}.sync-state{font-size:11px;padding:4px 8px;border-radius:12px;background:var(--panel-2);color:var(--muted)}.sync-state.running{color:var(--green);background:color-mix(in srgb,var(--green) 12%,transparent)}.sync-state.paused{color:var(--orange);background:color-mix(in srgb,var(--orange) 12%,transparent)}.sync-state.failed,.sync-state.interrupted{color:var(--red);background:color-mix(in srgb,var(--red) 12%,transparent)}.sync-empty{padding:52px 20px;display:grid;justify-items:center;gap:9px;color:var(--muted);font-size:12px}.sync-empty strong{color:var(--text);font-size:14px}.sync-lower{display:grid;grid-template-columns:1.5fr 1fr;gap:14px}.sync-metrics{display:grid;grid-template-columns:repeat(3,1fr);padding:20px 18px;gap:10px}.sync-metrics>div{display:grid;gap:7px}.sync-metrics svg{color:var(--accent)}.sync-metrics small,.sync-metrics span{color:var(--muted);font-size:11px}.sync-metrics b{font-size:16px}.sync-lower .sync-caption{padding:0 18px 17px}.sync-events{padding:7px 18px;color:var(--muted);font-size:12px}.sync-events p{display:flex;justify-content:space-between;gap:12px;border-bottom:1px solid var(--line);padding:8px 0}.sync-events p:last-child{border:0}.sync-events b{color:var(--text)}.sync-two{display:grid;grid-template-columns:1fr 1fr;gap:14px}.form-card{padding:18px;display:grid;gap:16px}.form-card h2{margin:0;font-size:16px}.form-card .sync-card-head{margin:-18px -18px 0}.sync-form{display:grid;grid-template-columns:repeat(2,1fr);gap:14px}.sync-form label{display:grid;gap:6px;font-size:11px;color:var(--muted)}.sync-advanced{border-top:1px solid var(--line);padding-top:12px}.sync-advanced summary{color:var(--accent);font-size:12px;font-weight:650;cursor:pointer;margin-bottom:12px}.sync-form input,.sync-form select,.sync-object-fields input{width:100%;height:36px;min-height:36px;background:var(--panel-3);border:1px solid var(--line);border-radius:5px;padding:8px 10px;color:var(--text);font-size:12px}.sync-note{background:var(--panel-2);border-left:2px solid var(--accent);color:var(--muted);padding:12px;font-size:12px;line-height:1.6}.sync-catalog{display:grid;gap:10px}.sync-catalog-filters{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.sync-catalog-filters input,.sync-catalog-filters select{min-height:34px;background:var(--panel-3);border:1px solid var(--line);border-radius:5px;padding:7px 9px;color:var(--text);font-size:12px}.sync-catalog-filters input{min-width:220px;flex:1}.sync-catalog-filters small{color:var(--muted)}.sync-objects{max-height:400px;overflow:auto;border:1px solid var(--line);border-radius:6px}.sync-object{padding:10px 12px;border-bottom:1px solid var(--line)}.sync-object:last-child{border:0}.sync-check{display:flex;align-items:center;gap:8px;font-size:12px}.sync-check input{width:15px;height:15px;min-height:0}.sync-check small{margin-left:auto;color:var(--muted)}.sync-object-fields{display:flex;gap:8px;margin:10px 0 0 23px}.sync-object-fields input{flex:1;min-width:0}.sync-checks{border:1px solid var(--line);border-radius:6px;padding:10px 12px;background:var(--panel-2);max-height:230px;overflow:auto}.sync-check-result{display:flex;align-items:center;justify-content:space-between;gap:12px;padding-bottom:8px;margin-bottom:8px;border-bottom:1px solid var(--line);font-size:12px}.sync-check-result span{color:var(--muted)}.sync-checks p{font-size:12px;margin:4px 0 9px}.sync-checks small{color:var(--muted)}.sync-alert,.sync-success{display:flex;align-items:center;gap:8px;padding:10px 13px;border-radius:6px;font-size:12px;margin:0}.sync-alert{color:var(--red);background:color-mix(in srgb,var(--red) 11%,var(--panel))}.sync-success{color:var(--green);background:color-mix(in srgb,var(--green) 11%,var(--panel))}.detail-stats{grid-template-columns:repeat(3,1fr)}.sync-tabs{display:flex;flex-wrap:wrap;gap:10px;border-bottom:1px solid var(--line)}.sync-tabs button{border:0;background:none;color:var(--muted);font-size:12px;padding:9px 11px;cursor:pointer}.sync-tabs button.active{color:var(--accent);border-bottom:2px solid var(--accent)}.sync-log{max-height:420px;overflow:auto;white-space:pre-wrap;word-break:break-word;background:var(--panel-3);border:1px solid var(--line);border-radius:6px;padding:15px;color:var(--text);font:11px/1.6 ui-monospace,SFMono-Regular,Consolas,monospace;margin:0}.sync-progress{display:grid;gap:12px}.sync-progress-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.sync-progress-item{display:grid;align-content:start;gap:5px;min-height:82px;padding:12px;border:1px solid var(--line);border-radius:6px;font-size:12px}.sync-progress-item span{color:var(--muted)}.sync-files{display:flex;gap:12px;flex-wrap:wrap}.sync-create-layout{width:min(100%,960px);display:grid;gap:16px;margin:0 auto}.sync-stepper{display:grid;grid-template-columns:repeat(3,1fr);gap:8px}.sync-stepper button{display:flex;align-items:center;gap:10px;text-align:left;border:1px solid var(--line);border-radius:8px;background:var(--panel);color:var(--muted);padding:14px 16px;cursor:pointer}.sync-stepper button span{display:grid;place-items:center;width:28px;height:28px;border-radius:50%;background:var(--panel-3);font-size:11px;font-weight:750}.sync-stepper button strong{font-size:12px}.sync-stepper button.active{border-color:var(--accent);color:var(--text);box-shadow:inset 0 0 0 1px var(--accent)}.sync-stepper button.active span,.sync-stepper button.done span{background:var(--accent);color:#071b23}.sync-step-heading{display:flex;align-items:center;justify-content:space-between;border-bottom:1px solid var(--line);padding-bottom:14px}.sync-step-heading svg{color:var(--accent)}.sync-step-heading small{color:var(--accent);font-size:11px;font-weight:700}.sync-step-heading h2{margin:5px 0;font-size:20px}.sync-step-heading p{margin:0;color:var(--muted);font-size:12px}.sync-inline-actions{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.sync-inline-actions span{color:var(--muted);font-size:11px}.sync-step-footer{display:flex;justify-content:flex-end;gap:10px;border-top:1px solid var(--line);padding-top:16px}@media(max-width:1100px){.sync-two,.sync-lower{grid-template-columns:1fr}}@media(max-width:800px){.sync-stepper{grid-template-columns:1fr}.sync-head{align-items:start;flex-direction:column}.sync-stats{grid-template-columns:repeat(2,1fr)}.sync-metrics{grid-template-columns:1fr}.sync-form{grid-template-columns:1fr}.sync-object-fields{flex-direction:column}.sync-progress-grid{grid-template-columns:1fr}}

.sync-monitor-config{display:flex;align-items:end;justify-content:flex-end;gap:12px}.sync-monitor-config span{font-size:12px;margin-bottom:10px}.sync-monitor-config .ok{color:var(--green)}
.sync-progress-track{height:7px;background:var(--panel-3);border-radius:9px;overflow:hidden}.sync-progress-track i{display:block;height:100%;background:var(--accent);border-radius:9px}
.sync-live-link,.sync-live-state{display:inline-flex;align-items:center;gap:7px}.sync-live-link i,.sync-live-state i{width:7px;height:7px;border-radius:50%;background:var(--accent);box-shadow:0 0 0 0 color-mix(in srgb,var(--accent) 45%,transparent);animation:sync-live-pulse 1.5s infinite}.sync-compare-progress{display:grid;gap:14px;padding:16px;border:1px solid color-mix(in srgb,var(--accent) 38%,var(--line));border-radius:8px;background:color-mix(in srgb,var(--accent) 5%,var(--panel))}.sync-compare-progress-head,.sync-log-head{display:flex;justify-content:space-between;align-items:center;gap:12px}.sync-log-download{display:inline-flex;align-items:center;gap:8px;flex-wrap:wrap}.sync-log-download select{font:inherit;padding:6px 8px;border:1px solid var(--border);border-radius:6px;background:var(--panel);color:var(--text)}.sync-compare-progress-head small,.sync-log-head small{color:var(--muted);font-size:11px}.sync-live-state{font-size:13px;font-weight:750;color:var(--accent)}.sync-compare-progress-meta{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}.sync-compare-progress-meta>div{display:grid;gap:4px}.sync-compare-progress-meta small,.sync-compare-summary small{color:var(--muted);font-size:10px}.sync-compare-progress-meta strong{font-size:12px}.sync-compare-progress-track{height:7px;overflow:hidden;border-radius:8px;background:var(--panel-3)}.sync-compare-progress-track i{display:block;height:100%;min-width:8px;border-radius:8px;background:var(--accent);transition:width .3s ease}.sync-compare-progress-track i.active{background:linear-gradient(90deg,var(--accent),color-mix(in srgb,var(--accent) 35%,white),var(--accent));background-size:200% 100%;animation:sync-progress-flow 1.3s linear infinite}.sync-compare-summary{display:flex;align-items:center;gap:12px;padding:12px 14px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2)}.sync-compare-summary strong{font-size:13px}.sync-compare-summary span{color:var(--muted);font-size:11px;flex:1}.sync-log-head{margin:2px 0 -7px}.sync-log-head strong{font-size:12px}@keyframes sync-live-pulse{70%{box-shadow:0 0 0 7px transparent}}@keyframes sync-progress-flow{to{background-position:-200% 0}}@media(max-width:800px){.sync-compare-progress-meta{grid-template-columns:1fr}.sync-compare-summary{align-items:flex-start;flex-direction:column}}
.sync-volume-head{display:flex;align-items:center;justify-content:space-between;gap:12px}.sync-volume-head>div{display:grid;gap:4px}.sync-volume-head small{color:var(--muted);font-size:11px}.sync-volume-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:9px}.sync-volume-grid article{display:grid;gap:7px;padding:13px;border:1px solid var(--line);border-radius:6px;background:var(--panel-2)}.sync-volume-grid small{color:var(--muted);font-size:10px}.sync-volume-grid strong{font-size:19px}.sync-volume-grid .ok,.sync-volume-table .ok{color:var(--green)}.sync-volume-grid .warn,.sync-volume-table .warn{color:var(--orange)}.sync-volume-table{overflow:auto;border:1px solid var(--line);border-radius:6px}.sync-volume-table table{min-width:820px}.sync-volume-table th{padding:10px 12px}.sync-volume-table td{padding:11px 12px}.sync-volume-table .bad{color:var(--red);white-space:normal;max-width:300px}.sync-volume-table td:not(:first-child){font-variant-numeric:tabular-nums}.sync-pagination{position:sticky;left:0;display:flex;align-items:center;justify-content:space-between;gap:12px;padding:9px 12px;border-top:1px solid var(--line);background:var(--panel-2);color:var(--muted);font-size:11px}.sync-pagination>div{display:flex;align-items:center;gap:12px}.sync-link:disabled{opacity:.42;cursor:not-allowed}@media(max-width:850px){.sync-volume-grid{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:650px){.sync-volume-head{align-items:flex-start}.sync-pagination{align-items:flex-start;flex-direction:column}}
.sync-runtime-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:9px}.sync-runtime-grid article{display:grid;gap:6px;padding:12px;border:1px solid var(--line);border-radius:6px;background:color-mix(in srgb,var(--accent) 5%,var(--panel-2))}.sync-runtime-grid small{color:var(--muted);font-size:10px}.sync-runtime-grid strong{font-size:13px}.sync-runtime-grid .ok,.sync-runtime-row .ok{color:var(--green)}.sync-runtime-grid .bad,.sync-runtime-row .bad{color:var(--red)}.sync-runtime-grid .warn,.sync-runtime-row .warn{color:var(--orange)}.sync-runtime-list{display:grid;border:1px solid var(--line);border-radius:6px;overflow:hidden}.sync-runtime-row{display:grid;grid-template-columns:minmax(180px,1.4fr) repeat(4,minmax(90px,1fr));gap:10px;align-items:center;padding:12px;border-bottom:1px solid var(--line);font-size:11px}.sync-runtime-row:last-child{border-bottom:0}.sync-runtime-row>div{display:grid;gap:3px}.sync-runtime-row small{color:var(--muted)}@media(max-width:900px){.sync-runtime-grid{grid-template-columns:repeat(2,minmax(0,1fr))}.sync-runtime-row{grid-template-columns:1fr 1fr}.sync-runtime-row>div{grid-column:1/-1}}@media(max-width:520px){.sync-runtime-grid{grid-template-columns:1fr}}
.sync-engine-picker{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:10px}.sync-capture-picker{grid-template-columns:repeat(auto-fit,minmax(min(100%,180px),1fr))}.sync-engine-picker button{display:grid;gap:6px;text-align:left;padding:14px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2);color:var(--text);cursor:pointer}.sync-engine-picker button strong{font-size:13px}.sync-engine-picker button small{color:var(--muted);font-size:10px;line-height:1.5}.sync-engine-picker button.active{border-color:var(--accent);box-shadow:inset 0 0 0 1px var(--accent);background:color-mix(in srgb,var(--accent) 8%,var(--panel-2))}.sync-engine-picker button.active strong{color:var(--accent)}
.sync-option{display:flex;align-items:center;gap:8px;margin-top:12px;color:var(--muted);font-size:12px}.sync-option input{width:15px;height:15px;min-height:0}.sync-object-advanced{margin:10px 0 0 23px;color:var(--muted);font-size:11px}.sync-object-advanced summary{color:var(--accent);font-weight:650;cursor:pointer}.sync-object-mapping{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin-top:9px}.sync-object-mapping label{display:grid;gap:5px}.sync-object-mapping textarea{width:100%;min-height:64px;resize:vertical;background:var(--panel-3);border:1px solid var(--line);border-radius:5px;padding:8px 10px;color:var(--text);font:12px/1.4 ui-monospace,SFMono-Regular,Consolas,monospace}.sync-object-advanced p{margin:8px 0 0;line-height:1.5}.sync-view-definition-field{grid-column:1/-1}.sync-object-mapping textarea.sync-view-definition{min-height:140px}@media(max-width:800px){.sync-object-mapping{grid-template-columns:1fr}}
.sync-system-toggle{display:inline-flex;align-items:center;gap:6px;color:var(--muted);font-size:11px;white-space:nowrap}.sync-system-toggle input{width:15px;height:15px;min-height:0}.sync-object-internal{background:color-mix(in srgb,var(--orange) 6%,var(--panel))}.sync-system-badge{padding:2px 6px;border:1px solid color-mix(in srgb,var(--orange) 35%,var(--line));border-radius:10px;color:var(--orange);font-size:10px;font-style:normal;white-space:nowrap}.sync-internal-reason{margin:6px 0 0 23px;color:var(--orange);font-size:11px;line-height:1.5}.sync-check input:disabled{cursor:not-allowed;opacity:.55}
.sync-capabilities{display:flex;align-items:center;gap:12px;flex-wrap:wrap;font-size:11px}.sync-capabilities span{padding:6px 9px;border-radius:5px;background:var(--panel-2)}.sync-capabilities .ok{color:var(--green)}.sync-capabilities .bad{color:var(--orange)}
.sync-targets,.sync-diagnostics{display:grid;gap:8px}.sync-target{display:grid;grid-template-columns:72px minmax(90px,1fr) minmax(100px,1fr);align-items:center;gap:8px;padding:9px;border:1px solid var(--line);border-radius:6px;font-size:11px}.sync-target small{grid-column:2/-1;color:var(--muted);overflow-wrap:anywhere}.sync-target .ok,.sync-diagnostic-summary .ok{color:var(--green)}.sync-target .bad,.sync-diagnostic-summary .bad,.sync-finding .bad{color:var(--red)}.sync-diagnostic-summary .warn,.sync-finding .warn{color:var(--orange)}.sync-diagnostic-summary{display:flex;justify-content:space-between;font-size:12px}.sync-finding{padding:12px;border:1px solid var(--line);border-radius:6px;font-size:12px}.sync-whole-refresh-badge{display:inline-block;margin-left:8px;padding:2px 7px;border-radius:999px;background:#fff0d8;color:#94601b;font-size:11px;font-weight:700}.sync-finding p{margin:7px 0;line-height:1.5}.sync-finding small{color:var(--muted)}@media(max-width:800px){.sync-target{grid-template-columns:72px 1fr}.sync-target>span:nth-of-type(2){grid-column:2}.sync-target small{grid-column:1/-1}}
.sync-loading{padding:30px;color:var(--muted);text-align:center;font-size:13px}
.sync-task-summary{display:flex;flex-wrap:wrap;gap:8px 24px;color:var(--muted);font-size:13px;padding:4px 0}.sync-task-summary b{color:var(--text);font-weight:600;margin-right:4px}
.sync-head a.sync-button{text-decoration:none;display:inline-flex;align-items:center}
.sync-location{display:flex;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:6px;font-size:12px;color:var(--muted)}
.sync-location a{color:inherit;text-decoration:none}.sync-location a:hover{color:var(--text);text-decoration:underline}.sync-location a:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
:global([data-theme="corporate-gray"]) .sync-index-actions .sync-button.primary,:global([data-theme="corporate-gray"]) .sync-welcome .sync-button.primary{color:#fff}
.connection-drafts{display:grid;gap:6px}
.connection-draft{display:flex;align-items:center;justify-content:space-between;gap:8px 16px;flex-wrap:wrap;padding:9px 14px;border:1px solid var(--line);border-radius:8px;background:var(--panel)}
.connection-draft strong{font-size:13px;overflow-wrap:anywhere}.connection-draft small{display:block;color:var(--muted);font-size:12px;margin-top:3px}.connection-draft button{margin-left:auto;white-space:nowrap}
.sync-welcome{min-height:220px;padding:24px;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:10px;text-align:center;background:radial-gradient(ellipse at top,color-mix(in srgb,var(--accent) 9%,var(--panel)),var(--panel) 78%)}
.sync-welcome-icon{display:grid;place-items:center;width:56px;height:56px;margin-bottom:3px;border:1px solid color-mix(in srgb,var(--accent) 30%,var(--line));border-radius:15px;color:var(--accent);background:color-mix(in srgb,var(--accent) 8%,var(--panel))}
.sync-welcome h2{font-size:21px;margin:0;line-height:1.25}
.sync-welcome>p{font-size:13px;color:var(--muted);line-height:1.6;margin:0}
.sync-environment-summary>summary{padding:11px 14px;color:var(--muted);font-size:12px;cursor:pointer}
.sync-environment-summary>summary:hover{color:var(--text)}
.sync-environment-summary>summary:focus-visible{outline:2px solid var(--accent);outline-offset:-2px}
.sync-onboarding-side{display:grid;gap:12px;grid-template-columns:repeat(2,minmax(0,1fr));padding:0 12px 12px}
.sync-probe{display:grid;gap:12px}.sync-probe>div:first-child{display:flex;align-items:center;gap:12px;flex-wrap:wrap;font-size:12px}.sync-probe>div:first-child strong{overflow-wrap:anywhere}.sync-probe .ok{color:var(--green)}.sync-probe .bad{color:var(--red)}
.sync-probe-values,.sync-resource-grid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}.sync-probe-values span,.sync-resource-grid>div{padding:14px;border:1px solid var(--line);border-radius:6px;background:var(--panel-2);font-size:12px}.sync-probe-values b{display:block;margin-top:7px;font-size:20px;color:var(--text)}
.sync-resource-grid{grid-template-columns:repeat(2,minmax(0,1fr));padding:16px}.form-card>.sync-resource-grid{padding:0}.sync-resource-grid>div{display:grid;gap:8px;min-width:0}.sync-resource-grid>div strong{font-size:13px;overflow-wrap:anywhere}.sync-resource-grid>div span,.sync-resource-grid>div small{color:var(--muted);font-size:11px}
.sync-instance-loads>.sync-card-head>div{display:grid;gap:3px}.sync-instance-loads>.sync-card-head small{color:var(--muted);font-size:10px;font-weight:500}.sync-instance-groups{display:grid}.sync-instance-groups>section{display:grid;gap:10px;padding:14px 16px;border-bottom:1px solid var(--line)}.sync-instance-groups>section:last-child{border-bottom:0}.sync-instance-groups header{display:flex;align-items:center;justify-content:space-between;gap:10px}.sync-instance-groups header strong{font-size:12px}.sync-instance-groups header span{color:var(--muted);font-size:10px}.sync-instance-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}.sync-instance-grid article{display:grid;gap:7px;min-width:0;padding:12px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2)}.sync-instance-grid article>strong{font-size:12px;overflow-wrap:anywhere}.sync-instance-grid article>span,.sync-instance-grid footer{color:var(--muted);font-size:10px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.sync-instance-meta{display:flex;align-items:center;justify-content:space-between;gap:8px}.sync-instance-meta>span{padding:3px 7px;border-radius:999px;font-size:9px;font-weight:750}.sync-instance-meta .source{color:var(--accent);background:color-mix(in srgb,var(--accent) 12%,transparent)}.sync-instance-meta .target{color:var(--green);background:color-mix(in srgb,var(--green) 12%,transparent)}.sync-instance-meta small{font-size:9px}.sync-instance-meta .ok{color:var(--green)}.sync-instance-meta .bad{color:var(--red)}.sync-instance-meta .muted{color:var(--muted)}.sync-instance-values{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:5px}.sync-instance-values small{display:grid;gap:2px;color:var(--muted);font-size:9px}.sync-instance-values b{color:var(--text);font-size:10px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.sync-instance-grid footer{padding-top:6px;border-top:1px solid var(--line)}
.sync-probe-pending{display:grid;gap:8px;justify-items:start;padding:12px;border:1px dashed var(--line-strong);border-radius:6px;font-size:12px}.sync-probe-pending span{color:var(--muted)}
.sync-readiness-body{padding:16px 18px;display:grid;align-content:start;gap:13px}
.sync-readiness-body p{display:flex;align-items:center;gap:9px;font-size:12px;margin:0;color:var(--text)}
.sync-readiness-body p span.ok{color:var(--green)}.sync-readiness-body p span.bad{color:var(--orange)}
.sync-readiness-body p small{margin-left:auto;color:var(--muted);font-size:11px}
.sync-readiness-body>small{color:var(--muted);line-height:1.6;font-size:11px}
.sync-metrics-empty{padding:28px 20px;display:grid;justify-items:start;gap:9px;font-size:12px}
.sync-metrics-empty strong{font-size:14px;color:var(--text)}.sync-metrics-empty span{color:var(--muted);line-height:1.5}
.sync-catalog-toolbar{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;font-size:11px;color:var(--muted)}
.sync-catalog-toolbar>div{display:flex;gap:12px}.sync-catalog-toolbar .sync-link:disabled{opacity:.45;cursor:not-allowed}
.sync-filter-select{height:36px;min-width:112px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);font-size:12px;padding:0 8px}.sync-schedule-editor{display:flex;align-items:center;gap:7px}.sync-schedule-editor input[type='time']{height:36px;width:104px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);padding:0 8px;font:inherit;font-size:12px}
.sync-row-actions{display:flex;align-items:center;gap:11px;white-space:nowrap}.sync-row-actions .sync-link:disabled{opacity:.45;cursor:not-allowed}
.sync-config-view{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}
.sync-config-view>div{display:grid;gap:7px;padding:14px;border:1px solid var(--line);border-radius:6px;min-width:0}
.sync-config-view small,.sync-config-view span{color:var(--muted);font-size:11px}
.sync-config-view strong{font-size:13px;overflow-wrap:anywhere}
.sync-recovery-form{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));align-items:start;gap:10px;margin:12px 0}.sync-recovery-form>div{display:grid;grid-auto-rows:max-content;align-content:start;gap:10px;min-height:162px;padding:14px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2)}.sync-recovery-form header{display:grid;gap:5px;min-height:50px}.sync-recovery-form small{color:var(--muted);font-size:11px;line-height:1.45}.sync-recovery-form strong{font-size:13px;line-height:1.35}.sync-recovery-form select{width:100%;min-height:42px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);padding:0 11px;font-family:inherit;font-size:12px;font-weight:500;line-height:1.35}.sync-recovery-form .sync-setting-help{min-height:32px}.sync-recovery-editor{display:grid;gap:10px;margin:14px 0;padding:14px;border:1px solid var(--line);border-radius:6px}.sync-recovery-editor .sync-recovery-form{grid-template-columns:repeat(2,minmax(0,1fr))}.sync-recovery-editor .sync-recovery-form>div{min-height:0}.sync-recovery-editor .sync-button{justify-self:start}.sync-snapshot-speed-card{display:grid;gap:12px;margin-top:14px;padding:16px}.sync-snapshot-speed-card .sync-card-head>div{display:grid;gap:4px}.sync-snapshot-speed-card .sync-card-head small{color:var(--muted);font-size:11px}.sync-snapshot-speed-options{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}.sync-snapshot-speed-options label{display:grid;grid-template-columns:auto 1fr auto;align-items:center;gap:6px 9px;padding:13px;border:1px solid var(--line);border-radius:6px;background:var(--panel-2);cursor:pointer}.sync-snapshot-speed-options label.active{border-color:var(--accent);box-shadow:0 0 0 1px color-mix(in srgb,var(--accent) 35%,transparent)}.sync-snapshot-speed-options input{grid-row:1/3}.sync-snapshot-speed-options span{color:var(--accent);font-size:11px;font-weight:700}.sync-snapshot-speed-options small{grid-column:2/4;color:var(--muted);font-size:11px;line-height:1.45}.sync-snapshot-speed-card>.sync-button{justify-self:start}.sync-live-speed{display:grid;grid-template-columns:minmax(220px,1fr) minmax(190px,260px) auto;align-items:center;gap:12px;padding:12px 14px;border:1px solid color-mix(in srgb,var(--accent) 34%,var(--line));border-radius:7px;background:color-mix(in srgb,var(--accent) 5%,var(--panel-2))}.sync-live-speed>div{display:grid;grid-template-columns:auto 1fr;align-items:baseline;gap:3px 10px}.sync-live-speed>div small{grid-column:1/3;color:var(--muted);font-size:10px}.sync-live-speed>div strong{font-size:14px}.sync-live-speed>div span{color:var(--muted);font-size:11px}.sync-live-speed select{min-height:38px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);padding:0 10px;font:inherit;font-size:12px}
.sync-performance-editor{display:grid;gap:12px;margin:14px 0;padding:14px;border:1px solid color-mix(in srgb,var(--accent) 28%,var(--line));border-radius:8px;background:color-mix(in srgb,var(--accent) 3%,var(--panel-2))}.sync-performance-editor>.sync-card-head{margin:0;padding:0;border:0;flex-wrap:wrap;overflow-wrap:anywhere}.sync-performance-editor>.sync-card-head>div{display:grid;gap:3px}.sync-performance-editor>.sync-card-head small{color:var(--muted);font-size:10px;font-weight:400}.sync-performance-form{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.sync-performance-form label{display:grid;align-content:start;gap:7px;padding:12px;border:1px solid var(--line);border-radius:7px;background:var(--panel)}.sync-performance-form label>span{font-size:11px;font-weight:700}.sync-performance-form input,.sync-performance-form select{width:100%;min-height:40px;padding:0 10px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);font:inherit;font-size:12px}.sync-performance-form small{color:var(--muted);font-size:10px;line-height:1.5}.sync-performance-editor .sync-button{justify-self:start}@media(max-width:700px){.sync-performance-form{grid-template-columns:1fr}}
.sync-object-outcome{min-width:9em;max-width:30em;overflow-wrap:anywhere}.sync-object-outcome ul{padding-inline-start:1.25em}.sync-object-outcome summary{color:var(--orange);cursor:pointer}
.sync-config-object-table{width:100%;border-collapse:collapse;text-align:left;font-size:12px}
.sync-config-object-table th,.sync-config-object-table td{padding:9px 12px;border-bottom:1px solid var(--line);overflow-wrap:anywhere}
.sync-config-object-table th,.sync-config-object-table small{color:var(--muted)}
.sync-config-object-table .danger{color:var(--red)}
.sync-object-editor-card{min-width:0;display:grid;gap:13px;padding:0 17px 17px;border:1px solid var(--line);border-radius:8px}.sync-object-editor-card>.sync-card-head{margin:0 -17px}.sync-object-editor-card>.sync-caption{line-height:1.6}
.sync-select-actions{display:flex;align-items:center;gap:10px;flex-wrap:wrap}.sync-select-actions span{margin-left:auto;color:var(--muted);font-size:11px}.sync-object-editor-card .sync-step-footer{padding-top:13px}
@media(max-width:600px){.sync-welcome{padding:22px}.sync-onboarding-side,.sync-config-view,.sync-recovery-form,.sync-snapshot-speed-options,.sync-live-speed,.sync-probe-values,.sync-resource-grid,.sync-instance-grid,.sync-engine-picker{grid-template-columns:1fr}.sync-onboarding-steps li{grid-template-columns:1fr;gap:4px}.sync-instance-groups header{align-items:flex-start;flex-direction:column}}

.sync-compare-table{min-width:980px!important}.sync-compare-state{display:inline-flex;align-items:center;width:max-content;padding:5px 9px;border-radius:14px;background:var(--panel-2);color:var(--muted);font-size:11px;font-weight:750}.sync-compare-state.equal{color:var(--green);background:color-mix(in srgb,var(--green) 12%,transparent)}.sync-compare-state.different{color:var(--red);background:color-mix(in srgb,var(--red) 12%,transparent)}.sync-compare-state.running{color:var(--accent);background:color-mix(in srgb,var(--accent) 12%,transparent)}
.sync-files .sync-link{display:inline-flex;align-items:center;gap:5px;padding:7px 9px;border:1px solid var(--line);border-radius:5px;background:var(--panel-2)}

.sync-section-tabs{display:flex;gap:6px;flex-wrap:wrap;padding:6px;background:var(--panel);border:1px solid var(--line);border-radius:9px;align-self:start;width:fit-content;max-width:100%}.sync-section-tabs>a{display:inline-flex;align-items:center;min-height:36px;padding:0 14px;border:1px solid transparent;border-radius:6px;color:var(--muted);font-size:13px;font-weight:600;text-decoration:none}.sync-section-tabs>a:hover{color:var(--text);background:var(--panel-2)}.sync-section-tabs>a[aria-current]{color:var(--text);border-color:color-mix(in srgb,var(--accent) 32%,var(--line));background:color-mix(in srgb,var(--accent) 10%,var(--panel))}.sync-section-tabs>a:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.sync-page-help{padding:14px 18px;color:var(--muted);font-size:13px}.sync-page-help summary{cursor:pointer;color:var(--text);font-weight:600}.sync-page-help p{margin:10px 0 0;line-height:1.7}
.sync-settings-layout{display:grid;grid-template-columns:minmax(0,1.8fr) minmax(280px,1fr);gap:14px;align-items:start}.sync-license-card{grid-column:1/-1;display:grid;grid-template-columns:minmax(260px,1.15fr) minmax(460px,2fr) auto;align-items:center;gap:22px;padding:20px}.sync-license-main{display:flex;align-items:center;gap:13px;min-width:0}.sync-license-main>div{display:grid;gap:3px;min-width:0}.sync-license-main small,.sync-license-facts small{color:var(--muted);font-size:10px}.sync-license-main h2{margin:0;font-size:19px}.sync-license-main p{margin:0;color:var(--muted);font-size:11px;line-height:1.5}.sync-license-icon{display:grid;place-items:center;flex:0 0 auto;width:46px;height:46px;border:1px solid var(--line);border-radius:11px;background:var(--panel-2);color:var(--muted)}.sync-license-icon.ok{color:var(--green);border-color:color-mix(in srgb,var(--green) 35%,var(--line));background:color-mix(in srgb,var(--green) 9%,var(--panel-2))}.sync-license-icon.warn{color:var(--orange);border-color:color-mix(in srgb,var(--orange) 35%,var(--line));background:color-mix(in srgb,var(--orange) 9%,var(--panel-2))}.sync-license-icon.bad{color:var(--red);border-color:color-mix(in srgb,var(--red) 35%,var(--line));background:color-mix(in srgb,var(--red) 9%,var(--panel-2))}.sync-license-facts{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px}.sync-license-facts article{display:grid;gap:3px;padding-left:14px;border-left:1px solid var(--line);min-width:0}.sync-license-facts strong{font-size:13px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.sync-license-facts span,.sync-license-action span{color:var(--muted);font-size:10px}.sync-license-action{display:grid;justify-items:end;gap:6px;max-width:180px;text-align:right}.sync-settings-primary{min-height:220px}.sync-settings-account{grid-column:1/-1}.sync-password-form{grid-template-columns:repeat(3,minmax(0,1fr))}.sync-password-action{grid-column:1/-1;display:flex;align-items:center;justify-content:space-between;gap:14px}.sync-password-action span{color:var(--muted);font-size:11px}
.sync-datasource-layout{display:grid;grid-template-columns:minmax(320px,.85fr) minmax(600px,1.7fr);gap:14px;align-items:start}.sync-datasource-layout table small{max-width:260px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.sync-datasource-layout .sync-option{margin:12px 0}.sync-row-actions .bad{color:var(--red)}@media(max-width:1080px){.sync-datasource-layout{grid-template-columns:1fr}}
@media(max-width:1100px){.sync-license-card{grid-template-columns:1fr}.sync-license-action{justify-items:start;max-width:none;text-align:left}.sync-license-facts article:first-child{padding-left:0;border-left:0}}
@media(max-width:900px){.sync-settings-layout{grid-template-columns:1fr}}
@media(max-width:620px){.sync-license-facts{grid-template-columns:1fr}.sync-license-facts article{padding:9px 0 0;border-left:0;border-top:1px solid var(--line)}}
@media(max-width:760px){.sync-password-form{grid-template-columns:1fr}.sync-password-action{align-items:flex-start;flex-direction:column}}
.sync-oracle-guide{border:1px solid var(--line);border-radius:7px;background:var(--panel-2);overflow:hidden}.sync-oracle-guide>summary{display:flex;justify-content:space-between;align-items:center;gap:12px;padding:13px 15px;cursor:pointer;list-style:none}.sync-oracle-guide>summary::-webkit-details-marker{display:none}.sync-oracle-guide>summary span{display:grid;gap:3px}.sync-oracle-guide>summary small{color:var(--muted);font-size:10px;font-weight:400}.sync-oracle-guide>summary b{color:var(--accent);font-size:11px}.sync-oracle-guide>summary b i,.sync-oracle-guide>summary b em{font:inherit;font-style:normal}.sync-oracle-guide>summary b em,.sync-oracle-guide[open]>summary b i{display:none}.sync-oracle-guide[open]>summary b em{display:inline}.sync-oracle-guide[open]>summary{border-bottom:1px solid var(--line)}.sync-oracle-guide-body{display:grid;grid-template-columns:minmax(260px,.75fr) minmax(0,1.5fr);gap:14px;padding:15px}.sync-oracle-guide-body>div{min-width:0}.sync-oracle-guide ol{display:grid;gap:7px;margin:10px 0 0;padding-left:20px;color:var(--muted);font-size:11px;line-height:1.5}.sync-code-head{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:8px}.sync-oracle-guide pre{max-height:360px;overflow:auto;margin:0;padding:12px;border:1px solid var(--line);border-radius:6px;background:var(--panel-3);color:var(--text);font:10px/1.6 ui-monospace,SFMono-Regular,Consolas,monospace;white-space:pre-wrap}.sync-checks+.sync-oracle-guide{margin-top:14px}
.sync-sql-sections{display:grid;gap:14px;min-width:0}.sync-grant-script{padding:10px;border:1px solid var(--line);border-left:3px solid var(--accent);border-radius:6px;background:var(--panel-3)}.sync-grant-script .sync-code-head>span:last-child{display:flex;gap:12px;align-items:center;white-space:nowrap}.sync-grant-script details{margin-top:8px}.sync-grant-script summary{cursor:pointer;color:var(--muted);font-size:11px}.sync-sql-sections section{min-width:0}.sync-code-head>span{display:grid;gap:3px}.sync-code-head small{color:var(--muted);font-size:10px;font-weight:400}.sync-permission-groups{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-top:14px}.sync-permission-groups article{min-width:0;padding:10px;border:1px solid var(--line);border-left:3px solid var(--muted);border-radius:6px;background:var(--panel-3)}.sync-permission-groups article.level-required{border-left-color:var(--red)}.sync-permission-groups article.level-conditional{border-left-color:var(--orange)}.sync-permission-groups article.level-monitoring{border-left-color:var(--accent)}.sync-permission-groups article.level-unneeded{border-left-color:var(--muted)}.sync-permission-groups header{display:flex;align-items:center;justify-content:space-between;gap:8px}.sync-permission-groups header span{padding:2px 6px;border-radius:9px;background:var(--panel-2);color:var(--muted);font-size:9px}.sync-permission-groups p{margin:7px 0;color:var(--muted);font-size:10px;line-height:1.5}.sync-permission-groups ul{display:grid;gap:5px;margin:0;padding-left:17px;color:var(--text);font-size:10px;line-height:1.45}
@media(max-width:800px){.sync-oracle-guide-body{grid-template-columns:1fr}.sync-permission-groups{grid-template-columns:1fr}}
.sync-modal-backdrop{position:fixed;inset:0;z-index:1000;display:grid;place-items:center;padding:24px;background:rgba(7,18,25,.58);backdrop-filter:blur(7px)}
.sync-compare-dialog{width:min(720px,100%)}.sync-compare-presets{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.sync-compare-object-filters{display:grid;grid-template-columns:minmax(0,1fr) 150px;gap:8px}.sync-compare-object-filters input,.sync-compare-object-filters select{height:36px;background:var(--panel-3);border:1px solid var(--line);border-radius:5px;padding:7px 10px;color:var(--text);font:inherit}.sync-compare-object-list{max-height:min(42vh,390px);overflow:auto;border:1px solid var(--line);border-radius:6px;background:var(--panel-2)}.sync-compare-object-list label{display:flex;align-items:flex-start;gap:10px;padding:10px 12px;border-bottom:1px solid var(--line);cursor:pointer}.sync-compare-object-list label:last-child{border-bottom:0}.sync-compare-object-list input{width:15px;height:15px;margin-top:3px}.sync-compare-object-list span{display:grid;gap:3px;min-width:0}.sync-compare-object-list strong{overflow-wrap:anywhere}.sync-compare-object-list small,.sync-compare-selection-summary{color:var(--muted);font-size:11px}.sync-compare-object-list .sync-caption{padding:18px;text-align:center}.sync-compare-selection-summary{margin:0}
.sync-confirm-dialog{width:min(520px,100%);overflow:hidden;border:1px solid var(--line);border-radius:14px;background:var(--panel);color:var(--text);box-shadow:0 24px 70px rgba(0,0,0,.36)}
.sync-delete-dialog .sync-confirm-body{gap:8px;overflow-wrap:anywhere}
.sync-delete-dialog .sync-confirm-body>p{font-size:14px}
.sync-delete-dialog .sync-confirm-icon.danger{background:var(--panel-2);border-color:var(--line)}
.sync-delete-dialog .sync-button.danger{background:var(--red);border-color:var(--red);color:var(--panel)}
.sync-error-dialog {
  position: fixed;
  inset: 0;
  width: min(480px, calc(100% - 32px));
  max-height: calc(100% - 32px);
  margin: auto;
  padding: 0;
}
.sync-error-dialog[open] { display: flex; flex-direction: column; }
.sync-error-dialog::backdrop { background: rgba(7, 18, 25, .58); }
.sync-error-dialog > header, .sync-error-dialog > footer { flex-shrink: 0; }
.sync-error-dialog .sync-confirm-body { overflow: auto; }
.sync-error-dialog .sync-confirm-body > p { color: var(--text); font-size: 14px; white-space: pre-wrap; overflow-wrap: anywhere; }
.sync-diff-preview-dialog{width:min(1000px,100%);max-height:85vh;display:flex;flex-direction:column}.sync-diff-preview-dialog header{flex-shrink:0}.sync-diff-preview-dialog header button{margin-left:auto}.sync-diff-preview-dialog .sync-confirm-body{min-height:0;overflow:auto;gap:10px}.sync-diff-preview-dialog .sync-log{margin:0;max-height:55vh;white-space:pre;overflow:auto}.sync-diff-preview-name{overflow-wrap:anywhere}
.sync-confirm-dialog header{display:flex;align-items:center;gap:13px;padding:22px 24px 18px;border-bottom:1px solid var(--line)}.sync-confirm-dialog header>div:last-child{display:grid;gap:3px}.sync-confirm-dialog header small{color:var(--accent);font-size:10px;font-weight:750;letter-spacing:.08em}.sync-confirm-dialog h2{margin:0;font-size:20px;line-height:1.25}.sync-confirm-icon{display:grid;place-items:center;width:42px;height:42px;border-radius:11px;color:var(--accent);background:color-mix(in srgb,var(--accent) 13%,var(--panel-2));border:1px solid color-mix(in srgb,var(--accent) 28%,var(--line))}
.sync-confirm-body{display:grid;gap:16px;padding:20px 24px}.sync-confirm-body>p{margin:0;color:var(--muted);font-size:12px;line-height:1.7}.sync-confirm-body>p strong{color:var(--text)}.sync-confirm-flow{display:grid;grid-template-columns:1fr auto 1fr;align-items:center;gap:12px}.sync-confirm-flow span{display:grid;gap:4px;padding:12px 13px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2);color:var(--muted);font-size:10px}.sync-confirm-flow b{color:var(--text);font-size:12px;overflow-wrap:anywhere}.sync-confirm-flow i{color:var(--accent);font-style:normal;font-weight:750}.sync-confirm-body ul{display:grid;gap:9px;margin:0;padding:0;list-style:none}.sync-confirm-body li{position:relative;padding-left:18px;color:var(--muted);font-size:12px}.sync-confirm-body li:before{content:'✓';position:absolute;left:0;color:var(--green);font-weight:800}.sync-confirm-warning{display:flex;align-items:flex-start;gap:9px;padding:11px 12px;border-radius:7px;color:var(--orange);background:color-mix(in srgb,var(--orange) 10%,var(--panel-2));font-size:11px;line-height:1.55}.sync-confirm-warning svg{flex:0 0 auto;margin-top:1px}.sync-confirm-dialog footer{display:flex;justify-content:flex-end;gap:9px;padding:15px 24px;border-top:1px solid var(--line);background:color-mix(in srgb,var(--panel-2) 76%,transparent)}
.sync-resync-dialog{width:min(600px,100%);border-color:color-mix(in srgb,var(--red) 38%,var(--line))}.sync-confirm-icon.danger{color:var(--red);background:color-mix(in srgb,var(--red) 12%,var(--panel-2));border-color:color-mix(in srgb,var(--red) 28%,var(--line))}.sync-resync-objects{display:grid;gap:8px;padding:12px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2)}.sync-resync-objects>strong{font-size:11px}.sync-resync-objects ul{max-height:138px;overflow:auto;padding-right:4px}.sync-resync-objects li{font-family:ui-monospace,SFMono-Regular,Consolas,monospace}.sync-danger-check{display:grid;grid-template-columns:16px minmax(0,1fr);align-items:start;gap:9px;color:var(--text);font-size:12px;line-height:1.5;cursor:pointer}.sync-check input[type='checkbox'],.sync-option input[type='checkbox'],.sync-danger-check input[type='checkbox']{appearance:auto;box-sizing:border-box;flex:0 0 16px;width:16px;height:16px;min-width:16px;min-height:16px;margin:1px 0 0;padding:0;border:0;border-radius:3px;background:transparent;box-shadow:none}.sync-danger-check input[type='checkbox']{accent-color:var(--red)}.sync-confirm-input{display:grid;gap:6px;color:var(--muted);font-size:11px}.sync-confirm-input input{height:40px;padding:0 11px;border:1px solid var(--line);border-radius:7px;background:var(--panel-3);color:var(--text);font-size:12px}.sync-confirm-input input:focus{border-color:var(--red);outline:2px solid color-mix(in srgb,var(--red) 15%,transparent)}
.sync-clone-dialog .sync-confirm-input input:focus{border-color:var(--accent);outline-color:color-mix(in srgb,var(--accent) 15%,transparent)}
@media(max-width:560px){.sync-modal-backdrop{padding:14px}.sync-confirm-dialog header,.sync-confirm-body{padding-left:18px;padding-right:18px}.sync-confirm-flow{grid-template-columns:1fr}.sync-confirm-flow i{display:none}.sync-confirm-dialog footer{padding:14px 18px}}

.sync-history-card{display:grid;gap:14px}.sync-history-toolbar{display:flex;align-items:end;gap:12px;flex-wrap:wrap}.sync-history-toolbar label{display:grid;gap:5px;min-width:240px;color:var(--muted);font-size:11px}.sync-history-toolbar select{min-height:38px;padding:0 10px;border:1px solid var(--line);border-radius:6px;background:var(--panel);color:var(--text)}.sync-history-toolbar>span{margin-left:auto;color:var(--muted);font-size:11px}.sync-history-ranges{display:flex;padding:3px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2)}.sync-history-ranges button{padding:7px 11px;border:0;border-radius:5px;background:transparent;color:var(--muted);cursor:pointer}.sync-history-ranges button.active{background:var(--accent);color:white}.sync-history-summary{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px}.sync-history-summary article{display:grid;gap:5px;padding:11px;border:1px solid var(--line);border-radius:7px;background:var(--panel-2)}.sync-history-summary small{color:var(--muted);font-size:10px}.sync-history-summary strong{font-size:13px}.sync-history-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.sync-history-grid>*:last-child:nth-child(odd){grid-column:1/-1}@media(max-width:800px){.sync-history-grid{grid-template-columns:1fr}.sync-history-grid>*:last-child:nth-child(odd){grid-column:auto}.sync-history-summary{grid-template-columns:repeat(2,minmax(0,1fr))}.sync-history-toolbar>span{width:100%;margin-left:0}}@media(max-width:520px){.sync-history-summary{grid-template-columns:1fr}.sync-history-toolbar label{min-width:100%;width:100%}}
.sync-target-table-setup,.sync-target-table-editor{display:grid;gap:13px;padding:15px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2)}.sync-target-table-editor{margin-top:14px}.sync-target-table-setup>.sync-card-head,.sync-target-table-editor>.sync-card-head{padding:0;border:0}.sync-target-table-setup>.sync-card-head>div,.sync-target-table-editor>.sync-card-head>div{display:grid;gap:3px}.sync-target-table-setup>.sync-card-head small,.sync-target-table-editor>.sync-card-head small{color:var(--muted);font-size:10px;font-weight:400}.sync-target-table-options{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:9px}.sync-target-table-options label{position:relative;display:grid;align-content:start;gap:5px;min-height:98px;padding:13px;border:1px solid var(--line);border-radius:7px;background:var(--panel);cursor:pointer}.sync-target-table-options label.active{border-color:var(--accent);box-shadow:0 0 0 2px color-mix(in srgb,var(--accent) 13%,transparent)}.sync-target-table-options input{position:absolute;top:12px;right:12px;width:15px;height:15px;accent-color:var(--accent)}.sync-target-table-options strong{padding-right:24px;font-size:12px}.sync-target-table-options span{width:max-content;padding:2px 6px;border-radius:9px;background:color-mix(in srgb,var(--accent) 10%,transparent);color:var(--accent);font-size:9px}.sync-target-table-options small{color:var(--muted);font-size:10px;line-height:1.5}.sync-target-table-options.compact label{min-height:74px}.sync-ddl-editor{display:grid;gap:6px;color:var(--muted);font-size:10px}.sync-ddl-editor textarea{min-height:148px;resize:vertical;padding:11px;border:1px solid var(--line);border-radius:7px;background:var(--panel-3);color:var(--text);font:11px/1.55 ui-monospace,SFMono-Regular,Consolas,monospace}.sync-ddl-editor textarea:focus{border-color:var(--accent);outline:2px solid color-mix(in srgb,var(--accent) 14%,transparent)}@media(max-width:820px){.sync-target-table-options{grid-template-columns:1fr}}

.sync-statistics-note{margin-top:6px;color:var(--muted);font-size:11px;line-height:1.5;overflow-wrap:anywhere}.sync-statistics-note.bad{color:var(--red)}.sync-statistics-note summary{cursor:pointer}.sync-statistics-note small{display:block;margin-top:5px}
.sync-task-pagination{position:static;font-size:12px;padding:12px 16px}.sync-task-pagination>div{flex-wrap:wrap;gap:8px}.sync-task-pagination label{display:flex;align-items:center;gap:6px;white-space:nowrap}.sync-task-pagination .sync-filter-select{width:auto;min-width:60px}.sync-task-pagination .sync-button{white-space:nowrap}

/* Keep actions reachable at laptop widths while preserving horizontal scrolling. */
.sync-action-table th:last-child,.sync-action-table td:last-child{position:sticky;right:0;z-index:2;background:var(--panel);box-shadow:-6px 0 8px -8px rgba(0,0,0,.3)}
.sync-action-table th:last-child{z-index:3;background:var(--panel-2)}
.sync-action-table td:last-child{vertical-align:top}
.sync-task-table,.sync-datasource-table{table-layout:fixed;min-width:860px!important}
.sync-task-table th:nth-child(1){width:29%}.sync-task-table th:nth-child(2){width:25%}.sync-task-table th:nth-child(3){width:7%}.sync-task-table th:nth-child(4){width:9%}.sync-task-table th:nth-child(5){width:10%}.sync-task-table th:last-child{width:20%}
.sync-datasource-table th:nth-child(1){width:21%}.sync-datasource-table th:nth-child(2){width:21%}.sync-datasource-table th:nth-child(3){width:15%}.sync-datasource-table th:nth-child(4){width:8%}.sync-datasource-table th:nth-child(5){width:20%}.sync-datasource-table th:last-child{width:15%}
.sync-read-notice{display:flex;gap:8px;align-items:baseline;justify-content:space-between;flex-wrap:wrap;padding:10px 16px;background:var(--panel-2);border-bottom:1px solid var(--line);color:var(--text);font-size:12px}
.sync-task-title,.sync-task-name.sync-link {
  font-family: inherit;
  font-size: 13px;
  font-weight: 650;
  line-height: 18px;
  overflow-wrap: anywhere;
}
.sync-task-name.sync-link{max-width:100%;text-align:left;white-space:normal}.sync-task-name + .sync-test-badge{margin-inline-start:5px}
.sync-task-target,.sync-card td .sync-task-target {
  display: block;
  color: var(--muted);
  font-family: inherit;
  font-size: 12px;
  font-weight: 400;
  line-height: 17px;
  white-space: normal;
  overflow-wrap: anywhere;
}
.sync-action-table td{overflow-wrap:anywhere}.sync-action-table td>b,.sync-action-table td>small{white-space:normal}.sync-task-table td small:not(.sync-task-target){font-size:10px}.sync-action-table .sync-row-actions{gap:9px;align-items:start}
.sync-more{color:var(--accent);font-size:12px}.sync-more summary{cursor:pointer;white-space:nowrap;list-style:none;font-weight:650;padding:3px 0}.sync-more summary::after{content:' ▾'}.sync-more[open] summary::after{content:' ▴'}.sync-more>div{display:grid;justify-items:start;gap:10px;padding:12px 0 4px;white-space:normal}.sync-more button{text-align:left}.sync-danger-actions>div{display:flex;flex-wrap:wrap}
.sync-row-actions>.sync-more>summary{display:flex;align-items:center;box-sizing:border-box;min-height:28px;margin:0;padding:5px 0;font-family:inherit;font-size:12px;font-weight:700;line-height:18px}
.sync-row-actions>.sync-more>summary::after{margin-left:4px}
.sync-more>summary::-webkit-details-marker{display:none}
.sync-card-head>.sync-task-actions{align-items:flex-start}
.sync-task-actions>.sync-more>summary{display:flex;padding:8px 12px;font-weight:650;line-height:18px}
.sync-more summary:focus-visible,.sync-recent-task:focus-visible{outline:2px solid var(--accent);outline-offset:3px}
.sync-list-toolbar{display:flex;gap:10px;padding:14px 18px;align-items:center;flex-wrap:wrap}.sync-list-toolbar input{flex:1;min-width:180px}.sync-list-toolbar select{width:140px}.sync-list-toolbar input,.sync-list-toolbar select{padding:9px 10px;border:1px solid var(--line);border-radius:6px;background:var(--panel);color:var(--text);font-size:12px}
.sync-datasource-table .sync-row-actions{flex-wrap:wrap;row-gap:2px}
.sync-datasource-list .sync-source-action{padding-inline:5px;border:1px solid transparent;border-radius:5px}
.sync-datasource-list .sync-source-action.recommended{border-color:var(--line);background:var(--panel-2)}
.sync-probe-result{display:grid;gap:2px;margin-top:4px}
.sync-datasource-list .sync-card-head>div{display:grid;gap:4px}.sync-datasource-list .sync-card-head small{color:var(--muted);font-size:11px}.sync-datasource-list .ok{color:var(--green)}.sync-datasource-list .bad{color:var(--red)}.sync-connection-error{font-size:11px;white-space:normal;max-width:220px}.sync-connection-error summary{cursor:pointer;color:var(--red)}
.sync-field-error{color:var(--red)!important;font-size:11px!important}.sync-form [aria-invalid=true]{border-color:var(--red);box-shadow:0 0 0 1px var(--red)}
.sync-create-review{padding:16px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2)}.sync-create-review h3{margin:0 0 12px;font-size:14px}.sync-create-review p{color:var(--muted);font-size:12px;margin:12px 0 0}.sync-create-review dl,.sync-runtime-info dl{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;margin:0}.sync-create-review dt,.sync-runtime-info dt{font-size:11px;color:var(--muted)}.sync-create-review dd,.sync-runtime-info dd{font-size:12px;margin:5px 0 0;overflow-wrap:anywhere}.sync-runtime-info{grid-column:1/-1}.sync-runtime-info dl{padding:18px;grid-template-columns:repeat(3,minmax(0,1fr))}.sync-runtime-info dd small{display:block;margin-top:4px;color:var(--muted);font-size:10px}
.sync-create-review>header{display:flex;align-items:baseline;flex-wrap:wrap;justify-content:space-between;gap:8px;margin-bottom:14px}
.sync-create-review>header h3{margin:0}.sync-create-review>header span{color:var(--muted);font-size:12px}
.sync-review-mappings{max-height:285px;overflow:auto;margin-top:16px;border:1px solid var(--line);border-radius:6px;background:var(--panel)}
.sync-review-mappings:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.sync-review-mappings table{width:100%;border-spacing:0;table-layout:fixed;font-size:12px}
.sync-review-mappings th,.sync-review-mappings td{padding:8px 10px;vertical-align:top;text-align:left;overflow-wrap:anywhere}
.sync-review-mappings thead th{position:sticky;top:0;z-index:1;color:var(--muted);background:var(--panel-2);border-bottom:1px solid var(--line)}
.sync-review-mappings thead th:nth-child(3){width:60px}.sync-review-mappings tbody tr+tr>*{border-top:1px solid var(--line)}
.sync-review-mappings small{display:block;margin-top:3px;color:var(--muted);font-weight:400}
.sync-name-summary{display:flex;align-items:center;flex-wrap:wrap;gap:8px 16px;margin-top:12px;color:var(--muted);font-size:13px}
.sync-review-mappings .sync-name-matched{color:var(--accent)}
.sync-name-choice{display:block;width:100%;max-width:100%;margin-top:5px;padding:6px;color:var(--text);background:var(--panel);border:1px solid var(--orange);border-radius:5px}
.sync-monitor-live .sync-card-head p{margin:4px 0 0}
.sync-monitor-live-body{display:grid;gap:12px;padding:14px}
.sync-monitor-live-body>p{margin:0}
.sync-monitor-live .sync-monitor-selector>label{min-width:0;width:min(100%,380px)}
.sync-monitor-live .sync-monitor-selector>label select{width:100%;min-width:0}
.sync-monitor-live .sync-monitor-selector>span{margin-left:0;align-self:center}
.sync-monitor-live .sync-monitor-selector>span.warn{color:var(--orange)}
.sync-monitor-live .sync-monitor-current,.sync-history-card .sync-history-counts{grid-template-columns:repeat(auto-fit,minmax(min(140px,100%),1fr))}
.sync-monitor-current strong{overflow-wrap:anywhere}
.sync-monitor-live-actions{display:flex;align-items:center;flex-wrap:wrap;gap:12px}
.sync-monitor-live-actions small{color:var(--muted);font-size:11px}
.sync-monitor-runtime .sync-runtime-row{grid-template-columns:minmax(150px,1.2fr) repeat(3,minmax(0,1fr))}
.sync-monitor-details>summary{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:13px 17px;list-style:none;cursor:pointer}
.sync-monitor-details>summary::-webkit-details-marker{display:none}
.sync-monitor-details>summary:hover{background:var(--panel-2)}
.sync-monitor-details>summary:focus-visible{outline:2px solid var(--accent);outline-offset:-2px}
.sync-monitor-details[open]>summary{border-bottom:1px solid var(--line)}
.sync-monitor-details-label{display:grid;min-width:0;gap:3px;line-height:1.4;overflow-wrap:anywhere}
.sync-monitor-details-label strong{font-size:14px}
.sync-monitor-details-label small{color:var(--muted);font-size:12px}
.sync-monitor-details-action{display:inline-flex;flex:none;align-items:center;gap:5px;color:var(--accent);font-size:12px;font-weight:650;white-space:nowrap}
.sync-monitor-details-action>span:nth-child(2),.sync-monitor-details[open] .sync-monitor-details-action>span:first-child{display:none}
.sync-monitor-details[open] .sync-monitor-details-action>span:nth-child(2){display:inline}
.sync-monitor-details[open] .sync-monitor-details-action>svg{transform:rotate(90deg)}
.sync-monitor-details>.sync-secondary-trends{padding:14px 17px}
.sync-overview-sampling[open]>summary{margin-bottom:12px}
@media(max-width:800px){.sync-monitor-runtime .sync-runtime-row{grid-template-columns:repeat(2,minmax(0,1fr))}}
.sync-license-facts .sync-license-date{font-size:12px;overflow:visible;white-space:normal;text-overflow:clip;line-height:1.5}.sync-license-card{grid-template-columns:minmax(180px,1fr) minmax(400px,2fr) minmax(110px,.5fr);gap:16px}.sync-license-facts article{padding-left:10px}
.sync-overview-stats{grid-template-columns:repeat(4,minmax(0,1fr))}.sync-overview-sampling .sync-caption{padding:0 18px 12px}.sync-overview-sampling .sync-stats{padding:0 18px 18px}.sync-recent-task{width:100%;display:grid;gap:4px;background:none;border:0;border-bottom:1px solid var(--line);padding:10px 0;text-align:left;cursor:pointer;color:var(--muted);font-size:11px}.sync-recent-task:last-child{border:0}.sync-recent-task:hover b{color:var(--accent)}.sync-history-summary article small{line-height:1.4}
@media(max-width:1300px){.sync-license-card{grid-template-columns:1fr}.sync-license-action{justify-items:start;max-width:none;text-align:left}.sync-license-facts{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media(max-width:800px){.sync-overview-stats{grid-template-columns:repeat(2,minmax(0,1fr))}.sync-runtime-info dl{grid-template-columns:1fr}.sync-card-head>div:has(input){flex-wrap:wrap;gap:8px}.sync-list-toolbar{padding:12px}.sync-create-review dl{grid-template-columns:1fr}}
.sync-datasource-dialog{display:flex;flex-direction:column;width:min(100%,560px);max-height:calc(100dvh - 48px);min-height:0}
.sync-datasource-dialog>.sync-card-head,.sync-datasource-dialog-actions{flex-shrink:0}
.sync-datasource-dialog-body{display:grid;gap:14px;min-height:0;padding:18px;overflow:auto;overscroll-behavior:contain}
.sync-datasource-dialog .sync-form{grid-template-columns:repeat(2,minmax(0,1fr))}
.sync-datasource-dialog .sync-form label{min-width:0}
.sync-datasource-dialog-body>p,.sync-datasource-dialog-body>.sync-option{margin:0}
.sync-datasource-dialog-actions{display:grid;justify-items:end;gap:10px;border-top:1px solid var(--line);padding:14px 18px;background:var(--panel-2)}
.sync-datasource-dialog-actions>.sync-alert{justify-self:stretch;overflow-wrap:anywhere}
.sync-compare-object-filters>input:only-child{grid-column:1/-1}
@media(max-width:560px){.sync-datasource-dialog .sync-form,.sync-license-facts{grid-template-columns:1fr}}

.sync-parameter-group{min-width:0;border:1px solid var(--line);border-radius:7px;margin:14px 0;padding:14px}.sync-parameter-group legend{padding:0 7px;color:var(--text);font-size:12px;font-weight:650}
.sync-instance-tasks{margin-top:8px}.sync-instance-tasks summary{cursor:pointer;color:var(--accent)}.sync-instance-tasks ul{max-height:200px;overflow:auto;padding:4px 0 4px 18px}.sync-instance-tasks li{padding:4px 0}
.sync-connection-banner{display:grid;gap:5px;background:var(--accent-soft);border:1px solid var(--accent);border-radius:7px;padding:12px 14px;margin:14px 0;color:var(--text);font-size:12px}.canvas-connection-summary .sync-link{justify-self:start}.sync-connection-banner span{color:var(--muted);font-size:11px}.sync-saved-password{color:var(--green)!important}
.sync-row-key{margin:8px 0 0 23px;flex-wrap:wrap;font-size:12px}.sync-row-key small{flex-basis:100%}.sync-snapshot-key{margin:6px 0 0 23px;width:calc(100% - 23px);max-width:520px}
.sync-key-help{margin:8px 0 0 23px;display:flex;gap:8px;align-items:center;flex-wrap:wrap;color:var(--muted);font-size:12px}.sync-key-help select{max-width:100%;background:var(--panel);color:var(--text);border:1px solid var(--line);padding:4px}
.sync-log.sync-compare-log{box-sizing:border-box;height:420px;max-height:420px;overscroll-behavior:contain}
@media(max-width:800px){.sync-log.sync-compare-log{height:320px;max-height:320px}}
.sync-login-setting{display:flex;align-items:center;justify-content:space-between;gap:16px;margin-top:4px}.sync-login-setting div{display:grid;gap:4px}.sync-login-setting small{color:var(--muted);font-size:12px;line-height:1.5}.sync-switch{position:relative;flex:0 0 auto;width:40px;height:22px;border:1px solid var(--line);border-radius:11px;background:var(--panel-3);padding:0;cursor:pointer}.sync-switch i{position:absolute;top:3px;left:3px;width:14px;height:14px;border-radius:50%;background:var(--muted);transition:transform .15s ease}.sync-switch.on{border-color:var(--accent);background:var(--accent)}.sync-switch.on i{background:#fff;transform:translateX(18px)}.sync-switch:disabled{cursor:not-allowed;opacity:.5}
@media(max-width:600px){
  .sync-panel .sync-action-table{display:block;width:100%;min-width:0!important}
  .sync-action-table thead{position:absolute;width:1px;height:1px;overflow:hidden;clip-path:inset(50%);white-space:nowrap}
  .sync-action-table tbody{display:grid;gap:10px;padding:10px}
  .sync-action-table tbody tr{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px 14px;padding:12px;border:1px solid var(--line);border-radius:9px;background:var(--panel-2)}
  .sync-action-table tbody td{display:block;min-width:0;width:auto!important;padding:0;border:0;overflow-wrap:anywhere}
  .sync-action-table td:first-child,.sync-action-table td:last-child{grid-column:1/-1}
  .sync-action-table td:last-child{position:static;background:none;box-shadow:none;border-top:1px solid var(--line);padding-top:9px}
  .sync-action-table td[data-mobile-label]::before{content:attr(data-mobile-label);display:block;color:var(--muted);font-size:11px;margin-bottom:3px}
  .sync-action-table .sync-task-name{text-align:left;white-space:normal;max-width:100%}
  .sync-action-table .sync-row-actions{flex-wrap:wrap}
  .sync-action-table .sync-schedule-editor select,.sync-action-table .sync-schedule-editor input{max-width:100%;min-width:0}
  .sync-card:has(.sync-action-table) > .sync-card-head{flex-direction:column;align-items:stretch;gap:8px}
  .sync-action-table .sync-more>div{position:static;box-shadow:none}
}

</style>

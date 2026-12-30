// Copyright 2026 TenSafe, Inc.
export interface ProgressActivity {
  phase: 'snapshot_preparing' | 'snapshot' | 'incremental' | 'view_refresh' | 'writing';
  snapshot_complete?: boolean;
  objects_done?: number;
  objects?: number;
  objects_reading?: number;
  // the rows of the snapshot are not known ahead: its progress is its objects
  percent_unknown?: boolean;
  written_snapshot_rows?: number;
  written_change_rows?: number;
  total_snapshot_rows_written?: number;
  total_change_rows_written?: number;
  inflight_txns?: number;
  held_views?: number;
  incremental_ready?: boolean;
  capture_stopped?: boolean;
  capture_started_at?: string;
  recorded_at?: string;
}

export interface PipelineHealth {
  status: 'healthy' | 'recovering' | 'blocked' | 'waiting';
  source_cdc?: boolean;
  capture_instance?: string;
  since?: string;
  last_failure_at?: string;
  last_error?: string;
  retry_count: number;
  duration_seconds: number;
}

const liveSampleSeconds = 30;

// A missing counter and a measured zero are different. Older TiCDC builds can
// report total rows without a per-table or per-operation breakdown.
export interface NativeWrites {
  rows?: number;
  inserted_rows?: number;
  updated_rows?: number;
  deleted_rows?: number;
  bytes?: number;
  rows_per_second?: number;
  bytes_per_second?: number;
  partial?: boolean;
  table_partial?: boolean;
  stale?: boolean;
  sampled_at?: string;
  reason?: string;
}

export interface NativeFrontier {
  checkpoint_ts: string;
  resolved_ts: string;
  checkpoint_time?: string;
  resolved_time?: string;
  observed_at: string;
  caught_up: boolean;
  state: string;
  lag_ms: number;
}

export function hasNativeBreakdown(sample?: NativeWrites) {
  return sample?.inserted_rows != null || sample?.updated_rows != null || sample?.deleted_rows != null;
}

export function nativeCount(value?: number | null, partial?: boolean) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—';
  return (partial ? '≥ ' : '') + value.toLocaleString();
}

export function nativeBytes(value?: number, partial?: boolean) {
  if (value == null || !Number.isFinite(value) || value < 0) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  const unit = Math.min(units.length - 1, Math.floor(Math.log2(Math.max(1, value)) / 10));
  const n = (value / 1024 ** unit).toLocaleString(undefined, { maximumFractionDigits: 2 });
  return (partial ? '≥ ' : '') + (value > 0 && n === '0' ? '< 0.01' : n) + ' ' + units[unit];
}

export function nativeFrontierLabel(point: NativeFrontier, taskState: string, now: number) {
  if (taskState === 'paused') return '已暂停';
  if (taskState === 'stopped') return '已停止';
  if (taskState !== 'running' || point.state !== 'normal' || telemetryFreshness(point.observed_at, now) !== 'recent') return '等待更新';
  return point.caught_up ? '已追平采集位点' : '追赶中';
}

export function telemetrySampleAge(collectedAt: string | undefined, now: number): number | undefined {
  const at = Date.parse(collectedAt || '');
  return Number.isFinite(at) ? Math.max(0, (now - at) / 1000) : undefined;
}

export function telemetryFreshness(collectedAt: string | undefined, now: number, maxAge = liveSampleSeconds): 'missing' | 'recent' | 'stale' {
  const age = telemetrySampleAge(collectedAt, now);
  return age === undefined ? 'missing' : age > maxAge ? 'stale' : 'recent';
}

export interface WorkflowTaskSample {
  phase: string;
  health?: 'recovering' | 'blocked';
  collectedAt?: string;
  freshness?: 'missing' | 'recent' | 'stale';
  rate?: number;
  lag?: number;
  tableWrites?: { snapshot?: number; changes?: number };
}

// Window counts describe one report. Use only the table worker's cumulative writes.
export function workflowTableWrites(phases: Record<string, ProgressActivity> | undefined): WorkflowTaskSample['tableWrites'] {
  const table = phases?.table;
  const count = (value?: number) => typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : undefined;
  const snapshot = count(table?.total_snapshot_rows_written);
  const changes = count(table?.total_change_rows_written);
  return snapshot === undefined && changes === undefined ? undefined : {snapshot, changes};
}

export function workflowWorkerCutoff(attemptStartedAt: string, lastStartedAt?: string): number | undefined {
  const attempt = Date.parse(attemptStartedAt);
  const worker = Date.parse(lastStartedAt || '');
  // Task started_at has second precision; dispatch can happen in that same second.
  if (!Number.isFinite(attempt) || !Number.isFinite(worker) || worker < Math.floor(attempt / 1000) * 1000) return undefined;
  return Math.max(attempt, worker);
}

export function workflowTelemetrySince<T extends {
  state: string;
  collected_at: string;
  phases: Record<string, ProgressActivity>;
  snapshot_watch?: Record<string, { recorded_at?: string }>;
  pipeline_health?: Record<string, PipelineHealth>;
  object_status?: { updated_at?: string };
  checkpoints: { updated_at: string }[] | null;
}>(item: T | undefined, cutoff: number): T | undefined {
  const current = (at?: string) => Date.parse(at || '') >= cutoff;
  if (!item || item.state !== 'running' || !current(item.collected_at)) return undefined;
  // Reading an old log or a persisted checkpoint does not give it a new timestamp.
  return { ...item,
    phases: Object.fromEntries(Object.entries(item.phases).filter(([, phase]) => current(phase.recorded_at))),
    snapshot_watch: Object.fromEntries(Object.entries(item.snapshot_watch || {}).filter(([, watch]) => current(watch.recorded_at))),
    pipeline_health: Object.fromEntries(Object.entries(item.pipeline_health || {}).filter(([, health]) => current(health.since) || current(health.last_failure_at))),
    object_status: current(item.object_status?.updated_at) ? item.object_status : undefined,
    checkpoints: (item.checkpoints || []).filter(point => current(point.updated_at)),
  };
}

type RateActivity = ProgressActivity & { window_rows_per_second?: number; written_rows_per_second?: number; window_seconds?: number };

interface RateSample {
  engine: string; state: string; collected_at: string; phases: Record<string, RateActivity>;
  progress_age_seconds?: Record<string, number>; processes?: Record<string, { up: boolean }>;
  pipeline_health?: Record<string, PipelineHealth>;
  native_writes?: NativeWrites;
}

export function nativeWriteRate(item: RateSample | undefined, now: number, key: 'rows_per_second' | 'bytes_per_second') {
  const sample = item?.native_writes;
  if (!item || !sample || sample.stale || item.state !== 'running' || item.processes?.table?.up === false ||
    activePipelineIncident(item) || telemetryFreshness(item.collected_at, now) !== 'recent' ||
    telemetryFreshness(sample.sampled_at || item.collected_at, now) !== 'recent') return undefined;
  const rate = sample[key];
  return typeof rate === 'number' && Number.isFinite(rate) && rate >= 0 ? rate : undefined;
}

export function reportedSyncRate(item: RateSample | undefined, now: number): number | undefined {
  if (item?.engine === 'tidb') return nativeWriteRate(item, now, 'rows_per_second');
  if (!item || item.state !== 'running' || activePipelineIncident(item)) return undefined;
  const sampleAge = telemetrySampleAge(item.collected_at, now);
  if (sampleAge === undefined || sampleAge > liveSampleSeconds) return undefined;
  const measured: number[] = [];
  for (const [kind, phase] of Object.entries(item.phases)) {
    if (item.processes?.[kind]?.up === false || phase.capture_stopped || phase.phase === 'view_refresh') continue;
    const reportAge = item.progress_age_seconds?.[kind];
    const age = telemetrySampleAge(phase.recorded_at, now) ?? (reportAge === undefined ? undefined : reportAge + sampleAge);
    if (age === undefined || !Number.isFinite(age) || age > liveSampleSeconds) continue;
    const rate = phase.phase === 'snapshot' ? phase.window_rows_per_second : phase.written_rows_per_second ??
      // Zero is omitted on the wire for write reports; a measured write window identifies it.
      (phase.phase === 'writing' && (phase.window_seconds || 0) > 0 ? 0 : undefined);
    if (typeof rate === 'number' && Number.isFinite(rate) && rate >= 0) measured.push(rate);
  }
  return measured.length ? measured.reduce((sum, value) => sum + value, 0) : undefined;
}

export function activePipelineIncident(item?: { state: string; pipeline_health?: Record<string, PipelineHealth> }): PipelineHealth | undefined {
  if (!item || !['running', 'starting'].includes(item.state)) return undefined;
  const incidents = Object.values(item.pipeline_health || {}).filter(health => health.status === 'blocked' || health.status === 'recovering' || health.status === 'waiting');
  return incidents.find(health => health.status === 'blocked') || incidents.find(health => health.status === 'recovering') || incidents[0];
}

export function pipelineStatusLabel(item?: { state: string; pipeline_health?: Record<string, PipelineHealth> }): string | undefined {
  const incident = activePipelineIncident(item);
  if (!incident) return undefined;
  if (incident.status === 'waiting') return '等待源端 CDC 就绪';
  if (incident.status === 'blocked') return incident.source_cdc ? '源端 CDC 作业报错' : '采集受阻';
  return '恢复中';
}

// Historical report labels must not assert that the activity is still running.
export function recentActivityLabel(phase: ProgressActivity): string {
  if (phase.phase === 'snapshot_preparing') return '全量准备';
  if (phase.phase === 'snapshot') return phase.snapshot_complete ? '全量完成' : '全量复制';
  if (phase.phase === 'view_refresh') return '视图刷新';
  if (phase.phase === 'incremental') return '增量采集启动';
  if (phase.written_snapshot_rows === undefined || phase.written_change_rows === undefined) return '持久写入（全量/增量不可确定）';
  if (phase.written_change_rows > 0 && phase.written_snapshot_rows > 0) return '全量与增量持久写入';
  if (phase.written_change_rows > 0) return '增量持久写入';
  if (phase.written_snapshot_rows > 0) return '全量持久写入';
  return '等待变更';
}

export function currentProgressLabel(phase: ProgressActivity, ageSeconds?: number): string {
  const stale = ageSeconds === undefined || ageSeconds > 30;
  if (phase.capture_stopped) return '采集已停止，等待进程状态确认';
  if ((phase.held_views || 0) > 0) return stale ? '等待视图积压状态确认' : '视图变更积压';
  if (phase.phase === 'snapshot_preparing') return phase.incremental_ready ? '全量准备中 · 日志采集已启动' : '全量准备中';
  if (phase.phase === 'snapshot' && !phase.snapshot_complete) {
    let objects = (phase.objects || 0) > 0 ? ` · 对象 ${phase.objects_done || 0}/${phase.objects}` : '';
    if (objects && (phase.objects_reading || 0) > 0) objects += ` · 正在读取 ${phase.objects_reading}`;
    if (objects && phase.percent_unknown) objects += ' · 行进度未知';
    return stale ? `全量复制，等待进度更新${objects}` : `全量复制${objects}`;
  }
  if ((phase.inflight_txns || 0) > 0) return stale ? '等待在途写入状态确认' : '目标持久写入';
  const captureAt = Date.parse(phase.capture_started_at || '');
  const reportAt = Date.parse(phase.recorded_at || '');
  // The no-inflight report must belong to the streaming stage, not an earlier
  // empty snapshot window. Explicit change counters are also streaming proof.
  const streamingReport = phase.incremental_ready &&
    (!Number.isFinite(captureAt) || Number.isFinite(reportAt) && reportAt >= captureAt);
  if (streamingReport && phase.inflight_txns === 0) return '增量监听';
  if (phase.phase === 'incremental' && phase.incremental_ready) return '增量采集已启动';
  if (phase.snapshot_complete) return '全量完成，等待增量状态确认';
  if (phase.incremental_ready) return '增量采集已启动，等待写入状态确认';
  return '运行中，等待状态确认';
}

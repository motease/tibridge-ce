// Copyright 2026 TenSafe, Inc.
import type { NativeWrites } from './progress-state';
export interface ResyncProgress {
  stage: string; detail: string; completed: number; total: number; started_at: string; updated_at: string;
}
export interface RecoveryTask {
  incremental?: { resolved?: string };
  state: string; full_sync_only?: boolean; auto_resume?: boolean; resync_pending?: boolean; resync_progress?: ResyncProgress;
  error?: string; next_restart_at?: string; last_restart_at?: string; last_started_at?: string;
}
export interface RecoveryTelemetry {
  processes?: Record<string, { up: boolean }>;
  pipeline_health?: Record<string, { status: string; since?: string; last_error?: string; retry_count: number; source_cdc?: boolean; capture_instance?: string }>;
  phases?: Record<string, { phase: string; table?: string; snapshot_complete?: boolean; rows_read?: number; total_rows?: number; estimated_rows?: number; rows_per_second?: number; recorded_at?: string }>;
  collected_at?: string;
}
export interface RecoveryPreflight { status?: string; checked_at?: string; checks: { name: string; ok: boolean; detail: string }[] }
export const structureOperations = {
  inspect: '检查源结构', source_keys: '读取源表键定义', target_keys: '校验目标键精度',
  indexes: '读取源索引', plan: '生成目标表定义', prepare: '准备目标结构',
} as const;

export interface ObjectSyncResult {
  state: 'pending' | 'preparing' | 'prepared' | 'copying' | 'copied' | 'failed';
  reason?: string;
  warnings?: string[];
}

export interface StageProgress {
  native_writes?: NativeWrites;
  results?: Record<string, ObjectSyncResult>;
  objects: number;
  structure?: { operation: keyof typeof structureOperations; current?: string; checked: number; failed: number; total: number }[];
  prepared: number;
  copied: number;
  snapshot_written: number | null;
  snapshot_history_missing?: boolean;
  change_written: number | null;
  write_counters_partial?: boolean;
  write_count_since?: string;
}

export interface RecoveryDisplay { snapshot?: boolean; title: string; detail: string; next: string; active: boolean; progress?: number; estimate: string; since?: string; updated?: string }

export function recoveryNeedsResync(task?: RecoveryTask): boolean {
  return !!task && ['failed', 'stopped', 'paused'].includes(task.state) && (task.resync_pending === true || /SCN clock policy was removed|读取时间规则已调整|start a new full snapshot before changing time semantics/i.test(task.error || ''));
}

export function recoveryProgress(task: RecoveryTask, telemetry?: RecoveryTelemetry, preflight?: RecoveryPreflight | null, now = Date.now()): RecoveryDisplay | null {
  // A process start from an earlier run is not the start of this recovery.
  // Only stage-specific timestamps can establish its elapsed time.
  const base = { active: true, estimate: '暂无法估算剩余时间', next: '确认进程和采集进度后继续', since: undefined as string | undefined, updated: telemetry?.collected_at };
  if (task.state === 'failed' && task.error?.includes('结构同步失败（')) {
    const report = task.error.slice(task.error.indexOf('结构同步失败（'));
    const [title, ...reasons] = report.split('\n');
    return { ...base, active: false, title, detail: reasons.join('\n'), next: '修正上述问题后，可手动恢复同步。' };
  }
  if (task.state === 'resetting' || task.resync_pending) {
    const p = task.resync_progress;
    const active = task.state === 'resetting';
    return { ...base, active, title: active ? '正在准备重新全量' : '重新全量准备中断', detail: active ? p?.detail || '正在准备目标表和新的全量基线' : task.error || '准备未完成，请重新发起重新全量同步', next: active ? '清理旧断点 → 启动预检 → 全量复制 → 持续采集' : '处理失败原因后，继续重新全量；不能直接使用旧断点', since: p?.started_at, updated: p?.updated_at, progress: active && p?.stage === 'targets' && p.total > 0 ? Math.min(100, p.completed / p.total * 100) : undefined };
  }
  if (['paused', 'stopped', 'completed', 'stopping', 'pausing'].includes(task.state)) return null;
  if (['starting', 'running'].includes(task.state)) {
    const sources = Object.values(telemetry?.pipeline_health || {}).filter(p => p.source_cdc);
    const cdc = sources.find(p => p.status === 'blocked') || sources.find(p => p.status === 'waiting');
    if (cdc?.status === 'blocked') return { ...base, active: false, title: '源端 CDC 作业报错', detail: cdc.last_error || '查看 SQL Server Agent 作业历史', next: '源端恢复后从现有检查点继续', since: cdc.since };
    if (cdc) return { ...base, title: '等待源端 CDC 就绪', detail: cdc.capture_instance ? '捕获实例 ' + cdc.capture_instance + ' 尚未发布起始 LSN' : '捕获作业尚未发布可读的 LSN', next: '位点就绪后自动继续同步', since: cdc.since };
  }
  if (task.state === 'starting') {
    const checks = preflight?.status === 'running' ? preflight.checks : [];
    return { ...base, title: preflight?.status === 'running' ? '正在执行启动预检' : '正在启动采集进程', detail: checks.length ? `已完成 ${checks.length} 项检查；最近：${checks[checks.length - 1].name}` : '正在检查源库、目标库和任务配置', next: '预检通过后加载断点并继续采集', updated: preflight?.checked_at || base.updated };
  }
  if (['failed', 'interrupted'].includes(task.state)) {
    const binlogError = task.error?.match(/(?:Binlog|增量日志) prefix (has a gap, overlap or invalid event length|gap or overlap|invalid event length)([^；\n]*)/i);
    if (!task.auto_resume && binlogError) {
      const reason = binlogError[1].toLowerCase();
      const detail = reason === 'invalid event length' ? '日志事件长度异常' : reason === 'gap or overlap' ? '日志事件位点不连续' : '日志事件位点不连续或长度异常';
      return { ...base, active: false, title: '源库增量日志校验失败', detail: detail + binlogError[2],
        next: '保留断点和后续日志。核对源库身份、日志文件及断点，确认日志连续后再手动恢复。' };
    }
    if (!task.auto_resume) return { ...base, active: false, title: '恢复需要处理', detail: task.error || '自动恢复已停止，请查看诊断', next: '处理当前错误后恢复任务' };
    const remaining = Math.ceil((Date.parse(task.next_restart_at || '') - now) / 1000);
    return { ...base, title: remaining > 0 ? '等待自动重试' : '等待恢复调度', detail: remaining > 0 ? `${remaining} 秒后尝试重新连接并加载断点` : '尚未确认工作进程启动，正在等待后台调度', estimate: remaining > 0 ? `预计 ${remaining} 秒后开始下一次尝试` : base.estimate, next: '启动预检 → 加载断点 → 继续采集' };
  }
  const incidents = Object.values(telemetry?.pipeline_health || {}).filter(p => ['recovering', 'blocked'].includes(p.status));
  const incident = incidents.find(p => p.status === 'blocked') || incidents[0];
  if (incident) return { ...base, active: incident.status !== 'blocked', title: incident.status === 'blocked' ? '采集恢复受阻' : '正在从保存的断点恢复', detail: `已重试 ${incident.retry_count} 次。${incident.last_error || '正在重建连接并重放未完成的变更'}`, next: '恢复完成后，确认断点重新推进', since: incident.since };
  const phase = Object.values(telemetry?.phases || {}).find(p => p.phase === 'snapshot' && !p.snapshot_complete && Date.parse(p.recorded_at || '') >= Date.parse(task.last_started_at || '1970-01-01'));
  if (phase) {
    const total = phase.total_rows || phase.estimated_rows || 0, rows = phase.rows_read || 0;
    const fresh = now - Date.parse(phase.recorded_at || '') < 60000;
    const seconds = fresh && total > rows && (phase.rows_per_second || 0) > 0 ? Math.ceil((total - rows) / phase.rows_per_second!) : 0;
    return { ...base, snapshot: true, title: '正在构建全量基线', detail: (phase.table ? phase.table + ' · ' : '') + `已读取 ${rows.toLocaleString('zh-CN')} 行${total > 0 ? ` / ${total.toLocaleString('zh-CN')} 行${phase.total_rows ? '' : '（估算总量）'}` : '；总行数尚未确定'}`, next: '全量持久化完成后接续增量', progress: total > 0 ? Math.min(phase.total_rows ? 100 : 99, rows / total * 100) : undefined, estimate: seconds > 0 ? `按当前读取速度，预计还需约 ${Math.ceil(seconds / 60)} 分钟；不含后续写入与追赶` : base.estimate, updated: phase.recorded_at };
  }
  const processes = Object.values(telemetry?.processes || {});
  if (task.state === 'running' && processes.length && processes.every(p => !p.up)) return { ...base, title: '等待工作进程恢复', detail: '当前没有存活的采集进程，尚不能确认恢复完成' };
  return null;
}

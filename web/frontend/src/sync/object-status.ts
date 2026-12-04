// Copyright 2026 TenSafe, Inc.
import type { ObjectSyncResult } from './recovery-progress';
export interface ObjectRuntime { source: string; kind: 'table' | 'view'; target: string; key?: string[]; state: string; stage?: string; code?: string; reason?: string; cohort?: string; worker_pid?: number; retry_pending?: boolean }
export interface ObjectRuntimeReport { enabled: boolean; partial: boolean; failed: number; initializing: number; running: number; objects: ObjectRuntime[]; error?: string; updated_at?: string }
// The engine keeps an object "initializing" until its whole snapshot cohort
// finishes, rows already being copied; only the stage tells checks from copying.
export const isSnapshotting = (o: ObjectRuntime): boolean => o.state === 'initializing' && o.stage === 'snapshot';
const stageNames: Record<string, string> = { setup: '启动准备', mapping: '映射检查', catalog: '结构检查', compile: '视图编译', key: '唯一键检查', target: '目标表准备', snapshot: '全量快照', stream: '增量' };
export const objectStageName = (stage?: string): string => stage ? stageNames[stage] || stage : '';
export function objectStateName(o: ObjectRuntime): string {
  if (isSnapshotting(o)) return '全量同步中';
  return ({ failed:'对象失败', initializing:'检查中', running:'监听增量', paused:'已暂停', stopped:'已停止', interrupted:'已中断', unknown:'等待状态' } as Record<string, string>)[o.state] || o.state;
}
export function objectStatusLabel(taskState: string, report?: ObjectRuntimeReport): string {
  if (!report?.enabled) return '';
  if (report.error) return '对象状态不可确定';
  if (report.partial && ['running', 'starting'].includes(taskState)) return report.failed === report.objects.length ? '全部对象异常' : '部分异常 · 其余同步中';
  if (!['running', 'starting'].includes(taskState)) return '';
  if (report.objects.some(isSnapshotting)) return report.running ? '全量同步中 · 部分对象已转增量' : '全量同步中';
  if (report.running) return '';
  if (report.objects.some(o => o.state === 'initializing')) return '对象检查中';
  if (report.objects.some(o => o.state === 'unknown')) return '等待对象状态';
  return '';
}

export function objectSyncDescription(result?: ObjectSyncResult, runtime?: ObjectRuntime) {
  const warnings = result?.warnings ?? [];
  if (runtime?.state === 'failed' || result?.state === 'failed') {
    return { label: '失败', tone: 'bad', reason: runtime?.reason || result?.reason, warnings };
  }
  const labels = { pending: '等待对象进度', preparing: '结构处理中', prepared: '结构同步成功', copying: '全量复制中', copied: '全量复制成功', failed: '失败' };
  const label = runtime ? objectStateName(runtime) : labels[result?.state ?? 'pending'];
  return { label: warnings.length ? label + ' · 有警告' : label,
    tone: warnings.length ? 'warn' : (result?.state === 'prepared' || result?.state === 'copied' ? 'ok' : ''),
    reason: runtime?.reason, warnings };
}

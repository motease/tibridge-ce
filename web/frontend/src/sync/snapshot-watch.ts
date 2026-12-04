// Copyright 2026 TenSafe, Inc.
// no_row_yet: still planning, taking its watermark or sorting before its first row.
export interface SnapshotObjectTiming { name: string; rows: number; seconds: number; no_row_yet?: boolean }
export interface SnapshotPreparation { step: string; objects: number; concurrency: number; seconds: number; slowest_object?: string; slowest_seconds?: number }
// The step a snapshot prepares its objects in, before it copies any.
export interface SnapshotPrepareState { step: string; objects: number; done: number; concurrency: number; slowest?: string; slowest_seconds?: number }
export interface SnapshotWatch {
  source: string; state: 'preparing' | 'copying' | 'blocking' | 'done'; copying?: SnapshotObjectTiming[]; waiting: number; copied: number; objects: number;
  workers?: number; resumed?: number; resumed_reading?: number; resumed_from?: string; prepare?: SnapshotPrepareState;
  first_row_wait_seconds?: number; rows?: number; rows_total?: number; status?: { run_id?: string; objects_reading?: number; objects_streaming?: number; phase?: string };
  recorded_at?: string; unchanged_seconds?: number; slowest?: SnapshotObjectTiming; snapshot_seconds?: number;
  slowest_copied?: SnapshotObjectTiming[]; slow_plans?: SnapshotObjectTiming[]; whole_reads?: string[]; slow_watermarks?: SnapshotObjectTiming[];
  preparations?: SnapshotPreparation[]; serial_resume?: boolean; hybrid?: HybridSnapshot;
}
// LogMiner hybrid snapshot: an object streams as soon as it is copied and caught up.
export interface HybridSnapshot { objects: number; objects_copied: number; objects_streaming: number; resumed?: boolean; catching_up?: string[]; streaming?: string[]; finished?: boolean; spilled_changes?: number; seconds?: number }
// Reports come every minute; five unchanged minutes is no row movement, not
// a slow read (a whole View read may legitimately emit nothing for a while).
export const snapshotStallSeconds = 300;

export function durationText(seconds?: number): string {
  if (!seconds || seconds < 0) return '0 秒';
  const s = Math.round(seconds);
  if (s < 60) return `${s} 秒`;
  if (s < 3600) return `${Math.floor(s / 60)} 分 ${s % 60} 秒`;
  return `${Math.floor(s / 3600)} 小时 ${Math.floor((s % 3600) / 60)} 分`;
}

// Objects with no row yet move no rows: they never count as rows standing
// still, but once only the objects being copied hold up the end, a long wait
// for a first row (MAX of an unindexed table, slice planning, a View's sort)
// is a bottleneck of its own.
export const firstRowBlockSeconds = 120;
export const stalledObjects = (watch?: SnapshotWatch): SnapshotObjectTiming[] => (watch?.copying || []).filter(item => !item.no_row_yet);
export const firstRowBlockers = (watch?: SnapshotWatch): SnapshotObjectTiming[] =>
  watch?.state === 'blocking' ? (watch.copying || []).filter(item => item.no_row_yet && item.seconds >= firstRowBlockSeconds) : [];

export function snapshotWatchStalled(watch?: SnapshotWatch): boolean {
  return !!watch && watch.state !== 'done' && stalledObjects(watch).length > 0 && (watch.unchanged_seconds || 0) >= snapshotStallSeconds;
}

const nameList = (names: string[]) => names.slice(0, 3).join('、') + (names.length > 3 ? ` 等 ${names.length} 个` : '');

// The bottlenecks of a running snapshot, rows standing still first.
export function snapshotWatchAlerts(watch?: SnapshotWatch): string[] {
  if (!watch || watch.state === 'done') return [];
  const alerts: string[] = [];
  if (snapshotWatchStalled(watch)) alerts.push(`全量堵点：${nameList(stalledObjects(watch).map(item => item.name))} 已 ${durationText(watch.unchanged_seconds)} 无行数推进`);
  const waiting = firstRowBlockers(watch);
  if (waiting.length) alerts.push(`全量堵点：${nameList(waiting.map(item => item.name))} 等待首行已超过 ${durationText(Math.min(...waiting.map(item => item.seconds)))}（切片规划、取水位或源库排序计算中）`);
  return alerts;
}

// One line naming what holds up the snapshot, for the task status.
export function snapshotWatchHeadline(watch?: SnapshotWatch): string {
  if (!watch) return '';
  if (watch.state === 'preparing') {
    const p = watch.prepare;
    if (!p) return '全量准备中：尚未开始复制数据';
    return `全量准备中：${prepareStepName(p.step)} ${p.done}/${p.objects}${p.slowest ? `，最慢 ${p.slowest} 已等待 ${durationText(p.slowest_seconds)}` : ''}，尚未开始复制数据`;
  }
  const names = (watch.copying || []).map(item => item.name);
  const shown = nameList(names);
  if (watch.state === 'done') return watch.slowest ? `全量已完成，最慢对象 ${watch.slowest.name}（${durationText(watch.slowest.seconds)}）` : '全量已完成';
  if (!names.length) return '';
  const alerts = snapshotWatchAlerts(watch);
  if (alerts.length) return alerts[0];
  if ((watch.copying || []).every(item => item.no_row_yet)) return `全量等待首行：${shown}（规划、取水位或源库排序计算中）`;
  if (watch.state === 'blocking') return `全量堵点：只剩 ${shown} 仍在复制，拖住全量结束`;
  return `全量复制中：${shown}`;
}

const stepNames: Record<string, string> = { 'key check': '检查行键', 'resolve tables': '解析表结构并计数', 'describe Views': '解析视图', 'resolve base tables': '解析视图基表' };
export const prepareStepName = (step?: string) => (step && stepNames[step]) || step || '准备对象';

// The preparation of the objects, before any row is copied, as lines.
export function snapshotPrepareLines(watch?: SnapshotWatch): string[] {
  const p = watch?.state === 'preparing' ? watch.prepare : undefined;
  if (!p) return [];
  const lines = [`正在准备 ${p.objects} 个对象，并发 ${p.concurrency}（已完成 ${p.done}/${p.objects}）`, `当前步骤：${prepareStepName(p.step)}`];
  if (p.slowest) lines.push(`最慢对象：${p.slowest}`, `已等待：${durationText(p.slowest_seconds)}`);
  lines.push('尚未开始复制数据');
  return lines;
}

// The checkpoint a restarted snapshot resumed: the number of its progress
// record, or the position.
export function checkpointName(position?: string): string {
  if (!position) return '';
  const record = /\.(\d+)$/.exec(position);
  return record ? record[1] : position;
}

// What a restarted snapshot resumed, as lines.
export function snapshotResumeLines(watch?: SnapshotWatch): string[] {
  if (!watch || !watch.resumed && !watch.resumed_reading && !watch.resumed_from) return [];
  const lines: string[] = [];
  if (watch.resumed_from) lines.push(`已从 checkpoint ${checkpointName(watch.resumed_from)} 恢复`);
  lines.push(`已跳过完成对象：${watch.resumed || 0}`);
  if (watch.resumed_reading) lines.push(`正在续传对象：${watch.resumed_reading}`);
  if (watch.objects) lines.push(`对象进度：${watch.copied}/${watch.objects}`);
  return lines;
}

// Objects copied and being read, and whether the rows are known ahead.
export function snapshotObjectProgress(watch?: SnapshotWatch): string {
  if (!watch?.objects || watch.state === 'preparing') return '';
  const reading = watch.status?.objects_reading ?? watch.copying?.length ?? 0;
  const parts = [`对象进度：${watch.copied}/${watch.objects}`];
  if (watch.state !== 'done') parts.push(`正在读取：${reading}`);
  if (!watch.rows_total && watch.state !== 'done') parts.push('行进度：未知');
  return parts.join('，');
}

export function snapshotSourceName(source?: string): string {
  return source === 'watermark' ? '水位全量' : source === 'oracle logminer' ? 'Oracle 日志全量' : '全量';
}

// Objects of a hybrid snapshot by state: copying, catching up, streaming.
export function hybridCounts(h: HybridSnapshot): { snapshot: number; catchingUp: number; streaming: number } {
  const streaming = h.finished ? h.objects : Math.min(h.objects_streaming, h.objects);
  const copied = h.finished ? h.objects : Math.max(Math.min(h.objects_copied, h.objects), streaming);
  return { snapshot: h.objects - copied, catchingUp: copied - streaming, streaming };
}

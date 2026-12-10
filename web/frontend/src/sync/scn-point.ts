// Copyright 2026 TenSafe, Inc.
export interface ScnCheckpoint { applier_name?: string; kind: string; position_file: string; position_offset?: number | string; source_commit_time?: string; source_position_time?: string; updated_at: string }
export interface ScnPoint { applier: string; label: string; scn: string; commitTime?: string; behindSeconds?: number; positionTime?: string; positionAgeSeconds?: number; updatedAt: string }
export interface SCNSyncStatus {
  state?: string; mode?: string; compatibility?: boolean; fallback_reason?: string; trigger?: string; error?: string; started_at?: string; finished_at?: string;
  last_success_at?: string; lower?: Record<string, string>; upper?: Record<string, string>; baseline?: Record<string, string>;
  counters?: { written: number; deleted: number; objects?: Record<string, number> };
}
export interface SCNRecoveryReport { taskID: string; status: SCNSyncStatus }

// Recovery age measures the last verified durable write, not Oracle source
// lag. A running or failed round must retain the preceding successful time.
export function successfulSCNRecoveryAge(taskID: string, report?: SCNRecoveryReport, now = Date.now()) {
  if (report?.taskID !== taskID || !Object.values(report.status.baseline || {}).some(value => /^[1-9][0-9]*$/.test(value))) return undefined;
  const completed = Date.parse(report.status.last_success_at || '');
  return Number.isFinite(completed) ? Math.max(0, (now - completed) / 1000) : undefined;
}

function escapeRegExp(value: string) { return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); }

// Oracle commit times come from LogMiner as the source's wall clock
// (YYYY-MM-DD HH24:MI:SS, no zone); they are read in the browser's zone.
export function parseSourceCommitTime(value?: string): number | undefined {
  const text = (value || '').trim();
  if (!text) return undefined;
  const local = /^(\d{4})-(\d{2})-(\d{2})[ :T](\d{2}):(\d{2}):(\d{2})(\.\d+)?$/.exec(text);
  if (local) {
    const [, y, mo, d, h, mi, s, fraction] = local;
    return new Date(+y, +mo - 1, +d, +h, +mi, +s, fraction ? Math.floor(Number(fraction) * 1000) : 0).getTime();
  }
  const parsed = Date.parse(text);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export function behindText(seconds?: number) {
  if (seconds === undefined || !Number.isFinite(seconds)) return '未知';
  const total = Math.max(0, Math.floor(seconds));
  const h = Math.floor(total / 3600), m = Math.floor((total % 3600) / 60), s = total % 60;
  return h ? `${h} 小时 ${m} 分` : m ? `${m} 分 ${s} 秒` : `${s} 秒`;
}

// behindSeconds measures how far a source commit time is behind now.
export function behindSeconds(commitTime?: string, now = Date.now()) {
  const committed = parseSourceCommitTime(commitTime);
  return committed === undefined ? undefined : Math.max(0, (now - committed) / 1000);
}

// taskScnPoints keeps the checkpoints that give the task's SCN: each applier
// "<task>_<kind>" and its isolated cohorts "<task>_<kind>.oi.<cohort>". Rows
// that extend those names further (.clock, .datafile, per-View progress) and
// positions that are not "scn" + offset or legacy "scn:<n>" are skipped. The
// slowest point (lowest SCN) is the task's point.
export function taskScnPoints(taskID: string, checkpoints: ScnCheckpoint[] | undefined, now = Date.now()) {
  const pattern = new RegExp(`^${escapeRegExp(taskID)}_(table|view)(?:\\.oi\\.([^.]+))?$`);
  const points: ScnPoint[] = [];
  for (const checkpoint of checkpoints || []) {
    const applier = checkpoint.applier_name || `${taskID}_${checkpoint.kind}`;
    const match = pattern.exec(applier);
    const offset = checkpoint.position_offset;
    const position = checkpoint.position_file === 'scn' && (typeof offset !== 'number' || Number.isSafeInteger(offset))
      ? `scn:${offset}` : checkpoint.position_file;
    const scn = /^scn:(\d+)$/.exec(position || '');
    if (!match || !scn) continue;
    const commitTime = checkpoint.source_commit_time?.trim() || undefined;
    const positionTime = commitTime ? undefined : checkpoint.source_position_time?.trim() || undefined;
    points.push({
      applier,
      label: `${match[1] === 'view' ? '视图' : '表'}${match[2] ? ` · 隔离组 ${match[2]}` : ''}`,
      scn: scn[1],
      commitTime,
      behindSeconds: behindSeconds(commitTime, now),
      positionTime,
      positionAgeSeconds: behindSeconds(positionTime, now),
      updatedAt: checkpoint.updated_at,
    });
  }
  points.sort((a, b) => (BigInt(a.scn) < BigInt(b.scn) ? -1 : BigInt(a.scn) > BigInt(b.scn) ? 1 : a.applier.localeCompare(b.applier)));
  return { slowest: points[0] as ScnPoint | undefined, points };
}

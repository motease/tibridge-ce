// Copyright 2026 TenSafe, Inc.
export interface TaskLifecycleState {
  state: string;
  compare?: string;
  engine?: string;
  capture_mode?: string;
  full_sync_only?: boolean;
  intelligent_sync?: { enabled: boolean; paused?: boolean };
  scn_sync?: { state?: string; mode?: string; compatibility?: boolean };
}

export function taskDisplayState(task: TaskLifecycleState): string {
  const scheduled = (task.capture_mode === 'snapshot' || task.full_sync_only) && task.state === 'completed' || task.scn_sync?.mode === 'result' && ['paused', 'stopped', 'completed'].includes(task.state);
  if (task.engine !== 'oracle' || !scheduled) return task.state;
  const active = ['running', 'requested'].includes(task.scn_sync?.state || '');
  if (task.intelligent_sync?.paused) return active ? 'pausing' : 'paused';
  return task.intelligent_sync?.enabled || active ? 'running' : task.state;
}

const compareLabels: Record<string, string> = {
  running: '校验中',
  repairing: '修复中',
};

export function lifecyclePrimaryLabel(task: TaskLifecycleState, syncLabel: string): string {
  return compareLabels[task.compare || ''] || syncLabel;
}

export function lifecyclePrimaryClass(task: TaskLifecycleState): string {
  return compareLabels[task.compare || ''] ? 'running' : task.state;
}

export function lifecycleSecondaryLabel(task: TaskLifecycleState, syncLabel: string): string {
  return compareLabels[task.compare || ''] ? `同步${syncLabel}` : '';
}

// cdc-source exits by itself 45s after a pause or stop it cannot honour
// (stuck source read); the platform forces it out after about 110s.
export const slowStopSeconds = 45;

export function slowStopLabel(task: { state: string; stop_requested_at?: string }, now = Date.now()): string {
  if (task.state !== 'pausing' && task.state !== 'stopping') return '';
  const requested = Date.parse(task.stop_requested_at || '');
  if (!Number.isFinite(requested) || now - requested < slowStopSeconds * 1000) return '';
  return '同步进程退出较慢，正在等待；超时将强制结束（断点已保存）';
}

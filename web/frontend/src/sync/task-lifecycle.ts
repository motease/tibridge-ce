// Copyright 2026 TenSafe, Inc.
export interface StopResult {
  method: 'graceful' | 'forced' | 'timeout' | 'abnormal';
  operation: 'pause' | 'stop';
  checked_at: string;
  checkpoint_status: 'confirmed' | 'pending';
  reason?: 'missing' | 'invalid' | 'incomplete' | 'read_failed' | 'legacy' | 'interrupted' | 'unobserved' | 'exit_unverified';
  require_verification?: boolean;
  points?: Array<{ position: string; updated_at: string; applier_name?: string }>;
}
export interface TaskLifecycleState {
  state: string;
  compare?: string;
  engine?: string;
  stop_result?: StopResult;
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
  if (task.state === 'pausing' || task.state === 'stopping') {
    return task.engine === 'tidb' ? '远端 TiCDC 仍可能写入' : '正在等待进程退出并核实断点';
  }
  if (stopBlocksStart(task)) return stopBlockLabel(task.stop_result?.reason, task.state);
  if (['paused', 'stopped'].includes(task.state) && task.stop_result?.checkpoint_status === 'pending') return '断点待确认';
  return compareLabels[task.compare || ''] ? `同步${syncLabel}` : '';
}

export function stopBlocksStart(task?: Pick<TaskLifecycleState, 'stop_result'>): boolean {
  const result = task?.stop_result;
  return result?.checkpoint_status === 'pending'
    && (result.method === 'forced' || result.require_verification === true || result.reason === 'exit_unverified');
}

export function stopBlockLabel(reason: StopResult['reason'], state?: string): string {
  if (state === 'failed') return '请先点击“停止”复查工作进程，再核实断点';
  switch (reason) {
    case 'missing': return '未找到断点，已禁止续传';
    case 'invalid': return '断点校验失败，已禁止续传';
    case 'incomplete': return '断点信息不完整，已禁止续传';
    case 'read_failed': return '断点读取失败，请先核实断点';
    default: return '断点待确认，已禁止续传';
  }
}

// Only the completed stop protocol confirms the remote state. A local
// process signal or a timer cannot tell us when a changefeed stops writing.
export function stopNotice(task?: TaskLifecycleState | null): string {
  if (!task || !['pausing', 'stopping'].includes(task.state)) return '';
  return task.engine === 'tidb'
    ? '正在等待本地进程退出并核实远端 TiCDC 状态。远端变更流仍可能写入目标库，请等待停稳并核对断点后再切换业务。'
    : '正在等待同步进程退出并核实持久化断点。请等待停稳后再切换业务。';
}

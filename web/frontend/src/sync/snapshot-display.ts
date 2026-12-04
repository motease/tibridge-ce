// Copyright 2026 TenSafe, Inc.
export interface SnapshotDisplayObject {
  source_rows?: number | null;
  native_snapshot_rows?: number | null;
  counts_stale?: boolean;
}

export interface SnapshotDisplayTask {
  state?: string;
  restart_count?: number;
  full_sync_only?: boolean;
  capture_mode?: string;
}

function formatRows(rows: number): string {
  return rows.toLocaleString('en-US');
}

export function snapshotCompletionLabel(item: SnapshotDisplayObject, task: SnapshotDisplayTask): string {
  const sourceRowsAreExact = typeof item.source_rows === 'number' && !item.counts_stale;
  const fullSyncFinished = task.state === 'completed' && (task.full_sync_only || task.capture_mode === 'snapshot');
  if (sourceRowsAreExact && fullSyncFinished) {
    return `源端全量完成 ${formatRows(item.source_rows as number)} 行（精确采样）`;
  }
  if (typeof item.native_snapshot_rows !== 'number') return '';
  if ((task.restart_count || 0) > 0) {
    return `最近恢复进程读取 ${formatRows(item.native_snapshot_rows)} 行（非累计）`;
  }
  return `源端快照完成 ${formatRows(item.native_snapshot_rows)} 行（原生日志）`;
}

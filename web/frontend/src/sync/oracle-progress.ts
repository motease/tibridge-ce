// Copyright 2026 TenSafe, Inc.
export interface OracleProgressSession {
  owner: string;
  status: string;
  call_seconds: number;
  operation?: string;
  done?: number;
  total?: number;
}

export function activeOracleTaskSessions<T extends OracleProgressSession>(sessions: T[]): T[] {
  return sessions.filter(s => s.owner === 'task' && s.status === 'ACTIVE')
    .slice().sort((a, b) => b.call_seconds - a.call_seconds);
}

// Missing Oracle long-operation measurements mean unknown, not zero or done.
// Each operation has its own denominator; a subsequent sort may start at 0%.
export function oracleOperationPercent(s: OracleProgressSession): number | null {
  if (!s.operation || !Number.isFinite(s.total) || !Number.isFinite(s.done)
    || (s.total || 0) <= 0 || (s.done ?? -1) < 0) return null;
  return Math.min(100, 100 * s.done! / s.total!);
}

export function oracleOperationName(operation?: string): string {
  const labels: Record<string, string> = {
    'Table Scan': '全表扫描',
    'Sort Output': '排序结果输出',
    'Sort/Merge': '排序合并',
    'Hash Join': '哈希关联',
    'Index Fast Full Scan': '索引全扫描',
  };
  return operation ? labels[operation] || operation : '正在执行查询';
}

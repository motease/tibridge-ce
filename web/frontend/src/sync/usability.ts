// Copyright 2026 TenSafe, Inc.
export function recentCreatedTasks<T extends { id: string; created_at?: string }>(tasks: T[], limit = 4): T[] {
  return [...tasks].sort((a, b) => {
    const at = Date.parse(a.created_at || '') || 0;
    const bt = Date.parse(b.created_at || '') || 0;
    return bt - at || a.id.localeCompare(b.id);
  }).slice(0, limit);
}

export function intentionallyInactive(state?: string): boolean {
  return state === 'paused' || state === 'stopped';
}

export function compareName(state?: string, trigger?: string): string {
  if (state?.startsWith('failed:')) {
    return trigger === 'repair' ? '修复失败' : trigger === 'schema-repair' ? '结构修复后复检失败' : trigger === 'recheck' ? '复检失败' : '校验失败';
  }
  if (trigger === 'recheck') {
    if (state === 'equal') return '复检一致';
    if (state === 'different') return '复检仍有差异';
    if (state === 'running') return '复检中';
  }
  if (state === 'running' && trigger === 'schema-repair') return '结构修复后复检中';
  return ({ running: '校验中', repairing: '修复中', repaired: '修复完成，待复检', equal: '校验一致', different: '发现差异', changing: '同步仍在变化' } as Record<string, string>)[state || ''] || state || '未校验';
}

export function compareNeedsStructureRepair(state?: string): boolean {
  if (!state?.startsWith('failed:')) return false;
  const detail = state.slice('failed:'.length).toLowerCase();
  return detail.includes('缺少目标表')
    || detail.includes('目标表不存在')
    || detail.includes('目标表结构')
    || detail.includes('target table') && (
      detail.includes('does not exist')
      || detail.includes("doesn't exist")
      || detail.includes('is invalid')
      || detail.includes('unknown table')
      || detail.includes('not in the catalog')
    )
    || detail.includes('table') && detail.includes("doesn't exist");
}

// The diff CLI redraws the same terminal progress frame with carriage returns.
// Coalesce only identical adjacent frames; retain errors and changed counts.
export function compactCompareProgress(value: string): string {
  let previous = '';
  const lines: string[] = [];
  for (const line of value.split(/\r\n|\r|\n/)) {
    const normalized = line.replace(/^\[(?:view|table)\]\s*/, '').trim();
    const progress = /^(?:oracle|mysql|postgres|mssql|dameng)-diff:\s*(?:compared\s+\d+\s+of\s+\d+\s+chunks,\s*\d+\s+[A-Za-z ]+\s+rows,\s*\d+\s+TiDB\s+rows|progress phase=[a-z-]+\s+tables=\d+\/\d+\s+chunks=\d+\/\d+\s+source-rows=\d+\s+target-rows=\d+\s+written=\d+\s+deleted=\d+)\s*$/.test(normalized);
    if (progress && normalized === previous) continue;
    previous = progress ? normalized : '';
    lines.push(line);
  }
  return lines.join('\n');
}

export function publicMessage(value?: string | null) {
  if (!value) return '';
  const hidden = value
    .replace(/^(\[[^\]\r\n]+\])\s+\[(?:INFO|WARN)\]\s+(?:\[[^\]\r\n]+\.(?:go|rs|java|cc|cpp):\d+\]\s+)?\["Slow Query"\][^\r\n]*$/gim, '$1 [WARN] ["目标库批量写入较慢，SQL 详情已隐藏"]');
  // Localize prose without rewriting identifiers or literals in diagnostic SQL.
  // Hide target write SQL above before protecting fields, preserving that policy.
  let marker = '\uE000';
  while (value.includes(marker)) marker += '\uE000';
  const fields: string[] = [];
  const protectedText = hidden.replace(/\[(?:sql|args)=(?:"(?:\\[\s\S]|[^"\\])*"|[^\]\r\n]*)\]/gi, field => {
    fields.push(field);
    return `${marker}${fields.length - 1}${marker}`;
  });
  const formatted = compactCompareProgress(protectedText)
    .replace(/SCN clock (?:policy was removed; start a new full snapshot before changing time semantics|source, query, target or policy changed[^\r\n:]*)/gi, '读取时间规则已调整，需要重新全量后继续采集。请点击“重新全量同步”核对目标范围；使用已有目标表的任务会保留表结构并重新写入数据')
    .replace(/ORA-01017:\s*invalid username\/password;?\s*logon denied(?:\s*error occur at position:\s*\d+)?/gi, 'Oracle 用户名或密码不正确，请检查捕获账号')
    .replace(/Access denied for user[^\r\n]*/gi, 'MySQL 用户名或密码不正确，请检查捕获账号')
    .replace(/password authentication failed for user[^\r\n]*/gi, 'PostgreSQL 用户名或密码不正确，请检查捕获账号')
    .replace(/Login failed for user[^\r\n]*/gi, 'SQL Server 用户名或密码不正确，请检查捕获账号')
    .replace(/\[[^\]]+\.(?:go|rs|java|cc|cpp):\d+\]\s*/gi, '')
    .replace(/\[applier=[^\]]*\]\s*/gi, '')
    .replace(/\[(?:window|appliedTxns|queuedRows|writtenRows|writtenRowsPerSecond|events|skippedTxns|inflightTxns)=[^\]]*\]\s*/gi, '')
    .replace(/\[checkpoint(?:Position|CommitID|CommitTime)=[^\]]*\]\s*/gi, '')
    .replace(/external source applier progress/gi, '同步进度已更新')
    .replace(/oracle-view-applier|oracle-applier|mysql-applier|postgres-applier|mssql-applier/gi, '同步组件')
    .replace(/\bapplier\b/gi, '同步组件')
    .replace(/sync-cmp/gi, '数据校验')
    .replace(/LogMiner/gi, '增量捕获')
    .replace(/(?<![\w-])(?:ROW\s+)?binlog(?![\w-]|\.\d)/gi, '增量日志')
    .replace(/logical replication/gi, '增量订阅')
    .replace(/redo\s+threads?/gi, '日志线程')
    .replace(/redo/gi, '数据库日志')
    .replace(/Flashback/gi, '一致性读取')
    .replace(/SQL Server Agent/gi, '数据库调度服务')
    .replace(/\bCDC\b/gi, '增量捕获')
    .replace(/view-sync/gi, '视图同步')
    .replace(/source-id/gi, '同步标识')
    .replace(/(?:oracle|mysql|postgres|mssql|dameng)-diff:\s*compared\s+(\d+)\s+of\s+(\d+)\s+chunks,\s*(\d+)\s+[A-Za-z ]+\s+rows,\s*(\d+)\s+TiDB\s+rows/gi, '已完成 $1 / $2 分片 · 已完成分片汇总：源库 $3 行 · TiDB $4 行')
    .replace(/\bscn:\d+\b/gi, '恢复点已保存')
    .replace(/(?:\/[A-Za-z0-9_.-]+){3,}/g, '[内部路径]');
  return formatted.replace(new RegExp(`${marker}(\\d+)${marker}`, 'g'), (_, index) => fields[Number(index)]);
}

export interface CompareRuntimeProgress {
  phase: string;
  tables_done: number;
  tables: number;
  chunks_done: number;
  chunks: number;
  source_rows: number;
  target_rows: number;
  written_rows: number;
  deleted_rows: number;
}

export function compareRuntimeView(progress?: CompareRuntimeProgress | null, status = '') {
  if (!progress) return { phase: '等待引擎首条进度', detail: '等待引擎首条进度', percent: 0, determinate: false };
  const labels: Record<string, string> = {
    planning: '规划分片',
    comparing: '并发读取与比对',
    'rechecking-repairing': progress.written_rows || progress.deleted_rows ? '修复差异' : '差异复查',
    finished: status === 'repaired' ? '修复完成' : '校验完成',
  };
  const byChunks = progress.phase === 'comparing' && progress.chunks > 0;
  const byTables = progress.phase === 'rechecking-repairing' && progress.tables > 0;
  const percent = progress.phase === 'finished' ? 100
    : byChunks ? (progress.chunks_done / progress.chunks) * 100
      : byTables ? (progress.tables_done / progress.tables) * 100 : 0;
  const detail = byChunks
    ? `${labels[progress.phase]}，分片 ${progress.chunks_done}/${progress.chunks}，源/目标 ${progress.source_rows.toLocaleString('zh-CN')}/${progress.target_rows.toLocaleString('zh-CN')} 行`
    : progress.phase === 'rechecking-repairing'
      ? `${labels[progress.phase]}，对象 ${progress.tables_done}/${progress.tables}，写入/删除 ${progress.written_rows.toLocaleString('zh-CN')}/${progress.deleted_rows.toLocaleString('zh-CN')} 行`
      : labels[progress.phase] || progress.phase;
  return {
    phase: labels[progress.phase] || progress.phase,
    detail,
    percent: Math.min(100, Math.max(0, percent)),
    determinate: progress.phase === 'finished' || byChunks || byTables,
  };
}

export function inactiveIntervals(timestamps: string[], states: string[], windowTo?: string) {
  const result: Array<{ from: number; to: number; label: string }> = [];
  let start = -1;
  for (let index = 0; index <= timestamps.length; index += 1) {
    const state = states[index];
    if (index < timestamps.length && intentionallyInactive(state)) {
      if (start < 0) start = index;
      // Separate paused and stopped regions so their labels stay accurate.
      if (states[start] === state) continue;
    }
    if (start >= 0) {
      const from = Date.parse(timestamps[start]);
      const to = Date.parse(timestamps[index] || windowTo || timestamps[index - 1]);
      if (Number.isFinite(from) && Number.isFinite(to) && to > from) {
        result.push({ from, to, label: states[start] === 'paused' ? '已暂停' : '已停止' });
      }
      start = index < timestamps.length && intentionallyInactive(state) ? index : -1;
    }
  }
  return result;
}

export interface ConnectionForm {
  name: string; engine: string; sourceAddress: string; sourceUser: string;
  sourceService: string; sourceDatabase: string; sourcePassword: string; sourceDataSourceID: string;
  targetAddress: string; targetUser: string; targetPassword: string; targetDataSourceID: string; targetSchema: string;
  targetEngine?: string; targetDatabase?: string; targetService?: string;
}

export function connectionErrors(form: ConnectionForm, side: 'source' | 'target'): Record<string, string> {
  const errors: Record<string, string> = {};
  const required = (key: keyof ConnectionForm, message: string) => { if (!form[key]?.trim()) errors[key] = message; };
  if (side === 'source') {
    required('name', '请填写任务名称');
    required('sourceAddress', '请选择已保存连接或填写源库地址');
    required('sourceUser', '请填写源库用户');
    if (!form.sourceDataSourceID) required('sourcePassword', '请填写源库密码');
    if (form.engine === 'oracle') required('sourceService', '请填写 Oracle 服务名');
    if (form.engine === 'postgres' || form.engine === 'mssql') required('sourceDatabase', '请填写源库数据库名');
  } else {
    required('targetAddress', '请选择已保存连接或填写目标库地址');
    required('targetUser', '请填写目标库用户');
    if (form.engine !== 'tidb') required('targetSchema', '请填写目标 Schema');
    if (form.targetEngine === 'oracle') required('targetService', '请填写目标 Oracle PDB 或非 CDB 的服务名');
    if (form.targetEngine === 'postgres' || form.targetEngine === 'mssql') required('targetDatabase', '请填写目标数据库名');
  }
  return errors;
}

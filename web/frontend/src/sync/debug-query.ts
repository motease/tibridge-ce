// Copyright 2026 TenSafe, Inc.
export type DebugQuery = {
  id: string; time: string; kind: string; sql: string; binds: string;
  sql_complete: boolean; binds_complete: boolean;
  rendered_sql?: string; sql_render_note?: string;
  started?: Record<string, unknown>; finished?: Record<string, unknown>;
};

function duration(value: unknown): string {
  const ms = Number(value);
  if (value === undefined || value === null || !Number.isFinite(ms) || ms < 0) return '未记录';
  if (ms === 0) return '0 毫秒';
  if (ms < 0.01) return '小于 0.01 毫秒';
  if (ms < 1000) return `${Number(ms.toFixed(2))} 毫秒`;
  if (ms < 60000) return `${Number((ms / 1000).toFixed(3))} 秒`;
  return `${Number((ms / 60000).toFixed(2))} 分钟`;
}

export function debugQuerySummary(query: DebugQuery) {
  const start = query.started || {}, finish = query.finished;
  const failed = Boolean(finish?.error);
  const executing = String(start.operation || '').includes('exec');
  // Recognize the collector's emitted query, not arbitrary SQL mentioning
  // LogMiner in a comment or string. Its SCNs belong to individual log rows.
  const logMiner = /^\s*SELECT\s+SCN,\s*THREAD#,\s*OPERATION_CODE,/i.test(query.sql || '') && /^\s*FROM V\$LOGMNR_CONTENTS\s*$/im.test(query.sql || '');
  const phase = logMiner ? '日志读取（LogMiner）' : ({ incremental: '增量采集', snapshot: '全量同步', selfheal: '自愈校验', 'self-heal': '自愈校验' } as Record<string, string>)[String(start.phase)] || '未记录';
  const rows = finish?.rows;
  return {
    phase,
    status: !finish ? '尚无结束记录' : failed ? '执行失败' : '执行结束，未记录错误',
    result: rows === undefined ? '行数未记录' : logMiner ? `读取 ${rows} 条日志记录` : `${executing ? '影响' : '返回'} ${rows} 行`,
    empty: !executing && !failed && (rows === 0 || rows === '0'),
    elapsed: duration(finish?.elapsedMS),
    queryElapsed: duration(finish?.queryElapsedMS),
    fetchElapsed: duration(finish?.fetchElapsedMS),
    budget: duration(start.budgetMS),
    scn: logMiner ? '按日志 SCN 区间读取' : start.scn ? `固定 SCN：${start.scn}` : '日志未提供读取 SCN',
    scnNote: logMiner ? '每条日志有自己的 SCN，读取范围由 LogMiner 会话设置；本条记录未包含区间边界。日志条数不等于已同步的业务行数。' : !start.scn ? '仅凭本条日志无法判断是否使用固定 SCN，也不表示任务没有保存 SCN 断点。' : '',
    sessionNote: logMiner ? '执行此 SQL 需要先初始化相同的 LogMiner 会话；复制内容仅合并参数，不包含会话设置。' : start.scn ? '原查询使用固定 SCN 会话。复制的 SQL 仅合并参数，不包含该会话设置。' : '',
  };
}

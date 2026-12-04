// Copyright 2026 TenSafe, Inc.
// The hand-over of a watermark task to the log capture of its database: once
// the source can be captured from its change log, the engine streams from a
// position it takes, without a second full copy (cdc source watermark sync
// --wm-handoff). These helpers build the request and describe the settings
// and the progress the backend reports.

export type HandoffMode = 'off' | 'auto';
export type HandoffVerify = 'auto' | 'keys' | 'full' | 'off';

export interface HandoffConfig {
  handoff?: HandoffMode;
  handoff_check_seconds?: number;
  handoff_verify?: HandoffVerify;
}

// HandoffStatus is the hand-over the progress of a task reports.
export interface HandoffStatus {
  state: 'waiting' | 'covering' | 'comparing' | 'done' | 'snapshot' | 'replaying' | 'streaming';
  source?: string;
  detail?: string;
  at?: string;
}

export interface HandoffForm {
  wmHandoff: HandoffMode;
  wmHandoffCheckSeconds: number;
  wmHandoffVerify: HandoffVerify;
}

export const defaultHandoffForm: HandoffForm = { wmHandoff: 'off', wmHandoffCheckSeconds: 60, wmHandoffVerify: 'auto' };

export const handoffVerifyLabels: Record<HandoffVerify, string> = {
  auto: '按需（推荐）',
  keys: '所有表按主键',
  full: '所有表整表',
  off: '不比对',
};

// handoffPayload is the hand-over of a request, or an error message.
export function handoffPayload(form: HandoffForm): { config: Required<HandoffConfig> } | { error: string } {
  const seconds = Number(form.wmHandoffCheckSeconds);
  if (form.wmHandoff === 'auto' && (!Number.isInteger(seconds) || seconds < 5 || seconds > 3600)) {
    return { error: '日志接管检查间隔必须是 5 到 3600 之间的整数秒' };
  }
  return {
    config: {
      handoff: form.wmHandoff,
      handoff_check_seconds: form.wmHandoff === 'auto' ? seconds : 60,
      handoff_verify: form.wmHandoffVerify,
    },
  };
}

// handoffForm is the form of the hand-over of a task.
export function handoffForm(config: HandoffConfig | undefined): HandoffForm {
  return {
    wmHandoff: config?.handoff === 'auto' ? 'auto' : 'off',
    wmHandoffCheckSeconds: config?.handoff_check_seconds || 60,
    wmHandoffVerify: config?.handoff_verify || 'auto',
  };
}

const logCapture: Record<string, string> = {
  oracle: 'Oracle LogMiner',
  logminer: 'Oracle LogMiner',
  mysql: 'MySQL binlog',
  postgres: 'PostgreSQL 逻辑复制',
  mssql: 'SQL Server CDC',
  dameng: '达梦 LogMiner',
};

// handoffRequirements tells what the log capture of an engine needs before
// it can take the tables over.
export function handoffRequirements(engine: string): string {
  switch (engine) {
    case 'oracle':
      return 'Oracle：归档模式、最小补充日志及表级 ALL 补充日志；需要 SELECT、Flashback 和 LogMiner 权限，保留覆盖固定 SCN 全量的 UNDO 和完整事务归档。新融合任务使用独立 LogMiner，备库无需连接主库；缺少日志或无法精确读取时停止推进断点';
    case 'mysql':
      return 'MySQL：log_bin=ON、binlog_format=ROW、binlog_row_image=FULL（8.0 还需 binlog_row_metadata=FULL），源库用户需有 REPLICATION SLAVE/CLIENT 权限';
    case 'postgres':
      return 'PostgreSQL：wal_level=logical、每张表 REPLICA IDENTITY FULL，源库用户需有 REPLICATION 权限；接管前会建复制槽，任务删除后请清理';
    case 'mssql':
      return 'SQL Server：数据库开启 CDC（需 sysadmin 执行 sp_cdc_enable_db）且 SQL Server Agent 运行；表级捕获实例由同步进程以 db_owner 创建';
    default:
      return '';
  }
}

// handoffSummary describes the hand-over settings of a task.
export function handoffSummary(config: HandoffConfig | undefined, engine: string): string {
  if (config?.handoff !== 'auto') return '日志接管：关闭，始终水位轮询';
  if (engine === 'oracle') return '新任务：固定 SCN 全量期间持久化缓存增量，全量断点落盘后按序回放，取消水位追平；已有任务按原断点协议恢复';
  return `日志接管：自动交给 ${logCapture[engine] || '日志 CDC'}，每 ${config.handoff_check_seconds || 60} 秒检查一次；接管前比对：${handoffVerifyLabels[config.handoff_verify || 'auto']}；支持的表与 View 分别接管`;
}

// handoffStatusText describes the hand-over a task reports, or nothing; the
// reason a waiting one gives is its detail.
export function handoffStatusText(status: HandoffStatus | null | undefined): string {
  if (!status) return '';
  const capture = logCapture[status.source || ''] || '日志 CDC';
  switch (status.state) {
    case 'snapshot':
      return '固定 SCN 全量复制中，LogMiner 同时持久化缓存增量';
    case 'replaying':
      return '全量断点已落盘，正在按提交顺序回放增量';
    case 'streaming':
      return '已追到持久化采集位置，持续日志增量同步';
    case 'waiting':
      return `等待 ${capture} 就绪，继续水位轮询`;
    case 'covering':
      return `${capture} 已取得起点，水位轮询正在追平起点前的变化`;
    case 'comparing':
      return `正在比对修复轮询看不到的删除与更新，随后交给 ${capture}`;
    case 'done':
      return `已交给 ${capture} 增量同步，未重新全量`;
    default:
      return '';
  }
}

// handoffHeadline is the hand-over of a task as its configuration shows it:
// what the log reports while the hand-over is on, and a hand-over done
// whatever the setting is now.
export function handoffHeadline(config: HandoffConfig | undefined, status: HandoffStatus | null | undefined): string {
  if (status && ['done', 'snapshot', 'replaying', 'streaming'].includes(status.state)) return handoffStatusText(status);
  if (config?.handoff !== 'auto') return '关闭';
  return handoffStatusText(status) || '已开启，等待下次启动检查';
}

// handoffWarning warns of a setting that the task cannot take.
export function handoffWarning(form: HandoffForm, status: HandoffStatus | null | undefined): string {
  if (status && ['done', 'snapshot', 'replaying', 'streaming'].includes(status.state) && form.wmHandoff === 'off') {
    return '任务已交给日志 CDC：关闭后无法再启动水位轮询，如需回到水位轮询请重新同步';
  }
  return '';
}

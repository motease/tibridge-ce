// Copyright 2026 TenSafe, Inc.
export type PermissionLevel = 'required' | 'conditional' | 'monitoring' | 'unneeded';

export interface PermissionGroup {
  level: PermissionLevel;
  label: string;
  note: string;
  items: string[];
}

export const oraclePermissionGroups: PermissionGroup[] = [
  {
    level: 'required',
    label: '运行必需',
    note: '当前日志 CDC / 融合接管会直接使用，缺少任一项会阻止启动或接管。',
    items: [
      'CREATE SESSION、SELECT ANY TRANSACTION',
      'EXECUTE ON SYS.DBMS_LOGMNR',
      'SELECT ON SYS.V_$DATABASE、SYS.GV_$DATABASE、SYS.V_$THREAD',
      'SELECT ON SYS.GV_$TRANSACTION、SYS.V_$ARCHIVED_LOG',
      'SELECT ON SYS.V_$LOG、SYS.V_$LOGFILE、SYS.V_$LOGMNR_CONTENTS',
      'SELECT ON SYS.DBA_LOG_GROUPS（核对最终基表全列补充日志）',
      '逐对象 SELECT；View 还要覆盖递归解析后的最终基表',
    ],
  },
  {
    level: 'conditional',
    label: '按条件授予',
    note: '只有启用对应能力时才授予，页面不会混入默认最小授权。',
    items: [
      'Oracle 12c+：LOGMINING；仅 CDB 公共用户：SET CONTAINER',
      '水位长事务保护：SELECT ON SYS.V_$TRANSACTION',
      'Oracle 10g 归档定位回退：SELECT ON SYS.V_$LOG_HISTORY',
      '严格 AS OF SCN：逐对象 FLASHBACK、EXECUTE ON SYS.DBMS_FLASHBACK',
      'View 调用跨属主函数：仅对实际函数逐个 EXECUTE',
      '诊断 LogMiner trace 大小：SELECT ON SYS.V_$PARAMETER',
    ],
  },
  {
    level: 'monitoring',
    label: '页面监控',
    note: '不影响同步正确性，只影响页面能否显示 Oracle 资源负载。',
    items: [
      'SELECT ON SYS.V_$SYSMETRIC',
      'SELECT ON SYS.V_$OSSTAT',
    ],
  },
  {
    level: 'unneeded',
    label: '当前不需要',
    note: '当前实现没有调用，默认不要授予。',
    items: [
      'EXECUTE ON SYS.DBMS_LOGMNR_D',
      'SELECT ON SYS.V_$LOGMNR_LOGS、SYS.V_$INSTANCE',
      'SELECT_CATALOG_ROLE、SELECT ANY TABLE、SELECT ANY DICTIONARY',
      'FLASHBACK ANY TABLE、DBA、SYSDBA',
    ],
  },
];

const checkMarkerPattern = /^--\s*(?:===\s*)?(?:只读检查 SQL（使用采集账号执行）|只读复核)(?:\s*===)?\s*$/m;

export interface SetupSQLSections {
  grantSQL: string;
  checkSQL: string;
}

export function permissionCaptureMode(task: { capture_mode?: string; watermark?: { handoff?: string } }): 'log' | 'watermark' | 'hybrid' | 'snapshot' {
  if (task.capture_mode === 'snapshot') return 'snapshot';
  if (task.watermark?.handoff === 'auto') return 'hybrid';
  return task.capture_mode === 'watermark' ? 'watermark' : 'log';
}

export function splitSetupSQL(sql: string): SetupSQLSections {
  const marker = checkMarkerPattern.exec(sql);
  if (!marker || marker.index === undefined) return { grantSQL: sql.trim(), checkSQL: '' };
  return {
    grantSQL: sql.slice(0, marker.index).trim(),
    checkSQL: sql.slice(marker.index + marker[0].length).trim(),
  };
}

export const snapshotPrerequisites = ['源账号可连接所选数据库、查看表结构并读取所选表。', '目标账号可写入映射表和任务检查点。自动建表或执行预置 SQL 时，还需相应的建表权限。'];

export function snapshotSetupSQL(engine: string, user: string | undefined, objects: Array<{ source: string }>): string {
  const quote = (name: string) => {
    if (engine === 'mysql' || engine === 'tidb') return '`' + name.replace(/`/g, '``') + '`';
    if (engine === 'mssql') return '[' + name.replace(/\]/g, ']]') + ']';
    return '"' + name.replace(/"/g, '""') + '"';
  };
  const login = user || '<同步账号>';
  const mysql = engine === 'mysql' || engine === 'tidb';
  const account = mysql ? quote(login) + '@' + quote('<账号实际Host>') : quote(engine === 'oracle' ? login.toUpperCase() : login);
  const tables = objects.map(o => o.source.split('.').slice(-2));
  const grants: string[] = [];
  if (engine === 'oracle') grants.push(`GRANT CREATE SESSION TO ${account};`);
  if (engine === 'postgres') {
    for (const schema of new Set(tables.map(([schema]) => schema))) grants.push(`GRANT USAGE ON SCHEMA ${quote(schema)} TO ${account};`);
  }
  for (const parts of tables) grants.push(`GRANT SELECT ON ${parts.map(quote).join('.')} TO ${account};`);
  if (!tables.length) grants.push('-- 选择源表后显示逐表 SELECT 授权。');
  return [...grants, '-- === 只读检查 SQL（使用采集账号执行） ===',
    ...tables.map(parts => `SELECT * FROM ${parts.map(quote).join('.')} WHERE 1 = 0;`)].join('\n');
}

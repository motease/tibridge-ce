// Copyright 2026 TenSafe, Inc.
// MySQL 权限检测与开通脚本：按同步任务的实际配置生成，DBA 用具有 GRANT OPTION 的管理账号（如 root）在 mysql 客户端中执行。
// MySQL 不支持存储过程以外的流程控制，脚本用"条件拼出语句 + PREPARE / EXECUTE"实现，不创建任何存储过程或持久对象，
// 兼容 MySQL 5.7 与 8.0+。
// 权限按 information_schema 中直接授予该账号的全局、库级、表级权限判断；经角色授予的不计入。

export type MySQLGrantMode = 'log' | 'watermark' | 'hybrid';

export interface MySQLGrantObject {
  source: string;
  kind: 'table' | 'view';
}

export interface MySQLGrantScriptOptions {
  user?: string;
  objects: MySQLGrantObject[];
  mode: MySQLGrantMode;
  taskID?: string;
}

// 每次执行最多自动执行的语句数；超过时提示再执行一次。
export const mysqlGrantSlots = 120;


const namePattern = /^[A-Za-z0-9_$-]{1,64}$/;

function lit(value: string): string {
  return `'${value.replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
}

export function mysqlGrantObjectName(source: string): { schema: string; name: string } | undefined {
  const parts = source.split('.').map(part => part.replace(/^`(.*)`$/, '$1'));
  const schema = parts[parts.length - 2];
  const name = parts[parts.length - 1];
  return schema && name && namePattern.test(schema) && namePattern.test(name) ? { schema, name } : undefined;
}

export function mysqlGrantScript(o: MySQLGrantScriptOptions): string {
  const user = o.user && /^[A-Za-z0-9_.$-]{1,32}$/.test(o.user) ? o.user : 'sync_capture_user';
  const log = o.mode !== 'watermark';
  const watermark = o.mode !== 'log';
  const objects = o.objects.filter(object => object.kind === 'table').map(object => ({ ...mysqlGrantObjectName(object.source), kind: object.kind }))
    .filter((object): object is { schema: string; name: string; kind: 'table' | 'view' } => !!object.schema && !!object.name);
  const workSchema = objects[0]?.schema || 'mysql';
  const modeName = { log: 'binlog 增量', watermark: '水位轮询（不需要 binlog）', hybrid: '水位轮询 + 日志接管' }[o.mode];
  // add 记录一项检测：ok 为 SQL 布尔表达式，fix 为语句文本表达式（NULL 表示只报告），auto 为能否自动执行的开关表达式
  const add = (item: string, ok: string, fix: string, auto = '@apply') =>
    `INSERT INTO ticdc_grant_check (item, ok, fix, auto) VALUES (${item}, (${ok}) <> 0, ${fix}, ${auto});`;
  const hasGlobal = (priv: string) =>
    `EXISTS (SELECT 1 FROM information_schema.USER_PRIVILEGES WHERE GRANTEE = @g AND PRIVILEGE_TYPE = ${lit(priv)})`;
  const variable = (name: string) =>
    `(SELECT VARIABLE_VALUE FROM performance_schema.global_variables WHERE VARIABLE_NAME = ${lit(name)})`;
  const slot = [
    "SET @id = (SELECT MIN(id) FROM ticdc_grant_check WHERE ok = 0 AND auto = 1 AND fix IS NOT NULL AND done = 0);",
    "SET @run = IF(@id IS NULL, 'DO 0', (SELECT fix FROM ticdc_grant_check WHERE id = @id));",
    'PREPARE ticdc_s FROM @run; EXECUTE ticdc_s; DEALLOCATE PREPARE ticdc_s;',
    'UPDATE ticdc_grant_check SET done = 1 WHERE id = @id;',
  ].join(' ');
  const note = "auto = 0 AND fix IS NOT NULL AND fix NOT LIKE 'GRANT %' AND fix NOT LIKE 'SET PERSIST%'";
  const lines = [
    `-- 同步任务${o.taskID ? ` ${o.taskID}` : ''}的 MySQL 权限检测与开通脚本（按任务配置生成）`,
    `-- 采集账号：${user}；同步对象：${objects.length} 个；采集方式：${modeName}`,
    '-- 用法：用具有 GRANT OPTION 的管理账号（如 root）在 mysql 客户端中执行本文件：',
    '--   1. 原样执行只检测：最后输出每项 OK / MISSING（附开通语句）/ NOTE（需人工处理），不做任何修改；',
    '--   2. 把下面的 @apply 改为 1 再执行，开通缺少的权限（GRANTED）；@settings 改为 1 时在 8.0+ 用 SET PERSIST 修正 binlog 设置；',
    '--   3. 再原样执行一次复检。脚本不创建账号和密码；log_bin、server_id、gtid_mode 需按变更流程修改配置。',
    'SET @apply = 0;     -- 1：开通缺少的权限',
    'SET @settings = 0;  -- 1：MySQL 8.0+ 用 SET PERSIST 修正 binlog 行格式设置',
    `SET @u = ${lit(user)};`,
    "-- 账号主机：取已存在的同名账号，优先 '%'；如需指定，改为 SET @h = '10.0.0.%';",
    "SET @h = (SELECT Host FROM mysql.user WHERE User = @u ORDER BY Host = '%' DESC, Host LIMIT 1);",
    "SET @g = CONCAT('''', @u, '''@''', @h, '''');",
    "SET @v8 = (SELECT CAST(SUBSTRING_INDEX(VERSION(), '.', 1) AS UNSIGNED)) >= 8;",

    "SET @vru = EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'VIEW_ROUTINE_USAGE');",
    `USE \`${workSchema}\`;`,
    'DROP TEMPORARY TABLE IF EXISTS ticdc_grant_check, ticdc_grant_obj;',
    'CREATE TEMPORARY TABLE ticdc_grant_check (id INT AUTO_INCREMENT PRIMARY KEY, item VARCHAR(600), ok TINYINT, fix TEXT, auto TINYINT, done TINYINT NOT NULL DEFAULT 0);',
    'CREATE TEMPORARY TABLE ticdc_grant_obj (s VARCHAR(64), n VARCHAR(64), kind VARCHAR(8), PRIMARY KEY (s, n));',



    '',
    '-- 账号与服务器',
    add("CONCAT('账号 ', IFNULL(@g, CONCAT('''', @u, '''@?')))", '@h IS NOT NULL', "CONCAT('账号不存在：请先 CREATE USER ''', @u, '''@''%'' IDENTIFIED BY ''<密码>''（脚本不创建账号和密码）')", '0'),
    add("CONCAT('MySQL 版本 ', VERSION(), '（不支持 MariaDB）')", "VERSION() NOT LIKE '%MariaDB%'", "'改用 MySQL 5.7 / 8.0+'", '0'),
    ...(log ? [
      add("'REPLICATION SLAVE（读取 binlog）'", hasGlobal('REPLICATION SLAVE'), "CONCAT('GRANT REPLICATION SLAVE ON *.* TO ', @g)"),
      add("'REPLICATION CLIENT（查询 binlog 位点）'", hasGlobal('REPLICATION CLIENT'), "CONCAT('GRANT REPLICATION CLIENT ON *.* TO ', @g)"),
      add("CONCAT('log_bin 已开启（当前 ', @@log_bin, '）')", '@@log_bin = 1', "'在 my.cnf 开启 log-bin 并设置唯一非 0 server-id，按变更流程重启'", '0'),
      add("CONCAT('server_id 非 0（当前 ', @@server_id, '）')", '@@server_id <> 0', "'在 my.cnf 设置实例内唯一的非 0 server-id'", '0'),
      add("CONCAT('binlog_format = ROW（当前 ', @@binlog_format, '）')", "@@binlog_format = 'ROW'",
        "IF(@v8, 'SET PERSIST binlog_format = ''ROW''', '在 my.cnf 设置 binlog_format=ROW 并重启')", '@settings AND @v8'),
      add("CONCAT('binlog_row_image = FULL（当前 ', @@binlog_row_image, '）')", "@@binlog_row_image = 'FULL'",
        "IF(@v8, 'SET PERSIST binlog_row_image = ''FULL''', '在 my.cnf 设置 binlog_row_image=FULL 并重启')", '@settings AND @v8'),
      add(`CONCAT('binlog_row_metadata = FULL（8.0+，当前 ', IFNULL(${variable('binlog_row_metadata')}, '无'), '）')`,
        `NOT @v8 OR ${variable('binlog_row_metadata')} = 'FULL'`, "'SET PERSIST binlog_row_metadata = ''FULL'''", '@settings AND @v8'),
      add(`CONCAT('binlog_row_value_options 为空（8.0+，当前 ', IFNULL(${variable('binlog_row_value_options')}, '无'), '）')`,
        `NOT @v8 OR IFNULL(${variable('binlog_row_value_options')}, '') = ''`, "'SET PERSIST binlog_row_value_options = '''''", '@settings AND @v8'),
    ] : []),
    ...(watermark ? [
      add("'PROCESS（建议：识别未提交的长事务）'", hasGlobal('PROCESS'), "CONCAT('GRANT PROCESS ON *.* TO ', @g)"),
    ] : []),
    '',
    '-- 同步表',
    ...(objects.length ? [
      `INSERT IGNORE INTO ticdc_grant_obj VALUES ${objects.map(object => `(${lit(object.schema)}, ${lit(object.name)}, ${lit(object.kind)})`).join(', ')};`,
    ] : ["INSERT INTO ticdc_grant_check (item, ok, fix, auto) VALUES ('同步对象', 0, '任务中还没有同步对象', 0);"]),
    "INSERT INTO ticdc_grant_check (item, ok, fix, auto) SELECT CONCAT(o.kind, ' `', o.s, '`.`', o.n, '` 不存在'), 0, '检查任务中的对象名', 0 FROM ticdc_grant_obj o WHERE NOT EXISTS (SELECT 1 FROM information_schema.TABLES t WHERE t.TABLE_SCHEMA = o.s AND t.TABLE_NAME = o.n);",
    '-- 同步表需要 SELECT（全局、库级或表级授权均可）',
    "INSERT INTO ticdc_grant_check (item, ok, fix, auto) SELECT CONCAT(o.kind, ' `', o.s, '`.`', o.n, '` SELECT'),"
      + " EXISTS (SELECT 1 FROM information_schema.USER_PRIVILEGES p WHERE p.GRANTEE = @g AND p.PRIVILEGE_TYPE = 'SELECT')"
      + " OR EXISTS (SELECT 1 FROM information_schema.SCHEMA_PRIVILEGES p WHERE p.GRANTEE = @g AND p.TABLE_SCHEMA = o.s AND p.PRIVILEGE_TYPE = 'SELECT')"
      + " OR EXISTS (SELECT 1 FROM information_schema.TABLE_PRIVILEGES p WHERE p.GRANTEE = @g AND p.TABLE_SCHEMA = o.s AND p.TABLE_NAME = o.n AND p.PRIVILEGE_TYPE = 'SELECT'),"
      + " CONCAT('GRANT SELECT ON `', o.s, '`.`', o.n, '` TO ', @g), @apply FROM ticdc_grant_obj o WHERE @h IS NOT NULL ORDER BY o.kind DESC, o.s, o.n;",
    ...(log ? [
      '-- 全量取位点时对表加读锁：LOCK TABLES 只能按库授予',
      "INSERT INTO ticdc_grant_check (item, ok, fix, auto) SELECT CONCAT('库 `', d.s, '` LOCK TABLES（全量取位点时短暂加读锁）'),"
        + " EXISTS (SELECT 1 FROM information_schema.USER_PRIVILEGES p WHERE p.GRANTEE = @g AND p.PRIVILEGE_TYPE = 'LOCK TABLES')"
        + " OR EXISTS (SELECT 1 FROM information_schema.SCHEMA_PRIVILEGES p WHERE p.GRANTEE = @g AND p.TABLE_SCHEMA = d.s AND p.PRIVILEGE_TYPE = 'LOCK TABLES'),"
        + " CONCAT('GRANT LOCK TABLES ON `', d.s, '`.* TO ', @g), @apply FROM (SELECT DISTINCT s FROM ticdc_grant_obj WHERE kind = 'table') d WHERE @h IS NOT NULL ORDER BY d.s;",
    ] : []),
    '',
    `-- 执行开通：每次最多 ${mysqlGrantSlots} 条，@apply / @settings 为 0 时都是空操作`,
    ...Array.from({ length: mysqlGrantSlots }, () => slot),
    "UPDATE ticdc_grant_check SET item = CONCAT(item, '（超出本次可执行数量，请再执行一次）') WHERE ok = 0 AND auto = 1 AND fix IS NOT NULL AND done = 0 AND @apply;",
    '',
    `SELECT CASE WHEN ok THEN 'OK' WHEN done THEN 'GRANTED' WHEN ${note} THEN 'NOTE' ELSE 'MISSING' END AS status,`,
    "  item, CASE WHEN ok THEN '' ELSE fix END AS statement FROM ticdc_grant_check ORDER BY id;",
    `SELECT SUM(done) AS granted, SUM(ok = 0 AND done = 0 AND NOT (${note})) AS missing, SUM(ok = 0 AND ${note}) AS manual FROM ticdc_grant_check;`,
    'DROP TEMPORARY TABLE IF EXISTS ticdc_grant_check, ticdc_grant_obj;',
  ];
  return lines.join('\n') + '\n';
}

export function mysqlGrantScriptFileName(taskID: string | undefined, user: string | undefined): string {
  const safe = (value: string | undefined) => (value || '').replace(/[^A-Za-z0-9_.-]+/g, '_').replace(/^_+|_+$/g, '');
  return `mysql-grants-${safe(taskID) || safe(user) || 'task'}.sql`;
}

// Copyright 2026 TenSafe, Inc.
// SQL Server 权限检测与开通脚本：按同步任务的实际配置生成 T-SQL，DBA 用 sysadmin 在 SSMS 或 sqlcmd 中执行。
// 顶部一行控制：只检测（默认）/ 开通缺少的权限 / 同时开启数据库级 CDC。视图依赖的视图、基表、函数和跨库引用
// 在执行时从 sys.sql_expression_dependencies 递归解析；权限按采集账号的实际有效权限判断（EXECUTE AS +
// HAS_PERMS_BY_NAME），经角色、schema 或 db_owner 获得的都算已具备。T-SQL 兼容 SQL Server 2008。

export type MSSQLGrantMode = 'log' | 'watermark' | 'hybrid';

export interface MSSQLGrantObject {
  source: string;
  kind: 'table' | 'view';
}

export interface MSSQLGrantScriptOptions {
  user?: string;
  database?: string;
  objects: MSSQLGrantObject[];
  mode: MSSQLGrantMode;
  taskID?: string;
}

const namePattern = /^[A-Za-z_][A-Za-z0-9_$#@-]{0,127}$/;

function safeName(value: string | undefined): string | undefined {
  return value && namePattern.test(value) ? value : undefined;
}

function nstr(value: string): string {
  return `N'${value.replace(/'/g, "''")}'`;
}

function bracket(value: string): string {
  return `[${value.replace(/]/g, ']]')}]`;
}

export function mssqlGrantObjectName(source: string): { schema: string; name: string } | undefined {
  const parts = source.split('.').map(part => part.replace(/^\[(.*)\]$/, '$1'));
  const schema = safeName(parts[parts.length - 2]);
  const name = safeName(parts[parts.length - 1]);
  return schema && name ? { schema, name } : undefined;
}

// check 输出一项检测：已具备打印 OK；否则在开关打开时执行修复语句，未打开时打印 MISSING 与语句。
// what 与 fix 是 T-SQL 字符串表达式，ok 是 T-SQL 布尔表达式；gate 是允许自动执行的条件，为空则只报告。
function check(what: string, ok: string, fix: string, gate: string): string[] {
  return [
    `SET @what = ${what}; SET @fix = ${fix};`,
    `IF ${ok} PRINT N'OK       ' + @what;`,
    ...(gate ? [
      `ELSE IF ${gate}`,
      'BEGIN',
      '  BEGIN TRY',
      '    EXEC (@fix);',
      "    PRINT N'GRANTED  ' + @what + N'   -- ' + @fix; UPDATE #ticdc_grant SET granted = granted + 1;",
      '  END TRY',
      '  BEGIN CATCH',
      "    PRINT N'FAILED   ' + @what + N'   => ' + @fix + N'   -- ' + ERROR_MESSAGE(); UPDATE #ticdc_grant SET missing = missing + 1;",
      '  END CATCH',
      'END',
    ] : []),
    "ELSE BEGIN PRINT N'MISSING  ' + @what + N'   => ' + @fix; UPDATE #ticdc_grant SET missing = missing + 1; END",
  ];
}

function batchVariables(login: string): string[] {
  return [
    `DECLARE @login sysname, @user sysname, @apply bit, @cdc bit, @major int, @ok bit, @what nvarchar(600), @fix nvarchar(max);`,
    `SET @login = ${nstr(login)};`,
    'SELECT @apply = apply_fix, @cdc = enable_cdc FROM #ticdc_grant;',
    "SET @major = CONVERT(int, PARSENAME(CONVERT(varchar(128), SERVERPROPERTY('ProductVersion')), 4));",
  ];
}

function serverSection(o: MSSQLGrantScriptOptions, login: string): string[] {
  const log = o.mode !== 'watermark';
  return [
    ...batchVariables(login),
    "PRINT N'== 服务器级';",
    'IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = @login)',
    'BEGIN',
    "  PRINT N'MISSING  登录名 ' + @login + N' 不存在：请先 CREATE LOGIN（脚本不创建账号和密码），再执行本脚本';",
    '  UPDATE #ticdc_grant SET missing = missing + 1, no_login = 1;',
    'END',
    'ELSE',
    'BEGIN',
    "  PRINT N'OK       登录名 ' + @login;",
    '  -- 2022 起 VIEW SERVER STATE 拆分为 PERFORMANCE / SECURITY 两项',
    '  IF @major >= 16',
    '  BEGIN',
    '    EXECUTE AS LOGIN = @login; SET @ok = HAS_PERMS_BY_NAME(NULL, NULL, \'VIEW SERVER PERFORMANCE STATE\'); REVERT;',
    ...check(nstr('VIEW SERVER PERFORMANCE STATE（活动事务、捕获作业状态）'), '@ok = 1', "N'GRANT VIEW SERVER PERFORMANCE STATE TO ' + QUOTENAME(@login)", '@apply = 1').map(line => `    ${line}`),
    '    EXECUTE AS LOGIN = @login; SET @ok = HAS_PERMS_BY_NAME(NULL, NULL, \'VIEW SERVER SECURITY STATE\'); REVERT;',
    ...check(nstr('VIEW SERVER SECURITY STATE'), '@ok = 1', "N'GRANT VIEW SERVER SECURITY STATE TO ' + QUOTENAME(@login)", '@apply = 1').map(line => `    ${line}`),
    '  END',
    '  ELSE',
    '  BEGIN',
    '    EXECUTE AS LOGIN = @login; SET @ok = HAS_PERMS_BY_NAME(NULL, NULL, \'VIEW SERVER STATE\'); REVERT;',
    ...check(nstr('VIEW SERVER STATE（活动事务、捕获作业状态）'), '@ok = 1', "N'GRANT VIEW SERVER STATE TO ' + QUOTENAME(@login)", '@apply = 1').map(line => `    ${line}`),
    '  END',
    'END',
    ...(log ? [
      "SET @ok = CASE WHEN CONVERT(int, SERVERPROPERTY('EngineEdition')) = 3 OR (CONVERT(int, SERVERPROPERTY('EngineEdition')) = 2 AND @major >= 13) THEN 1 ELSE 0 END;",
      ...check("N'版本支持 CDC（Enterprise / Developer / Evaluation，或 2016 SP1+ Standard；当前 ' + CONVERT(nvarchar(128), SERVERPROPERTY('Edition')) + N'）'", '@ok = 1',
        "N'更换为支持 CDC 的版本；Express 不支持 CDC，可改用水位轮询'", ''),
      "SET @ok = CASE WHEN EXISTS (SELECT 1 FROM sys.dm_exec_sessions WHERE program_name LIKE N'SQLAgent%') THEN 1 ELSE 0 END;",
      ...check(nstr('SQL Server Agent 正在运行（CDC 捕获作业依赖它）'), '@ok = 1', "N'启动 SQL Server Agent 并设为自动启动'", ''),
    ] : []),
  ];
}

function databaseSection(o: MSSQLGrantScriptOptions, login: string, database: string): string[] {
  const log = o.mode !== 'watermark';
  const watermark = o.mode !== 'log';
  const names = o.objects.map(object => ({ ...mssqlGrantObjectName(object.source), kind: object.kind }))
    .filter((object): object is { schema: string; name: string; kind: 'table' | 'view' } => !!object.schema && !!object.name);
  const seeds = names.map(object => `(OBJECT_ID(${nstr(`${bracket(object.schema)}.${bracket(object.name)}`)}))`);
  const objectChecks = watermark ? [
    '-- 编译视图要读视图与函数的定义和依赖：sys.sql_expression_dependencies 需要数据库级 VIEW DEFINITION 和它自身的 SELECT',
    "EXECUTE AS USER = @user; SET @ok = HAS_PERMS_BY_NAME(NULL, 'DATABASE', 'VIEW DEFINITION'); REVERT;",
    ...check(nstr('数据库级 VIEW DEFINITION（编译视图读取视图、函数的定义）'), '@ok = 1', "N'GRANT VIEW DEFINITION TO ' + QUOTENAME(@user)", '@apply = 1'),
    "EXECUTE AS USER = @user; SET @ok = HAS_PERMS_BY_NAME(N'sys.sql_expression_dependencies', 'OBJECT', 'SELECT'); REVERT;",
    ...check(nstr('SELECT sys.sql_expression_dependencies（编译视图读取依赖）'), '@ok = 1', "N'GRANT SELECT ON sys.sql_expression_dependencies TO ' + QUOTENAME(@user)", '@apply = 1'),
    '-- 水位轮询读取的对象：表与视图要 SELECT',
    "DECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT QUOTENAME(SCHEMA_NAME(o.schema_id)) + N'.' + QUOTENAME(o.name), RTRIM(o.type) FROM #ticdc_deps d JOIN sys.objects o ON o.object_id = d.id WHERE o.type IN ('U', 'V', 'IF', 'TF') ORDER BY o.type DESC, 1;",
    'DECLARE @obj nvarchar(300), @kind varchar(2);',
    'OPEN c; FETCH NEXT FROM c INTO @obj, @kind;',
    'WHILE @@FETCH_STATUS = 0',
    'BEGIN',
    "  EXECUTE AS USER = @user; SET @ok = HAS_PERMS_BY_NAME(@obj, 'OBJECT', 'SELECT'); REVERT;",
    ...check("@kind + N' ' + @obj + N' SELECT'", '@ok = 1', "N'GRANT SELECT ON ' + @obj + N' TO ' + QUOTENAME(@user)", '@apply = 1').map(line => `  ${line}`),
    '  FETCH NEXT FROM c INTO @obj, @kind;',
    'END',
    'CLOSE c; DEALLOCATE c;',
    "EXECUTE AS USER = @user; SET @ok = HAS_PERMS_BY_NAME(NULL, 'DATABASE', 'SHOWPLAN'); REVERT;",
    ...check(nstr('SHOWPLAN（建议：并行全量用执行计划判断能否切片）'), '@ok = 1', "N'GRANT SHOWPLAN TO ' + QUOTENAME(@user)", '@apply = 1'),
  ] : [];
  return [
    `USE ${bracket(database)};`,
    'GO',
    ...batchVariables(login),
    "PRINT N'== 数据库 ' + DB_NAME();",
    "IF EXISTS (SELECT 1 FROM #ticdc_grant WHERE no_login = 1) PRINT N'-- 登录名不存在，跳过数据库级检测';",
    'ELSE',
    'BEGIN',
    ...[
      ...(log ? [
        'SET @ok = (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID());',
        ...check(nstr('数据库级 CDC 已开启（需要 sysadmin，开启后会创建 cdc 架构与捕获、清理作业）'), '@ok = 1', "N'EXEC sys.sp_cdc_enable_db'", '@apply = 1 AND @cdc = 1'),
      ] : []),
      'SELECT @user = name FROM sys.database_principals WHERE sid = SUSER_SID(@login);',
      ...check("N'数据库用户（映射登录名 ' + @login + N'）'", '@user IS NOT NULL', "N'CREATE USER ' + QUOTENAME(@login) + N' FOR LOGIN ' + QUOTENAME(@login)", '@apply = 1'),
      'IF @user IS NULL SELECT @user = name FROM sys.database_principals WHERE sid = SUSER_SID(@login);',
      'IF @user IS NULL',
      "  PRINT N'-- 数据库用户不存在，跳过对象级检测；开通后再执行一次';",
      'ELSE',
      'BEGIN',
      ...[
        ...(log ? [
          "SET @ok = CASE WHEN IS_ROLEMEMBER('db_owner', @user) = 1 THEN 1 ELSE 0 END;",
          ...check(nstr('db_owner（创建、检查和回收表级 CDC 捕获实例，读取变更表）'), '@ok = 1', "N'EXEC sp_addrolemember N''db_owner'', N''' + REPLACE(@user, N'''', N'''''') + N''''", '@apply = 1'),
        ] : []),
        '-- 所选对象及视图递归依赖的视图、基表、函数',
        "IF OBJECT_ID('tempdb..#ticdc_deps') IS NOT NULL DROP TABLE #ticdc_deps;",
        'CREATE TABLE #ticdc_deps (id int PRIMARY KEY);',
        ...(seeds.length ? [
          `INSERT #ticdc_deps SELECT DISTINCT id FROM (VALUES ${seeds.join(', ')}) s(id) WHERE id IS NOT NULL;`,
          ...names.map(object => `IF OBJECT_ID(${nstr(`${bracket(object.schema)}.${bracket(object.name)}`)}) IS NULL BEGIN PRINT N'MISSING  对象 ${bracket(object.schema).replace(/'/g, "''")}.${bracket(object.name).replace(/'/g, "''")} 不存在，检查任务中的对象名'; UPDATE #ticdc_grant SET missing = missing + 1; END`),
        ] : ["PRINT N'-- 任务中还没有同步对象';"]),
        'WHILE 1 = 1',
        'BEGIN',
        '  INSERT #ticdc_deps SELECT DISTINCT o.object_id FROM #ticdc_deps d',
        '    JOIN sys.sql_expression_dependencies e ON e.referencing_id = d.id AND e.referenced_database_name IS NULL',
        '    JOIN sys.objects o ON o.object_id = e.referenced_id',
        "   WHERE o.type IN ('U', 'V', 'FN', 'IF', 'TF') AND NOT EXISTS (SELECT 1 FROM #ticdc_deps x WHERE x.id = o.object_id);",
        '  IF @@ROWCOUNT = 0 BREAK;',
        'END',
        "DECLARE @others nvarchar(max); SET @others = N'';",
        "SELECT @others = @others + N' ' + e.referenced_database_name FROM (SELECT DISTINCT e.referenced_database_name FROM #ticdc_deps d JOIN sys.sql_expression_dependencies e ON e.referencing_id = d.id WHERE e.referenced_database_name IS NOT NULL AND e.referenced_database_name <> DB_NAME()) e;",
        "IF @others <> N'' PRINT N'NOTE     视图引用了其他数据库：' + @others + N'；请在这些库中同样执行本脚本（修改 USE 语句）';",
        ...(log ? [
          "DECLARE @nokey nvarchar(max); SET @nokey = N'';",
          "SELECT @nokey = @nokey + N' ' + QUOTENAME(SCHEMA_NAME(o.schema_id)) + N'.' + QUOTENAME(o.name) FROM #ticdc_deps d JOIN sys.objects o ON o.object_id = d.id WHERE o.type = 'U' AND NOT EXISTS (SELECT 1 FROM sys.indexes i WHERE i.object_id = o.object_id AND i.is_primary_key = 1);",
          "IF @nokey <> N'' PRINT N'NOTE     没有主键的表（任务中需配置稳定唯一键）：' + @nokey;",
        ] : []),
        ...objectChecks,
      ].map(line => `  ${line}`),
      'END',
    ].map(line => `  ${line}`),
    'END',
  ];
}

export function mssqlGrantScript(o: MSSQLGrantScriptOptions): string {
  const login = safeName(o.user) || 'sync_capture_user';
  const database = safeName(o.database) || 'SOURCE_DB';
  const modeName = { log: 'CDC 增量', watermark: '水位轮询（不需要 CDC）', hybrid: '水位轮询 + 日志接管' }[o.mode];
  const lines = [
    `-- 同步任务${o.taskID ? ` ${o.taskID}` : ''}的 SQL Server 权限检测与开通脚本（按任务配置生成）`,
    `-- 采集登录名：${login}；数据库：${database}；同步对象：${o.objects.length} 个；采集方式：${modeName}`,
    '-- 用法：sysadmin 在 SSMS 或 sqlcmd 中执行本文件：',
    '--   1. 原样执行只检测：逐项输出 OK / MISSING（附开通语句）/ NOTE（需人工处理），不做任何修改；',
    '--   2. 把下面 INSERT 的第一个 0 改为 1 再执行，开通缺少的权限（GRANTED）；第二个 0 改为 1 同时为数据库开启 CDC；',
    '--   3. 再原样执行一次复检。版本、SQL Server Agent 只做检测；脚本不创建登录名和密码。',
    'SET NOCOUNT ON;',
    "IF OBJECT_ID('tempdb..#ticdc_grant') IS NOT NULL DROP TABLE #ticdc_grant;",
    'CREATE TABLE #ticdc_grant (apply_fix bit NOT NULL, enable_cdc bit NOT NULL, missing int NOT NULL, granted int NOT NULL, no_login bit NOT NULL);',
    'INSERT #ticdc_grant VALUES (0, 0, 0, 0, 0);  -- (开通缺少的权限, 开启数据库级 CDC, ...)',
    'GO',
    '-- 服务器级检测在 master 中进行：任何登录名都能以 guest 访问它',
    'USE [master];',
    'GO',
    ...serverSection(o, login),
    'GO',
    ...databaseSection(o, login, database),
    'GO',
    "DECLARE @m int, @g int; SELECT @m = missing, @g = granted FROM #ticdc_grant;",
    "PRINT N'== 结果：本次开通 ' + CONVERT(nvarchar(20), @g) + N' 项，仍缺 ' + CONVERT(nvarchar(20), @m) + N' 项'",
    "  + CASE WHEN @m > 0 THEN N'（INSERT 第一个 0 改为 1 开通权限，第二个改为 1 开启数据库级 CDC；版本与 Agent 需人工处理）' ELSE N'' END;",
    'DROP TABLE #ticdc_grant;',
    'GO',
  ];
  return lines.join('\n') + '\n';
}

export function mssqlGrantScriptFileName(taskID: string | undefined, user: string | undefined): string {
  const safe = (value: string | undefined) => (value || '').replace(/[^A-Za-z0-9_.-]+/g, '_').replace(/^_+|_+$/g, '');
  return `mssql-grants-${safe(taskID) || safe(user) || 'task'}.sql`;
}

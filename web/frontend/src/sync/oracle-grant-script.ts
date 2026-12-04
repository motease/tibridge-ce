// Copyright 2026 TenSafe, Inc.
// Oracle 权限检测与开通脚本：按同步任务的实际配置生成一个 PL/SQL 脚本，DBA 用 SYS 在 SQL*Plus 中执行。
// 先只检测（逐项输出 OK / MISSING 与开通语句），确认后把 c_apply 改为 TRUE 再执行，只补缺少的权限。
// 视图依赖的嵌套视图、最终基表和自定义函数 / 类型在执行时从 DBA_DEPENDENCIES 递归解析，
// 不依赖页面猜测；权限口径与 oraclePermissionGroups 的最小权限一致，不授予 ANY 权限和 SELECT_CATALOG_ROLE。

export type OracleGrantMode = 'log' | 'watermark' | 'hybrid';

export interface OracleGrantObject {
  source: string;
  kind: 'table' | 'view';
}

export interface OracleGrantScriptOptions {
  user?: string;
  pdb?: string;
  objects: OracleGrantObject[];
  mode: OracleGrantMode;
  taskID?: string;
}

// Oracle 自己维护的模式：视图调用其中的函数（如 WMSYS.WM_CONCAT）不需要授权，也不能授权。
const maintainedSchemas = [
  'SYS', 'SYSTEM', 'PUBLIC', 'WMSYS', 'XDB', 'MDSYS', 'CTXSYS', 'ORDSYS', 'ORDPLUGINS', 'ORDDATA', 'OLAPSYS',
  'EXFSYS', 'DBSNMP', 'OUTLN', 'APPQOSSYS', 'ORACLE_OCM', 'DVSYS', 'LBACSYS', 'OJVMSYS', 'GSMADMIN_INTERNAL', 'AUDSYS',
];

// 日志 CDC 直接访问的动态性能视图和字典视图（与页面"运行必需"一致）。
const logDictionaryViews = [
  'V_$DATABASE', 'GV_$DATABASE', 'V_$THREAD', 'GV_$TRANSACTION',
  'V_$ARCHIVED_LOG', 'V_$LOG', 'V_$LOGFILE', 'V_$LOGMNR_CONTENTS', 'DBA_LOG_GROUPS',
];

const identifierPattern = /^[A-Za-z_][A-Za-z0-9_$#]{0,127}$/;

function upperIdentifier(value: string | undefined): string | undefined {
  return value && identifierPattern.test(value) ? value.toUpperCase() : undefined;
}

function literal(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

// 字面量按 VARCHAR2 参与 UNION：定长 CHAR 会带尾部空格，与字典视图的名称比较不相等。
function vc(value: string): string {
  return `CAST(${literal(value)} AS VARCHAR2(128))`;
}

export function oracleGrantObjectName(source: string): { owner: string; name: string } | undefined {
  const parts = source.split('.');
  const owner = parts[parts.length - 2];
  const name = parts[parts.length - 1];
  // 引号括起的混合大小写名称原样保留，其余按 Oracle 规则转大写
  const spell = (part: string | undefined) => {
    if (!part) return undefined;
    if (/^".+"$/.test(part)) return part.slice(1, -1);
    return upperIdentifier(part);
  };
  const o = spell(owner);
  const n = spell(name);
  return o && n ? { owner: o, name: n } : undefined;
}

function header(o: OracleGrantScriptOptions, user: string, cdb: boolean): string[] {
  const modeName = { log: '日志 CDC（需要归档）', watermark: '水位轮询（无需归档）', hybrid: '水位轮询 + 日志接管' }[o.mode];
  return [
    `-- 同步任务${o.taskID ? ` ${o.taskID}` : ''}的 Oracle 权限检测与开通脚本（按任务配置生成）`,
    `-- 采集账号：${user}；同步对象：${o.objects.length} 个；采集方式：${modeName}；${cdb ? `12c+ CDB，PDB ${o.pdb?.toUpperCase()}` : '非 CDB（11g 及以上）'}`,
    '-- 用法：用 SYS（或具有 GRANT ANY OBJECT PRIVILEGE、GRANT ANY PRIVILEGE 的 DBA）在 SQL*Plus 中执行本文件：',
    '--   1. 原样执行：只检测，逐项输出 OK（已具备）/ MISSING（缺少，附开通语句），不做任何修改；',
    '--   2. 确认输出后，把 c_apply 改为 TRUE 再执行一次，自动开通缺少的对象权限和系统权限（GRANTED）；',
    '--   3. 补充日志属于 DDL，需要另把 c_suplog 改为 TRUE 才会执行，建议在维护窗口；归档模式需要停库，只给出语句；',
    '--   4. 再原样执行一次复检，结果应全部为 OK。FAILED 行附带 Oracle 报错，多为执行账号权限不足。',
    '-- 视图依赖的嵌套视图、最终基表、自定义函数和类型在执行时从 DBA_DEPENDENCIES 递归解析，包含函数内部读的表。',
    ...(cdb ? ['-- 本库是 CDB：第一段在 CDB$ROOT 中执行公共授权，第二段切换到 PDB 执行逐对象授权，请整份执行。'] : []),
    'SET SERVEROUTPUT ON SIZE UNLIMITED',
    'SET LINESIZE 300 FEEDBACK OFF VERIFY OFF',
  ];
}

// 每个 PL/SQL 段共用的声明：开关、计数与检测函数。
function declarations(user: string): string[] {
  return [
    'DECLARE',
    `  c_user     CONSTANT VARCHAR2(128) := ${literal(user)};`,
    '  c_apply    CONSTANT BOOLEAN := FALSE;  -- TRUE：开通缺少的对象权限和系统权限',
    '  c_suplog   CONSTANT BOOLEAN := FALSE;  -- TRUE：同时开补充日志（DDL，建议维护窗口）',
    '  c_flashback CONSTANT BOOLEAN := TRUE;  -- TRUE：检查逐对象 FLASHBACK 与 DBMS_FLASHBACK（一致性读取）；FALSE 跳过',
    '  n_missing  PLS_INTEGER := 0;',
    '  n_granted  PLS_INTEGER := 0;',
    '  n          NUMBER;',
    '  PROCEDURE check_fix(p_what VARCHAR2, p_ok BOOLEAN, p_sql VARCHAR2, p_auto BOOLEAN DEFAULT TRUE) IS',
    '  BEGIN',
    '    IF p_ok THEN',
    "      DBMS_OUTPUT.PUT_LINE('OK       ' || p_what);",
    '    ELSIF c_apply AND p_auto THEN',
    '      EXECUTE IMMEDIATE p_sql;',
    '      n_granted := n_granted + 1;',
    "      DBMS_OUTPUT.PUT_LINE('GRANTED  ' || p_what || '   -- ' || p_sql);",
    '    ELSE',
    '      n_missing := n_missing + 1;',
    "      DBMS_OUTPUT.PUT_LINE('MISSING  ' || p_what || '   => ' || p_sql || ';');",
    '    END IF;',
    '  EXCEPTION WHEN OTHERS THEN',
    '    n_missing := n_missing + 1;',
    "    DBMS_OUTPUT.PUT_LINE('FAILED   ' || p_what || '   => ' || p_sql || ';   -- ' || SQLERRM);",
    '  END;',
    '  -- 直接授予、经（嵌套）角色授予或授予 PUBLIC 都算已具备',
    '  FUNCTION has_sys(p_priv VARCHAR2) RETURN BOOLEAN IS',
    '  BEGIN',
    '    SELECT COUNT(*) INTO n FROM dba_sys_privs WHERE privilege = p_priv AND (grantee IN (c_user, \'PUBLIC\') OR grantee IN (',
    '      SELECT granted_role FROM dba_role_privs START WITH grantee = c_user CONNECT BY NOCYCLE PRIOR granted_role = grantee));',
    '    RETURN n > 0;',
    '  END;',
    '  FUNCTION has_obj(p_owner VARCHAR2, p_name VARCHAR2, p_priv VARCHAR2) RETURN BOOLEAN IS',
    '  BEGIN',
    '    IF p_owner = c_user THEN RETURN TRUE; END IF;',
    '    SELECT COUNT(*) INTO n FROM dba_tab_privs WHERE owner = p_owner AND table_name = p_name AND privilege = p_priv',
    "      AND (grantee IN (c_user, 'PUBLIC') OR grantee IN (",
    '      SELECT granted_role FROM dba_role_privs START WITH grantee = c_user CONNECT BY NOCYCLE PRIOR granted_role = grantee));',
    '    RETURN n > 0;',
    '  END;',
    "  FUNCTION q(p_owner VARCHAR2, p_name VARCHAR2) RETURN VARCHAR2 IS BEGIN RETURN '\"' || p_owner || '\".\"' || p_name || '\"'; END;",
  ];
}

function summary(): string[] {
  return [
    "  DBMS_OUTPUT.PUT_LINE('== 结果：本次开通 ' || n_granted || ' 项，仍缺 ' || n_missing || ' 项'",
    "    || CASE WHEN n_missing > 0 THEN '（c_apply := TRUE 开通权限；c_suplog := TRUE 开补充日志；归档模式需停库手工开启）' END);",
    'END;',
    '/',
  ];
}

// 系统级与动态性能视图授权；CDB 中在 CDB$ROOT 以 CONTAINER=ALL 授予公共用户。
function systemSection(o: OracleGrantScriptOptions, user: string, cdb: boolean): string[] {
  const scope = cdb ? ' CONTAINER=ALL' : '';
  const log = o.mode !== 'watermark';
  const watermark = o.mode !== 'log';
  const grantView = (view: string, why: string) =>
    `  check_fix('SELECT SYS.${view}${why}', has_obj('SYS', '${view}', 'SELECT'), 'GRANT SELECT ON SYS.${view} TO ' || c_user || '${scope}');`;
  return [
    ...declarations(user),
    'BEGIN',
    '  SELECT COUNT(*) INTO n FROM dba_users WHERE username = c_user;',
    "  IF n = 0 THEN RAISE_APPLICATION_ERROR(-20001, '采集账号 ' || c_user || ' 不存在，请先创建'); END IF;",
    `  DBMS_OUTPUT.PUT_LINE('== 账号与系统权限（${cdb ? 'CDB$ROOT' : '当前数据库'}）');`,
    `  check_fix('CREATE SESSION', has_sys('CREATE SESSION'), 'GRANT CREATE SESSION TO ' || c_user || '${scope}');`,
    ...(cdb ? [`  check_fix('SET CONTAINER', has_sys('SET CONTAINER'), 'GRANT SET CONTAINER TO ' || c_user || '${scope}');`] : []),
    ...(log ? [
      `  check_fix('SELECT ANY TRANSACTION（LogMiner）', has_sys('SELECT ANY TRANSACTION'), 'GRANT SELECT ANY TRANSACTION TO ' || c_user || '${scope}');`,
      '  IF DBMS_DB_VERSION.VERSION >= 12 THEN',
      `    check_fix('LOGMINING（12c+）', has_sys('LOGMINING'), 'GRANT LOGMINING TO ' || c_user || '${scope}');`,
      '  END IF;',
      `  check_fix('EXECUTE SYS.DBMS_LOGMNR', has_obj('SYS', 'DBMS_LOGMNR', 'EXECUTE'), 'GRANT EXECUTE ON SYS.DBMS_LOGMNR TO ' || c_user || '${scope}');`,
      ...logDictionaryViews.map(view => grantView(view, '')),
    ] : []),
    ...(watermark ? [
      grantView('V_$TRANSACTION', '（水位：识别未提交的长事务）'),
      ...(log ? [] : [grantView('V_$DATABASE', '（水位：读当前 SCN）')]),
    ] : []),
    '  IF c_flashback THEN',
    `    check_fix('EXECUTE SYS.DBMS_FLASHBACK（一致性读取）', has_obj('SYS', 'DBMS_FLASHBACK', 'EXECUTE'), 'GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO ' || c_user || '${scope}');`,
    '  END IF;',
    ...(log ? [
      "  DBMS_OUTPUT.PUT_LINE('== 数据库日志设置');",
      '  FOR d IN (SELECT log_mode, supplemental_log_data_min, force_logging FROM v$database) LOOP',
      "    check_fix('归档模式（当前 ' || d.log_mode || '）', d.log_mode = 'ARCHIVELOG',",
      "      '需停库，维护窗口执行：SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN', FALSE);",
      "    check_fix('库级最小补充日志（当前 ' || d.supplemental_log_data_min || '）', d.supplemental_log_data_min IN ('YES', 'IMPLICIT'),",
      "      'ALTER DATABASE ADD SUPPLEMENTAL LOG DATA', c_suplog);",
      "    check_fix('强制日志 FORCE LOGGING（建议，当前 ' || d.force_logging || '）', d.force_logging = 'YES',",
      "      'ALTER DATABASE FORCE LOGGING', c_suplog);",
      '  END LOOP;',
    ] : []),
    ...(cdb ? [] : objectBody(o)),
    ...summary(),
  ];
}

// 逐对象授权：所选表、视图，以及视图递归依赖的嵌套视图、最终基表、自定义函数 / 类型。
function objectBody(o: OracleGrantScriptOptions): string[] {
  const log = o.mode !== 'watermark';
  const names = o.objects.map(object => ({ ...oracleGrantObjectName(object.source), kind: object.kind }))
    .filter((object): object is { owner: string; name: string; kind: 'table' | 'view' } => !!object.owner && !!object.name);
  const views = names.filter(object => object.kind === 'view');
  const tables = names.filter(object => object.kind === 'table');
  const maintained = maintainedSchemas.map(literal).join(',');
  const pick = (list: typeof names) => list.map(object => `(owner = ${literal(object.owner)} AND name = ${literal(object.name)})`).join(' OR ');
  const selected = [
    ...views.map(object => `SELECT ${vc(object.owner)} o, ${vc(object.name)} n, ${vc('VIEW')} t FROM dual`),
    ...tables.map(object => `SELECT ${vc(object.owner)} o, ${vc(object.name)} n, ${vc('TABLE')} t FROM dual`),
  ];
  if (!selected.length) return ["  DBMS_OUTPUT.PUT_LINE('== 任务中还没有同步对象，跳过逐对象授权');"];
  const dependencies = views.length ? [
    '    UNION',
    '    SELECT o, n, t FROM (',
    '      SELECT DISTINCT referenced_owner o, referenced_name n, referenced_type t FROM dba_dependencies',
    `       START WITH (${pick(views)}) AND type = 'VIEW'`,
    '       CONNECT BY NOCYCLE PRIOR referenced_owner = owner AND PRIOR referenced_name = name',
    `              AND PRIOR referenced_owner NOT IN (${maintained}))`,
    `     WHERE t IN ('TABLE', 'VIEW', 'FUNCTION', 'PROCEDURE', 'PACKAGE', 'TYPE') AND o NOT IN (${maintained})`,
  ] : [];
  return [
    `  DBMS_OUTPUT.PUT_LINE('== 同步对象：${tables.length} 张表、${views.length} 个视图；含视图递归依赖的视图、基表、函数和类型');`,
    '  FOR o IN (',
    `    ${selected.join('\n    UNION ALL ')}`,
    ...dependencies,
    '    ORDER BY 3 DESC, 1, 2',
    '  ) LOOP',
    '    SELECT COUNT(*) INTO n FROM dba_objects WHERE owner = o.o AND object_name = o.n;',
    '    IF n = 0 THEN',
    "      n_missing := n_missing + 1;",
    "      DBMS_OUTPUT.PUT_LINE('MISSING  ' || o.t || ' ' || o.o || '.' || o.n || ' 不存在，检查任务中的对象名');",
    "    ELSIF o.t IN ('TABLE', 'VIEW') THEN",
    "      check_fix(o.t || ' ' || o.o || '.' || o.n || ' SELECT', has_obj(o.o, o.n, 'SELECT'),",
    "        'GRANT SELECT ON ' || q(o.o, o.n) || ' TO ' || c_user);",
    '      IF c_flashback THEN',
    "        check_fix(o.t || ' ' || o.o || '.' || o.n || ' FLASHBACK', has_obj(o.o, o.n, 'FLASHBACK'),",
    "          'GRANT FLASHBACK ON ' || q(o.o, o.n) || ' TO ' || c_user);",
    '      END IF;',
    ...(log ? [
      "      IF o.t = 'TABLE' THEN",
      "        SELECT COUNT(*) INTO n FROM dba_log_groups WHERE owner = o.o AND table_name = o.n AND log_group_type = 'ALL COLUMN LOGGING';",
      "        check_fix('TABLE ' || o.o || '.' || o.n || ' 全列补充日志', n > 0,",
      "          'ALTER TABLE ' || q(o.o, o.n) || ' ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS', c_suplog);",
      '      END IF;',
    ] : []),
    '    ELSE',
    "      check_fix(o.t || ' ' || o.o || '.' || o.n || ' EXECUTE（编译视图要读它的定义）', has_obj(o.o, o.n, 'EXECUTE'),",
    "        'GRANT EXECUTE ON ' || q(o.o, o.n) || ' TO ' || c_user);",
    '    END IF;',
    '  END LOOP;',
  ];
}

export function oracleGrantScript(o: OracleGrantScriptOptions): string {
  const cdb = !!upperIdentifier(o.pdb);
  const user = upperIdentifier(o.user) || (cdb ? 'C##TICDC_CAPTURE_USER' : 'TICDC_CAPTURE_USER');
  const lines = [...header(o, user, cdb), ...systemSection(o, user, cdb)];
  if (cdb) {
    lines.push(
      '',
      `ALTER SESSION SET CONTAINER = ${upperIdentifier(o.pdb)};`,
      ...declarations(user),
      'BEGIN',
      ...objectBody(o),
      ...summary(),
    );
  }
  lines.push('-- 角色和系统权限在采集账号重新登录后生效；开通后请重启同步任务。');
  return lines.join('\n') + '\n';
}

export function oracleGrantScriptFileName(taskID: string | undefined, user: string | undefined): string {
  const safe = (value: string | undefined) => (value || '').replace(/[^A-Za-z0-9_.-]+/g, '_').replace(/^_+|_+$/g, '');
  return `oracle-grants-${safe(taskID) || safe(user) || 'task'}.sql`;
}

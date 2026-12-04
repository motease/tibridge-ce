// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/mssql-grant-script.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
}).outputText;
const { mssqlGrantScript, mssqlGrantScriptFileName, mssqlGrantObjectName } = await import(
  `data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`
);

const objects = [{ source: 'dbo.v_order_udf_s', kind: 'view' }, { source: '[sales].[items]', kind: 'table' }];

test('a CDC script checks the server, the database CDC and db_owner, and only checks by default', () => {
  const sql = mssqlGrantScript({ user: 'ticdc', database: 'perfbench', objects, mode: 'log', taskID: 't1' });
  assert.match(sql, /^INSERT #ticdc_grant VALUES \(0, 0, 0, 0, 0\);/m, 'nothing is changed until the DBA turns the switches on');
  assert.match(sql, /USE \[master\];\nGO/, 'server checks run in master, which any login can open');
  assert.match(sql, /USE \[perfbench\];/);
  assert.match(sql, /VIEW SERVER PERFORMANCE STATE/);
  assert.match(sql, /VIEW SERVER STATE（/);
  assert.match(sql, /SQLAgent%/);
  // enabling CDC on the database needs its own switch
  assert.match(sql, /SET @fix = N'EXEC sys\.sp_cdc_enable_db';[\s\S]{0,200}ELSE IF @apply = 1 AND @cdc = 1/);
  assert.match(sql, /IS_ROLEMEMBER\('db_owner', @user\)/);
  assert.match(sql, /sp_addrolemember N''db_owner''/);
  assert.match(sql, /OBJECT_ID\(N'\[dbo\]\.\[v_order_udf_s\]'\)/);
  assert.match(sql, /OBJECT_ID\(N'\[sales\]\.\[items\]'\)/);
  assert.match(sql, /没有主键的表/);
  assert.doesNotMatch(sql, /WITH PASSWORD|@fix = N'CREATE LOGIN/, 'the script never creates a login or a password');
  // SQL Server 2008 has none of these
  assert.doesNotMatch(sql, /\bCONCAT\(|\bIIF\(|\bTHROW\b|STRING_AGG|DROP TABLE IF EXISTS|ALTER ROLE/);
});

test('a watermark script needs no CDC or db_owner but reads definitions and every object', () => {
  const sql = mssqlGrantScript({ user: 'ticdc', database: 'perfbench', objects, mode: 'watermark' });
  assert.doesNotMatch(sql, /sp_cdc_enable_db|db_owner|SQLAgent/);
  assert.match(sql, /GRANT VIEW DEFINITION TO ' \+ QUOTENAME\(@user\)/);
  assert.match(sql, /GRANT SELECT ON sys\.sql_expression_dependencies TO/);
  assert.match(sql, /HAS_PERMS_BY_NAME\(@obj, 'OBJECT', 'SELECT'\)/);
  assert.match(sql, /GRANT SHOWPLAN TO/);
  const hybrid = mssqlGrantScript({ user: 'ticdc', database: 'perfbench', objects, mode: 'hybrid' });
  assert.match(hybrid, /db_owner/);
  assert.match(hybrid, /sql_expression_dependencies TO/);
});

test('names are bracketed and unsafe input falls back', () => {
  assert.deepEqual(mssqlGrantObjectName('[dbo].[v1]'), { schema: 'dbo', name: 'v1' });
  assert.deepEqual(mssqlGrantObjectName('db.dbo.t'), { schema: 'dbo', name: 't' });
  assert.equal(mssqlGrantObjectName("dbo.x'; drop"), undefined);
  const sql = mssqlGrantScript({ user: "a]; drop", database: 'x y', objects: [], mode: 'log' });
  assert.match(sql, /SET @login = N'sync_capture_user';/);
  assert.match(sql, /USE \[SOURCE_DB\];/);
  assert.match(sql, /任务中还没有同步对象/);
  assert.equal(mssqlGrantScriptFileName('task 9', 'u'), 'mssql-grants-task_9.sql');
});

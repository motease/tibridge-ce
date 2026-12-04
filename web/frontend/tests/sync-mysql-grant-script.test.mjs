// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/mysql-grant-script.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
}).outputText;
const { mysqlGrantScript, mysqlGrantScriptFileName, mysqlGrantObjectName, mysqlGrantSlots } = await import(
  `data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`
);

const objects = [{ source: 'shop.v_orders', kind: 'view' }, { source: '`shop`.`orders`', kind: 'table' }];

test('a binlog script checks replication, binlog settings and per-object privileges, and only checks by default', () => {
  const sql = mysqlGrantScript({ user: 'ticdc', objects, mode: 'log', taskID: 'm1' });
  assert.match(sql, /^SET @apply = 0;/m);
  assert.match(sql, /^SET @settings = 0;/m);
  for (const needed of ['REPLICATION SLAVE', 'REPLICATION CLIENT', "@@binlog_format = 'ROW'", 'binlog_row_metadata', 'LOCK TABLES ON `']) {
    assert.ok(sql.includes(needed), needed);
  }
  assert.match(sql, /GRANT SELECT ON `', o\.s, '`\.`', o\.n, '` TO /, 'SELECT is granted per object');
  assert.doesNotMatch(sql, /GRANT SHOW VIEW|GRANT SHOW_ROUTINE|VIEW_TABLE_USAGE/);
  assert.doesNotMatch(sql, /^\s*CREATE (USER|PROCEDURE|FUNCTION)|IDENTIFIED BY '+[^<']/m, 'no account, password or stored program is created');
  assert.equal(sql.match(/PREPARE ticdc_s FROM @run; EXECUTE ticdc_s;/g).length >= mysqlGrantSlots, true);
  assert.match(sql, /DROP TEMPORARY TABLE IF EXISTS ticdc_grant_check/);
});

test('a watermark script needs no binlog or replication privileges', () => {
  const sql = mysqlGrantScript({ user: 'ticdc', objects: [{ source: 'shop.orders', kind: 'table' }], mode: 'watermark' });
  assert.doesNotMatch(sql, /GRANT REPLICATION|@@binlog_format|GRANT LOCK TABLES|视图同步需要 gtid_mode/);
  assert.match(sql, /GRANT PROCESS ON \*\.\* TO/);
  const hybrid = mysqlGrantScript({ user: 'ticdc', objects, mode: 'hybrid' });
  assert.match(hybrid, /REPLICATION SLAVE/);
  assert.match(hybrid, /GRANT PROCESS/);
});

test('names and fallbacks', () => {
  assert.deepEqual(mysqlGrantObjectName('`shop`.`v1`'), { schema: 'shop', name: 'v1' });
  assert.equal(mysqlGrantObjectName("shop.x'y"), undefined);
  const sql = mysqlGrantScript({ user: "x'@'%", objects: [], mode: 'log' });
  assert.match(sql, /SET @u = 'sync_capture_user';/);
  assert.match(sql, /USE `mysql`;/);
  assert.match(sql, /任务中还没有同步对象/);
  assert.equal(mysqlGrantScriptFileName('', 'ticdc'), 'mysql-grants-ticdc.sql');
});

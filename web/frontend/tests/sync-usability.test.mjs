// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/usability.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { recentCreatedTasks, inactiveIntervals, connectionErrors, compactCompareProgress, compareRuntimeView, compareName, compareNeedsStructureRepair, publicMessage } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('diagnostic SQL and arguments survive log localization verbatim', () => {
  const sql = `SELECT NVL(SQL_REDO, ' '), "LogMiner", 'redo threads', '[window=1]', 'scn:123', '/data/log/archive'\nFROM V$LOGMNR_CONTENTS WHERE name = :1`;
  const args = JSON.stringify(['CDC', 'binlog', 'Flashback', 'a]b"c\\d', 'Access denied for user test']);
  const fields = `[sql=${JSON.stringify(sql)}] [args=${JSON.stringify(args)}]`;
  const raw = `[INFO] [source.go:1516] ["oracle logminer executes contents query"] ${fields}`;
  assert.equal(publicMessage(raw), `[INFO] ["oracle 增量捕获 executes contents query"] ${fields}`);
  assert.equal(publicMessage(`${raw}\n${raw}`), `${publicMessage(raw)}\n${publicMessage(raw)}`);
});

test('MySQL preflight localizes prose and retains binlog variable names', () => {
  assert.equal(publicMessage("Binlog prefix gap or overlap at binlog.000016:4294967280"), "增量日志 prefix gap or overlap at binlog.000016:4294967280");
  assert.equal(publicMessage('ROW binlog: binlog_format=ROW; @@binlog_row_image=FULL'), '增量日志: binlog_format=ROW; @@binlog_row_image=FULL');
  assert.equal(publicMessage('检查 --mysql-binlog-retention'), '检查 --mysql-binlog-retention');
});

test('SQL protection preserves empty fields and cannot collide with original text', () => {
  const raw = '\uE0000\uE000 [sql=""] [args="[]"] [sql=SQL_REDO] LogMiner';
  assert.equal(publicMessage(raw), raw.replace('LogMiner', '增量捕获'));
  assert.equal(publicMessage(null), '');
});

test('diagnostic SQL protection retains target write hiding and authentication messages', () => {
  const slow = '[2026/10/19 11:00:00.000 +08:00] [INFO] [writer.go:20] ["Slow Query"] [sql="INSERT INTO patient VALUES (1)"] [args="private"]';
  assert.equal(publicMessage(slow), '[2026/10/19 11:00:00.000 +08:00] [WARN] ["目标库批量写入较慢，SQL 详情已隐藏"]');
  assert.equal(publicMessage('ORA-01017: invalid username/password; logon denied'), 'Oracle 用户名或密码不正确，请检查捕获账号');
  assert.equal(publicMessage('Access denied for user test'), 'MySQL 用户名或密码不正确，请检查捕获账号');
});

test('compare labels keep repair, recheck, and verified consistency separate', () => {
  assert.equal(compareName('repairing', 'repair'), '修复中');
  assert.equal(compareName('repaired', 'repair'), '修复完成，待复检');
  assert.equal(compareName('running', 'schema-repair'), '结构修复后复检中');
  assert.equal(compareName('equal', 'schema-repair'), '校验一致');
  assert.equal(compareName('equal', 'recheck'), '复检一致');
  assert.equal(compareName('different', 'recheck'), '复检仍有差异');
  assert.equal(compareName('failed: timeout', 'repair'), '修复失败');
  assert.equal(compareName('failed: timeout', 'schema-repair'), '结构修复后复检失败');
  assert.equal(compareName('failed: timeout', 'manual'), '校验失败');
});

test('only missing target table failures offer structure repair', () => {
  assert.equal(compareNeedsStructureRepair("failed: external source target table app.orders is invalid: Table 'app.orders' doesn't exist"), true);
  assert.equal(compareNeedsStructureRepair('failed: target table app.orders does not exist'), true);
  assert.equal(compareNeedsStructureRepair('failed: 缺少目标表 app.orders'), true);
  assert.equal(compareNeedsStructureRepair('failed: dial tcp: connection refused'), false);
  assert.equal(compareNeedsStructureRepair('different'), false);
});

test('terminal progress coalescing preserves errors and changed counts', () => {
  const zero = 'oracle-diff: compared 0 of 1 chunks, 0 Oracle rows, 0 TiDB rows';
  const done = 'oracle-diff: compared 1 of 1 chunks, 100 Oracle rows, 100 TiDB rows';
  const error = 'ERROR target memory quota exceeded';
  assert.equal(compactCompareProgress(`[view]\n${zero}\r${zero}\r${zero}\n${error}\n${zero}\r${done}`), `[view]\n${zero}\n${error}\n${zero}\n${done}`);
  assert.equal(compactCompareProgress('WARN: source unavailable\nWARN: source unavailable'), 'WARN: source unavailable\nWARN: source unavailable');
});

test('structured comparison progress reports phase and meaningful percentage', () => {
  assert.deepEqual(compareRuntimeView(undefined), { phase: '等待引擎首条进度', detail: '等待引擎首条进度', percent: 0, determinate: false });
  assert.deepEqual(compareRuntimeView({ phase: 'planning', tables_done: 0, tables: 2, chunks_done: 0, chunks: 0, source_rows: 0, target_rows: 0, written_rows: 0, deleted_rows: 0 }),
    { phase: '规划分片', detail: '规划分片', percent: 0, determinate: false });
  assert.deepEqual(compareRuntimeView({ phase: 'comparing', tables_done: 0, tables: 2, chunks_done: 3, chunks: 8, source_rows: 32001, target_rows: 31999, written_rows: 0, deleted_rows: 0 }),
    { phase: '并发读取与比对', detail: '并发读取与比对，分片 3/8，源/目标 32,001/31,999 行', percent: 37.5, determinate: true });
  assert.deepEqual(compareRuntimeView({ phase: 'rechecking-repairing', tables_done: 1, tables: 2, chunks_done: 8, chunks: 8, source_rows: 80000, target_rows: 79998, written_rows: 7, deleted_rows: 2 }),
    { phase: '修复差异', detail: '修复差异，对象 1/2，写入/删除 7/2 行', percent: 50, determinate: true });
});

test('new structured terminal progress is compacted without losing changes', () => {
  const first = 'mysql-diff: progress phase=comparing tables=0/1 chunks=1/4 source-rows=100 target-rows=99 written=0 deleted=0';
  const next = 'mysql-diff: progress phase=comparing tables=0/1 chunks=2/4 source-rows=200 target-rows=199 written=0 deleted=0';
  assert.equal(compactCompareProgress(`${first}\r${first}\r${next}`), `${first}\n${next}`);
});

test('recent tasks use creation time, keep input order, and break ties consistently', () => {
  const tasks = [{id:'old',created_at:'2026-10-01'}, {id:'b',created_at:'2026-10-06'}, {id:'invalid'}, {id:'a',created_at:'2026-10-06'}];
  assert.deepEqual(recentCreatedTasks(tasks, 3).map(t => t.id), ['a','b','old']);
  assert.deepEqual(tasks.map(t => t.id), ['old','b','invalid','a']);
});

test('only intentional pauses and stops are shaded, with separate intervals', () => {
  const dates = [0,1,2,3,4,5].map(n => new Date(n*1000).toISOString());
  assert.deepEqual(inactiveIntervals(dates, ['running','paused','paused','stopped','failed','paused'], new Date(6000).toISOString()), [
    {from:1000,to:3000,label:'已暂停'}, {from:3000,to:4000,label:'已停止'}, {from:5000,to:6000,label:'已暂停'},
  ]);
  assert.deepEqual(inactiveIntervals(['invalid'], ['paused'], 'invalid'), []);
});

test('saved connections reuse credentials and TiDB accepts an empty manual password', () => {
  const form = {name:'test',engine:'oracle',sourceAddress:'host:1521',sourceUser:'capture',sourceService:'XE',sourceDatabase:'',sourcePassword:'',sourceDataSourceID:'saved',targetAddress:'host:4000',targetUser:'root',targetPassword:'',targetDataSourceID:'saved-target',targetSchema:'app'};
  assert.deepEqual(connectionErrors(form, 'source'), {});
  assert.deepEqual(connectionErrors(form, 'target'), {});
  assert.ok(connectionErrors({...form,sourceDataSourceID:''}, 'source').sourcePassword);
  assert.equal(connectionErrors({...form,targetDataSourceID:''}, 'target').targetPassword, undefined);
  assert.ok(connectionErrors({...form,engine:'postgres'}, 'source').sourceDatabase);
  assert.ok(connectionErrors({...form,engine:'mssql'}, 'source').sourceDatabase);
  assert.ok(connectionErrors({...form,sourceService:''}, 'source').sourceService);
  assert.ok(connectionErrors({...form,targetSchema:''}, 'target').targetSchema);
  assert.deepEqual(connectionErrors({...form,engine:'tidb',targetSchema:''}, 'target'), {});
  assert.ok(connectionErrors({...form,targetEngine:'oracle'}, 'target').targetService);
  assert.deepEqual(connectionErrors({...form,targetEngine:'oracle',targetService:'FREEPDB1'}, 'target'), {});
  for (const targetEngine of ['postgres', 'mssql']) {
    assert.ok(connectionErrors({...form,targetEngine}, 'target').targetDatabase);
    assert.deepEqual(connectionErrors({...form,targetEngine,targetDatabase:'app'}, 'target'), {});
  }
});


test('changed SCN policy explains the full snapshot recovery action', () => {
  const reason = 'SCN clock policy was removed; start a new full snapshot before changing time semantics';
  assert.match(publicMessage(reason), /重新全量同步/);
  assert.match(publicMessage(reason), /保留表结构/);
  assert.equal(publicMessage('[sql="'+reason+'"]'), '[sql="'+reason+'"]');
});

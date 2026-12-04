// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/oracle-progress.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { activeOracleTaskSessions, oracleOperationPercent, oracleOperationName } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);
const session = { owner: 'task', status: 'ACTIVE', call_seconds: 300, operation: 'Table Scan', done: 183645, total: 885277 };

test('missing SQL ID does not hide a measured scan', () => {
  assert.equal(oracleOperationName(session.operation), '全表扫描');
  assert.equal(oracleOperationPercent(session).toFixed(1), '20.7');
});

test('unknown measurements are distinct from a measured zero', () => {
  for (const change of [{ operation: '' }, { total: 0 }, { total: NaN }, { done: undefined }, { done: -1 }]) {
    assert.equal(oracleOperationPercent({ ...session, ...change }), null);
  }
  assert.equal(oracleOperationPercent({ ...session, done: 0 }), 0);
});

test('each operation restarts its own percentage without implying sync completion', () => {
  assert.equal(oracleOperationPercent({ ...session, done: session.total }), 100);
  assert.equal(oracleOperationPercent({ ...session, operation: 'Sort Output', done: 0, total: 20 }), 0);
  assert.equal(oracleOperationName('unrecognized operation'), 'unrecognized operation');
});

test('summary excludes other tasks, idle sessions and residual processes', () => {
  const sessions = [session, { ...session, owner: 'other_task' }, { ...session, status: 'INACTIVE' }, { ...session, owner: 'residual' }];
  assert.deepEqual(activeOracleTaskSessions(sessions), [session]);
  assert.equal(sessions.length, 4);
});

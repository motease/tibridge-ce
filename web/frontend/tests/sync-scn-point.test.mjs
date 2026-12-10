// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/scn-point.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2020 } }).outputText;
const { taskScnPoints, behindText, behindSeconds, parseSourceCommitTime, successfulSCNRecoveryAge } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

const now = new Date(2026, 9, 14, 12, 0, 0).getTime();

test('SCN recovery age advances only for a successful durable baseline of this task', () => {
  const success = { taskID: 't1', status: { baseline: { view: '12345' }, last_success_at: new Date(now - 120000).toISOString() } };
  for (const state of ['completed', 'running', 'failed']) {
    assert.equal(successfulSCNRecoveryAge('t1', { ...success, status: { ...success.status, state, started_at: new Date(now).toISOString() } }, now), 120);
  }
  assert.equal(successfulSCNRecoveryAge('t2', success, now), undefined);
  assert.equal(successfulSCNRecoveryAge('t1', { taskID: 't1', status: { state: 'running', started_at: new Date(now).toISOString() } }, now), undefined);
  assert.equal(successfulSCNRecoveryAge('t1', { ...success, status: { ...success.status, baseline: {} } }, now), undefined);
});

test('the slowest applier or cohort is the task SCN; auxiliary rows are ignored', () => {
  const { slowest, points } = taskScnPoints('oracle_sync_1', [
    { applier_name: 'oracle_sync_1_view.oi.base', kind: 'view', position_file: 'scn:15547745267753', source_commit_time: '2026-10-13 04:43:00', updated_at: '2026-10-14T03:59:00Z' },
    { applier_name: 'oracle_sync_1_view.oi.0123456789abcdef01234567', kind: 'view', position_file: 'scn:9999999999999', source_commit_time: '2026-10-14 11:00:00', updated_at: '2026-10-14T03:59:00Z' },
    { applier_name: 'oracle_sync_1_view.oi.base.view.ab12', kind: 'view', position_file: 'scn:1', updated_at: '' },
    { applier_name: 'oracle_sync_1_view.clock', kind: 'view', position_file: 'view-clock', updated_at: '' },
    { applier_name: 'oracle_sync_1_view.datafile', kind: 'view', position_file: 'scn:2', updated_at: '' },
    { applier_name: 'oracle_sync_10_view', kind: 'view', position_file: 'scn:3', updated_at: '' },
    { applier_name: 'oracle_sync_1_table', kind: 'table', position_file: 'snapshot:T1', updated_at: '' },
  ], now);
  assert.equal(points.length, 2);
  assert.equal(slowest.scn, '9999999999999');
  assert.equal(slowest.label, '视图 · 隔离组 0123456789abcdef01234567');
  assert.equal(behindText(slowest.behindSeconds), '1 小时 0 分');
  assert.equal(behindText(points[1].behindSeconds), '31 小时 17 分');
});

test('a plain checkpoint without applier name uses the kind', () => {
  const { slowest, points } = taskScnPoints('t1', [{ kind: 'table', position_file: 'scn:42', updated_at: '' }], now);
  assert.equal(points.length, 1);
  assert.equal(slowest.applier, 't1_table');
  assert.equal(slowest.behindSeconds, undefined);
  assert.equal(behindText(undefined), '未知');
  assert.equal(taskScnPoints('t1', undefined).slowest, undefined);
});

test('progress API split positions work for tables and views without losing SCN precision', () => {
  const { slowest, points } = taskScnPoints('t1', [
    { kind: 'table', position_file: 'scn', position_offset: 22841924, updated_at: '' },
    { kind: 'view', position_file: 'scn', position_offset: '22841933', updated_at: '' },
    { kind: 'view', applier_name: 't1_view.oi.big', position_file: 'scn', position_offset: '18446744073709551615', updated_at: '' },
    { kind: 'table', position_file: 'snapshot:22841924/uncounted', position_offset: 22841999, updated_at: '' },
    { kind: 'table', position_file: 'scn', position_offset: 9007199254740992, updated_at: '' },
    { kind: 'table', position_file: 'scn', position_offset: -1, updated_at: '' },
    { kind: 'table', position_file: 'scn', updated_at: '' },
  ], now);
  assert.equal(slowest.scn, '22841924');
  assert.deepEqual(points.map(p => p.scn), ['22841924', '22841933', '18446744073709551615']);
});

test('commit times without a zone are the source wall clock', () => {
  assert.equal(parseSourceCommitTime('2026-10-14 11:59:30'), now - 30000);
  assert.equal(parseSourceCommitTime('2026-10-14:11:59:30.500000'), now - 29500);
  assert.equal(parseSourceCommitTime(''), undefined);
  assert.equal(behindText(75), '1 分 15 秒');
});

test('a View row measures the lag of its own commit time', () => {
  assert.equal(behindText(behindSeconds('2026-10-13 04:43:00', now)), '31 小时 17 分');
  assert.equal(behindText(behindSeconds(undefined, now)), '未知');
  // a source clock ahead of the browser is not negative
  assert.equal(behindSeconds('2026-10-14 12:00:05', now), 0);
});

test('an estimated SCN timestamp has its own age and preserves actual commit time precedence', () => {
  const positionTime = new Date(now - 42000).toISOString();
  const checkpoint = { kind: 'table', position_file: 'scn', position_offset: 65435177, source_position_time: positionTime, updated_at: new Date(now - 5000).toISOString() };
  const estimated = taskScnPoints('t1', [checkpoint], now).slowest;
  assert.equal(estimated.commitTime, undefined);
  assert.equal(estimated.behindSeconds, undefined);
  assert.equal(estimated.positionTime, positionTime);
  assert.equal(estimated.positionAgeSeconds, 42);
  const committed = taskScnPoints('t1', [{ ...checkpoint, source_commit_time: new Date(now - 6000).toISOString() }], now).slowest;
  assert.equal(committed.positionTime, undefined);
  assert.equal(committed.behindSeconds, 6);
});

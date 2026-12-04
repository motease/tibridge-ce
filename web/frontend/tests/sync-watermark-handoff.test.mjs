// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/watermark-handoff.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { defaultHandoffForm, handoffForm, handoffHeadline, handoffPayload, handoffRequirements, handoffStatusText, handoffSummary, handoffWarning } =
  await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('a new watermark task keeps polling unless the hand-over is chosen', () => {
  assert.deepEqual(handoffPayload({ ...defaultHandoffForm }), { config: { handoff: 'off', handoff_check_seconds: 60, handoff_verify: 'auto' } });
  assert.deepEqual(handoffPayload({ wmHandoff: 'auto', wmHandoffCheckSeconds: 30, wmHandoffVerify: 'keys' }),
    { config: { handoff: 'auto', handoff_check_seconds: 30, handoff_verify: 'keys' } });
});

test('the check interval of a hand-over is bounded', () => {
  for (const seconds of [0, 4, 3601, 2.5, NaN]) {
    assert.ok('error' in handoffPayload({ wmHandoff: 'auto', wmHandoffCheckSeconds: seconds, wmHandoffVerify: 'auto' }), String(seconds));
  }
  // an interval left invalid while the hand-over is off does not block the task
  assert.ok('config' in handoffPayload({ wmHandoff: 'off', wmHandoffCheckSeconds: 0, wmHandoffVerify: 'auto' }));
});

test('a task saved before the hand-over existed reads as off', () => {
  assert.deepEqual(handoffForm(undefined), defaultHandoffForm);
  assert.deepEqual(handoffForm({ poll_interval_seconds: 2 }), defaultHandoffForm);
  assert.deepEqual(handoffForm({ handoff: 'auto', handoff_check_seconds: 120, handoff_verify: 'full' }),
    { wmHandoff: 'auto', wmHandoffCheckSeconds: 120, wmHandoffVerify: 'full' });
});

test('the settings and the progress of a hand-over read in Chinese', () => {
  assert.match(handoffSummary(undefined, 'oracle'), /关闭/);
  assert.match(handoffSummary({ handoff: 'auto', handoff_check_seconds: 30, handoff_verify: 'keys' }, 'mssql'), /SQL Server CDC.*30 秒.*所有表按主键/);
  assert.equal(handoffStatusText(null), '');
  assert.match(handoffStatusText({ state: 'waiting', source: 'logminer', detail: 'NOARCHIVELOG' }), /等待 Oracle LogMiner 就绪/);
  assert.match(handoffStatusText({ state: 'covering', source: 'postgres' }), /PostgreSQL 逻辑复制 已取得起点/);
  assert.match(handoffStatusText({ state: 'comparing', source: 'mysql' }), /比对修复/);
  assert.match(handoffStatusText({ state: 'done', source: 'mssql' }), /已交给 SQL Server CDC.*未重新全量/);
  for (const engine of ['oracle', 'mysql', 'postgres', 'mssql']) {
    assert.notEqual(handoffRequirements(engine), '', engine);
  }
});

test('a hand-over turned off shows no stale waiting, but one done stays shown', () => {
  const waiting = { state: 'waiting', source: 'logminer', detail: 'NOARCHIVELOG' };
  assert.equal(handoffHeadline({ handoff: 'off' }, waiting), '关闭');
  assert.match(handoffHeadline({ handoff: 'auto' }, waiting), /等待 Oracle LogMiner 就绪/);
  assert.match(handoffHeadline({ handoff: 'auto' }, null), /等待下次启动/);
  assert.match(handoffHeadline({ handoff: 'off' }, { state: 'done', source: 'mysql' }), /已交给 MySQL binlog/);
  assert.match(handoffWarning({ ...defaultHandoffForm }, { state: 'done', source: 'mysql' }), /无法再启动水位轮询/);
  assert.equal(handoffWarning({ ...defaultHandoffForm, wmHandoff: 'auto' }, { state: 'done' }), '');
  assert.equal(handoffWarning({ ...defaultHandoffForm }, waiting), '');
});

test('Oracle fixed SCN fusion reports snapshot and durable replay without polling', () => {
  assert.match(handoffSummary({ handoff: 'auto' }, 'oracle'), /固定 SCN.*取消水位追平/);
  assert.match(handoffRequirements('oracle'), /备库无需连接主库/);
  assert.match(handoffStatusText({ state: 'snapshot' }), /同时持久化缓存增量/);
  assert.match(handoffStatusText({ state: 'replaying' }), /全量断点已落盘/);
  assert.match(handoffHeadline({ handoff: 'off' }, { state: 'streaming' }), /持续日志增量同步/);
  assert.match(handoffWarning({ ...defaultHandoffForm }, { state: 'snapshot' }), /无法再启动水位轮询/);
});

// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/task-lifecycle.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const lifecycle = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('active validation is the primary lifecycle while synchronization remains visible', () => {
  const task = { state: 'paused', compare: 'running' };
  assert.equal(lifecycle.lifecyclePrimaryLabel(task, '已暂停'), '校验中');
  assert.equal(lifecycle.lifecyclePrimaryClass(task), 'running');
  assert.equal(lifecycle.lifecycleSecondaryLabel(task, '已暂停'), '同步已暂停');
});

test('ordinary task state stays primary outside background validation', () => {
  const task = { state: 'running', compare: 'equal' };
  assert.equal(lifecycle.lifecyclePrimaryLabel(task, '运行中'), '运行中');
  assert.equal(lifecycle.lifecyclePrimaryClass(task), 'running');
  assert.equal(lifecycle.lifecycleSecondaryLabel(task, '运行中'), '');
});

test('pause and stop show a write warning immediately, even with no request timestamp', () => {
  for (const state of ['pausing','stopping']) {
    const task = { state, engine: 'tidb', compare: 'running' };
    assert.match(lifecycle.stopNotice(task), /本地进程退出.*远端变更流仍可能写入/);
    assert.match(lifecycle.lifecycleSecondaryLabel(task, '暂停中'), /TiCDC 仍可能写入/);
    const external = lifecycle.stopNotice({ state, engine: 'oracle' });
    assert.match(external, /等待同步进程退出/);
    assert.doesNotMatch(external, /TiCDC|已暂停|已保存/);
  }
  for (const state of ['running','paused','stopped','failed']) {
    assert.equal(lifecycle.stopNotice({state, engine:'tidb'}), '');
  }
});

test('all unverified forced exits block restart, including legacy or unknown reasons', () => {
  const result = {operation:'pause', method:'forced', checkpoint_status:'pending', reason:'read_failed'};
  for (const [reason, label] of [['read_failed', /读取失败/], ['missing', /未找到断点/], ['invalid', /校验失败/],
    ['incomplete', /信息不完整/], ['legacy', /禁止续传/], ['unknown', /禁止续传/], [undefined, /禁止续传/]]) {
    for (const state of ['paused', 'stopped']) {
      const task = {state, stop_result:{...result, reason}};
      assert.equal(lifecycle.stopBlocksStart(task), true);
      assert.match(lifecycle.lifecycleSecondaryLabel(task, state), label);
    }
  }
  for (const change of [{method:'graceful'}, {method:'graceful', reason:'missing'}, {checkpoint_status:'confirmed'}]) {
    assert.equal(lifecycle.stopBlocksStart({stop_result:{...result,...change}}), false);
  }
  assert.equal(lifecycle.stopBlocksStart(), false);
});

test('unverified process exits keep their restart block through failed rechecks', () => {
  const legacy = { method: 'abnormal', reason: 'exit_unverified', checkpoint_status: 'pending' };
  for (const stop_result of [legacy, { ...legacy, method:'forced' }, { ...legacy, reason:'invalid', require_verification:true }]) {
    const task = { state:'failed', stop_result };
    assert.equal(lifecycle.stopBlocksStart(task), true);
    assert.match(lifecycle.lifecycleSecondaryLabel(task, '失败'), /点击“停止”复查/);
    assert.doesNotMatch(lifecycle.lifecycleSecondaryLabel({ ...task, state:'stopped' }, '已停止'), /点击“停止”/);
    assert.equal(lifecycle.stopBlocksStart({ stop_result: { ...stop_result, checkpoint_status:'confirmed' } }), false);
  }
  assert.equal(lifecycle.stopBlocksStart({ stop_result:{ ...legacy, reason:'unobserved' } }), false);
});

test('completed full tasks show the scheduler state without losing the initial-full proof', () => {
  const task = { engine: 'oracle', state: 'completed', capture_mode: 'snapshot', intelligent_sync: { enabled: true } };
  assert.equal(lifecycle.taskDisplayState(task), 'running');
  assert.equal(task.state, 'completed');
  const paused = { ...task, intelligent_sync: { enabled: false, paused: true } };
  assert.equal(lifecycle.taskDisplayState(paused), 'paused');
  assert.equal(lifecycle.taskDisplayState({ ...paused, scn_sync: { state: 'running' } }), 'pausing');
  assert.equal(lifecycle.taskDisplayState({ ...task, intelligent_sync: { enabled: false } }), 'completed');
  assert.equal(lifecycle.taskDisplayState({ ...task, state: 'starting' }), 'starting');
});

test('a compatibility result scheduler presents its own running and paused states', () => {
  const task = {engine: 'oracle', state: 'paused', scn_sync: {mode: 'result', compatibility: true, state: 'completed'}, intelligent_sync: {enabled: true}};
  assert.equal(lifecycle.taskDisplayState(task), 'running');
  assert.equal(lifecycle.taskDisplayState({...task, intelligent_sync: {enabled: false, paused: true}}), 'paused');
  assert.equal(lifecycle.taskDisplayState({...task, state: 'starting'}), 'starting');
});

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

test('a pause that takes over 45 seconds says the process exits slowly', () => {
  const at = Date.parse('2026-10-13T07:00:00Z');
  const task = { state: 'pausing', stop_requested_at: '2026-10-13T07:00:00Z' };
  assert.equal(lifecycle.slowStopLabel(task, at + 30_000), '');
  assert.equal(lifecycle.slowStopLabel(task, at + 46_000), '同步进程退出较慢，正在等待；超时将强制结束（断点已保存）');
  assert.equal(lifecycle.slowStopLabel({ ...task, state: 'paused' }, at + 600_000), '');
  assert.equal(lifecycle.slowStopLabel({ state: 'stopping' }, at + 600_000), '');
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

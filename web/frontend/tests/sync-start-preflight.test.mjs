// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import ts from 'typescript';
import { nextTick } from 'vue';

const source = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
const script = source.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1];
const ast = ts.createSourceFile('SyncPanel.ts', script, ts.ScriptTarget.Latest, true);
const start = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === 'runTask');
const javascript = ts.transpileModule(start.getText(ast), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
const recoverySource = await readFile(new URL('../src/sync/recovery-progress.ts', import.meta.url), 'utf8');
const recoveryJS = ts.transpileModule(recoverySource, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { recoveryNeedsResync } = await import(`data:text/javascript;base64,${Buffer.from(recoveryJS).toString('base64')}`);

function harness(failure = false) {
  const calls = [];
  const context = {
    selectedID: { value: 'task1' }, busy: { value: '' }, error: { value: '' }, detailTab: { value: 'config' },
    tasks: { value: [{ id: 'task1', state: 'paused' }] }, recoveryNeedsResync,
    openResyncDialog: async task => { calls.push(['resync', task.id]); },
    syncAPI: async (url, method = 'GET') => {
      calls.push([method, url]);
      if (method === 'POST' && failure) throw new Error('预检超时');
      return { state: 'running', pid: 123 };
    },
    loadTaskPreflight: async id => { calls.push(['report', id]); return { status: 'failed', checks: [{ ok: false }] }; },
    loadTasks: async () => {}, loadDetail: async () => {}, signal: () => {}, emit: () => {}, nextTick,
    taskDetailPath: (id, tab) => `${id}/${tab}`, fail: e => { context.error.value = e.message; },
  };
  vm.createContext(context);
  vm.runInContext(javascript, context);
  return { context, calls };
}

test('start and resume go directly to backend without a client preflight', async () => {
  for (const action of ['start', 'resume']) {
    const { context, calls } = harness();
    await context.runTask(action);
    assert.deepEqual(calls, [['POST', `/tasks/task1/${action}`], ['GET', '/tasks/task1']]);
    assert.equal(context.detailTab.value, 'progress');
    assert.equal(context.busy.value, '');
  }
});

test('a failed start reads the saved report once and preserves the failure', async () => {
  const { context, calls } = harness(true);
  // The route watcher clears the previous page's message when switching to preflight.
  context.emit = () => { queueMicrotask(() => { context.error.value = ''; }); };
  await context.runTask('start');
  assert.deepEqual(calls, [['POST', '/tasks/task1/start'], ['report', 'task1']]);
  assert.equal(context.detailTab.value, 'preflight');
  assert.equal(context.error.value, '预检超时');
});

test('start and resume require resync confirmation when the old baseline cannot be reused', async () => {
  for (const action of ['start', 'resume']) {
    for (const reason of [{ resync_pending: true }, { error: '读取时间规则已调整' }]) {
      const { context, calls } = harness();
      Object.assign(context.tasks.value[0], reason);
      await context.runTask(action);
      assert.deepEqual(calls, [['resync', 'task1']]);
      assert.equal(context.detailTab.value, 'config');
      assert.equal(context.busy.value, '');
      assert.equal(context.error.value, '');
    }
  }
});

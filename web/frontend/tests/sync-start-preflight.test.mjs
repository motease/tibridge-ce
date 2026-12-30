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
const names = ['runTask', 'taskDetailPath', 'openTaskListDetail', 'saveTargetTableConfig', 'loadTargetTableForm', 'applyPanelRoute'];
const functions = ast.statements.filter(node => ts.isFunctionDeclaration(node) && names.includes(node.name?.text));
const javascript = ts.transpileModule(functions.map(node => node.getText(ast)).join('\n'), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
const recoverySource = await readFile(new URL('../src/sync/recovery-progress.ts', import.meta.url), 'utf8');
const recoveryJS = ts.transpileModule(recoverySource, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { recoveryNeedsResync } = await import(`data:text/javascript;base64,${Buffer.from(recoveryJS).toString('base64')}`);
const lifecycle = await readFile(new URL('../src/sync/task-lifecycle.ts', import.meta.url), 'utf8');
const lifecycleJS = ts.transpileModule(lifecycle, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { stopBlocksStart, stopBlockLabel } = await import(`data:text/javascript;base64,${Buffer.from(lifecycleJS).toString('base64')}`);

function harness(failure = false, preflightStatus = 'failed') {
  const calls = [];
  const context = {
    selectedID: { value: 'task1' }, busy: { value: '' }, error: { value: '' }, detailTab: { value: 'config' },
    canEditTargetNames: { value: false }, namesErrorTask: { value: '' },
    tasks: { value: [{ id: 'task1', state: 'paused' }] }, recoveryNeedsResync, stopBlocksStart, stopBlockLabel,
    props: { section: 'tasks', routePath: '/sync/tasks/task1/error?from=monitor&range=1h' },
    monitorReturnPath: { value: '' }, historyRange: { value: '1h' }, URLSearchParams, URL, Error,
    initializedCreatePath: '', createRouteGeneration: 0, window: { location: { origin: 'http://localhost' } },
    openDetail: (id, tab) => { context.emit('navigate', context.taskDetailPath(id, tab)); },
    selectTab: async tab => {
      context.detailTab.value = tab;
      context.emit('navigate', context.taskDetailPath(context.selectedID.value, tab));
    },
    openResyncDialog: async task => { calls.push(['resync', task.id]); },
    syncAPI: async (url, method = 'GET') => {
      calls.push([method, url]);
      if (method === 'POST' && failure) throw new Error('预检超时');
      return { state: 'running', pid: 123 };
    },
    loadTaskPreflight: async id => { calls.push(['report', id]); return { status: preflightStatus, checks: [{ ok: false }] }; },
    loadTasks: async () => {}, loadDetail: async () => {}, signal: () => {}, emit: () => {}, nextTick,
    fail: e => { context.error.value = e.message; },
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

test('pause and stop open the progress tab to follow checkpoint verification', async () => {
  for (const action of ['pause', 'stop']) {
    const { context, calls } = harness();
    await context.runTask(action);
    assert.deepEqual(calls, [['POST', `/tasks/task1/${action}`]]);
    assert.equal(context.detailTab.value, 'progress');
  }
});

test('neither restart action can bypass missing, invalid or unreadable forced checkpoints', async () => {
  for (const action of ['start', 'resume']) {
    for (const reason of ['read_failed', 'missing', 'invalid', 'incomplete']) {
      const { context, calls } = harness();
      context.tasks.value[0].stop_result = { method:'forced', checkpoint_status:'pending', reason };
      await context.runTask(action);
      assert.deepEqual(calls, []);
      assert.equal(context.detailTab.value, 'progress');
      assert.equal(context.error.value, stopBlockLabel(reason));
    }
  }
});

test('a failed task with an unverified exit allows Stop before checkpoint verification', async () => {
  const { context, calls } = harness();
  const selectedTask = { id:'task1', state:'failed', stop_result:{method:'abnormal', checkpoint_status:'pending', reason:'exit_unverified'} };
  context.tasks.value = [selectedTask];
  const disabled = source.match(/:disabled="([^"]+)" @click="runTask\('stop'\)">停止/)[1];
  assert.equal(vm.runInNewContext(disabled, { canManageSelectedTask:true, busy:'', selectedTask, stopBlocksStart }), false);
  await context.runTask('resume');
  assert.match(context.error.value, /点击“停止”/);
  await context.runTask('stop');
  assert.deepEqual(calls, [['POST','/tasks/task1/stop']]);
  assert.equal(context.detailTab.value, 'progress');
});

test('a checkpoint lost after confirmation opens the verification panel instead of stale preflight or logs', async () => {
  for (const action of ['start', 'resume']) {
    const { context, calls } = harness(true);
    context.tasks.value[0].stop_result = { method:'forced', checkpoint_status:'confirmed' };
    context.loadTasks = async () => {
      context.tasks.value[0].stop_result = { method:'forced', checkpoint_status:'pending', reason:'invalid' };
    };
    await context.runTask(action);
    assert.deepEqual(calls, [['POST', `/tasks/task1/${action}`]]);
    assert.equal(context.detailTab.value, 'progress');
    assert.equal(context.busy.value, '');
  }
});

test('a failed start opens the existing preflight and reports the operation error', async () => {
  const { context, calls } = harness(true);
  const paths = [];
  context.emit = (_event, path) => { paths.push(path); };
  await context.runTask('start');
  assert.deepEqual(calls, [['POST', '/tasks/task1/start'], ['report', 'task1']]);
  assert.equal(context.detailTab.value, 'preflight');
  assert.equal(context.error.value, '预检超时');
  context.openTaskListDetail('task1', 'logs');
  context.props.section = 'monitor';
  assert.equal(context.taskDetailPath('task1', 'logs'), '/sync/tasks/task1/logs?from=monitor&range=1h');
  context.props.section = 'compare';
  assert.equal(context.taskDetailPath('task1', 'logs'), '/sync/compare/task1/logs');
  assert.deepEqual(paths, ['/sync/tasks/task1/preflight', '/sync/tasks/task1/logs']);
});

test('only editable target mapping errors offer a name repair shortcut', async () => {
  for (const [editable, message, expected] of [
    [true, 'PostgreSQL 目标表：目标库缺少可见的预建普通表', 'task1'],
    [false, 'PostgreSQL 目标表：目标库缺少可见的预建普通表', ''],
    [true, '预检超时', ''],
  ]) {
    const { context } = harness(true);
    context.canEditTargetNames.value = editable;
    context.syncAPI = async () => { throw new Error(message); };
    await context.runTask('resume');
    assert.equal(context.namesErrorTask.value, expected);
  }
});

test('a failed resume with a passing preflight opens its runtime log', async () => {
  const { context } = harness(true, 'passed');
  await context.runTask('resume');
  assert.equal(context.detailTab.value, 'logs');
  assert.equal(context.error.value, '预检超时');
});

test('legacy task error links are replaced by log links without losing monitor context', async () => {
  const { context } = harness();
  const destinations = [];
  context.emit = (event, path, replace) => { destinations.push([event, path, replace]); };
  await context.applyPanelRoute();
  assert.deepEqual(destinations, [['navigate', '/sync/tasks/task1/logs?from=monitor&range=1h', true]]);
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

test('an Oracle to SQL Server task can save and apply its own target DDL', async () => {
  const { context, calls } = harness();
  const ddl = 'CREATE TABLE [archive].[orders] ([label] nvarchar(40) COLLATE Latin1_General_100_CI_AS_SC)';
  const task = { id: 'task1', engine: 'oracle', target_engine: 'mssql', state: 'stopped' };
  context.selectedTask = { value: task };
  context.tasks.value = [task];
  context.targetTableForm = { mode: 'managed', ddl };
  context.taskPreflight = { value: {} };
  context.syncAPI = async (url, method, payload) => {
    calls.push([method, url, payload?.mode, payload?.ddl]);
    return { ...task, target_table_mode: 'managed', target_table_ddl: ddl };
  };
  await context.saveTargetTableConfig(true);
  assert.deepEqual(calls, [
    ['POST', '/tasks/task1/target-tables', 'managed', ddl],
    ['POST', '/tasks/task1/prepare-target-tables', undefined, undefined],
  ]);
  assert.equal(context.error.value, '');
  assert.equal(context.taskPreflight.value, null);
  const messages = [];
  context.signal = message => messages.push(message);
  await context.saveTargetTableConfig();
  assert.deepEqual(messages, ['已保存建表 SQL，任务首次启动或重新全量时执行']);
  const createTargetSetup = source.match(/<section class="sync-target-table-setup">([\s\S]*?)<\/section>/)?.[1];
  assert.match(createTargetSetup, /<label :class="\{ active: form\.targetTableMode === 'managed' \}">/);
});

test('default loss requires explicit acceptance for the selected task', async () => {
  const { context } = harness();
  const task = { id: 'pg1', engine: 'postgres', target_table_mode: 'auto', state: 'stopped' };
  context.selectedTask = { value: task };
  context.tasks.value = [task];
  context.targetTableForm = {};
  context.signal = () => {};
  const saved = [];
  context.syncAPI = async (_url, _method, payload) => {
    saved.push(payload.allow_default_loss);
    return { ...task, allow_default_loss: payload.allow_default_loss };
  };
  context.loadTargetTableForm(task);
  await context.saveTargetTableConfig();
  context.targetTableForm.allowDefaultLoss = true;
  await context.saveTargetTableConfig();
  assert.equal(context.targetTableForm.allowDefaultLoss, true);
  context.targetTableForm.ddl = 'CREATE TABLE dst.t (id BIGINT)';
  await context.saveTargetTableConfig();
  assert.deepEqual(saved, [false, true, false]);
  context.targetTableForm.ddl = '';
  context.targetTableForm.allowDefaultLoss = true;
  const pending = context.saveTargetTableConfig();
  context.selectedTask.value = { ...task, id: 'other', engine: 'mssql', target_engine: 'oracle' };
  context.loadTargetTableForm(context.selectedTask.value);
  await pending;
  assert.equal(context.targetTableForm.allowDefaultLoss, false);
});

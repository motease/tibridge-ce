// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import ts from 'typescript';

const source = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
const script = source.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1];
const ast = ts.createSourceFile('SyncPanel.ts', script, ts.ScriptTarget.Latest, true);
const names = ['displayedObjects', 'readTaskDetail', 'openDetail', 'loadStatistics', 'loadMetrics'];
const functions = ast.statements.filter(node => ts.isFunctionDeclaration(node) && names.includes(node.name?.text));
const javascript = ts.transpileModule(functions.map(node => node.getText(ast)).join('\n'), {
  compilerOptions: { target: ts.ScriptTarget.ES2022 },
}).outputText;
const metricDeclaration = ast.statements.find(node => ts.isVariableStatement(node) && node.declarationList.declarations.some(d => d.name.getText(ast) === 'metricsTask'));

const object = { source: 'tenant.orders', kind: 'view', target_schema: 'archive', target_table: 'tenant_orders' };
const task = { id: 'sync_tenant_orders', objects: [object] };
const response = () => ({
  task_id: task.id, full_synced_rows: 149256, incremental_synced_rows: 0,
  source_rows: null, target_rows: 149256, status: 'cancelled',
  objects: [{ source: object.source, kind: object.kind, target: 'archive.tenant_orders' }],
});

function deferred() {
  let resolve, reject;
  const promise = new Promise((a, b) => { resolve = a; reject = b; });
  return { promise, resolve, reject };
}

function harness(syncAPI) {
  const context = {
    syncAPI, selectedID: { value: task.id }, selectedTask: { value: task },
    tasks: { value: [task] }, statistics: { value: null }, statisticsError: { value: '' },
    mode: { value: 'detail' }, detailTab: { value: 'progress' }, taskPreflight: { value: null },
    metrics: { value: null },
    computed: getter => ({ get value() { return getter(); } }),
    taskDetailPath: (id, tab) => `${id}/${tab}`, emit() {},
    fail(e) { context.failure = e.message; },
  };
  vm.createContext(context);
  vm.runInContext('const taskDetailScope = computed(() => mode.value === "detail" ? selectedID.value : ""); let detailTaskVersion = 0; let statisticsRequestID = 0; let metricsRequestID = 0; let exactStatisticsTask = "";\n' + metricDeclaration.getText(ast) + '\n' + javascript, context);
  return context;
}

test('existing counts remain visible when only the source exact count was cancelled', async () => {
  const c = harness(async () => response());
  await c.loadStatistics();
  assert.equal(c.statistics.value.full_synced_rows, 149256);
  assert.equal(c.statistics.value.incremental_synced_rows, 0);
  assert.equal(c.statistics.value.source_rows, null);
  assert.equal(c.statisticsError.value, '');
});

test('mismatched task or mapping shows an error instead of silent empty cards', async () => {
  for (const alter of [
    r => { r.task_id = 'sync_[redacted]_orders'; },
    r => { r.objects[0].target = 'another.orders'; },
    r => { r.objects[0].source = '[redacted].orders'; },
  ]) {
    const data = response(); alter(data);
    const c = harness(async () => data);
    await c.loadStatistics();
    assert.equal(c.statistics.value, null);
    assert.match(c.statisticsError.value, /不一致/);
  }
});

test('late statistics success and failure cannot overwrite a newly selected task', async () => {
  for (const failure of [false, true]) {
    const pending = deferred();
    const c = harness(() => pending.promise);
    const done = c.loadStatistics();
    c.selectedID.value = 'other';
    c.statistics.value = { task_id: 'other', full_synced_rows: 8 };
    c.statisticsError.value = 'other error';
    if (failure) pending.reject(new Error('old error'));
    else pending.resolve(response());
    await done;
    assert.equal(c.statistics.value.task_id, 'other');
    assert.equal(c.statisticsError.value, 'other error');
  }
});

test('the latest statistics request wins on the same task', async () => {
  const pending = deferred();
  let count = 0;
  const c = harness(() => ++count === 1 ? pending.promise : Promise.resolve({ ...response(), full_synced_rows: 150000 }));
  const old = c.loadStatistics();
  await c.loadStatistics();
  pending.resolve(response()); await old;
  assert.equal(c.statistics.value.full_synced_rows, 150000);
});

test('exact statistics block duplicate refreshes and release the guard after success or failure', async () => {
  for (const failure of [false, true]) {
    const pending = deferred(), paths = [];
    const c = harness(path => { paths.push(path); return paths.length === 1 ? pending.promise : Promise.resolve(response()); });
    const exact = c.loadStatistics(true);
    await c.loadStatistics();
    await c.loadStatistics(true);
    assert.deepEqual(paths, [`/tasks/${task.id}/statistics?refresh=exact`]);
    if (failure) pending.reject(new Error('count failed'));
    else pending.resolve({ ...response(), full_synced_rows: 150000 });
    await exact;
    if (failure) assert.match(c.statisticsError.value, /count failed/);
    else assert.equal(c.statistics.value.full_synced_rows, 150000);
    await c.loadStatistics();
    assert.deepEqual(paths, [`/tasks/${task.id}/statistics?refresh=exact`, `/tasks/${task.id}/statistics`]);
    assert.equal(c.statistics.value.full_synced_rows, 149256);
    assert.equal(c.statisticsError.value, '');
  }
});

test('a redacted detail ID cannot replace a valid list entry or trigger a bad metrics URL', async () => {
  const paths = [];
  const c = harness(async path => { paths.push(path); return { ...task, id: 'sync_[redacted]_orders' }; });
  await c.openDetail(task.id, 'progress');
  assert.equal(c.tasks.value[0].id, task.id);
  assert.match(c.failure, /标识.*不一致/);
  assert.deepEqual(paths, [`/tasks/${task.id}`]);
});

test('a late detail response cannot overwrite another selected task', async () => {
  const pending = deferred();
  const c = harness(() => pending.promise);
  const done = c.openDetail(task.id, 'progress');
  c.selectedID.value = 'other';
  pending.resolve({ ...task, name: 'late detail' }); await done;
  assert.equal(c.tasks.value[0].name, undefined);
});

test('monitor metrics load only after selecting a task that exists in the list', async () => {
  const paths = [];
  const c = harness(async path => { paths.push(path); return {}; });
  c.selectedTask.value = undefined;
  await c.loadMetrics();
  assert.deepEqual(paths, []);
  c.mode.value = 'monitor';
  await c.loadMetrics();
  assert.deepEqual(paths, []);
  c.selectedID.value = '';
  await c.loadMetrics();
  assert.deepEqual(paths, []);
  c.selectedID.value = task.id;
  c.selectedTask.value = task;
  await c.loadMetrics();
  assert.deepEqual(paths, [`/tasks/${task.id}/metrics`]);
});

test('a task with added tables accepts all mappings and rejects an incomplete sample', async () => {
  const data = response();
  const c = harness(async () => data);
  const added = { source: 'tenant.customers', kind: 'table', target_schema: 'archive', target_table: 'customers' };
  c.selectedTask.value = { ...task, added_tables: [{ object: added }] };
  await c.loadStatistics();
  assert.equal(c.statistics.value, null);
  data.objects.push({ source: added.source, kind: added.kind, target: 'archive.customers' });
  await c.loadStatistics();
  assert.equal(c.statistics.value.objects.length, 2);
  assert.equal(c.statisticsError.value, '');
});

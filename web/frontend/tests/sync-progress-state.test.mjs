// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/progress-state.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { activePipelineIncident, pipelineStatusLabel, currentProgressLabel, recentActivityLabel, telemetryFreshness, reportedSyncRate, workflowTableWrites, workflowTelemetrySince, workflowWorkerCutoff,
  nativeCount, nativeBytes, nativeFrontierLabel, nativeWriteRate, hasNativeBreakdown } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('TiCDC distinguishes missing, partial, zero and observed counters', () => {
  assert.equal(nativeCount(null), '—');
  assert.equal(nativeCount(-1), '—');
  assert.equal(nativeCount(0), '0');
  assert.equal(nativeCount(3, true), '≥ 3');
  assert.equal(nativeBytes(undefined), '—');
  assert.equal(nativeBytes(0), '0 B');
  assert.equal(nativeBytes(1048576, true), '≥ 1 MiB');
  assert.equal(hasNativeBreakdown({ rows: 1 }), false);
  assert.equal(hasNativeBreakdown({ rows: 0, inserted_rows: 0, updated_rows: 0, deleted_rows: 0 }), true);
});

test('the progress table renders each native DML count, retains missing values and keeps snapshot columns for other tasks', async () => {
  const { createSSRApp } = await import('vue');
  const { renderToString } = await import('vue/server-renderer');
  const panel = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
  const template = panel.match(/class="sync-volume-table">(<table>[\s\S]*?<\/table>)/)[1];
  const row = { source: 'db.orders', target: 'public.orders', source_rows: 8, target_rows: 8, difference_rows: 0,
    full_synced_rows: 7, incremental_synced_rows: 6, sync: { tone: 'ok', label: '同步中', warnings: [] } };
  const render = (native, sample, detailNativeWrites) => renderToString(createSSRApp({
    template, setup: () => ({
      selectedTask: { incremental: native }, isNativeCDC: native, snapshotReadRows: undefined, detailNativeWrites,
      pagedStatisticsObjects: [{ ...row, native_writes: sample }], nativeCount, rowCount: String, writeCountLabel: String,
      objectIncrementalRows: item => item.incremental_synced_rows, snapshotCompletionLabel: () => '',
      canRetryTable: () => false, addedBySource: new Map(),
    }),
  }));
  const sample = { inserted_rows: 3, updated_rows: 2, deleted_rows: 1, rows: 6 };
  const html = await render(true, sample);
  assert.match(html, /<th>新增<\/th><th>更新<\/th><th>删除<\/th>/);
  assert.match(html, /<td>3<\/td><td>2<\/td><td>1<\/td><td>6<\/td>/);
  assert.doesNotMatch(html, /全量累计写入|全量快照读取/);
  assert.match(await render(true, sample, { table_partial: true }), /<td>≥ 3<\/td>.*<td>≥ 6<\/td>/);
  assert.match(await render(true, undefined), /(<td>—<\/td>){4}/);
  const external = await render(false, sample);
  assert.doesNotMatch(external, /<th>新增<\/th>/);
  assert.match(external, /全量累计写入.*<td>7<\/td><td>6<\/td>/s);
});

test('TiCDC rate samples require live workers, a current sample and an active task', () => {
  const at = '2026-12-30T08:00:00Z';
  const now = Date.parse(at);
  const writes = { rows: 23, bytes: 4242, rows_per_second: 0, bytes_per_second: 24, sampled_at: at };
  const t = { engine: 'tidb', state: 'running', collected_at: at, native_writes: writes, phases: {}, processes: { table: { up: true } } };
  assert.equal(reportedSyncRate(t, now), 0);
  assert.equal(nativeWriteRate(t, now, 'bytes_per_second'), 24);
  assert.equal(reportedSyncRate({ ...t, native_writes: { ...writes, rows_per_second: 0.25, table_partial: true } }, now), 0.25);
  assert.equal(reportedSyncRate(t, now + 31000), undefined);
  for (const patch of [
    { state: 'paused' }, { state: 'stopped' }, { processes: { table: { up: false } } },
    { pipeline_health: { table: { status: 'blocked' } } },
    { native_writes: { ...writes, sampled_at: '2026-12-30T07:59:29Z' } },
    { native_writes: { ...writes, stale: true } }, { native_writes: { rows: 0 } },
  ]) {
    assert.equal(reportedSyncRate({ ...t, ...patch }, now), undefined);
    assert.equal(nativeWriteRate({ ...t, ...patch }, now, 'bytes_per_second'), undefined);
  }
});

test('a cached TiCDC frontier cannot claim catch-up after pause or loss of telemetry', () => {
  const point = { caught_up: true, state: 'normal', observed_at: '2026-12-30T08:00:00Z' };
  const now = Date.parse(point.observed_at);
  assert.equal(nativeFrontierLabel(point, 'running', now), '已追平采集位点');
  assert.equal(nativeFrontierLabel({ ...point, caught_up: false }, 'running', now), '追赶中');
  assert.equal(nativeFrontierLabel(point, 'paused', now), '已暂停');
  assert.equal(nativeFrontierLabel(point, 'stopped', now), '已停止');
  assert.equal(nativeFrontierLabel(point, 'running', now + 31000), '等待更新');
  assert.equal(nativeFrontierLabel({ ...point, state: 'error' }, 'running', now), '等待更新');
});
const drained = { phase: 'writing', written_snapshot_rows: 10012, written_change_rows: 0, inflight_txns: 0, incremental_ready: true, capture_started_at: '2026-10-07T14:12:16Z', recorded_at: '2026-10-07T14:12:19Z' };

test('snapshot tail window is historical activity after capture starts and writes drain', () => {
  assert.equal(currentProgressLabel(drained, 5), '增量监听');
  assert.equal(currentProgressLabel(drained, 600), '增量监听');
  assert.equal(recentActivityLabel(drained), '全量持久写入');
});

test('an earlier empty write report cannot prove streaming is waiting', () => {
  assert.equal(currentProgressLabel({ ...drained, recorded_at: '2026-10-07T14:12:10Z' }, 20), '增量采集已启动，等待写入状态确认');
  assert.equal(currentProgressLabel({ ...drained, incremental_ready: false }, 600), '运行中，等待状态确认');
  assert.equal(currentProgressLabel({ ...drained, inflight_txns: undefined }, 600), '增量采集已启动，等待写入状态确认');
});

test('slow snapshots, pending writes, and held views are not mistaken for idle', () => {
  assert.equal(currentProgressLabel({ phase: 'snapshot', snapshot_complete: false }, 600), '全量复制，等待进度更新');
  assert.equal(currentProgressLabel({ ...drained, inflight_txns: 2 }, 5), '目标持久写入');
  assert.equal(currentProgressLabel({ ...drained, inflight_txns: 2 }, 600), '等待在途写入状态确认');
  assert.equal(currentProgressLabel({ ...drained, held_views: 3 }, 5), '视图变更积压');
  assert.equal(currentProgressLabel({ ...drained, held_views: 3 }, 600), '等待视图积压状态确认');
});

test('explicit stop takes precedence over old streaming counters', () => {
  assert.equal(currentProgressLabel({ ...drained, capture_stopped: true }, 5), '采集已停止，等待进程状态确认');
  assert.equal(recentActivityLabel({ phase: 'writing', written_snapshot_rows: 10, written_change_rows: 2 }), '全量与增量持久写入');
  assert.equal(recentActivityLabel({ phase: 'writing' }), '持久写入（全量/增量不可确定）');
});


test('pipeline incidents override liveness and old phases, but not deliberate pause', () => {
  const incident = { status: 'blocked', retry_count: 6, duration_seconds: 600, last_error: 'SchemaDrift SCN 962049' };
  const live = { state: 'running', pipeline_health: { table: { status: 'healthy' }, view: incident } };
  assert.equal(pipelineStatusLabel(live), '采集受阻');
  assert.equal(activePipelineIncident(live), incident);
  assert.equal(pipelineStatusLabel({ ...live, state: 'paused' }), undefined);
  assert.equal(pipelineStatusLabel({ state: 'running', pipeline_health: { view: { status: 'recovering' } } }), '恢复中');
  assert.equal(pipelineStatusLabel({ state: 'running', pipeline_health: { view: { status: 'healthy' } } }), undefined);
  assert.equal(pipelineStatusLabel({ state: 'running' }), undefined);
});

test('parallel snapshot label counts finished objects', () => {
  assert.equal(currentProgressLabel({ phase: 'snapshot', objects_done: 4, objects: 6 }, 5), '全量复制 · 对象 4/6');
  assert.equal(currentProgressLabel({ phase: 'snapshot' }, 5), '全量复制');
});

test('Oracle snapshot preparation remains the task phase after LogMiner starts', () => {
  const phase = { phase: 'snapshot_preparing' };
  assert.equal(currentProgressLabel(phase, 5), '全量准备中');
  assert.equal(currentProgressLabel({ ...phase, incremental_ready: true, inflight_txns: 0 }, 60), '全量准备中 · 日志采集已启动');
  assert.equal(recentActivityLabel(phase), '全量准备');
});

test('a snapshot of unknown rows shows its objects, not a percent', () => {
  const label = currentProgressLabel({ phase: 'snapshot', objects: 2, objects_done: 1, objects_reading: 1, percent_unknown: true }, 5);
  assert.equal(label, '全量复制 · 对象 1/2 · 正在读取 1 · 行进度未知');
  assert.equal(currentProgressLabel({ phase: 'snapshot', objects: 2, objects_done: 1 }, 5), '全量复制 · 对象 1/2');
});

test('reported throughput preserves measured zero and does not invent a value for absent or stale writes', () => {
  const now = Date.parse('2026-11-18T09:00:30Z');
  const collected_at = '2026-11-18T09:00:25Z';
  assert.equal(telemetryFreshness(undefined, now), 'missing');
  assert.equal(telemetryFreshness(collected_at, now), 'recent');
  assert.equal(telemetryFreshness(collected_at, now + 30000), 'stale');
  const sample = { engine: 'mysql', state: 'running', collected_at, processes: { table: { up: true } }, phases: {} };
  const write = { phase: 'writing', recorded_at: collected_at, written_rows_per_second: 12 };
  assert.equal(reportedSyncRate(sample, now), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: { phase: 'incremental', recorded_at: collected_at } } }, now), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: { phase: 'writing', window_seconds: 5, recorded_at: collected_at } } }, now), 0);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: { phase: 'snapshot', window_rows_per_second: 0, recorded_at: collected_at } } }, now), 0);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: write } }, now), 12);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: write } }, now + 30000), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: { ...write, recorded_at: undefined } }, progress_age_seconds: { table: 28 } }, now), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: write }, processes: { table: { up: false } } }, now), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: write }, pipeline_health: { table: { status: 'blocked' } } }, now), undefined);
  assert.equal(reportedSyncRate({ ...sample, phases: { table: write }, engine: 'tidb' }, now), undefined);
});

test('polling failure retains the last observation and out-of-order replies cannot replace it', async () => {
  const panel = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
  const script = panel.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1];
  const ast = ts.createSourceFile('SyncPanel.ts', script, ts.ScriptTarget.Latest, true);
  const loader = ast.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === 'loadTaskTelemetry');
  const requests = [];
  const last = { task_id: 'orders', collected_at: '2026-11-18T09:00:25Z' };
  const context = { telemetryRequestID: 0, telemetryClock: { value: 0 }, telemetryLoading: { value: false },
    telemetryRefreshFailed: { value: false }, taskTelemetry: { value: [last] },
    syncAPI: () => new Promise((resolve, reject) => requests.push({ resolve, reject })),
  };
  vm.createContext(context);
  vm.runInContext(ts.transpileModule(loader.getText(ast), { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText, context);
  const first = context.loadTaskTelemetry();
  const latest = context.loadTaskTelemetry();
  requests[1].reject(new Error('temporary failure'));
  await latest;
  assert.equal(context.telemetryRefreshFailed.value, true);
  assert.equal(context.telemetryLoading.value, false);
  assert.strictEqual(context.taskTelemetry.value[0], last);
  requests[0].resolve([{ ...last, collected_at: '2026-11-18T09:00:15Z' }]);
  await first;
  assert.equal(context.telemetryRefreshFailed.value, true);
  assert.strictEqual(context.taskTelemetry.value[0], last);
  const recovery = context.loadTaskTelemetry();
  const fresh = { ...last, collected_at: '2026-11-18T09:01:00Z' };
  requests[2].resolve([fresh]);
  await recovery;
  assert.equal(context.telemetryRefreshFailed.value, false);
  assert.strictEqual(context.taskTelemetry.value[0], fresh);
});


test('a fresh canvas response cannot attach old log phases or a resumed baseline to this worker', () => {
  const run = '2026-11-18T04:00:00.604Z';
  const resumed = '2026-11-18T04:02:10Z';
  assert.equal(workflowWorkerCutoff(run, '2026-11-18T04:00:00Z'), Date.parse(run));
  assert.equal(workflowWorkerCutoff(run, '2026-11-18T03:59:59Z'), undefined);
  assert.equal(workflowWorkerCutoff(run), undefined);
  const cutoff = workflowWorkerCutoff(run, resumed);
  assert.equal(cutoff, Date.parse(resumed));
  const previous = '2026-11-18T04:02:09.990Z';
  const live = '2026-11-18T04:02:11Z';
  const sample = {engine: 'mysql', state: 'running', collected_at: live, processes: {table:{up:true}},
    phases: {table:{phase:'snapshot', objects:9, objects_done:8, recorded_at:previous, window_rows_per_second:80},
      view:{phase:'writing', incremental_ready:true, inflight_txns:0, capture_started_at:resumed, recorded_at:live, written_rows_per_second:0},
      missing:{phase:'snapshot', window_rows_per_second:100}},
    progress_age_seconds: {table:1, missing:0},
    pipeline_health: {table:{status:'blocked', since:previous, last_failure_at:previous}},
    snapshot_watch: {table:{state:'preparing', recorded_at:previous}, view:{state:'copying',recorded_at:live}},
    object_status:{enabled:true, updated_at:previous},
    checkpoints:[{updated_at:previous, sync_lag_seconds:95}, {updated_at:live, sync_lag_seconds:0}]};
  const filtered = workflowTelemetrySince(sample, cutoff);
  assert.deepEqual(Object.keys(filtered.phases), ['view']);
  assert.deepEqual(Object.keys(filtered.snapshot_watch), ['view']);
  assert.equal(activePipelineIncident(filtered), undefined);
  assert.equal(filtered.object_status, undefined);
  assert.deepEqual(filtered.checkpoints, [{updated_at:live, sync_lag_seconds:0}]);
  assert.equal(currentProgressLabel(filtered.phases.view, 0), '增量监听');
  assert.equal(reportedSyncRate(filtered, Date.parse(live)), 0);
  assert.deepEqual(workflowTelemetrySince({...sample, checkpoints:null}, cutoff).checkpoints, []);
  assert.ok(sample.phases.table, 'the task-detail sample still retains history');
  assert.equal(workflowTelemetrySince({...sample, state:'paused'}, cutoff), undefined);
  assert.equal(workflowTelemetrySince({...sample, collected_at:previous}, cutoff), undefined);
});

test('canvas reports cumulative table writes, preserves measured zero and omits unknown totals', () => {
  const table = { phase: 'writing', written_snapshot_rows: 1, written_change_rows: 1,
    total_snapshot_rows_written: 2, total_change_rows_written: 9 };
  const view = { ...table, total_snapshot_rows_written: 70, total_change_rows_written: 80 };
  assert.deepEqual(workflowTableWrites({ table, view }), { snapshot: 2, changes: 9 });
  assert.deepEqual(workflowTableWrites({ table: { phase: 'writing', total_change_rows_written: 0 } }), { snapshot: undefined, changes: 0 });
  assert.equal(workflowTableWrites({ table: { phase: 'writing', written_change_rows: 1 }, view }), undefined);
  assert.equal(workflowTableWrites({ view }), undefined);
});

test('SQL Server CDC readiness remains visible while the process is alive', () => {
  const waiting = { source_cdc: true, status: 'waiting', capture_instance: 'capture_test', retry_count: 0, duration_seconds: 35 };
  const sample = { state: 'starting', pipeline_health: { table: waiting } };
  assert.equal(activePipelineIncident(sample), waiting);
  assert.equal(pipelineStatusLabel(sample), '等待源端 CDC 就绪');
  assert.equal(pipelineStatusLabel({ ...sample, pipeline_health: { table: { ...waiting, status: 'blocked', last_error: 'error 217' } } }), '源端 CDC 作业报错');
  assert.equal(pipelineStatusLabel({ ...sample, state: 'stopped' }), undefined);
});

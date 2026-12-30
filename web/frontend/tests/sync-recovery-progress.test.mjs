// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
const source = await readFile(new URL('../src/sync/recovery-progress.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { recoveryProgress, recoveryNeedsResync } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);
const now = Date.parse('2026-11-04T09:30:00Z');

test('queued restart never claims an active attempt or invented percentage', () => {
  const result = recoveryProgress({ state: 'failed', auto_resume: true, next_restart_at: '2026-11-04T09:30:20Z' }, undefined, undefined, now);
  assert.equal(result.title, '等待自动重试');
  assert.match(result.estimate, /20 秒/);
  assert.equal(result.progress, undefined);
  assert.equal(recoveryProgress({ state: 'failed', auto_resume: true }, undefined, undefined, now).title, '等待恢复调度');
  assert.equal(recoveryProgress({ state: 'interrupted', auto_resume: true, last_started_at: '2026-11-04T08:00:00Z', last_restart_at: '2026-11-04T08:00:00Z' }, undefined, undefined, now).since, undefined);
});

test('failed target preparation stops the activity and keeps the actionable reason', () => {
  const task = { state: 'failed', resync_pending: true, error: '目标连接失败', resync_progress: { stage: 'targets', detail: '正在清理目标表', completed: 1, total: 2 } };
  const failed = recoveryProgress(task);
  assert.equal(failed.active, false);
  assert.equal(failed.detail, '目标连接失败');
  assert.equal(failed.progress, undefined);
  const active = recoveryProgress({ ...task, state: 'resetting' });
  assert.equal(active.progress, 50);
  assert.equal(recoveryNeedsResync(task), true);
  assert.equal(recoveryNeedsResync({ state: 'running', error: '读取时间规则已调整' }), false);
});

test('internal retry remains visible with a live process and historical snapshots are ignored', () => {
  const task = { state: 'running', last_started_at: '2026-11-04T09:25:00Z' };
  const metrics = { processes: { view: { up: true } }, pipeline_health: { view: { status: 'recovering', retry_count: 2, last_error: 'bad connection' } } };
  assert.match(recoveryProgress(task, metrics).detail, /2 次.*bad connection/);
  assert.equal(recoveryProgress(task, { phases: { view: { phase: 'snapshot', rows_read: 10, recorded_at: '2026-11-04T09:00:00Z' } } }), null);
  const result = recoveryProgress(task, { phases: { view: { phase: 'snapshot', rows_read: 500, total_rows: 1000, rows_per_second: 10, recorded_at: '2026-11-04T09:29:50Z' } } }, undefined, now);
  assert.equal(result.progress, 50);
  assert.match(result.estimate, /约 1 分钟/);
});

test('estimated snapshot totals never signal completion and every progress bar has a measured value', async () => {
  const result = recoveryProgress({ state: 'running' }, { phases: { table: {
    phase: 'snapshot', recorded_at: new Date(now).toISOString(), rows_read: 2400, estimated_rows: 900,
  } } }, undefined, now);
  assert.equal(result.progress, 99);
  assert.match(result.detail, /估算/);
  const component = await readFile(new URL('../src/components/SyncRecoveryProgress.vue', import.meta.url), 'utf8');
  const bars = component.match(/<progress\b[^\n]+/g);
  assert.equal(bars.length, 2);
  assert.ok(bars.every(bar => bar.includes(':value=')));
  assert.match(component, /v-if="status.progress !== undefined"/);
  assert.match(component, /rows\(stages\?\.change_written\)/);
});

test('running structure and snapshot cards place the meter between the count and every detail', async () => {
  const { createServer } = await import('vite');
  const { createSSRApp } = await import('vue');
  const { renderToString } = await import('vue/server-renderer');
  const vite = await createServer({
    root: fileURLToPath(new URL('../', import.meta.url)),
    server: { middlewareMode: true, hmr: false }, optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
  });
  try {
    const { default: component } = await vite.ssrLoadModule('/src/components/SyncRecoveryProgress.vue');
    const html = await renderToString(createSSRApp(component, {
      task: { state: 'running' },
      stages: { objects: 3, prepared: 2, copied: 0, snapshot_written: 0, structure: [
        { operation: 'indexes', checked: 3, total: 3 },
        { operation: 'prepare', checked: 2, total: 3, current: 'db.orders' },
      ] },
    }));
    for (const [kind, value, details] of [['structure', 2, ['读取源索引', '准备目标结构', 'db.orders']], ['snapshot', 0, ['累计写入']]]) {
      const card = html.match(new RegExp('<article class="' + kind + '-stage"[^>]*>([\\s\\S]*?)</article>'))[1];
      const bar = card.match(/<progress\b[^>]*>.*?<\/progress>/s);
      assert.ok(bar && card.indexOf('</strong>') >= 0 && card.indexOf('</strong>') < bar.index, kind);
      assert.match(bar[0], new RegExp('value="' + value + '"'));
      for (const detail of details) assert.ok(card.indexOf(detail) > bar.index + bar[0].length, detail);
    }
  } finally {
    await vite.close();
  }
});

test('incremental-only TiCDC cards show exact TSOs and distinguish partial breakdowns from task totals', async () => {
  const { createServer } = await import('vite');
  const { createSSRApp } = await import('vue');
  const { renderToString } = await import('vue/server-renderer');
  const vite = await createServer({
    root: fileURLToPath(new URL('../', import.meta.url)), server: { middlewareMode: true, hmr: false },
    optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
  });
  try {
    const { default: component } = await vite.ssrLoadModule('/src/components/SyncRecoveryProgress.vue');
    const frontier = { resolved_ts: '471494596904615952', checkpoint_ts: '471494596904615951', caught_up: false,
      observed_at: new Date().toISOString(), state: 'normal', lag_ms: 0 };
    const render = (nativeWrites, state = 'running') => renderToString(createSSRApp(component, {
      task: { state, incremental: { resolved: '471494596904615900' } }, nativeWrites, frontier,
    }));
    const html = await render({ rows: 12, inserted_rows: 2, updated_rows: 0, deleted_rows: 1, table_partial: true });
    assert.match(html, /已跳过全量复制/);
    assert.match(html, />12 行<.*新增 ≥ 2 · 更新 ≥ 0 · 删除 ≥ 1/s);
    assert.match(html, /追赶中.*471494596904615952.*471494596904615951/s);
    assert.doesNotMatch(html, /待采样|已追平采集位点/);
    const paused = await render({ rows: 9, partial: true }, 'paused');
    assert.match(paused, /≥ 9 行/);
    assert.doesNotMatch(paused, /新增|删除|追赶中|已追平采集位点/);
  } finally {
    await vite.close();
  }
});

test('structure failures retain every reason without an active progress or retry countdown', () => {
  const report = '结构同步失败（2 项）\ndb.a：missing key\ndb.b：missing column';
  const result = recoveryProgress({ state: 'failed', auto_resume: true, error: report, next_restart_at: '2026-11-04T09:30:20Z' }, undefined, undefined, now);
  assert.equal(result.active, false);
  assert.equal(result.title, '结构同步失败（2 项）');
  assert.equal(result.detail, 'db.a：missing key\ndb.b：missing column');
  assert.equal(result.progress, undefined);
  const snapshot = recoveryProgress({ state: 'running' }, { phases: { table: { phase: 'snapshot', recorded_at: new Date(now).toISOString(), table: 'db.large', rows_read: 400 } } }, undefined, now);
  assert.match(snapshot.detail, /db.large.*400 行/);
  assert.equal(snapshot.progress, undefined);
});

test('CDC readiness takes precedence over generic startup and surfaces the Agent error', () => {
  const task = { state: 'starting' };
  const waiting = { status: 'waiting', source_cdc: true, capture_instance: 'capture_test', retry_count: 0 };
  const telemetry = { pipeline_health: { table: waiting } };
  assert.match(recoveryProgress(task, telemetry).detail, /capture_test.*LSN/);
  const blocked = { ...waiting, status: 'blocked', last_error: 'error 217' };
  const failure = recoveryProgress(task, { pipeline_health: { table: blocked } });
  assert.equal(failure.title, '源端 CDC 作业报错');
  assert.equal(failure.detail, 'error 217');
});

test('binlog continuity errors retain positions and direct recovery to the source', () => {
  const task = { state: 'failed', auto_resume: false };
  for (const error of ['Binlog prefix has a gap, overlap or invalid event length', '增量日志 prefix has a gap, overlap or invalid event length', 'Binlog prefix gap or overlap at binlog.000016:4294967280 (event=XIDEvent size=31 log_pos=16)', 'Binlog prefix invalid event length at binlog.000016:4294967280']) {
    const result = recoveryProgress({ ...task, error: 'table: [manual_recovery_required] ' + error + '；请修正任务配置或目标表后手动开启，已停止自动重试' });
    assert.equal(result.active, false);
    assert.equal(result.title, '源库增量日志校验失败');
    assert.doesNotMatch(result.detail, /目标表/);
    assert.match(result.next, /保留断点/);
    if (error.includes(' at ')) assert.match(result.detail, /binlog\.000016:4294967280/);
  }
  assert.equal(recoveryProgress({ ...task, error: 'other failure' }).title, '恢复需要处理');
});

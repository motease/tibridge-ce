// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import { strict as assert } from 'node:assert';
import { fileURLToPath } from 'node:url';
import { createServer } from 'vite';
import { createSSRApp } from 'vue';
import { renderToString } from 'vue/server-renderer';

test('diagnostics preserve exact positions and distinguish zero from missing measurements', async () => {
  const vite = await createServer({
    root: fileURLToPath(new URL('../', import.meta.url)),
    server: { middlewareMode: true, hmr: false, ws: false }, optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
  });
  try {
    const { default: component } = await vite.ssrLoadModule('/src/components/SyncDiagnosticsProgress.vue');
    const { locale } = await vite.ssrLoadModule('/src/i18n/index.ts');
    const render = (task, progress, canManage = true) => renderToString(createSSRApp(component, {
      task: {id:'diagnostics', ...task}, progress, canManage, busy: false, api: () => { throw new Error('unexpected read'); },
    }));
    const task = { engine: 'tidb', state: 'paused', stop_result: {
      operation: 'pause', method: 'forced', checked_at: '2026-12-29T01:55:06Z', checkpoint_status: 'pending', reason: 'missing',
    } };
    const pending = await render(task);
    assert.match(pending, /强制结束进程/);
    assert.match(pending, /断点待确认/);
    assert.match(pending, /尚未发现持久化位点/);
    assert.match(pending, /启动和恢复已禁用/);
    assert.match(pending, /可信备份/);
    assert.match(pending, /<button[^>]*>重新核实断点/);
    assert.doesNotMatch(await render(task, undefined, false), /重新核实断点/);
    assert.doesNotMatch(pending, /已回读持久化断点/);
    const readFailure = await render({ ...task, stop_result: { ...task.stop_result, reason:'read_failed' } });
    assert.match(readFailure, /启动和恢复已禁用/);
    assert.match(readFailure, /<button[^>]*>重新核实断点/);
    assert.doesNotMatch(readFailure, /已回读持久化断点/);
    const invalid = { ...task, state: 'stopped', stop_result: { ...task.stop_result, operation: 'stop', reason: 'invalid',
      expected_points: [{ position: 'binlog.000001:1111' }], points: [{ position: 'binlog.000001:2222' }] } };
    const rejected = await render(invalid);
    assert.match(rejected, /停止结果/);
    assert.match(rejected, /断点格式无效或与上次确认的位点不符/);
    assert.match(rejected, /请勿猜测位点/);
    assert.match(rejected, /<button[^>]*>重新核实断点/);
    assert.doesNotMatch(rejected, /binlog|已回读持久化断点/);
    assert.doesNotMatch(await render(invalid, undefined, false), /<button/);
    const unverified = { ...task, state:'failed', stop_result: { ...task.stop_result, method:'abnormal', reason:'exit_unverified' } };
    for (const failed of [unverified, { ...task, state:'failed' }]) {
      const message = await render(failed);
      assert.match(message, /先点击“停止”复查本地工作进程/);
      assert.doesNotMatch(message, /<button|进程异常退出|已回读持久化断点/);
    }
    const stopped = await render({ ...unverified, state:'stopped' });
    assert.match(stopped, /<button[^>]*>重新核实断点/);
    assert.doesNotMatch(stopped, /点击“停止”/);
    task.stop_result = { ...task.stop_result, checkpoint_status: 'confirmed', reason: undefined,
      points: [{ position: 'tso:471468422756564999', updated_at: '2026-12-29T01:55:05Z' }] };
    const confirmed = await render(task);
    assert.match(confirmed, /tso:471468422756564999/);
    assert.match(confirmed, /已回读持久化断点/);
    assert.doesNotMatch(confirmed, /重新核实断点/);
    assert.match(confirmed, /目标端已提交但尚未被该断点覆盖的事务可能重放。请核对业务数据/);
    for (const other of [
      { ...task, engine: 'mysql' }, { ...task, state: 'running' },
      { ...task, stop_result: { ...task.stop_result, method: 'graceful' } },
      { ...task, stop_result: { ...task.stop_result, checkpoint_status: 'pending' } },
      { ...task, stop_result: { ...task.stop_result, points: [{ position: 'snapshot:5' }] } },
    ]) assert.doesNotMatch(await render(other), /可能重放/);
    const progress = { state: 'running', logminer: { activity: 'completed', inflight_txns: 0,
      read_seconds: 14.68, consume_seconds: 24.03, window_end_scn: '105218227', window_start_scn: '105187464' } };
    const live = { engine: 'oracle', state: 'running' };
    const zh = await render(live, progress);
    assert.match(zh, /14\.68 s/);
    assert.match(zh, /24\.03 s/);
    assert.match(zh, /待确认事务<\/dt><dd[^>]*>0/);
    assert.match(zh, /待写入行数<\/dt><dd[^>]*>—/);
    locale.value = 'en';
    assert.match(await render(invalid), /checkpoint format is invalid/);
    assert.match(await render(unverified), /click Stop to check the local workers/);
    assert.match(await render(live, progress), /LogMiner catch-up/);
    assert.match(await render(task), /Durable checkpoint verified/);
    assert.match(await render(task), /may be replayed/);
  } finally {
    await vite.close();
  }
});

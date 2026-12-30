// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { createServer } from 'vite';
import { createSSRApp } from 'vue';
import { renderToString } from 'vue/server-renderer';

const vite = await createServer({
  root: fileURLToPath(new URL('../', import.meta.url)),
  server: { middlewareMode: true, hmr: false, ws: false }, optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
});
test.after(() => vite.close());
const { startRequest, positionExamples, reverseMappings } = await vite.ssrLoadModule('/src/sync/incremental.ts');
const render = async (name, props) => {
  const { default: component } = await vite.ssrLoadModule('/src/components/' + name + '.vue');
  return renderToString(createSSRApp(component, props));
};

test('five native start points retain exact text and reset stale confirmations', async () => {
  const source = { mode: 'position', time: '2026-12-29T09:53', slot: 'orders_cdc', proof: 'old', baseline_confirmed: true };
  assert.deepEqual(Object.keys(positionExamples).sort(), ['mssql','mysql','oracle','postgres','tidb']);
  for (const [engine, example] of Object.entries(positionExamples)) {
    const position = example.split(' · ')[1];
    const input = { ...source, position };
    const result = startRequest(engine, input);
    assert.equal(result.position, position);
    assert.equal(result.time, undefined);
    assert.equal(result.proof, undefined);
    assert.equal(result.baseline_confirmed, false);
    assert.equal(result.slot, engine === 'postgres' ? source.slot : undefined);
    const html = await render('SyncIncrementalStart', { engine, modelValue: input, resolved: null });
    assert.ok(html.includes(example));
    assert.match(html, /指定时间/);
    assert.match(html, /读取当前位点/);
    assert.equal(html.includes('pgoutput'), engine === 'postgres');
  }
  assert.deepEqual(startRequest('tidb', { ...source, mode: 'time' }),
    { mode: 'time', time: '2026-12-29 09:53:00', zone: 'Asia/Shanghai', baseline_confirmed: false });
  assert.equal(startRequest('postgres', { ...source, mode: 'time', time: '2026-12-29T09:53:12.3' }).time, '2026-12-29 09:53:12.300');
});

test('reverse mappings preserve case and reject transformations or duplicate routes', () => {
  const row = { kind: 'table', source: 'PDB1.APP.ORDERS', target_schema: 'sales', target_table: 'orders' };
  assert.deepEqual(reverseMappings([row]), [{ kind: 'table', source: 'sales.orders', target_schema: 'APP', target_table: 'ORDERS' }]);
  assert.throws(() => reverseMappings([row, row]));
  for (const unsupported of [{ kind: 'view' },{ columns: { ID:'key' } },{ ignore_columns:['a'] },{ key:['a'] },{ exchange_type:{} }])
    assert.throws(() => reverseMappings([{ ...row, ...unsupported }]));
});

test('reverse setup requires a stopped forward task, only allows TSO, and blocks unverified checks', async () => {
  const task = { id: 'forward', name: 'orders', engine: 'oracle', state: 'running',
    source: { user: 'o', address: 'ora' }, target: { user: 't', address: 'tidb' },
    last_started_at: '2026-12-29T09:40:00Z',
    objects: [{ kind: 'table', source: 'APP.ORDERS', target_schema: 'sales', target_table: 'orders' }] };
  const props = { task, api: async () => ({}), canManage: true };
  const running = await render('SyncRollback', props);
  assert.match(running, /追平后暂停或停止/);
  assert.doesNotMatch(running, /TiCDC API/);
  task.state = 'paused';
  const setup = await render('SyncRollback', props);
  assert.match(setup, /sales.orders/);
  assert.match(setup, /APP.ORDERS/);
  assert.match(setup, /指定原生位点/);
  assert.doesNotMatch(setup, /指定时间/);
  const check = await render('SyncRollback', { ...props, task: { ...task, reverse_of: 'original', target_engine: 'oracle' } });
  assert.match(check, /登记序列/);
  assert.match(check, /停写 TSO/);
  assert.doesNotMatch(check, /读取停写 TSO/);
  const active = await render('SyncRollback', { ...props, task: { ...task, reverse_of: 'original', state: 'running', target_engine: 'oracle' } });
  assert.match(active, /<button[^>]+disabled[^>]*>读取停写 TSO<\/button>/);
  assert.doesNotMatch(check, /本次检查通过/);
  const progress = await render('SyncRecoveryProgress', { task: { ...task, incremental: {resolved: '471468400553230378'} } });
  assert.match(progress, /已跳过全量复制/);
  assert.doesNotMatch(progress, /个对象已复制/);
});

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
const { startRequest, positionExamples, reverseMappings, reverseCredential, reverseEndpoint } = await vite.ssrLoadModule('/src/sync/incremental.ts');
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

test('reverse tables exclude only known forward metadata by default and preserve individual opt-ins', async () => {
  const rows = ['orders','external_source_checkpoint','EXTERNAL_SOURCE_WATERMARKS','external_source_watermarks_2026']
    .map((name, index) => ({kind:'table', source:'postgres.public.' + name, target_schema:'store',
      target_table:index === 0 ? 'external_source_incarnation' : name.toLowerCase()}));
  assert.deepEqual(reverseMappings(rows).map(row => row.target_table), ['orders', 'external_source_watermarks_2026']);
  assert.deepEqual(reverseMappings(rows, [rows[2].source]).map(row => row.target_table),
    ['orders', 'EXTERNAL_SOURCE_WATERMARKS', 'external_source_watermarks_2026']);
  assert.equal(reverseMappings(rows, rows.map(o => o.source)).length, rows.length);
  const task = {id:'forward', name:'sales', engine:'postgres', state:'stopped', last_started_at:'2026-12-30T02:38:20Z',
    source:{user:'postgres',address:'pg'},target:{user:'root',address:'tidb'},objects:rows};
  const html = await render('SyncRollback', {task, canManage:true, api:async () => ({})});
  assert.match(html, /核对反向表映射（2）/);
  assert.match(html, /同步内部表（已排除 2 \/ 2）/);
  assert.match(html, /type="checkbox" value="postgres.public.external_source_checkpoint"/);
  assert.doesNotMatch(html, /checked/);
});

test('group a complete 31-item engine report in progress and retain per-table details', async () => {
  const errors = [
    ...Array(15).fill('secondary unique keys are outside first bootstrap scope'),
    ...Array(9).fill('target generated and identity columns are outside first bootstrap scope'),
    ...Array(5).fill('first bootstrap requires an exact numeric primary key'),
    ...Array(2).fill('column token uuid cannot hold upstream char(36)'),
  ];
  const lines = errors.map((reason, i) => 'test.tbl' + i + '：[CDC:ErrExternalSourceInvalidConfig]external source invalid config: TiDB bootstrap: ' + reason + ': test.tbl' + i);
  const message = ['结构同步失败（31 项）', ...lines].join('\n');
  const html = await render('SyncRecoveryProgress', {task:{state:'failed', error:message, incremental:{resolved:'471491748002005009'}}});
  assert.equal((html.match(/<details\b/g) || []).length, 4);
  assert.equal((html.match(/<summary\b/g) || []).length, 4);
  assert.equal((html.match(/<code\b/g) || []).length, 31);
  for (const count of [15,9,5,2]) assert.ok(html.includes(count + ' 项'));
  assert.ok(html.includes('test.tbl30'));
  assert.ok(html.includes('[CDC:ErrExternalSourceInvalidConfig]'));
  assert.ok(html.includes(errors[0]));
  const { structureFailureReport } = await vite.ssrLoadModule('/src/sync/structure-failures.ts');
  assert.equal(structureFailureReport(message.slice(0, message.lastIndexOf('\n'))), null);
  assert.equal(structureFailureReport('结构同步失败（1 项）\nmissing delimiter'), null);
  assert.equal(structureFailureReport('connection refused'), null);
  const other = structureFailureReport('启动检查 结构同步失败（3 项）\ndb.a：missing <col>\ndb.b：missing <col>\ndb.c：missing key');
  assert.deepEqual(other.groups.map(group => group.failures.length), [2,1]);
  assert.equal(other.groups[0].failures[1].object, 'db.b');
  assert.equal(other.groups[0].failures[0].reason, 'missing <col>');
  const keyErrors = structureFailureReport('结构同步失败（2 项）\ndb.a：incremental unique keys do not match: db.a: (a1)\ndb.b：incremental unique keys do not match: db.b: (a2)');
  assert.equal(keyErrors.groups.length, 1);
  assert.equal(keyErrors.groups[0].failures[1].reason, 'incremental unique keys do not match: db.b: (a2)');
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
  assert.match(setup, /重新识别地址/);
  assert.doesNotMatch(setup, /先隔离业务写入|保留目标表已有数据/);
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


test('reverse tasks independently reuse the opposite saved credentials without showing password inputs', async () => {
  const source = { user: 'pg', address: 'pg:5432' };
  const target = { user: 'reader', address: 'tidb:4000' };
  const task = { id: 'pg', name: 'test', engine: 'postgres', state: 'stopped', last_started_at: '2026-12-29T09:40:00Z',
    source, target, source_data_source_id: 'writer', target_data_source_id: 'reader',
    objects: [{ kind: 'table', source: 'postgres.app.orders', target_schema: 'sales', target_table: 'orders' }] };
  const dataSources = [
    { id: 'writer', type: 'postgres', enabled: true, password_set: true, endpoint: source },
    { id: 'reader', type: 'tidb', enabled: true, password_set: true, endpoint: target },
  ];
  const props = { task, canManage: true, dataSources, sourceState: 'ready', api: async () => ({}) };
  const both = await render('SyncRollback', props);
  assert.equal(both.match(/已复用正向任务的数据源密码/g)?.length, 2);
  assert.equal(both.match(/修改密码<\/button>/g)?.length, 2);
  assert.doesNotMatch(both, /type="password"/);
  const mixed = await render('SyncRollback', { ...props, task: { ...task, source_data_source_id: undefined } });
  assert.equal(mixed.match(/type="password"/g)?.length, 1);
  assert.match(mixed, /目标库密码/);
  assert.doesNotMatch(mixed, /源库密码/);
  const missing = await render('SyncRollback', { ...props, sourceState: 'failed' });
  assert.doesNotMatch(missing, /已复用正向任务的数据源密码/);
  assert.match(missing, /无法核实数据源/);
  assert.match(missing, /disabled[^>]*>解析并核实位点/);
});

test('password overrides are explicit, task-local and never fall back to another account', () => {
  const endpoint = { user: 'reader', address: 'tidb:4000', password: 'stale' };
  const ds = { id: 'tidb', type: 'tidb', enabled: true, password_set: true, endpoint };
  const mode = (changes, user = 'reader') => reverseCredential('tidb', 'tidb', 'tidb:4000', user, [{ ...ds, ...changes }], 'ready');
  assert.equal(mode({}), 'saved');
  assert.equal(mode({ type: 'mysql' }), 'unavailable');
  assert.equal(mode({ enabled: false }), 'unavailable');
  assert.equal(mode({ password_set: false }), 'missing');
  assert.equal(mode({}, 'other'), 'changed');
  assert.equal(mode({ endpoint: { ...endpoint, address: 'other' } }), 'changed');
  const input = { user: 'reader', password: 'override', editing: false };
  assert.deepEqual(reverseEndpoint(endpoint, input, 'saved'), { user: 'reader', address: 'tidb:4000' });
  assert.equal(reverseEndpoint(endpoint, { ...input, editing: true }, 'saved').password, 'override');
  assert.equal(reverseEndpoint(endpoint, { ...input, editing: true, password: '' }, 'saved'), null);
  for (const status of ['unavailable', 'failed', 'loading']) assert.equal(reverseEndpoint(endpoint, input, status), null);
  for (const status of ['temporary', 'changed', 'missing']) {
    assert.equal(reverseEndpoint(endpoint, { ...input, password: '' }, status), null);
    assert.equal(reverseEndpoint(endpoint, input, status).password, 'override');
  }
  assert.equal(endpoint.password, 'stale');
});

test('reverse preview keeps the baseline checkbox with a short confirmation and exact TSO', async () => {
  const preview = await render('SyncIncrementalStart', { engine: 'tidb', reverse: true,
    modelValue: { mode: 'current' }, resolved: { resolved: '471491540384219165', resolved_at: '2026-12-30T02:24:49Z' } });
  assert.match(preview, /471491540384219165/);
  assert.match(preview, /baseline-confirm[^>]*><input[^>]*checkbox[^>]*><span[^>]*>我已确认停写/);
  assert.doesNotMatch(preview, /2026-12-30T|当前位点在点击解析时固定/);
});

test('TiDB create and edit previews show the precise verified GC safe point', async () => {
  for (const reverse of [false, true]) {
    const props = { engine: 'tidb', reverse, editing: true, modelValue: {mode:'current'},
      resolved: {resolved:'471492635372552219',gc_safe_point:'471492635372552218',baseline_confirmed:false} };
    const html = await render('SyncIncrementalStart', props);
    assert.match(html, /471492635372552219.*GC 安全点.*471492635372552218.*已通过核验/s);
    assert.equal(html.includes('指定时间'), !reverse);
    assert.match(html, /我已确认停写/);
    assert.doesNotMatch(html, / checked/);
    assert.doesNotMatch(await render('SyncIncrementalStart', {...props,resolved:null}), /已通过核验|471492635/);
  }
});

// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { createServer } from 'vite';
import { computed, createSSRApp, effectScope, nextTick, reactive } from 'vue';
import { renderToString } from 'vue/server-renderer';

const vite = await createServer({
  root: fileURLToPath(new URL('../', import.meta.url)),
  server: { middlewareMode: true, hmr: false, ws: false }, optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
});
test.after(() => vite.close());
const { checkTargetReport, targetMappings, useCreateTargetNames } = await vite.ssrLoadModule('/src/sync/target-names.ts');
const { default: Editor } = await vite.ssrLoadModule('/src/components/SyncTargetNames.vue');
const source = { source: 'tbc.orders', target_schema: 'tbc', target_table: 'orders' };
const match = { ...source, target_table: 'Orders', status: 'matched' };
const matched = { items: [match], changed: 1, unresolved: 0 };

test('late lookups cannot replace manual edits and a matched spelling does not start another lookup', async () => {
  const scope = effectScope();
  const mapping = reactive({ ...source });
  const calls = [];
  const names = scope.run(() => useCreateTargetNames(
    computed(() => ({ objects: [{ ...mapping }] })),
    input => new Promise(resolve => calls.push({ input, resolve })),
    (_, { target_schema, target_table }) => Object.assign(mapping, { target_schema, target_table }),
  ));
  try {
    await delay(500);
    assert.equal(calls.length, 1);
    mapping.target_table = 'MyOrders';
    calls[0].resolve(matched);
    await delay(500);
    assert.equal(mapping.target_table, 'MyOrders');
    assert.equal(names.ready.value, false);
    assert.equal(calls[1].input.objects[0].target_table, 'MyOrders');
    calls[1].resolve({ ...matched, items: [{ ...match, target_table: 'MYORDERS' }] });
    await delay(500);
    assert.equal(mapping.target_table, 'MYORDERS');
    assert.equal(names.items.value.get(source.source).status, 'matched');
    assert.equal(names.ready.value, true);
    assert.equal(calls.length, 2);
    mapping.target_schema = 'Other';
    assert.equal(names.ready.value, false);
    await nextTick();
    assert.equal(names.report.value, undefined);
  } finally { scope.stop(); }
});

test('partial, duplicate and inconsistent catalog results never authorize the start preview', () => {
  const other = { ...source, source: 'tbc.items' };
  assert.throws(() => checkTargetReport(matched, [source, other]));
  assert.throws(() => checkTargetReport({ ...matched, items: [match, match] }, [source, other]));
  assert.throws(() => checkTargetReport({ ...matched, items: [{ ...match, status: 'missing' }] }, [source]));
  assert.deepEqual(targetMappings([{ ...match, columns: { x: 'X' } }]), [{ ...source, target_table: 'Orders' }]);
});

test('49-table repair highlights all nine changes, keeps identifiers intact and requires explicit confirmation', async () => {
  const objects = Array.from({ length: 49 }, (_, i) => ({ ...source, source: 'tbc.orders' + i, target_table: 'orders' + i }));
  const items = objects.map((o, i) => i < 40 ? { ...o, status: 'exact' } : { ...o, target_table: 'Orders' + i, status: 'matched' });
  const report = { items, changed: 9, unresolved: 0, proof: 'reviewed' };
  const html = await renderToString(createSSRApp(Editor, { objects, report, busy: false }));
  assert.match(html, /共 49 张，变更 9 张，待处理 0 张/);
  assert.ok(html.indexOf('tbc.Orders40') < html.indexOf('tbc.orders0'));
  assert.match(html, /type="checkbox"/);
  assert.match(html, /disabled[^>]*>保存映射/);
  assert.equal(items[0].source, 'tbc.orders0');
  assert.equal(objects[40].target_table, 'orders40');
});

test('ambiguous names offer explicit candidates and missing names cannot be confirmed', async () => {
  for (const status of ['ambiguous', 'missing']) {
    const candidates = [{ ...source, target_table: 'Orders' }, { ...source, target_table: 'ORDERS' }];
    const report = { items: [{ ...source, status, candidates }], changed: 0, unresolved: 1 };
    const html = await renderToString(createSSRApp(Editor, { objects: [source], report, busy: false }));
    if (status === 'ambiguous') assert.match(html, /存在多个匹配[\s\S]*tbc.Orders[\s\S]*tbc.ORDERS/);
    else assert.match(html, /未找到目标表/);
    assert.doesNotMatch(html, /type="checkbox"/);
    assert.match(html, /disabled[^>]*>保存映射/);
  }
});

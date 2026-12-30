// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';
import { createServer } from 'vite';
import { createSSRApp } from 'vue';
import { renderToString } from 'vue/server-renderer';

test('SQL Server capture card shows pending workers without hiding other registrations or read failures', async () => {
  const vite = await createServer({
    root: fileURLToPath(new URL('../', import.meta.url)),
    server: { middlewareMode: true, hmr: false, ws: false }, optimizeDeps: { noDiscovery: true, include: [] }, appType: 'custom',
  });
  try {
    const { default: component } = await vite.ssrLoadModule('/src/components/MSSQLCaptureCard.vue');
    const render = (report, error) => renderToString(createSSRApp(component, { report, error }));
    const pending = { pending: ['first_table'], tables: [] };
    const waiting = await render(pending);
    assert.match(waiting, /正在等待首次启动/);
    assert.match(waiting, /first_table/);
    assert.doesNotMatch(waiting, /暂无进程|状态暂不可用/);
    const mixed = await render({ ...pending, tables: [{ source_table: 'dbo.orders', usages: [] }] });
    assert.match(mixed, /dbo.orders/);
    assert.match(mixed, /first_table/);
    assert.match(await render({ tables: [] }), /暂无进程/);
    const failure = await render(null, 'access denied');
    assert.match(failure, /状态暂不可用/);
    assert.doesNotMatch(failure, /正在等待首次启动/);
  } finally { await vite.close(); }
});

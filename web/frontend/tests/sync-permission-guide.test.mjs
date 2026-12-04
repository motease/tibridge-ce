// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/permission-guide.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
}).outputText;
const { oraclePermissionGroups, permissionCaptureMode, snapshotSetupSQL, splitSetupSQL } = await import(
  `data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`
);

test('a saved watermark task with automatic handoff gets the hybrid permission script', () => {
  assert.equal(permissionCaptureMode({ capture_mode: 'watermark', watermark: { handoff: 'auto' } }), 'hybrid');
  assert.equal(permissionCaptureMode({ capture_mode: 'watermark', watermark: { handoff: 'off' } }), 'watermark');
  assert.equal(permissionCaptureMode({ capture_mode: 'log' }), 'log');
  assert.equal(permissionCaptureMode({ capture_mode: 'snapshot' }), 'snapshot');
});

test('permission SQL and read-only checks are kept in separate copyable sections', () => {
  assert.deepEqual(
    splitSetupSQL('GRANT SELECT ON app.orders TO sync;\n\n-- === 只读检查 SQL（使用采集账号执行） ===\nSELECT 1 FROM app.orders WHERE 1=0;'),
    {
      grantSQL: 'GRANT SELECT ON app.orders TO sync;',
      checkSQL: 'SELECT 1 FROM app.orders WHERE 1=0;',
    },
  );
});

test('legacy database generators using the read-only review marker are also split', () => {
  assert.deepEqual(splitSetupSQL('-- configure\nGRANT SELECT ON *.* TO sync;\n-- 只读复核\nSHOW GRANTS;'), {
    grantSQL: '-- configure\nGRANT SELECT ON *.* TO sync;',
    checkSQL: 'SHOW GRANTS;',
  });
  assert.deepEqual(splitSetupSQL('SELECT 1;'), { grantSQL: 'SELECT 1;', checkSQL: '' });
});

test('Oracle guidance exposes each permission level once with actionable items', () => {
  assert.deepEqual(oraclePermissionGroups.map((group) => group.level), [
    'required',
    'conditional',
    'monitoring',
    'unneeded',
  ]);
  for (const group of oraclePermissionGroups) {
    assert.ok(group.label);
    assert.ok(group.note);
    assert.ok(group.items.length > 0, group.level);
  }
  assert.match(oraclePermissionGroups.find((group) => group.level === 'unneeded').items.join('\n'), /DBMS_LOGMNR_D/);
});

test('full copy grants cover selected tables without change capture privileges', () => {
  for (const engine of ['oracle', 'postgres', 'mysql', 'tidb', 'mssql']) {
    const { grantSQL, checkSQL } = splitSetupSQL(snapshotSetupSQL(engine, 'sync', [{ source: 'db.App.Order' }]));
    assert.match(grantSQL, /GRANT SELECT ON .*App.*Order/);
    assert.match(checkSQL, /SELECT \* FROM .*App.*Order.*WHERE 1 = 0/);
    assert.doesNotMatch(grantSQL + checkSQL, /LOGMINER|REPLICATION|BINLOG|VIEW SERVER|V_\$|pg_read_all_stats|PROCESS|WATERMARK/i);
    assert.equal(grantSQL.includes('USAGE ON SCHEMA'), engine === 'postgres');
  }
});

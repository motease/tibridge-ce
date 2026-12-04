// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/compare-filters.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { normalizeCompareFilters, filterInputType, compareFilterSummary } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('filters preserve values and support non-time fields, NULL and inclusive ranges', () => {
  const filters = { 'app.t': [{ column: ' status ', op: 'in', values: ['a,b', "O'Reilly"] }, { column: 'created', op: 'between', values: ['2026-10-01 12:00:00', '2026-10-02 12:00:00'] }, { column: 'note', op: 'is_null', values: [] }], 'app.v': [] };
  const normalized = normalizeCompareFilters(filters);
  assert.equal(normalized['app.t'][0].column, 'status');
  assert.deepEqual(normalized['app.t'][0].values, ['a,b', "O'Reilly"]);
  assert.equal(compareFilterSummary(normalized), '1 个对象 · 3 条过滤条件');
  assert.equal(normalized['app.v'], undefined);
  assert.throws(() => normalizeCompareFilters({ t: [{ column: 'x', op: 'between', values: ['1'] }] }));
  assert.throws(() => normalizeCompareFilters({ t: [{ column: '', op: 'eq', values: ['1'] }] }));
});

test('date inputs preserve Oracle DATE time and distinguish SQL Server binary timestamp', () => {
  assert.equal(filterInputType('DATE', 'oracle'), 'datetime-local');
  assert.equal(filterInputType('DATE', 'mysql'), 'date');
  assert.equal(filterInputType('DATETIME2', 'mssql'), 'datetime-local');
  assert.equal(filterInputType('TIMESTAMP', 'mssql'), 'text');
  assert.equal(filterInputType('DECIMAL'), 'text');
});

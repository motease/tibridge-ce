// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/compare-selection.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { compareObjectKey, compareRecheckSelection, compareSelection, selectedCompareObjects, compareObjectScope } =
  await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

const objects = [
  { source: 'COMM.ORDERS', kind: 'table' },
  { source: 'COMM.V_ORDER_SUMMARY', kind: 'view' },
  { source: 'COMM.V_ORDER_DAILY', kind: 'view' },
];

test('compare presets select all objects or one source kind', () => {
  assert.deepEqual(selectedCompareObjects(objects, compareSelection(objects, 'all')), objects);
  assert.deepEqual(selectedCompareObjects(objects, compareSelection(objects, 'table')), [objects[0]]);
  assert.deepEqual(selectedCompareObjects(objects, compareSelection(objects, 'view')), objects.slice(1));
  assert.deepEqual(selectedCompareObjects(objects, compareSelection(objects, 'none')), []);
});

test('selection identity includes source kind and scope describes partial runs', () => {
  assert.notEqual(compareObjectKey({ source: 'COMM.SAME', kind: 'table' }), compareObjectKey({ source: 'COMM.SAME', kind: 'view' }));
  assert.equal(compareObjectScope(9), '全部 9 个对象');
  assert.equal(compareObjectScope(9, null), '全部 9 个对象');
  assert.equal(compareObjectScope(9, []), '已选 0/9 个 · 0 表 · 0 视图');
  assert.equal(compareObjectScope(9, [objects[0], objects[1]]), '已选 2/9 个 · 1 表 · 1 视图');
});


test('a partial recheck never silently expands when previous objects change', () => {
  const previous = [objects[0], { source: objects[1].source, kind: 'table' }];
  const selection = compareRecheckSelection(objects, previous);
  assert.deepEqual(selectedCompareObjects(objects, selection.keys), [objects[0]]);
  assert.equal(selection.missing, 1);
  const missing = compareRecheckSelection(objects, [previous[1]]);
  assert.equal(missing.keys.size, 0);
  assert.equal(missing.missing, 1);
  assert.deepEqual(selectedCompareObjects(objects, compareRecheckSelection(objects, null).keys), objects);
});

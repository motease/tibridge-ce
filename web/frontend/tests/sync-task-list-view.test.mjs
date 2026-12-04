// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/task-list-view.ts', import.meta.url), 'utf8');
const script = ts.transpileModule(source, {compilerOptions: {module: ts.ModuleKind.CommonJS}}).outputText;
function store(entries) {
  const scope = {exports: {}, sessionStorage: {
    getItem: key => entries.get(key), setItem: (key, value) => entries.set(key, value), removeItem: key => entries.delete(key),
  }};
  vm.runInNewContext(script, scope);
  return scope.exports;
}
const shape = value => JSON.parse(JSON.stringify(value));
const defaults = {search:'', state:'all', kind:'all', source:'', page:1, pageSize:10};

test('restores the task list only for the same account and ignores unusable stored values', () => {
  const entries = new Map();
  const view = {search:'订单', state:'running', kind:'formal', source:'orders-mysql', page:3, pageSize:20};
  store(entries).saveTaskListView('operator', view);
  const reloaded = store(entries);
  assert.deepEqual(shape(reloaded.readTaskListView('operator')), view);
  assert.deepEqual(shape(reloaded.readTaskListView('other-account')), defaults);
  assert.deepEqual(shape(reloaded.readTaskListView()), defaults);
  const key = [...entries.keys()][0];
  entries.set(key, JSON.stringify({...view, page: -9, pageSize: 300, state: 'unknown', kind: 'invalid'}));
  assert.deepEqual(shape(reloaded.readTaskListView('operator')), {...defaults, search: view.search, source: view.source});
  entries.set(key, '{invalid');
  assert.deepEqual(shape(reloaded.readTaskListView('operator')), defaults);
});

// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import ts from 'typescript';
import { computed, reactive, ref } from 'vue';

const source = await readFile(new URL('../src/sync/debug-query.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { debugQuerySummary } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

const viewer = await readFile(new URL('../src/components/DebugLogViewer.vue', import.meta.url), 'utf8');
const viewerScript = viewer.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1];
const viewerAST = ts.createSourceFile('DebugLogViewer.ts', viewerScript, ts.ScriptTarget.Latest, true);
const tabStateVariables = new Set(['report', 'taskDebug', 'categoryOptions', 'selectedCategory', 'activeDebugPolicy', 'recordedQueries', 'recordedEvents', 'categories', 'category']);
const tabScript = viewerAST.statements.filter(node => ts.isVariableStatement(node) &&
  node.declarationList.declarations.some(declaration => tabStateVariables.has(declaration.name.getText(viewerAST))))
  .map(node => node.getText(viewerAST)).join('\n');
const tabJavaScript = ts.transpileModule(tabScript, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;

function tabState(communityEdition, engine = 'oracle') {
  const props = reactive({ engine, runtimePolicyReady: false });
  const context = vm.createContext({ computed, ref, props, communityEdition });
  vm.runInContext(tabJavaScript, context);
  const state = vm.runInContext('({ report, taskDebug, selectedCategory, categories, category })', context);
  return { ...state, props, keys: () => Array.from(state.categories.value, option => option.key) };
}

test('settlement log explains zero rows, timing, budget and absent SCN', () => {
  const result = debugQuerySummary({ started: { phase: 'incremental', operation: 'query', budgetMS: 900000, scn: '' }, finished: { rows: 0, elapsedMS: 573.186876, queryElapsedMS: 451.827875, fetchElapsedMS: 0.001042 } });
  assert.equal(result.phase, '增量采集');
  assert.equal(result.result, '返回 0 行');
  assert.equal(result.empty, true);
  assert.equal(result.elapsed, '573.19 毫秒');
  assert.equal(result.queryElapsed, '451.83 毫秒');
  assert.equal(result.fetchElapsed, '小于 0.01 毫秒');
  assert.equal(result.budget, '15 分钟');
  assert.equal(result.scn, '日志未提供读取 SCN');
  assert.match(result.scnNote, /无法判断是否使用固定 SCN/);
});

test('LogMiner rows describe a log interval rather than a fixed-SCN business read', () => {
  const result = debugQuerySummary({ sql: "SELECT SCN, THREAD#, OPERATION_CODE, RAWTOHEX(XID)\n  FROM V$LOGMNR_CONTENTS\n WHERE OPERATION_CODE = 1", started: { scn: '' }, finished: { rows: 247, elapsedMS: 1552.148209 } });
  assert.equal(result.phase, '日志读取（LogMiner）');
  assert.equal(result.result, '读取 247 条日志记录');
  assert.equal(result.scn, '按日志 SCN 区间读取');
  assert.match(result.scnNote, /未包含区间边界/);
  assert.match(result.sessionNote, /初始化相同的 LogMiner 会话/);
  const literal = debugQuerySummary({ sql: "SELECT 'FROM V$LOGMNR_CONTENTS' FROM DUAL", started: {} });
  assert.equal(literal.scn, '日志未提供读取 SCN');
});

test('missing completion and errors are not presented as successful empty results', () => {
  const pending = debugQuerySummary({ started: { phase: 'snapshot', scn: '9007199254740993' } });
  assert.equal(pending.status, '尚无结束记录');
  assert.equal(pending.empty, false);
  assert.equal(pending.elapsed, '未记录');
  assert.equal(pending.scn, '固定 SCN：9007199254740993');
  const failed = debugQuerySummary({ finished: { rows: 0, error: 'timeout' } });
  assert.equal(failed.status, '执行失败');
  assert.equal(failed.empty, false);
  const exec = debugQuerySummary({ started: { operation: 'prepared exec' }, finished: { rows: 3 } });
  assert.equal(exec.result, '影响 3 行');
});

test('CE displays compatible historical categories and selects the first available tab', () => {
  const state = tabState(true);
  assert.deepEqual(state.keys(), []);
  assert.match(viewer, /<section v-if="categories.length" class="debug-logs"/);
  state.report.value = { queries: [{ kind: 'view' }], events: [
    { category: 'view', kind: 'table' },
    { category: 'selfheal', kind: 'table' },
    { category: 'logminer', kind: 'view' },
    { category: 'checkpoint', kind: 'table' },
  ] };
  assert.deepEqual(state.keys(), ['checkpoint']);
  assert.equal(state.category.value, 'checkpoint');
  state.report.value.queries.push({ kind: 'table' });
  assert.deepEqual(state.keys(), ['sql', 'checkpoint']);
  state.selectedCategory.value = 'checkpoint';
  assert.equal(state.category.value, 'checkpoint');
  state.report.value.events = [];
  assert.equal(state.category.value, 'sql');
});

test('CE requires task runtime acknowledgement and shows only categories that engine can produce', () => {
  const oracle = tabState(true);
  oracle.props.runtimePolicyReady = true;
  assert.deepEqual(oracle.keys(), []);
  oracle.taskDebug.value = { debug_supported: false, logminer_supported: true };
  assert.deepEqual(oracle.keys(), []);
  oracle.taskDebug.value.debug_supported = true;
  assert.deepEqual(oracle.keys(), ['sql', 'logminer', 'checkpoint']);
  oracle.taskDebug.value.logminer_supported = false;
  assert.deepEqual(oracle.keys(), ['sql', 'checkpoint']);
  const postgres = tabState(true, 'postgres');
  postgres.props.runtimePolicyReady = true;
  postgres.taskDebug.value = { debug_supported: true, logminer_supported: false };
  assert.deepEqual(postgres.keys(), ['checkpoint']);
  assert.equal(postgres.category.value, 'checkpoint');
  assert.deepEqual(tabState(false).keys(), ['sql', 'view', 'logminer', 'checkpoint', 'selfheal']);
});

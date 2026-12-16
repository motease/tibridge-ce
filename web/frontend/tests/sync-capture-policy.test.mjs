// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/capture-policy.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { normalizeCapturePolicies, orderedCommitDisabledReason, resetCapturePolicies, submittedPolicies } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('ordered commit requires a compatible engine and one PostgreSQL table streaming to TiDB', () => {
  const form = { ...newForm(), engine: 'postgres', targetEngine: 'tidb' };
  assert.equal(orderedCommitDisabledReason(form, 1, true), '');
  for (const change of [{ engine: 'mysql' }, { targetEngine: 'mysql' }, { captureMode: 'snapshot' },
    { captureMode: 'watermark' }, { schemaRecovery: 'follow' }]) {
    assert.ok(orderedCommitDisabledReason({ ...form, ...change }, 1, true));
  }
  for (const count of [0, 2]) assert.ok(orderedCommitDisabledReason(form, count, true));
  for (const ready of [false, undefined]) assert.ok(orderedCommitDisabledReason(form, 1, ready));
});

// setEngine and setCaptureMode as the panel runs them: the engine switch
// picks the isolation default of a log task, then normalizes.
function setEngine(form, engine, isolationReady = true) {
  form.engine = engine;
  form.objectFailurePolicy = engine === 'oracle' && isolationReady ? 'isolate' : 'stop';
  normalizeCapturePolicies(form);
}
function setCaptureMode(form, mode) {
  form.captureMode = mode;
  normalizeCapturePolicies(form);
}
function newForm() {
  return { engine: 'mysql', captureMode: 'log', objectFailurePolicy: 'stop', schemaRecovery: 'off' };
}

test('a watermark task left by the last creation does not make a new Oracle task isolate', () => {
  const form = newForm();
  setEngine(form, 'mysql');
  setCaptureMode(form, 'watermark');
  // the next creation resets, then picks Oracle
  resetCapturePolicies(form);
  setEngine(form, 'oracle');
  assert.equal(form.captureMode, 'log');
  assert.equal(form.objectFailurePolicy, 'isolate');
  setCaptureMode(form, 'watermark');
  assert.deepEqual(submittedPolicies(form), { objectFailurePolicy: 'stop', schemaRecovery: 'off' });
});

test('an Oracle log task switched to watermark stops isolating and following structure', () => {
  const form = newForm();
  setEngine(form, 'oracle');
  form.schemaRecovery = 'follow';
  setCaptureMode(form, 'watermark');
  assert.equal(form.objectFailurePolicy, 'stop');
  assert.equal(form.schemaRecovery, 'off');
  // and back to log keeps the safe values until changed
  setCaptureMode(form, 'log');
  assert.deepEqual(submittedPolicies(form), { objectFailurePolicy: 'stop', schemaRecovery: 'off' });
});

test('a watermark task switched across engines never isolates', () => {
  const form = newForm();
  setCaptureMode(form, 'watermark');
  for (const engine of ['oracle', 'mysql', 'postgres', 'mssql', 'oracle']) {
    setEngine(form, engine);
    assert.equal(form.objectFailurePolicy, 'stop', engine);
    assert.equal(submittedPolicies(form).objectFailurePolicy, 'stop', engine);
  }
});

test('a hidden isolate left on a watermark task is not submitted', () => {
  const form = { engine: 'oracle', captureMode: 'watermark', objectFailurePolicy: 'isolate', schemaRecovery: 'follow' };
  assert.deepEqual(submittedPolicies(form), { objectFailurePolicy: 'stop', schemaRecovery: 'off' });
  const log = { engine: 'oracle', captureMode: 'log', objectFailurePolicy: 'isolate', schemaRecovery: 'follow' };
  assert.deepEqual(submittedPolicies(log), { objectFailurePolicy: 'isolate', schemaRecovery: 'follow' });
  const mysql = { engine: 'mysql', captureMode: 'log', objectFailurePolicy: 'isolate', schemaRecovery: 'follow' };
  assert.equal(submittedPolicies(mysql).objectFailurePolicy, 'stop');
  const tidb = { engine: 'tidb', captureMode: 'log', objectFailurePolicy: 'stop', schemaRecovery: 'follow' };
  assert.equal(submittedPolicies(tidb).schemaRecovery, 'off');
});

test('hybrid capture isolates no object, and keeps following structure for its log capture', () => {
  const form = { engine: 'oracle', captureMode: 'hybrid', objectFailurePolicy: 'isolate', schemaRecovery: 'follow' };
  normalizeCapturePolicies(form);
  assert.deepEqual(submittedPolicies(form), { objectFailurePolicy: 'stop', schemaRecovery: 'follow' });
});

test('snapshot-only capture disables incremental-only policies', () => {
  const form = { engine: 'mssql', captureMode: 'snapshot', objectFailurePolicy: 'isolate', schemaRecovery: 'follow' };
  normalizeCapturePolicies(form);
  assert.deepEqual(submittedPolicies(form), { objectFailurePolicy: 'stop', schemaRecovery: 'off' });
});

test('opening the creation twice restores the defaults', () => {
  const form = newForm();
  setEngine(form, 'oracle');
  setCaptureMode(form, 'watermark');
  form.schemaRecovery = 'follow';
  for (let i = 0; i < 2; i++) {
    resetCapturePolicies(form);
    normalizeCapturePolicies(form);
    assert.equal(form.captureMode, 'log');
    assert.equal(form.objectFailurePolicy, 'stop');
    assert.equal(form.schemaRecovery, 'off');
  }
});

test('a watermark task the log capture takes over may follow structure', () => {
  const form = newForm();
  setEngine(form, 'oracle');
  setCaptureMode(form, 'hybrid');
  form.schemaRecovery = 'follow';
  assert.equal(submittedPolicies(form).schemaRecovery, 'follow');
  // polling alone does not follow it
  setCaptureMode(form, 'watermark');
  assert.equal(form.schemaRecovery, 'off');
  form.schemaRecovery = 'follow';
  assert.equal(submittedPolicies(form).schemaRecovery, 'off');
});

// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/self-heal.ts', import.meta.url), 'utf8');
const js = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { selfHealConfig } = await import(`data:text/javascript;base64,${Buffer.from(js).toString('base64')}`);

test('master switch and schema policy independently control incremental repair and drift checking', () => {
  assert.deepEqual(selfHealConfig('oracle', 'log', 'off', 'follow', 30), { self_heal_mode: 'off', self_heal_interval_minutes: 0 });
  assert.deepEqual(selfHealConfig('oracle', 'log', 'auto', 'off', 30), { self_heal_mode: 'auto', self_heal_interval_minutes: 30 });
  assert.deepEqual(selfHealConfig('oracle', 'hybrid', 'auto', 'follow', 30), { self_heal_mode: 'auto', self_heal_interval_minutes: 30 });
  assert.equal(selfHealConfig('oracle', 'log', 'legacy', 'follow', 30).self_heal_mode, 'legacy');
});

test('snapshot and pure watermark modes cannot submit a hidden automatic repair setting', () => {
  for (const capture of ['snapshot', 'watermark']) {
    assert.deepEqual(selfHealConfig('oracle', capture, 'auto', 'follow', 30), { self_heal_mode: 'off', self_heal_interval_minutes: 0 });
  }
  assert.equal(selfHealConfig('mysql', 'log', 'auto', 'follow', 30).self_heal_mode, undefined);
});

// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/snapshot-display.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { snapshotCompletionLabel, completedSnapshotReadTotal } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('a completed historical snapshot shows its logged reads when the precise write counter has no full writes', () => {
  const stages = { objects: 2, copied: 2, snapshot_written: 0, write_count_since: '2026-12-09T08:39:15Z' };
  const objects = [{ native_snapshot_rows: 0 }, { native_snapshot_rows: 2100116 }];
  assert.equal(completedSnapshotReadTotal(objects, stages), 2100116);
  assert.equal(completedSnapshotReadTotal(objects, { ...stages, copied: 1 }), undefined);
  assert.equal(completedSnapshotReadTotal(objects, { ...stages, snapshot_written: 10 }), undefined);
  assert.equal(completedSnapshotReadTotal(objects, { ...stages, results: { a: { state: 'copying' } } }), undefined);
  assert.equal(completedSnapshotReadTotal(objects, { ...stages, write_count_since: undefined }), undefined);
  assert.equal(completedSnapshotReadTotal(objects, { ...stages, objects: 3, copied: 3 }), undefined);
  assert.equal(completedSnapshotReadTotal([{ native_snapshot_rows: 2100116 }, {}], stages), undefined);
});

test('completed full sync prefers the exact cumulative source count after recovery', () => {
  const item = { source_rows: 200000, native_snapshot_rows: 64279, counts_stale: false };
  const task = { state: 'completed', full_sync_only: true, restart_count: 1 };
  assert.equal(snapshotCompletionLabel(item, task), '源端全量完成 200,000 行（精确采样）');
});

test('recovery log count is explicitly marked non-cumulative without an exact sample', () => {
  const item = { source_rows: null, native_snapshot_rows: 64279 };
  const task = { state: 'running', full_sync_only: true, restart_count: 1 };
  assert.equal(snapshotCompletionLabel(item, task), '最近恢复进程读取 64,279 行（非累计）');
});

test('stale exact samples do not replace the latest native recovery count', () => {
  const item = { source_rows: 200000, native_snapshot_rows: 99932, counts_stale: true };
  const task = { state: 'completed', capture_mode: 'snapshot', restart_count: 2 };
  assert.equal(snapshotCompletionLabel(item, task), '最近恢复进程读取 99,932 行（非累计）');
});

test('uninterrupted snapshots retain the native completion label', () => {
  const item = { source_rows: null, native_snapshot_rows: 200000 };
  const task = { state: 'running', restart_count: 0 };
  assert.equal(snapshotCompletionLabel(item, task), '源端快照完成 200,000 行（原生日志）');
});

test('objects without snapshot counts render no completion label', () => {
  assert.equal(snapshotCompletionLabel({ source_rows: null }, { state: 'running' }), '');
});

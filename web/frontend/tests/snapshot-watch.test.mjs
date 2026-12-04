// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';
const source = await readFile(new URL('../src/sync/snapshot-watch.ts', import.meta.url), 'utf8');
const js = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
const { snapshotWatchHeadline, snapshotWatchStalled, snapshotWatchAlerts, firstRowBlockers, hybridCounts, durationText, snapshotPrepareLines, snapshotResumeLines, snapshotObjectProgress, checkpointName } = await import(`data:text/javascript;base64,${Buffer.from(js).toString('base64')}`);
const copying = [{ name: 'HIS.BIG', rows: 200, seconds: 360 }, { name: 'HIS.V_SLOW', rows: 0, seconds: 360 }];
test('blocking objects are named as the snapshot bottleneck', () => {
  assert.equal(snapshotWatchHeadline({ state: 'blocking', copying, waiting: 0, copied: 4, objects: 6, unchanged_seconds: 60 }), '全量堵点：只剩 HIS.BIG、HIS.V_SLOW 仍在复制，拖住全量结束');
  assert.equal(snapshotWatchHeadline({ state: 'copying', copying, waiting: 2, copied: 2, objects: 6 }), '全量复制中：HIS.BIG、HIS.V_SLOW');
});
test('only unchanged rows for five minutes count as stalled', () => {
  const watch = { state: 'blocking', copying, waiting: 0, copied: 4, objects: 6, unchanged_seconds: 299 };
  assert.equal(snapshotWatchStalled(watch), false);
  assert.equal(snapshotWatchStalled({ ...watch, unchanged_seconds: 360 }), true);
  assert.equal(snapshotWatchHeadline({ ...watch, unchanged_seconds: 360 }), '全量堵点：HIS.BIG、HIS.V_SLOW 已 6 分 0 秒 无行数推进');
  assert.equal(snapshotWatchStalled({ ...watch, state: 'done', unchanged_seconds: 900 }), false);
});
test('a finished snapshot names the slowest object', () => {
  assert.equal(snapshotWatchHeadline({ state: 'done', waiting: 0, copied: 6, objects: 6, slowest: { name: 'HIS.BIG', rows: 9, seconds: 598 } }), '全量已完成，最慢对象 HIS.BIG（9 分 58 秒）');
  assert.equal(durationText(3700), '1 小时 1 分');
});
test('a first row wait is its own bottleneck only once the snapshot waits for it', () => {
  const waiting = [{ name: 'A.V1', rows: 0, seconds: 220, no_row_yet: true }];
  const watch = { state: 'blocking', copying: waiting, waiting: 0, copied: 8, objects: 9, unchanged_seconds: 900 };
  assert.equal(snapshotWatchStalled(watch), false);
  assert.equal(snapshotWatchHeadline(watch), '全量堵点：A.V1 等待首行已超过 3 分 40 秒（切片规划、取水位或源库排序计算中）');
  assert.deepEqual(firstRowBlockers({ ...watch, state: 'copying' }), []);
  assert.equal(snapshotWatchHeadline({ ...watch, state: 'copying' }), '全量等待首行：A.V1（规划、取水位或源库排序计算中）');
  assert.deepEqual(firstRowBlockers({ ...watch, copying: [{ ...waiting[0], seconds: 60 }] }), []);
  const mixed = { ...watch, copying: [{ name: 'A.BIG', rows: 100, seconds: 900 }, ...waiting] };
  assert.equal(snapshotWatchStalled(mixed), true);
  assert.deepEqual(snapshotWatchAlerts(mixed), ['全量堵点：A.BIG 已 15 分 0 秒 无行数推进', '全量堵点：A.V1 等待首行已超过 3 分 40 秒（切片规划、取水位或源库排序计算中）']);
});
test('hybrid snapshot objects split into copying, catching up and streaming', () => {
  assert.deepEqual(hybridCounts({ objects: 5, objects_copied: 3, objects_streaming: 2 }), { snapshot: 2, catchingUp: 1, streaming: 2 });
  assert.deepEqual(hybridCounts({ objects: 5, objects_copied: 3, objects_streaming: 2, finished: true }), { snapshot: 0, catchingUp: 0, streaming: 5 });
});

test('a slow COUNT shows the preparation before any row is copied', () => {
  const watch = { source: 'watermark', state: 'preparing', waiting: 0, copied: 0, objects: 2,
    prepare: { step: 'resolve tables', objects: 2, done: 1, concurrency: 2, slowest: 'dbo.orders', slowest_seconds: 18 } };
  assert.deepEqual(snapshotPrepareLines(watch), ['正在准备 2 个对象，并发 2（已完成 1/2）', '当前步骤：解析表结构并计数', '最慢对象：dbo.orders', '已等待：18 秒', '尚未开始复制数据']);
  assert.equal(snapshotWatchHeadline(watch), '全量准备中：解析表结构并计数 1/2，最慢 dbo.orders 已等待 18 秒，尚未开始复制数据');
  assert.deepEqual(snapshotWatchAlerts(watch), []);
  assert.equal(snapshotObjectProgress(watch), '');
  assert.deepEqual(snapshotPrepareLines({ ...watch, state: 'copying' }), []);
});
test('a resumed snapshot tells the checkpoint and the objects it skipped', () => {
  const watch = { source: 'watermark', state: 'copying', waiting: 0, copied: 1, objects: 2, resumed: 1, resumed_reading: 1,
    resumed_from: 'wm-snapshot/objects:ce49a5dcea8acdbb.1209', copying: [{ name: 'dbo.slow', rows: 10, seconds: 3 }], status: { objects_reading: 1 } };
  assert.equal(checkpointName(watch.resumed_from), '1209');
  assert.equal(checkpointName('snapshot:90'), 'snapshot:90');
  assert.deepEqual(snapshotResumeLines(watch), ['已从 checkpoint 1209 恢复', '已跳过完成对象：1', '正在续传对象：1', '对象进度：1/2']);
  assert.equal(snapshotObjectProgress(watch), '对象进度：1/2，正在读取：1，行进度：未知');
  assert.equal(snapshotObjectProgress({ ...watch, rows_total: 100 }), '对象进度：1/2，正在读取：1');
  assert.equal(snapshotObjectProgress({ ...watch, state: 'done', copied: 2 }), '对象进度：2/2');
  assert.deepEqual(snapshotResumeLines({ ...watch, resumed: 0, resumed_reading: 0, resumed_from: '' }), []);
});

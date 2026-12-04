// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';
const source = await readFile(new URL('../src/sync/object-status.ts', import.meta.url),'utf8');
const js = ts.transpileModule(source,{compilerOptions:{module:ts.ModuleKind.ESNext}}).outputText;
const {objectStatusLabel,objectStateName,objectStageName,objectSyncDescription} = await import(`data:text/javascript;base64,${Buffer.from(js).toString('base64')}`);
test('partial failure never looks like complete task success',()=>{
 const report={enabled:true,partial:true,failed:1,running:96,initializing:0,objects:Array(97).fill({state:'running'})};
 assert.equal(objectStatusLabel('running',report),'部分异常 · 其余同步中');
 assert.equal(objectStatusLabel('paused',report),'');
 assert.equal(objectStatusLabel('running',{...report,failed:97}),'全部对象异常');
 assert.equal(objectStatusLabel('running',{...report,error:'unreadable'}),'对象状态不可确定');
});
test('missing worker status does not imply incremental streaming',()=>{
 assert.equal(objectStatusLabel('running',{enabled:true,partial:false,running:0,objects:[{state:'unknown'}]}),'等待对象状态');
 assert.equal(objectStatusLabel('running',{enabled:false}), '');
});
test('snapshot copying is not reported as initialization',()=>{
 const report=(objects,running=0)=>({enabled:true,partial:false,failed:0,running,initializing:objects.length-running,objects});
 assert.equal(objectStatusLabel('running',report([{state:'initializing',stage:'catalog'},{state:'unknown'}])),'对象检查中');
 assert.equal(objectStatusLabel('running',report([{state:'initializing',stage:'snapshot'},{state:'unknown'}])),'全量同步中');
 assert.equal(objectStatusLabel('running',report([{state:'initializing',stage:'snapshot'},{state:'running',stage:'stream'}],1)),'全量同步中 · 部分对象已转增量');
 assert.equal(objectStatusLabel('running',report([{state:'initializing',stage:'catalog'},{state:'running',stage:'stream'}],1)),'');
 assert.equal(objectStatusLabel('paused',report([{state:'initializing',stage:'snapshot'}])),'');
 assert.equal(objectStateName({state:'initializing',stage:'snapshot'}),'全量同步中');
 assert.equal(objectStateName({state:'initializing',stage:'catalog'}),'检查中');
 assert.equal(objectStageName('snapshot'),'全量快照');
 assert.equal(objectStageName('custom'),'custom');
});

test('per-object results preserve warnings and keep failed and unreported mappings distinct', () => {
  const result = {state:'prepared', warnings:['跳过索引 uk','跳过外键 fk']};
  assert.equal(objectSyncDescription(result).label, '结构同步成功 · 有警告');
  assert.deepEqual(objectSyncDescription(result).warnings, result.warnings);
  const failed = objectSyncDescription(result, {state:'failed',reason:'连接中断'});
  assert.equal(failed.label, '失败');
  assert.equal(failed.reason, '连接中断');
  assert.equal(objectSyncDescription({state:'copied'}).label, '全量复制成功');
  assert.equal(objectSyncDescription().label, '等待对象进度');
});

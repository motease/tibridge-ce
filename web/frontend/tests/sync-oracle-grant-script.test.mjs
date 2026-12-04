// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/oracle-grant-script.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 },
}).outputText;
const { oracleGrantScript, oracleGrantScriptFileName, oracleGrantObjectName } = await import(
  `data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`
);

const views = [
  { source: 'COMM.V_SDEMR_UP_11301_TEST', kind: 'view' },
  { source: 'comm.v_sdemr_up_12201_test', kind: 'view' },
];
const table = { source: 'APP.ORDERS', kind: 'table' };

test('a log-mode script checks LogMiner privileges and only grants what is missing, without ANY privileges', () => {
  const sql = oracleGrantScript({ user: 'smartbcs', objects: [...views, table], mode: 'log', taskID: 'sdemr' });
  assert.match(sql, /c_user\s+CONSTANT VARCHAR2\(128\) := 'SMARTBCS';/);
  assert.match(sql, /c_apply\s+CONSTANT BOOLEAN := FALSE;/, 'the script only checks until the DBA turns c_apply on');
  assert.match(sql, /c_suplog\s+CONSTANT BOOLEAN := FALSE;/);
  for (const needed of ['SELECT ANY TRANSACTION', 'SYS.DBMS_LOGMNR', 'V_\\$LOGMNR_CONTENTS', 'GV_\\$TRANSACTION', 'DBA_LOG_GROUPS', 'LOGMINING']) {
    assert.match(sql, new RegExp(needed), needed);
  }
  assert.doesNotMatch(sql, /GRANT SELECT ANY TABLE|FLASHBACK ANY TABLE|SELECT_CATALOG_ROLE|CONTAINER=ALL/);
  assert.match(sql, /ADD SUPPLEMENTAL LOG DATA \(ALL\) COLUMNS', c_suplog\)/);
  // the Views' dependencies are resolved in the database, from the two Views only
  assert.match(sql, /START WITH \(\(owner = 'COMM' AND name = 'V_SDEMR_UP_11301_TEST'\) OR \(owner = 'COMM' AND name = 'V_SDEMR_UP_12201_TEST'\)\) AND type = 'VIEW'/);
  assert.match(sql, /CAST\('ORDERS' AS VARCHAR2\(128\)\) n, CAST\('TABLE' AS VARCHAR2\(128\)\) t/);
  assert.match(sql, /'FUNCTION', 'PROCEDURE', 'PACKAGE', 'TYPE'/);
  assert.match(sql, /'WMSYS'/, 'functions of Oracle-maintained schemas are not granted');
  assert.equal(sql.match(/^\/$/gm).length, 1, 'a non-CDB script is one PL/SQL block');
});

test('a watermark script needs no LogMiner, archive log or supplemental logging', () => {
  const sql = oracleGrantScript({ user: 'SMARTBCS', objects: [table], mode: 'watermark' });
  assert.doesNotMatch(sql, /DBMS_LOGMNR|SELECT ANY TRANSACTION|SUPPLEMENTAL|ARCHIVELOG|START WITH \(\(owner/);
  assert.match(sql, /V_\$TRANSACTION（水位：识别未提交的长事务）/);
  assert.match(sql, /V_\$DATABASE（水位：读当前 SCN）/);
  const hybrid = oracleGrantScript({ user: 'SMARTBCS', objects: [table], mode: 'hybrid' });
  assert.match(hybrid, /DBMS_LOGMNR/);
  assert.match(hybrid, /V_\$TRANSACTION（水位/);
});

test('a CDB script grants common privileges in the root and the object privileges in the PDB', () => {
  const sql = oracleGrantScript({ user: 'c##ticdc', pdb: 'orclpdb1', objects: views, mode: 'log' });
  const [root, pdb] = sql.split('ALTER SESSION SET CONTAINER = ORCLPDB1;');
  assert.ok(pdb, 'the script switches to the PDB');
  assert.match(root, /GRANT SET CONTAINER TO ' \|\| c_user \|\| ' CONTAINER=ALL/);
  assert.match(root, /GRANT EXECUTE ON SYS.DBMS_LOGMNR TO ' \|\| c_user \|\| ' CONTAINER=ALL/);
  assert.doesNotMatch(root, /START WITH \(\(owner/);
  assert.match(pdb, /START WITH \(\(owner/);
  assert.doesNotMatch(pdb, /CONTAINER=ALL/);
  assert.equal(sql.match(/^\/$/gm).length, 2);
});

test('object names keep quoted spellings and unsafe input falls back', () => {
  assert.deepEqual(oracleGrantObjectName('"Comm"."v_Mixed"'), { owner: 'Comm', name: 'v_Mixed' });
  assert.deepEqual(oracleGrantObjectName('PDB1.COMM.V1'), { owner: 'COMM', name: 'V1' });
  assert.equal(oracleGrantObjectName('bad name.x'), undefined);
  const sql = oracleGrantScript({ user: "x'; drop", objects: [{ source: "A.B'C", kind: 'table' }], mode: 'log' });
  assert.match(sql, /c_user\s+CONSTANT VARCHAR2\(128\) := 'TICDC_CAPTURE_USER';/);
  assert.match(sql, /还没有同步对象/);
  assert.equal(oracleGrantScriptFileName('sync/task 1', 'u'), 'oracle-grants-sync_task_1.sql');
  assert.equal(oracleGrantScriptFileName('', 'SMARTBCS'), 'oracle-grants-SMARTBCS.sql');
});

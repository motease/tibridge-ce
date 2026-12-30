// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import ts from 'typescript';

const source = await readFile(new URL('../src/sync/object-editor.ts', import.meta.url), 'utf8');
const javascript = ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022 } }).outputText;
const { isRowKey, rowKeyBehavior, rowKeyResumes, rowKeySupported, setRowKey, ROW_KEY, keyColumns, buildSyncObjects, filterCatalogObjects, prepareCatalog, setCatalogSelection, targetMappingIssues } = await import(`data:text/javascript;base64,${Buffer.from(javascript).toString('base64')}`);

test('prepareCatalog preserves saved mappings and supports add/remove', () => {
  const catalog = prepareCatalog(
    [{ name: 'db.kept', kind: 'table' }, { name: 'db.added', kind: 'table' }],
    [{ source: 'db.kept', kind: 'table', target_schema: 'target', target_table: 'renamed', columns: { old: 'fresh' } }, { source: 'db.missing', kind: 'table', target_schema: 'target', target_table: 'missing' }],
    'default_target',
  );
  assert.equal(catalog.length, 3);
  assert.equal(catalog[0].targetTable, 'renamed');
  assert.equal(catalog[0].columnsText, 'old=fresh');
  assert.equal(catalog[2].checked, true);
  catalog[0].checked = false;
  catalog[1].checked = true;
  catalog[1].key = 'id';
  const objects = buildSyncObjects(catalog, 'mysql');
  assert.deepEqual(objects.map(object => object.source), ['db.added', 'db.missing']);
});

test('target-owned columns default only for new supported objects and clearing round trips', () => {
  const catalog = prepareCatalog([{ name: 'APP.T', kind: 'table' }], [], 'app', 'oracle');
  catalog[0].checked = true;
  assert.equal(catalog[0].ignoredTargetColumnsText, 'data_upload_ts');
  assert.deepEqual(buildSyncObjects(catalog, 'oracle')[0].ignore_target_columns, ['data_upload_ts']);
  catalog[0].ignoredTargetColumnsText = 'data_upload_ts， remark\noperator';
  let saved = buildSyncObjects(catalog, 'oracle');
  assert.deepEqual(saved[0].ignore_target_columns, ['data_upload_ts', 'remark', 'operator']);
  assert.equal(prepareCatalog([], saved, 'app', 'oracle')[0].ignoredTargetColumnsText, 'data_upload_ts, remark, operator');
  catalog[0].ignoredTargetColumnsText = '';
  saved = buildSyncObjects(catalog, 'oracle');
  assert.deepEqual(saved[0].ignore_target_columns, []);
  assert.equal(prepareCatalog([], saved, 'app', 'oracle')[0].ignoredTargetColumnsText, '');
  delete saved[0].ignore_target_columns;
  assert.equal(prepareCatalog([], saved, 'app', 'oracle')[0].ignoredTargetColumnsText, '', 'legacy tasks keep their original behavior');
  const tidb = prepareCatalog([{ name: 'app.t', kind: 'table' }], [], 'target', 'tidb', false);
  tidb[0].checked = true;
  tidb[0].ignoredTargetColumnsText = 'data_upload_ts， remark';
  for (const mode of ['log', 'snapshot']) {
    const saved = buildSyncObjects(tidb, 'tidb', mode);
    assert.deepEqual(saved[0].ignore_target_columns, ['data_upload_ts', 'remark']);
    assert.equal(prepareCatalog([], saved, 'target', 'tidb', false)[0].ignoredTargetColumnsText, 'data_upload_ts, remark');
  }
});

test('target-owned columns reject key, mapping, marker and duplicate conflicts', () => {
  const catalog = prepareCatalog([{ name: 'APP.T', kind: 'table' }], [], 'app', 'oracle');
  const object = catalog[0];
  object.checked = true;
  object.key = 'ID';
  for (const [names, error] of [['id', /唯一键/], ['_cdc_row_key', /唯一键/], ['note,NOTE', /重复/], ['bad name', /无效/]]) {
    object.ignoredTargetColumnsText = names;
    assert.throws(() => buildSyncObjects(catalog, 'oracle'), error);
  }
  object.ignoredTargetColumnsText = 'remark';
  object.columnsText = 'SOURCE_REMARK=remark';
  assert.throws(() => buildSyncObjects(catalog, 'oracle'), /映射/);
  object.columnsText = '';
  object.softDelete = true;
  object.exchangeTypeColumn = 'remark';
  assert.throws(() => buildSyncObjects(catalog, 'oracle'), /标记/);
});

test('CE ordinary tables have no implicit target-owned columns and retain explicitly saved fields', () => {
  const orders = { name: 'demo.orders', kind: 'table' };
  const catalog = prepareCatalog([orders], [], 'demo', 'mysql', false);
  catalog[0].checked = true;
  assert.equal(catalog[0].ignoredTargetColumnsText, '');
  const [saved] = buildSyncObjects(catalog, 'mysql');
  assert.deepEqual(saved.ignore_target_columns, []);
  const edited = prepareCatalog([orders], [{ ...saved, ignore_target_columns: ['remark'] }], 'demo', 'mysql', false);
  assert.equal(edited[0].ignoredTargetColumnsText, 'remark');
  assert.deepEqual(buildSyncObjects(edited, 'mysql')[0].ignore_target_columns, ['remark']);
});

test('create and edit both expose the target-owned field control', async () => {
  const panel = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
  assert.equal((panel.match(/<SyncTargetColumns /g) || []).length, 2);
  const field = await readFile(new URL('../src/components/SyncTargetColumns.vue', import.meta.url), 'utf8');
  assert.match(field, /v-model="object.ignoredTargetColumnsText"/);
  assert.match(field, /aria-label="下游维护字段"/);
});

test('buildSyncObjects reports empty, duplicate target, and unsupported views', () => {
  assert.throws(() => buildSyncObjects([], 'mysql'), /至少选择/);
  const base = prepareCatalog([{ name: 'db.a', kind: 'table' }, { name: 'db.b', kind: 'table' }], [], 'target');
  for (const object of base) { object.checked = true; object.targetTable = 'SAME'; }
  base[1].targetSchema = 'TARGET';
  base[1].targetTable = 'same';
  assert.deepEqual(targetMappingIssues([
    { target_schema: '', target_table: 'orders' },
    { target_schema: 'target', target_table: 'SAME' },
    { target_schema: 'other', target_table: 'same' },
    { target_schema: 'TARGET', target_table: 'same' },
    { target_schema: 'target', target_table: '' },
  ]), ['missing', 'duplicate', '', 'duplicate', 'missing']);
  assert.throws(() => buildSyncObjects(base, 'mysql'), /同一张目标表/);
  base[1].targetTable = '  ';
  assert.throws(() => buildSyncObjects(base, 'mysql'), /需要填写目标/);
  assert.deepEqual(prepareCatalog([{ name: 'db.v', kind: 'view' }], [], 'target'), []);
  const legacy = [{ ...base[0], kind: 'view', checked: true }];
  assert.throws(() => buildSyncObjects(legacy, 'mysql'), /仅支持普通表/);
});

test('sync metadata needs individual opt-in, preserving legacy mappings and similar business names', () => {
  const names = ['external_source_checkpoint', 'external_source_incarnation', 'external_source_mssql_capture',
    'external_source_row_key_deletes', 'external_source_row_key_gates', 'external_source_watermarks',
    'external_source_snapshot_progress', 'external_source_oracle_dictionary', 'external_source_write_counters',
    'ES_SNAPSHOT_PROGRESS'];
  const metadata = names.map(name => ({name: 'postgres.public.' + name, kind: 'table'}));
  const business = ['db.external_source_checkpoint_archive', 'external_source_checkpoint.orders']
    .map(name => ({name, kind: 'table'}));
  const objects = prepareCatalog([...metadata, ...business], [], 'store');
  assert.deepEqual(filterCatalogObjects(objects, false).map(o => o.name), business.map(o => o.name));
  setCatalogSelection(filterCatalogObjects(objects, true), true);
  assert.equal(objects.filter(o => o.checked).length, business.length);
  objects[0].checked = true;
  const saved = buildSyncObjects(objects, 'postgres');
  assert.equal(saved.length, business.length + 1);
  const edited = prepareCatalog([...metadata, ...business], saved, 'store');
  assert.equal(edited[0].checked, true);
  assert.equal(edited[0].category, 'internal');
  assert.equal(edited[1].checked, false);
  setCatalogSelection(edited, false);
  assert.equal(edited.some(o => o.checked), false);
});

test('internal catalog objects are hidden by default and keep their explanation', () => {
  const catalog = prepareCatalog(
    [
      { name: 'MTPDB.BUSINESS.ORDERS', kind: 'table', category: 'business', selectable: true },
      { name: 'MTPDB.C##TIDTS_CDC.LOG_MINING_FLUSH', kind: 'table', category: 'internal', selectable: false, reason: 'TiCDC 内部控制表，不能作为同步对象' },
    ],
    [],
    'target',
  );
  assert.deepEqual(filterCatalogObjects(catalog, false).map(object => object.name), ['MTPDB.BUSINESS.ORDERS']);
  assert.equal(filterCatalogObjects(catalog, true).length, 2);
  assert.equal(catalog[1].category, 'internal');
  assert.equal(catalog[1].selectable, false);
  assert.equal(catalog[1].reason, 'TiCDC 内部控制表，不能作为同步对象');
});

test('bulk selection skips non-selectable internal objects', () => {
  const catalog = prepareCatalog(
    [
      { name: 'MTPDB.BUSINESS.ORDERS', kind: 'table', selectable: true },
      { name: 'MTPDB.C##TIDTS_CDC.LOG_MINING_FLUSH', kind: 'table', category: 'internal', selectable: false, reason: 'TiCDC 内部控制表，不能作为同步对象' },
    ],
    [],
    'target',
  );
  setCatalogSelection(catalog, true);
  assert.equal(catalog[0].checked, true);
  assert.equal(catalog[1].checked, false);
});

test('prepareCatalog keeps a legacy Oracle control table removable but not re-selectable', () => {
  const catalog = prepareCatalog(
    [
      { name: 'MTPDB.BUSINESS.ORDERS', kind: 'table', category: 'business', selectable: true },
      { name: 'MTPDB.C##TIDTS_CDC.LOG_MINING_FLUSH', kind: 'table', category: 'internal', selectable: false, reason: 'TiCDC 内部控制表，不能作为同步对象' },
    ],
    [
      { source: 'MTPDB.BUSINESS.ORDERS', kind: 'table', target_schema: 'target', target_table: 'orders' },
      { source: 'MTPDB.C##TIDTS_CDC.LOG_MINING_FLUSH', kind: 'table', target_schema: 'target', target_table: 'legacy_flush' },
    ],
    'target',
  );
  const legacy = catalog.find(object => object.name.endsWith('.LOG_MINING_FLUSH'));
  assert.ok(legacy);
  assert.equal(legacy.checked, true);
  setCatalogSelection([legacy], false);
  assert.equal(legacy.checked, false);
  setCatalogSelection([legacy], true);
  assert.equal(legacy.checked, false);
  assert.deepEqual(buildSyncObjects(catalog, 'oracle').map(object => object.source), ['MTPDB.BUSINESS.ORDERS']);
});

test('watermark tasks take tables with an optional watermark column and key', () => {
  const catalog = prepareCatalog(
    [{ name: 'db.a', kind: 'table' }, { name: 'db.b', kind: 'table' }],
    [{ source: 'db.a', kind: 'table', target_schema: 't', target_table: 'a', watermark: 'updated_at' }],
    't',
  );
  assert.equal(catalog[0].watermark, 'updated_at');
  catalog[1].checked = true;
  catalog[1].key = 'id, seq';
  const objects = buildSyncObjects(catalog, 'oracle', 'watermark');
  assert.equal(objects[0].watermark, 'updated_at');
  assert.equal(objects[1].watermark, undefined);
  assert.deepEqual(objects[1].key, ['id', 'seq']);
  const snapshot = buildSyncObjects(catalog, 'oracle', 'snapshot');
  assert.equal(snapshot[0].watermark, undefined);
  assert.equal(snapshot[1].key, undefined);
  // a log task drops the watermark columns and keeps its own key rules
  assert.equal(buildSyncObjects(catalog, 'oracle')[0].watermark, undefined);
  assert.equal(buildSyncObjects(catalog, 'oracle')[1].key, undefined);
});




test('row key replaces the key of an object and restores it', () => {
  const [table] = prepareCatalog([{ name: 'db.v', kind: 'table' }], [], 'target');
  table.checked = true;
  table.key = 'MDTRT_SN, INVONO';
  setRowKey(table, true);
  assert.equal(table.key, ROW_KEY);
  assert.ok(isRowKey(table.key));
  assert.deepEqual(buildSyncObjects([table], 'oracle', 'watermark')[0].key, [ROW_KEY]);
  // the key it had orders the copy; the mapping keeps it as snapshot_key
  assert.equal(table.snapshotKey, 'MDTRT_SN, INVONO');
  assert.deepEqual(buildSyncObjects([table], 'oracle', 'watermark')[0].snapshot_key, ['MDTRT_SN', 'INVONO']);
  table.snapshotKey = '';
  assert.equal(buildSyncObjects([table], 'oracle', 'watermark')[0].snapshot_key, undefined);
  table.snapshotKey = 'MDTRT_SN';
  setRowKey(table, false);
  assert.equal(table.key, 'MDTRT_SN, INVONO');
  assert.equal(buildSyncObjects([table], 'oracle', 'watermark')[0].snapshot_key, undefined, 'only a row key resumes by it');
  assert.ok(!isRowKey('_CDC_ROW_KEY, id'));
  assert.ok(isRowKey(' _CDC_ROW_KEY '));
});

test('row key is offered where log CDC follows or the watermark source copies the object', () => {
  assert.ok(rowKeySupported('mysql', 'table', 'watermark'));
  // a hand-over repairs the tables as of the point the log starts from
  assert.ok(rowKeySupported('oracle', 'table', 'hybrid'));
  assert.ok(rowKeySupported('oracle', 'table', 'hybrid', true));
  for (const engine of ['oracle', 'mssql', 'mysql', 'postgres']) {
    assert.ok(rowKeySupported(engine, 'table', 'log'), `${engine} log table`);
  }
  assert.ok(rowKeySupported('dameng', 'table', 'log'));
  assert.ok(!rowKeySupported('tidb', 'table', 'log'));
  assert.match(rowKeyBehavior('log'), /跟随增量/);
  assert.match(rowKeyBehavior('watermark', 'table'), /只做全量/);
  assert.match(rowKeyBehavior('hybrid', 'table'), /交给日志 CDC/);
  assert.match(rowKeyBehavior('snapshot'), /只做全量/);
  assert.ok(!rowKeyResumes('log') && rowKeyResumes('watermark') && rowKeyResumes('hybrid') && rowKeyResumes('snapshot'));
  for (const mode of ['log','hybrid','snapshot','watermark']) assert.equal(rowKeySupported('oracle', 'view', mode), false);
});

test('log CDC tasks keep the row key of tables and drop the snapshot key', () => {
  const [table] = prepareCatalog([{ name: 'APP.T', kind: 'table' }], [], 'target');
  table.checked = true;
  assert.equal(buildSyncObjects([table], 'oracle', 'log')[0].key, undefined, 'an Oracle log table takes the source key');
  table.key = 'ID';
  setRowKey(table, true);
  const [object] = buildSyncObjects([table], 'oracle', 'log');
  assert.deepEqual(object.key, [ROW_KEY]);
  assert.equal(object.snapshot_key, undefined, 'log CDC does not resume a copy by it');
  assert.deepEqual(buildSyncObjects([table], 'oracle', 'watermark')[0].snapshot_key, ['ID']);
});


test('soft delete defaults off and round-trips through create, edit and clone', () => {
  const catalog = prepareCatalog([{ name: 'db.t', kind: 'table' }], [], 'target');
  catalog[0].checked = true;
  assert.equal(catalog[0].softDelete, false);
  assert.equal(buildSyncObjects(catalog, 'mysql')[0].exchange_type, undefined);
  catalog[0].softDelete = true;
  catalog[0].exchangeTypeColumn = ' operation ';
  const saved = buildSyncObjects(catalog, 'mysql');
  assert.deepEqual(saved[0].exchange_type, { column: 'operation', soft_delete: true });
  const edited = prepareCatalog([], saved, 'target');
  assert.equal(edited[0].softDelete, true);
  assert.equal(edited[0].exchangeTypeColumn, 'operation');
  assert.deepEqual(buildSyncObjects(edited, 'mysql')[0].exchange_type, saved[0].exchange_type);
  edited[0].softDelete = false;
  assert.equal(JSON.parse(JSON.stringify(buildSyncObjects(edited, 'mysql')))[0].exchange_type, undefined);
  assert.equal(prepareCatalog([], [{ ...saved[0], exchange_type: {} }], '')[0].exchangeTypeColumn, 'exchange_type');
  assert.equal(prepareCatalog([], [{ ...saved[0], exchange_type: { soft_delete: false } }], '')[0].softDelete, false);
});

test('soft delete rejects incompatible modes and invalid marker mappings', () => {
  const make = () => prepareCatalog([], [{ source: 'db.v', kind: 'table', target_schema: 't', target_table: 'v', key: ['id'], exchange_type: {} }], 't');
  for (const engine of ['tidb']) assert.throws(() => buildSyncObjects(make(), engine), /不支持软删除/);
  const rowKey = make(); rowKey[0].key = ROW_KEY;
  for (const engine of ['oracle', 'mysql', 'postgres', 'mssql']) {
    const [object] = buildSyncObjects(rowKey, engine);
    assert.deepEqual(object.key, [ROW_KEY]);
    assert.deepEqual(object.exchange_type, { column: 'exchange_type', soft_delete: true });
  }
  for (const column of ['', 'bad-name', 'x'.repeat(65)]) {
    const catalog = make(); catalog[0].exchangeTypeColumn = column;
    assert.throws(() => buildSyncObjects(catalog, 'mysql'), /有效的操作标记列/);
  }
  const key = make(); key[0].exchangeTypeColumn = 'ID';
  assert.throws(() => buildSyncObjects(key, 'mysql'), /唯一键/);
  const mapped = make(); mapped[0].columnsText = 'name=EXCHANGE_TYPE';
  assert.throws(() => buildSyncObjects(mapped, 'mysql'), /不能映射源字段/);
});


test('switching from CDC to full copy submits only the table mapping', () => {
  const [object] = prepareCatalog([{ name: 'db.t', kind: 'table' }], [], 'copy');
  Object.assign(object, { checked: true, key: ROW_KEY, snapshotKey: 'id', softDelete: true, watermark: 'updated_at' });
  const [full] = buildSyncObjects([object], 'mysql', 'snapshot');
  assert.equal(full.target_table, 't');
  for (const field of ['key', 'snapshot_key', 'watermark', 'exchange_type']) assert.equal(full[field], undefined, field);
  const [log] = buildSyncObjects([object], 'mysql', 'log');
  assert.deepEqual(log.key, [ROW_KEY]);
  assert.equal(log.exchange_type.soft_delete, true);
});

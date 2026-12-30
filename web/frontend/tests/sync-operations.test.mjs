// Copyright 2026 TenSafe, Inc.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import { randomUUID } from 'node:crypto';
import ts from 'typescript';
import { computed, nextTick, reactive, ref, watch } from 'vue';

const source = await readFile(new URL('../src/components/SyncPanel.vue', import.meta.url), 'utf8');
const script = source.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1];
const ast = ts.createSourceFile('SyncPanel.ts', script, ts.ScriptTarget.Latest, true);
function panel(names, bindings) {
  if (names.some(name => ['setTargetEngine', 'createTask', 'nativeCrossTarget'].includes(name))) {
    names = [...names, 'formSnapshot', 'formNativeTiDB'];
  }
  const selected = ast.statements.filter(node =>
    ts.isFunctionDeclaration(node) && names.includes(node.name?.text) ||
    ts.isVariableStatement(node) && node.declarationList.declarations.some(item => names.includes(item.name.getText(ast))) ||
    names.includes('taskPageQuery') && node.getText(ast).startsWith('watch([taskListMode, taskPageQuery],') ||
    names.includes('resetDetailRead') && node.getText(ast).startsWith('watch([taskDetailScope, detailTab],') ||
    names.includes('historyScope') && node.getText(ast).startsWith('watch(historyScope,') ||
    names.includes('objectListPage') && /^watch\((?:objectListPageCount|\[objectEditFilter)/.test(node.getText(ast)) ||
    names.includes('captureModeSupport') && node.getText(ast).startsWith('watch(() => captureModeSupport(form.captureMode),'),
  ).map(node => node.getText(ast)).join('\n');
  const js = ts.transpileModule(selected, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
  const context = vm.createContext({ communityEdition: false, ...bindings, ref, computed, watch, crypto: {randomUUID} });
  vm.runInContext(js, context);
  return context;
}

test('native write trends keep missing samples as gaps, observed zeros and no incremental-only full totals', () => {
  const points = [
    { state: 'running', full_synced_rows: 0 },
    { state: 'running', incremental_rows_per_second: 0, incremental_bytes: 0, incremental_bytes_per_second: 0 },
    { state: 'paused', incremental_rows_per_second: 3, incremental_bytes: 11, incremental_bytes_per_second: 3 },
    { state: 'running', incremental_rows_per_second: 2, incremental_bytes: 19, incremental_bytes_per_second: 8, write_counters_partial: true },
  ];
  const metricsTask = ref({ engine: 'tidb', incremental: { resolved: '471494596904615952' } });
  const page = panel(['taskSnapshot', 'isNativeCDC', 'rowHistorySeries', 'byteHistorySeries', 'throughputHistorySeries'], {
    metricHistory: ref({ points }), statistics: ref(null), metricsTask, taskTargetLabel: () => 'PG',
    intentionallyInactive: state => state === 'paused',
  });
  const series = name => JSON.parse(vm.runInContext('JSON.stringify(' + name + '.value)', page));
  assert.deepEqual(series('throughputHistorySeries')[0].data, [null, 0, null, 2]);
  assert.deepEqual(series('byteHistorySeries').map(item => item.data), [[null, 0, 11, null], [null, 0, null, 8]]);
  assert.deepEqual(series('rowHistorySeries').map(item => item.name), ['增量写入速率']);
  for (const target_engine of ['tidb', 'oracle', 'mysql', 'postgres', 'sqlserver']) {
    metricsTask.value = { engine: 'tidb', target_engine };
    assert.equal(vm.runInContext('isNativeCDC.value', page), true);
    assert.equal(series('rowHistorySeries')[0].name, '全量累计写入');
  }
  for (const task of [{ engine: 'tidb', full_sync_only: true }, { engine: 'tidb', capture_mode: 'snapshot' }, { engine: 'mysql' }]) {
    metricsTask.value = task;
    assert.equal(vm.runInContext('isNativeCDC.value', page), false);
  }
});

test('CE opens ordinary task creation without reading an old workflow draft', () => {
  const routes = [];
  const props = { canManage: true };
  const page = panel(['taskListFocus', 'openTaskCreation'], {
    props, emit: (_, path) => routes.push(path),
  });
  page.openTaskCreation();
  props.canManage = false;
  page.openTaskCreation();
  assert.deepEqual(routes, ['/sync/tasks/new']);
  assert.doesNotMatch(source, /SyncWorkflow|sync-workflow-navigation|\/workflow-runs/);
});

test('configured objects and editable catalog search across pages and keep off-page edits', async () => {
  const objects = Array.from({ length: 21 }, (_, i) => ({
    source: 'sales.order' + i, target_schema: 'archive', target_table: 'copy' + i,
  }));
  const selectedTask = ref({ state: 'stopped', objects });
  const catalog = ref(objects.map(o => ({ name: o.source, targetSchema: o.target_schema, targetTable: o.target_table, checked: false, kind: 'table' })));
  const term = ref(''), open = ref(false);
  const ctx = panel(['objectListPage', 'objectListPageSize', 'editingTaskObjects', 'objectSearchTerm', 'matchesObjectSearch',
    'displayedObjects', 'configuredObjects', 'visibleObjectEditCatalog', 'objectListTotal', 'objectListPageCount', 'objectPageItems',
    'pagedConfiguredObjects', 'pagedObjectEditCatalog'], {
    selectedTask, addingTable: ref(false), objectEditorOpen: open, objectEditCatalog: catalog, objectEditFilter: term, objectEditSchema: ref(''),
  });
  const run = code => vm.runInContext(code, ctx);
  assert.equal(run('pagedConfiguredObjects.value.length'), 10);
  run('objectListPage.value = 3');
  assert.equal(run('pagedConfiguredObjects.value[0].target_table'), 'copy20');
  selectedTask.value.added_tables = [{ object: selectedTask.value.objects.pop() }];
  await nextTick();
  assert.equal(run('pagedConfiguredObjects.value[0].target_table'), 'copy20');
  selectedTask.value.added_tables = [];
  await nextTick();
  assert.equal(run('objectListPage.value'), 2);
  term.value = ' ARCHIVE.Copy19 ';
  await nextTick();
  assert.equal(run('objectListPage.value'), 1);
  assert.equal(run('pagedConfiguredObjects.value[0].source'), 'sales.order19');
  term.value = 'absent';
  await nextTick();
  assert.equal(run('objectListTotal.value'), 0);
  open.value = true;
  term.value = 'sales.order';
  await nextTick();
  run('pagedObjectEditCatalog.value[0].checked = true; objectListPage.value = 3; pagedObjectEditCatalog.value[0].checked = true');
  term.value = 'Archive.Copy20';
  await nextTick();
  assert.equal(run('pagedObjectEditCatalog.value[0].name'), 'sales.order20');
  assert.deepEqual(catalog.value.filter(o => o.checked).map(o => o.name), ['sales.order0', 'sales.order20']);
});

test('object review shows the requested MySQL database and keeps multi-schema databases browsable', () => {
  const form = reactive({ engine: 'mysql', sourceAddress: 'source:3306', sourceUser: 'reader',
    sourcePassword: '', sourceInstance: '', sourceDatabase: ' sales ', sourceDataSourceID: 'saved' });
  const page = panel(['sourceCatalogDatabase', 'sourceEndpoint', 'sourceOverrideFields'], { form });
  const scope = () => vm.runInContext('sourceCatalogDatabase.value', page);
  for (const engine of ['mysql', 'tidb']) {
    form.engine = engine;
    form.sourceDatabase = ' sales ';
    assert.equal(scope(), 'sales');
    assert.equal(page.sourceEndpoint().database, scope());
    assert.ok(page.sourceOverrideFields().includes('database'));
    form.sourceDatabase = '';
    assert.equal(scope(), '');
    assert.equal(page.sourceEndpoint().database, '');
  }
  for (const engine of ['postgres', 'mssql']) {
    form.engine = engine;
    form.sourceDatabase = 'sales';
    assert.equal(scope(), '');
    assert.equal(page.sourceEndpoint().database, 'sales');
  }
  assert.match(source, /<select v-if="sourceCatalogDatabase" disabled[^>]*><option>{{ sourceCatalogDatabase }}/);
});

test('creating a task opens preflight when clearing the password invalidates the catalog', async () => {
  const form = reactive({});
  const opened = [];
  const requests = [];
  const page = panel(['taskFormDefaults', 'createCatalogGeneration', 'createTask'], {
    form, oracleDefaults: { address: '', service: '', pdb: '' },
    mode: ref('create'), canCreatePipeline: ref(true), busy: ref(''), error: ref(''),
    createCatalogLoading: ref(false), createReviewMappings: ref([{}]), createReviewIssueCount: ref(0),
    availableTargetEngines: ref(['mysql']), nativeCrossTarget: ref(false), catalog: ref([]),
    capabilities: ref(null), recoveryCapability: ref(null), isWatermark: ref(false), createSliceRowsActive: ref(false),
    captureModeSupport: () => true, buildSyncObjects: () => [{ kind: 'table' }],
    sourceOverrideFields: () => [], targetOverrideFields: () => [],
    sourceEndpoint: () => ({ password: form.sourcePassword }), targetEndpoint: () => ({ password: form.targetPassword }),
    createParallelReady: ref(true), submittedPolicies: () => ({ objectFailurePolicy: 'stop', schemaRecovery: 'off' }),
    selfHealConfig: () => ({}), loadTasks: async () => {}, signal: () => {},
    openDetail: async (...args) => opened.push(args), fail: error => { throw error; },
    async syncAPI(path, method, payload) {
      assert.equal(payload.snapshot_concurrency, 4);
      requests.push([path, method]);
      return path === '/tasks/baselines' ? [] : { id: 'mysql-sync' };
    },
  });
  Object.assign(form, vm.runInContext('taskFormDefaults', page), {
    engine: 'mysql', targetEngine: 'mysql', snapshotConcurrency: 4, name: '测试任务', sourcePassword: 'source-test', targetPassword: 'target-test',
  });
  const stop = watch(() => form.sourcePassword, () => vm.runInContext('createCatalogGeneration++', page), { flush: 'sync' });
  try {
    await page.createTask();
    assert.deepEqual(requests, [['/tasks/baselines', 'POST'], ['/tasks', 'POST']]);
    assert.deepEqual(opened, [['mysql-sync', 'preflight']]);
    assert.equal(form.sourcePassword, '');
    assert.equal(form.targetPassword, '');
  } finally {
    stop();
  }
});

test('incremental-only wizard freezes the exact TiDB preview, skips baseline import and requires confirmation', async () => {
  const form = reactive({});
  const calls = [];
  const busy = ref('');
  const resolvedPoint = ref(null);
  const exact = '471468400553230378';
  const createNamesReady = ref(false);
  const page = panel(['taskFormDefaults', 'createCatalogGeneration', 'createTask', 'resolutionVersion'], {
    form, createNamesReady, oracleDefaults: { address: '', service: '', pdb: '' },
    mode: ref('create'), canCreatePipeline: ref(true), busy, error: ref(''),
    createCatalogLoading: ref(false), createReviewMappings: ref([{}]), createReviewIssueCount: ref(0),
    availableTargetEngines: ref(['oracle']), nativeCrossTarget: ref(true), catalog: ref([]),
    capabilities: ref(null), recoveryCapability: ref(null), isWatermark: ref(false), createSliceRowsActive: ref(false),
    captureModeSupport: () => true, buildSyncObjects: () => [{ kind: 'table', source: 'sales.orders' }],
    sourceOverrideFields: () => [], targetOverrideFields: () => [],
    sourceEndpoint: () => ({}), targetEndpoint: () => ({}), validNativeTimeZone: z => z === 'UTC',
    createParallelReady: ref(true), submittedPolicies: () => ({ objectFailurePolicy: 'stop', schemaRecovery: 'off' }),
    selfHealConfig: () => ({}), loadTasks: async () => {}, signal: () => {}, preflight: ref(null),
    openDetail: async () => {}, fail: e => { throw e; },
    startPoint: ref({mode: 'current', baseline_confirmed: false}), resolvedPoint, startRequest: (_, start) => start,
    async syncAPI(path, method, payload) {
      calls.push(path);
      assert.equal(method, 'POST');
      assert.equal(payload.target_table_mode, 'existing');
      assert.equal(payload.capture_mode, 'log');
      assert.equal(payload.target_engine, 'oracle');
      if (path === '/incremental/resolve') return { mode: 'current', resolved: exact, proof: 'preview', identity: 'tidb:123' };
      assert.equal(payload.incremental.resolved, exact);
      assert.equal(payload.incremental.proof, 'preview');
      assert.equal(payload.incremental.baseline_confirmed, true);
      return { id: 'tidb-cdc' };
    },
  });
  Object.assign(form, vm.runInContext('taskFormDefaults', page), {
    engine: 'tidb', targetEngine: 'oracle', targetTableMode: 'existing', name: 'orders', incrementalOnly: true,
  });
  await page.createTask(true);
  assert.deepEqual(calls, []);
  createNamesReady.value = true;
  await page.createTask(true);
  await assert.rejects(page.createTask(), /请先解析起点并确认目标基线/);
  resolvedPoint.value.baseline_confirmed = true;
  await page.createTask();
  assert.deepEqual(calls, ['/incremental/resolve', '/tasks']);
});

test('only standalone incremental creation requests a catalog name check and uses the selected endpoints', () => {
  const form = reactive({
    id: 'case', name: 'case', engine: 'tidb', targetEngine: 'postgres', incrementalOnly: false,
    sourceDataSourceID: 'tidb-src', targetDataSourceID: 'pg-dst', tidbTimeZone: 'UTC', tidbCDCAddress: 'cdc', tidbPDAddress: 'pd',
  });
  const row = { source: 's.t', kind: 'table', target_schema: 's', target_table: 'MyTable', issue: '' };
  const mode = ref('create');
  const page = panel(['targetNameRequest'], {
    form, mode, createStep: ref(3), canCreatePipeline: ref(true), createCatalogLoading: ref(false),
    createReviewMappings: ref([row]), createReviewIssueCount: ref(0),
    sourceOverrideFields: () => [], targetOverrideFields: () => [],
    sourceEndpoint: () => ({ address: 'src' }), targetEndpoint: () => ({ address: 'dst' }),
  });
  const input = () => vm.runInContext('targetNameRequest.value', page);
  assert.equal(input(), null);
  form.incrementalOnly = true;
  for (const engine of ['mysql', 'tidb', 'oracle', 'mssql', 'postgres']) {
    form.targetEngine = engine;
    assert.equal(input().target_engine, engine);
    assert.equal(input().source.address, 'src');
    assert.equal(input().target.address, 'dst');
    assert.equal(input().target_table_mode, 'existing');
    assert.equal(input().objects[0].target_table, 'MyTable');
    assert.equal(input().objects[0].issue, undefined);
  }
  mode.value = 'detail';
  assert.equal(input(), null);
});

test('failed task mapping repair saves only the reviewed names and current proof, with no start or rebase', async () => {
  const id = 'tidb_to_pg';
  const calls = [], editNamesReport = ref(), editNamesID = ref(id);
  const item = { source: 's.t', target_schema: 's', target_table: 'MyTable' };
  const report = { items: [{ ...item, status: 'matched' }], changed: 1, unresolved: 0, proof: 'fresh' };
  const selectedTask = ref({ id, can_edit_target_names: false, objects: [{ ...item, target_table: 'mytable' }] });
  const page = panel(['canEditTargetNames', 'submitTargetNames', 'cancelTargetNames'], {
    selectedTask, canManageSelectedTask: ref(true), editNamesID, editNamesReport, taskDetailScope: ref(id),
    checkTargetReport: r => r, busy: ref(''), error: ref(''), taskPreflight: ref({}), loadTasks: async () => {},
    signal: () => {}, fail: e => { throw e; },
    async syncAPI(path, method, body) {
      calls.push({ path, body });
      assert.equal(method, 'POST');
      return report;
    },
  });
  await page.submitTargetNames([]);
  assert.equal(calls.length, 0);
  selectedTask.value.can_edit_target_names = true;
  await page.submitTargetNames([]);
  await page.submitTargetNames([item], 'outdated');
  assert.equal(calls.length, 1);
  await page.submitTargetNames([item], 'fresh');
  assert.deepEqual(JSON.parse(JSON.stringify(calls)), [
    { path: '/tasks/tidb_to_pg/target-names-preview', body: { objects: [] } },
    { path: '/tasks/tidb_to_pg/target-names-save', body: { objects: [item], proof: 'fresh' } },
  ]);
  assert.equal(editNamesID.value, '');
});

test('editing an expired start requires a fresh confirmed preview and never starts the task', async () => {
  const calls = [], editPreview = ref(null), id = 'return_saved', editStartID = ref(id);
  const busy = ref(''), selectedTask = ref({id, engine:'tidb', can_edit_incremental_start:true});
  const page = panel(['canEditStart','cancelStartEdit','submitStartEdit'], {
    canManageSelectedTask:ref(true), selectedTask, editStartID, editPreview, taskDetailScope:ref(id),
    busy, error:ref(''), editPoint:ref({mode:'current'}), startRequest:(_,v) => v,
    taskPreflight:ref(null), loadTasks:async () => {}, signal:() => {}, fail:e => { throw e; },
    async syncAPI(path,method,data) {
      assert.equal(method,'POST');
      calls.push(path);
      if (path.endsWith('/incremental-preview')) return {mode:'current',resolved:'471492635372552219',proof:'signed',gc_safe_point:'471492635372552218'};
      assert.equal(data.baseline_confirmed,true);
      assert.equal(data.proof,'signed');
      if (calls.length === 2) throw new Error('GC advanced');
      return data;
    },
  });
  await page.submitStartEdit(false);
  await page.submitStartEdit(true);
  assert.equal(calls.length,1);
  editPreview.value.baseline_confirmed=true;
  await assert.rejects(page.submitStartEdit(true), /GC advanced/);
  assert.equal(editPreview.value,null);
  assert.equal(editStartID.value,id);
  await page.submitStartEdit(false);
  editPreview.value.baseline_confirmed=true;
  await page.submitStartEdit(true);
  assert.equal(editStartID.value,'');
  assert.deepEqual(calls, Array(2).fill(['/tasks/return_saved/incremental-preview','/tasks/return_saved/incremental-start']).flat());
});

test('CE reports ordinary table sync and comparison independently through a capability check', async () => {
  const form = reactive({ engine: 'oracle' });
  let resolve, reject, requests = 0;
  const page = panel(['capabilities', 'capabilitiesLoading', 'capabilitiesRequest', 'capabilityError', 'engineReadiness',
    'ordinaryTableReadiness', 'sourceTableReadiness', 'loadCapabilities'], {
    form, Error,
    syncAPI(path) {
      assert.equal(path, '/capabilities');
      requests++;
      return new Promise((ok, fail) => { resolve = ok; reject = fail; });
    },
  });
  const check = (engine, capability = 'sync') => vm.runInContext(
    `ordinaryTableReadiness.value.find(item => item.engine === '${engine}').${capability}.label`, page);
  assert.equal(check('oracle'), '待检测');
  const request = page.loadCapabilities();
  assert.equal(check('oracle'), '检测中');
  assert.equal(page.loadCapabilities(), request);
  assert.equal(requests, 1);
  resolve({
    table_sync_ready: true, compare_ready: false, view_sync_ready: false,
    mssql_table_sync_ready: false, mssql_compare_ready: true, mssql_view_sync_ready: true,
  });
  await request;
  assert.equal(check('oracle'), '就绪');
  assert.equal(check('oracle', 'compare'), '不可用');
  assert.equal(check('mssql'), '不可用');
  assert.equal(check('mssql', 'compare'), '就绪');
  form.engine = 'mysql';
  assert.equal(vm.runInContext('sourceTableReadiness.value', page), undefined);
  const failure = page.loadCapabilities();
  assert.equal(check('mssql'), '检测中');
  reject(new Error('检查请求失败'));
  await failure;
  assert.equal(check('oracle'), '检测失败');
  assert.equal(check('mssql', 'compare'), '检测失败');
});

test('CE version cards and ordinary table readiness exclude view information', () => {
  assert.doesNotMatch(source, /ViewCDC 版本|ViewCDC：/);
  assert.match(source, /<div v-if="communityEdition" class="sync-readiness-body">\s*<p v-for="item in ordinaryTableReadiness"/);
  assert.match(source, /<div v-else-if="communityEdition && sourceTableReadiness" class="sync-capabilities">/);
  assert.match(source, /formatServiceTime\(runtimeInfo.server_time, runtimeInfo.timezone\)/);
});

test('service time follows the server zone and preserves its reported offset as a fallback', async () => {
  const timeSource = await readFile(new URL('../src/utils/time.ts', import.meta.url), 'utf8');
  const timeJS = ts.transpileModule(timeSource, { compilerOptions: { module: ts.ModuleKind.ESNext } }).outputText;
  const { formatServiceTime } = await import(`data:text/javascript;base64,${Buffer.from(timeJS).toString('base64')}`);
  assert.match(formatServiceTime('2026-11-26T06:07:00Z', 'Asia/Shanghai'), /14:07:00$/);
  assert.match(formatServiceTime('2026-11-26T14:07:00+08:00', 'UTC'), /06:07:00$/);
  assert.equal(formatServiceTime('2026-11-26T14:07:00+08:00', 'Local'), '2026-11-26 14:07:00+08:00');
});

test('CE create routes open a fresh wizard and preserve edits when reapplied', async () => {
  const props = { section: 'tasks', routePath: '/sync/tasks/new' };
  const mode = ref('tasks');
  const createStep = ref(3);
  const capabilities = ref(null);
  const page = panel([
    'taskFormDefaults', 'form', 'initializeCreate', 'setEngine', 'setTargetEngine', 'setCaptureMode', 'supportsWatermark', 'captureModeSupport', 'applyPanelRoute', 'initializedCreatePath',
    'createRouteGeneration', 'manualTargetEntry', 'prefilledSourceEntry', 'isTaskDataSource', 'engineOptions', 'availableTargetEngines',
  ], {
    communityEdition: true,
    props, mode, createStep, reactive, URL, window: { location: { origin: 'http://example.test' } },
    oracleDefaults: { address: '', service: '', pdb: '' },
    routeReady: false, error: ref(''), pdbs: ref([]), capabilities, defaultHandoffForm: {},
    sourceValidationAttempted: ref(false), targetValidationAttempted: ref(false), clearCreateCatalog: () => {},
    resetCapturePolicies: () => {}, normalizeCapturePolicies: () => {},
    dataSources: ref([
      { id: 'pg', name: '示例源库', type: 'postgres', enabled: true },
      { id: 'target', type: 'mssql', enabled: true },
    ]),
    loadDataSources: async isCurrent => isCurrent(), applySourceDataSource: () => {}, applyTargetDataSource: () => {},
    loadCapabilities: async () => { capabilities.value = { target_engines: ['mssql', 'tidb'] }; },
  });
  const form = vm.runInContext('form', page);
  await page.applyPanelRoute();
  assert.equal(mode.value, 'create');
  assert.equal(createStep.value, 1);
  assert.match(form.id, /^oracle_sync_\d+$/);

  form.name = '未提交任务';
  form.sourcePassword = 'example-source';
  form.targetPassword = 'example-target';
  createStep.value = 2;
  await page.applyPanelRoute();
  assert.equal(form.name, '未提交任务');
  assert.equal(createStep.value, 2);

  props.routePath = '/sync/tasks';
  await page.applyPanelRoute();
  assert.equal(mode.value, 'tasks');
  props.routePath = '/sync/tasks/new?source=pg&target=target';
  await page.applyPanelRoute();
  assert.equal(mode.value, 'create');
  assert.equal(createStep.value, 1);
  assert.equal(form.engine, 'postgres');
  assert.equal(form.sourceDataSourceID, 'pg');
  assert.equal(form.targetDataSourceID, 'target');
  assert.equal(form.targetEngine, 'mssql');
  assert.equal(form.targetTableMode, 'existing');
  assert.equal(form.sourcePassword, '');
  assert.equal(form.targetPassword, '');
  assert.equal(form.name, '示例源库 同步');

  capabilities.value = {};
  props.routePath = '/sync/tasks/new?source=pg&target=target&from=tasks';
  await page.applyPanelRoute();
  assert.equal(form.targetEngine, 'tidb');
  assert.equal(form.targetDataSourceID, '');

  props.routePath = '/sync/tasks/new?capture=snapshot';
  await page.applyPanelRoute();
  assert.equal(form.captureMode, 'log');
  capabilities.value = { table_snapshot_ready: true };
  props.routePath = '/sync/tasks/new?capture=snapshot&from=tasks';
  await page.applyPanelRoute();
  assert.equal(form.captureMode, 'snapshot');
});

test('the five targets are independent of the source and use matching saved connections and endpoint fields', () => {
  const capabilities = ref({ watermark_ready: true });
  const dataSources = ref([
    { id: 'pg', enabled: true, type: 'postgres', endpoint: { address: 'pg:5432', user: 'writer', database: 'catalog' } },
    { id: 'oracle', enabled: true, type: 'oracle', endpoint: { address: 'ora:1521', user: 'APP', service: 'ROOT', pdb: 'APP', pdb_service: 'APP_SVC' } },
    { id: 'old', enabled: false, type: 'postgres', endpoint: { address: 'legacy:5432', user: 'old', database: 'catalog' } },
  ]);
  const page = panel([
    'taskFormDefaults', 'form', 'setEngine', 'setTargetEngine', 'setCaptureMode', 'supportsWatermark',
    'captureModeSupport', 'engineOptions', 'availableTargetEngines', 'availableTargetDataSources', 'applyTargetDataSource',
    'targetEndpoint', 'targetOverrideFields', 'nativeCrossTarget', 'sourceStepErrors',
  ], {
    dataSources, reactive, oracleDefaults: { address: '', service: '', pdb: '' },
    pdbs: ref([]), capabilities, error: ref(''),
    targetValidationAttempted: ref(false), manualTargetEntry: ref(false), fastTargetSelection: ref(false),
    clearCreateCatalog() {}, normalizeCapturePolicies() {}, connectionErrors: () => ({}),
  });
  const form = vm.runInContext('form', page);
  const value = expression => JSON.parse(vm.runInContext(`JSON.stringify(${expression})`, page));
  assert.deepEqual(value('engineOptions'), ['oracle', 'mysql', 'postgres', 'mssql', 'tidb']);
  assert.equal(form.targetEngine, 'tidb');
  assert.deepEqual(value('availableTargetEngines.value'), ['tidb']);
  page.setTargetEngine('postgres');
  assert.equal(form.targetEngine, 'tidb');
  capabilities.value = { watermark_ready: true, target_engines: ['oracle', 'mysql', 'postgres', 'mssql', 'tidb'] };
  assert.deepEqual(value('availableTargetEngines.value'), ['oracle', 'mysql', 'postgres', 'mssql', 'tidb']);
  form.schemaRecovery = 'follow';
  form.captureMode = 'watermark';
  form.targetPassword = 'previous';
  page.setTargetEngine('postgres');
  assert.equal(form.engine, 'oracle');
  assert.equal(form.targetPassword, '');
  assert.equal(form.targetTableMode, 'existing');
  assert.equal(form.captureMode, 'log');
  assert.equal(form.schemaRecovery, 'off');
  assert.deepEqual(value('availableTargetDataSources.value.map(entry => entry.id)'), ['pg']);
  form.targetDataSourceID = 'pg';
  page.applyTargetDataSource();
  form.targetPassword = 'override';
  page.setEngine('postgres');
  page.setTargetEngine('postgres');
  assert.equal(form.targetDataSourceID, 'pg');
  assert.deepEqual(value('targetEndpoint()'), { address: 'pg:5432', user: 'writer', password: 'override', database: 'catalog' });
  assert.deepEqual(value('targetOverrideFields()'), ['address', 'user', 'database']);
  page.setTargetEngine('oracle');
  form.targetDataSourceID = 'oracle';
  page.applyTargetDataSource();
  assert.deepEqual(value('targetEndpoint()'), { address: 'ora:1521', user: 'APP', password: '', service: 'APP_SVC' });
  assert.deepEqual(value('targetOverrideFields()'), ['address', 'user', 'service']);
  page.setEngine('tidb');
  assert.equal(form.targetEngine, 'oracle');
  assert.equal(form.targetTableMode, 'auto');
  form.tidbTimeZone = 'Asia/Shanghai';
  assert.match(page.sourceStepErrors().tidbTimeZone, /UTC/);
  form.tidbTimeZone = 'UTC';
  assert.equal(page.sourceStepErrors().tidbTimeZone, undefined);
  page.setTargetEngine('tidb');
  assert.equal(form.targetTableMode, 'auto');
  const targetField = script.match(/(target_engine: .*?), object_failure_policy:/)[1];
  const encodeTarget = targetEngine => vm.runInNewContext(`JSON.stringify({${targetField}})`, { form: { targetEngine } });
  assert.equal(encodeTarget('tidb'), '{}');
  assert.equal(encodeTarget('postgres'), '{"target_engine":"postgres"}');
});

test('saved MySQL and TiDB databases fill the target schema without overwriting manual mappings', () => {
  const dataSources = [
    { id: 'first', type: 'mysql', endpoint: { address: 'mysql1:3306', user: 'loader', database: ' copy ' } },
    { id: 'second', type: 'mysql', endpoint: { address: 'mysql2:3306', user: 'loader', database: 'archive' } },
    { id: 'warehouse', type: 'tidb', endpoint: { address: 'tidb:4000', user: 'loader', database: 'warehouse' } },
  ];
  const form = { engine: 'oracle', targetDataSourceID: 'first', targetSchema: '', targetSchemaDefault: '' };
  const catalog = ref([]);
  const page = panel(['applyTargetDataSource'], { form, catalog,
    availableTargetDataSources: ref(dataSources), fastTargetSelection: ref(true) });
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, 'copy');
  catalog.value = [{ targetSchema: 'copy' }, { targetSchema: 'manual' }];
  form.targetDataSourceID = 'second';
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, 'archive');
  assert.deepEqual(catalog.value.map(object => object.targetSchema), ['archive', 'manual']);
  form.targetSchema = 'custom';
  form.targetDataSourceID = 'warehouse';
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, 'custom');
  form.targetSchema = '';
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, 'warehouse');
  form.targetDataSourceID = '';
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, '');
  form.engine = 'tidb';
  form.targetDataSourceID = 'warehouse';
  page.applyTargetDataSource();
  assert.equal(form.targetSchema, 'warehouse');
});

test('a failed connection save retains the modal and reports an error next to its save action', async () => {
  const dataSourceFormOpen = ref(true), busy = ref(''), error = ref(''), editingDataSourceID = ref('');
  const form = { name: 'orders', type: 'mysql' };
  const draft = { name: 'orders' };
  let rejectSave = true;
  const page = panel(['dataSourceSaveError', 'saveDataSource', 'resetDataSourceForm'], {
    Error, dataSourceFormOpen, busy, error, editingDataSourceID, dataSourceForm: form, props: { canManage: true },
    dataSourcePayload: () => draft, publicMessage: message => message, loadDataSources() {}, signal() {},
    async syncAPI(path, method, body) {
      assert.equal(path, '/data-sources'); assert.equal(method, 'POST'); assert.equal(body, draft);
      if (rejectSave) throw new Error('地址格式错误');
    },
  });
  await page.saveDataSource();
  assert.equal(vm.runInContext('dataSourceSaveError.value', page), '地址格式错误');
  assert.equal(dataSourceFormOpen.value, true);
  assert.equal(error.value, '');
  assert.equal(busy.value, '');
  assert.equal(form.name, 'orders');
  assert.match(source, /<footer class="sync-datasource-dialog-actions"><p v-if="dataSourceSaveError" class="sync-alert" role="alert">/);
  rejectSave = false;
  await page.saveDataSource();
  assert.equal(vm.runInContext('dataSourceSaveError.value', page), '');
  assert.equal(dataSourceFormOpen.value, false);
});

test('monitor load matches the selected endpoints and chart labels follow the target engine', () => {
  const tidb = { method: 'prometheus', job: 'tidb', instance: 'other:9100', health: 'up', cpu: '90%' };
  const oracle = { method: 'oracle_sql', job: 'oracle', instance: 'source:1521', health: 'up', cpu: '6%' };
  const target = { method: 'prometheus', job: 'node', instance: 'destination:9100', health: 'up', cpu: '11%' };
  const configured = { method: 'prometheus', job: 'node', instance: 'custom-probe:9200', health: 'up', io: '20' };
  const hostMetrics = ref({ hosts: [tidb, oracle, target, configured] });
  const metricsTask = ref({ engine: 'oracle', target_engine: 'oracle',
    source: { address: 'source:1521' }, target: { address: 'destination:1521' } });
  const metrics = ref(null);
  const page = panel(['endpointHost', 'findDatabaseProbe', 'taskEndpointLoad', 'taskTargetEngine', 'taskTargetLabel',
    'sourceLoad', 'targetLoad', 'rowHistorySeries', 'resourceHistorySeries', 'ioHistorySeries'], {
    hostMetrics, metricsTask, metrics, statistics: ref(null), metricHistory: ref({ points: [{ source_rows: 4, target_rows: 4 }] }), engineLabel: engine => ({ oracle: 'Oracle', mysql: 'MySQL', tidb: 'TiDB' })[engine],
  });
  const value = expression => vm.runInContext(expression, page);
  assert.equal(value('sourceLoad.value.cpu'), '6%');
  assert.equal(value('targetLoad.value.cpu'), '11%');
  assert.equal(value('rowHistorySeries.value[1].name'), 'Oracle 行数');
  metricsTask.value = { ...metricsTask.value, target_engine: 'mysql', target: { address: 'mysql:3306', instance: 'custom-probe:9200' } };
  assert.equal(value('targetLoad.value.io'), '20');
  assert.equal(value('resourceHistorySeries.value[2].name'), 'MySQL CPU');
  assert.equal(value('ioHistorySeries.value[1].name'), 'MySQL I/O');
  metricsTask.value.target = { address: 'mysql:3306' };
  assert.equal(value('targetLoad.value'), null);
  metrics.value = { target: { memory: '22%' } };
  assert.equal(value('targetLoad.value.memory'), '22%');
  metricsTask.value.source = { address: 'source:1522' };
  assert.equal(value('sourceLoad.value'), null);
});

test('runtime cards use CE product names and keep the reported build information', () => {
  const runtimeInfo = ref({
    web_version: 'development',
    ticdc_version: 'v8.5.4-release',
    ticdc_revision: 'ce-dev-d0d3cabcdef',
    source_error: '未找到外部源同步引擎',
  });
  const read = communityEdition => {
    const page = panel(['runtimeVersionCards'], { runtimeInfo, communityEdition });
    return () => JSON.parse(vm.runInContext('JSON.stringify(runtimeVersionCards.value)', page));
  };
  const ce = read(true);
  assert.deepEqual(ce().map(card => card.value), ['TiBridge Web CE', 'TiBridge Engine CE', '未找到外部源同步引擎']);
  assert.equal(ce()[0].detail, '开发构建');
  assert.equal(ce()[1].detail, 'TiCDC 兼容版本 v8.5.4-release · 构建 ce-dev-d0d3c');
  runtimeInfo.value.web_version = 'v1.0';
  assert.equal(ce()[0].value, 'TiBridge Web CE v1.0');
  assert.equal(read(false)()[1].value, 'v8.5.4-release');
});

test('history charts show incremental activity across gaps in the cumulative counter', () => {
  const metricHistory = ref({ points: [
    { source_rows: 329, target_rows: 329 },
    { source_rows: 329, target_rows: 329, incremental_rows_per_second: 0.6 },
    { source_rows: 329, target_rows: 329, incremental_rows_per_second: 0 },
  ] });
  const statistics = ref(null);
  const page = panel(['rowHistorySeries'], {
    metricHistory, statistics, metricsTask: ref(undefined), taskTargetLabel: () => 'MySQL',
  });
  const series = () => JSON.parse(vm.runInContext('JSON.stringify(rowHistorySeries.value)', page));
  const rate = series().find(item => item.name === '增量写入速率');
  assert.deepEqual(rate.data, [null, 0.6, 0]);
  assert.equal(rate.axis, 1);
  assert.deepEqual(series().find(item => item.name === '源库行数').data, [329, 329, 329]);
  assert.equal(series().some(item => item.name === '增量累计写入'), false);
  metricHistory.value = { points: [{ incremental_synced_rows: 12 }] };
  assert.deepEqual(series().find(item => item.name === '增量累计写入').data, [12]);
  assert.equal(series().some(item => item.name === '增量写入速率'), false);
  const since = '2026-12-09T08:00:00Z';
  statistics.value = { write_count_since: since };
  metricHistory.value = { points: [
    { incremental_synced_rows: 12, write_counters_partial: true },
    { incremental_synced_rows: 0, write_count_since: since },
    { incremental_synced_rows: 7, write_count_since: since },
  ] };
  assert.deepEqual(series().find(item => item.name === '增量累计写入').data, [null, 0, 7]);
});

test('capture cards require capability evidence and only a confirmed loss resets the selected mode', async () => {
  const form = reactive({ engine: 'oracle', captureMode: 'log', wmHandoff: 'off', name: '订单同步', sourceDataSourceID: 'saved-source' });
  const capabilities = ref(null);
  const error = ref('');
  const page = panel(['supportsWatermark', 'captureModeSupport', 'setCaptureMode', 'discover', 'createTask'], {
    form, capabilities, error, mode: ref('create'), props: { canManage: true },
    busy: ref(''), createCatalogLoading: ref(false), canCreatePipeline: ref(true),
    createReviewMappings: ref([{}]), createReviewIssueCount: ref(0), normalizeCapturePolicies: () => {},
  });
  assert.equal(page.captureModeSupport('log'), true);
  assert.equal(page.captureModeSupport('watermark'), undefined);
  page.setCaptureMode('snapshot');
  assert.equal(form.captureMode, 'log');

  capabilities.value = { watermark_ready: true, recovery: { oracle: { watermark_handoff_ready: false }, mysql: { watermark_handoff_ready: true } } };
  assert.equal(page.captureModeSupport('watermark'), true);
  assert.equal(page.captureModeSupport('snapshot'), true);
  assert.equal(page.captureModeSupport('hybrid'), false);
  form.engine = 'mysql';
  page.setCaptureMode('hybrid');
  assert.equal(form.captureMode, 'hybrid');
  assert.equal(form.wmHandoff, 'auto');
  await nextTick();

  capabilities.value = null;
  await nextTick();
  assert.equal(form.captureMode, 'hybrid');
  await page.discover();
  assert.match(error.value, /再加载对象/);
  await page.createTask();
  assert.match(error.value, /再创建任务/);

  capabilities.value = { watermark_ready: false };
  await nextTick();
  assert.equal(form.captureMode, 'log');
  assert.equal(form.wmHandoff, 'off');
  assert.equal(form.name, '订单同步');
  assert.equal(form.sourceDataSourceID, 'saved-source');
  assert.match(error.value, /已切换到日志 CDC/);
  assert.equal(page.captureModeSupport('snapshot'), false);

  capabilities.value = { watermark_ready: true };
  form.engine = 'tidb';
  assert.equal(page.captureModeSupport('watermark'), false);
  for (const captureMode of ['watermark', 'hybrid', 'snapshot']) {
    assert.ok(source.includes(`v-if="captureModeSupport('${captureMode}') === true"`));
  }
});

test('CE keeps ordinary Oracle settings and leaves old view tasks read-only', () => {
  const props = reactive({ canManage: true, section: 'settings', routePath: '/sync/settings?tab=notifications' });
  const form = reactive({ engine: 'oracle', captureMode: 'log' });
  const page = panel(['settingsLinks', 'settingsTab', 'supportsWatermark', 'captureModeSupport', 'setCaptureMode', 'ordinaryTask'], {
    communityEdition: true, props, form, capabilities: ref({ table_snapshot_ready: true }), URLSearchParams, normalizeCapturePolicies: () => {},
    emit: () => {},
  });
  const read = expression => vm.runInContext(expression, page);
  assert.equal(read('settingsLinks.value.some(item => item.id === "notifications")'), false);
  assert.equal(read('settingsTab.value'), 'overview');
  props.routePath = '/sync/settings?tab=engine';
  assert.equal(read('settingsTab.value'), 'engine');
  props.routePath = '/sync/settings?tab=security';
  assert.equal(read('settingsTab.value'), 'security');
  page.setCaptureMode('snapshot');
  assert.equal(form.captureMode, 'snapshot');
  page.setCaptureMode('log');
  assert.equal(form.captureMode, 'log');
  assert.equal(read('ordinaryTask({ objects: [{ kind: "table" }] })'), true);
  assert.equal(read('ordinaryTask({ objects: [{ kind: "view" }] })'), false);
  assert.equal(read('ordinaryTask({ objects: [{ kind: "table" }], datafile: {} })'), false);
  assert.doesNotMatch(source, /\/view-keys|\/chaos\/|\/datafile\/inspect|SyncNotifications/);
});

test('CE governance keeps a read-only summary and base audit and accounts', async () => {
  const sources = await Promise.all([
    readFile(new URL('../src/App.vue', import.meta.url), 'utf8'),
    readFile(new URL('../src/components/GovernancePanel.vue', import.meta.url), 'utf8'),
    readFile(new URL('../src/api/client.ts', import.meta.url), 'utf8'),
  ]);
  assert.match(sources[0], /api\.governance\(\)/);
  assert.match(sources[0], /<AuthzPanel/);
  assert.match(sources[0], /<AuditTable/);
  assert.match(sources[1], /governance\.pendingApprovals/);
  for (const code of sources) assert.doesNotMatch(code, /approveChange|rejectChange|\/api\/approvals\//);
});

test('saved connections carry their role into the wizard and return to the connection list', () => {
  const routes = [];
  const props = {routePath:'/sync/datasources',section:'datasources'};
  const mode = ref('datasources'), canCreatePipeline = ref(true);
  const availableTargetEngines = ref(['tidb']);
  const page = panel(['formReturnSection', 'sectionPath', 'navigateToSection', 'useDataSource', 'isTaskDataSource', 'engineOptions'], {
    props, mode, canCreatePipeline, busy: ref(''), emit: (_, path) => routes.push(path), URL, URLSearchParams,
    availableTargetEngines, window: {location:{origin:'http://example.test'}},
  });
  const db = {id:'name + id',type:'tidb',enabled:true};
  page.useDataSource(db, 'target');
  props.routePath = routes[0];
  props.section = 'tasks'; mode.value = 'create';
  const query = new URL(props.routePath, 'http://example.test').searchParams;
  assert.equal(query.get('target'), db.id);
  assert.equal(query.has('source'), false);
  assert.equal(query.get('from'), 'datasources');
  vm.runInContext('navigateToSection(formReturnSection.value)', page);
  assert.equal(routes[1], '/sync/datasources');
  page.useDataSource({...db,type:'mysql'}, 'target');
  assert.equal(routes.length, 2);
  availableTargetEngines.value = ['mysql','tidb'];
  page.useDataSource({...db,type:'mysql'}, 'target');
  assert.equal(new URL(routes[2], 'http://example.test').searchParams.get('target'), db.id);
  page.useDataSource({...db,enabled:false});
  page.useDataSource({...db,type:'yashandb'});
  canCreatePipeline.value = false;
  page.useDataSource(db);
  assert.equal(routes.length, 3);
});

test('a probe receipt stays with its connection revision until the dated result is available', async () => {
  const old = {id:'east',updated_at:'r1',tested_at:'old',test_status:'failed'};
  const dataSources = ref([old]);
  const listReads = [];
  let probeError;
  const page = panel(['dataSourceProbeReceipt', 'dataSourceReadID', 'dataSourceReadState', 'loadDataSources', 'pendingDataSourceProbe', 'testDataSource'], {
    props:{canManage:true,section:'datasources'}, busy:ref(''), error:ref(''), success:ref(''), dataSources, Error,
    fail: e => { throw e; },
    syncAPI: async (_path, method) => {
      if (method === 'POST') { if (probeError) throw probeError; return {status:'connected'}; }
      return new Promise((resolve, reject) => listReads.push({resolve, reject}));
    },
  });
  const oldRead = page.loadDataSources();
  const probe = page.testDataSource(old);
  await new Promise(resolve => setImmediate(resolve));
  listReads[1].reject(Error('Could not read registry'));
  await probe;
  assert.equal(page.pendingDataSourceProbe(old).outcome, 'connected');
  assert.equal(page.pendingDataSourceProbe({...old,id:'west'}), undefined);
  assert.equal(page.pendingDataSourceProbe({...old,updated_at:'r2'}), undefined);

  const refresh = page.loadDataSources();
  listReads[2].resolve([{...old,tested_at:'new',test_status:'healthy'}]);
  await refresh;
  listReads[0].resolve([old]);
  await oldRead;
  assert.equal(dataSources.value[0].tested_at, 'new');
  assert.equal(page.pendingDataSourceProbe(dataSources.value[0]), undefined);

  probeError = Error('Request timed out');
  const failed = page.testDataSource(dataSources.value[0]);
  await new Promise(resolve => setImmediate(resolve));
  listReads[3].resolve(dataSources.value);
  await failed;
  assert.equal(page.pendingDataSourceProbe(dataSources.value[0]).outcome, 'unconfirmed');
  assert.equal(page.pendingDataSourceProbe(dataSources.value[0]).detail, 'Request timed out');
  const latest = page.loadDataSources();
  listReads[4].resolve([{...old,tested_at:'last',test_status:'failed',test_error:'Connection refused'}]);
  await latest;
  assert.equal(dataSources.value[0].test_error, 'Connection refused');
  assert.equal(page.pendingDataSourceProbe(dataSources.value[0]), undefined);
});

test('the task page separates filter and paging results from stale responses and failed refreshes', async () => {
  const requests = [];
  const mode = ref('datasources');
  const page = panel([
    'lastTaskPage', 'taskPageFailure', 'pendingTaskPageQuery', 'taskListRequestID', 'taskPageFilters', 'taskPageQuery',
    'currentTaskPage', 'taskPageError', 'taskPageTotal', 'taskFiltersActive', 'clearTaskFilters', 'loadTaskPage',
  ], {
    search: ref('orders'), statusFilter: ref('all'), taskKindFilter: ref('all'), dataSourceTaskFilter: ref(''),
    taskPage: ref(1), taskPageSize: ref(10), mode, taskListMode: computed(() => mode.value === 'tasks'), routeReady: true, URLSearchParams, Error, publicMessage: message => message,
    syncAPI: path => new Promise((resolve, reject) => requests.push({path, resolve, reject})),
  });
  const read = code => vm.runInContext(code, page);
  const orders = page.loadTaskPage();
  requests[0].resolve({items: [{id:'orders'}], total:12});
  await orders;
  assert.equal(read('currentTaskPage.value.items[0].id'), 'orders');

  read('taskPage.value = 2');
  const oldPage = page.loadTaskPage();
  assert.equal(read('currentTaskPage.value'), undefined);
  assert.equal(read('taskPageTotal.value'), 12, 'keep pagination during a page change');
  read('search.value = "payments"; taskPage.value = 1');
  const current = page.loadTaskPage();
  const selectedQuery = new URL(requests[2].path, 'http://test.invalid').searchParams;
  assert.equal(selectedQuery.get('search'), 'payments');
  assert.equal(selectedQuery.get('page'), '1');
  assert.equal(selectedQuery.has('workflow_owners'), false);
  assert.equal(read('taskPageTotal.value'), 0, 'do not reuse totals from a different filter');
  requests[1].reject(Error('obsolete failure'));
  await oldPage;
  assert.equal(read('taskPageError.value'), '');
  assert.equal(read('pendingTaskPageQuery.value === taskPageQuery.value'), true);
  requests[2].resolve({items: [{id:'payments'}], total:1});
  await current;

  const refresh = page.loadTaskPage();
  requests[3].reject(Error('network unavailable'));
  await refresh;
  assert.equal(read('taskPageError.value'), 'network unavailable');
  assert.equal(read('currentTaskPage.value.items[0].id'), 'payments', 'retain a known result for the same query');
  const late = page.loadTaskPage();
  page.clearTaskFilters();
  assert.equal(read('taskFiltersActive.value'), false);
  assert.equal(read('currentTaskPage.value'), undefined);
  assert.equal(read('taskPageError.value'), '');
  const cleared = page.loadTaskPage();
  requests[5].resolve({items: [], total:0});
  await cleared;
  requests[4].resolve({items: [{id:'stale-payments'}], total:1, workflow_owners: {'stale-payments': {run_id:'old-run'}}});
  await late;
  assert.equal(read('currentTaskPage.value.items.length'), 0);
  assert.equal(read('Object.hasOwn(currentTaskPage.value, "workflowOwners")'), false);
  assert.equal(read('pendingTaskPageQuery.value'), '');

  read("dataSourceTaskFilter.value = 'warehouse'");
  await nextTick();
  assert.equal(requests.length, 6, 'wait until the task list opens');
  read("mode.value = 'tasks'");
  await nextTick();
  assert.match(requests[6].path, /data_source=warehouse/);
  requests[6].resolve({items: [{id:'references-warehouse'}], total:1});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(read('currentTaskPage.value.items[0].id'), 'references-warehouse');
});

test('compare execution scope records the effective conditions separately from current settings', () => {
  const page = panel(['taskCompareExecution'], {compareFilterSummary: filters => `覆盖 ${Object.keys(filters).length} 个对象`});
  const task = {
    objects: [{source:'now.only',kind:'table'}], compare_from: 'current setting',
    compare_started_at: 'current-start', last_compared_at: 'last-finish',
    compare_scope:'full', last_compare_scope:'quick', last_compare_trigger:'manual',
    compare_objects:[{source:'running.v',kind:'table'}],
    last_compare_objects:[{source:'removed.tab',kind:'table'},{source:'previous.tab',kind:'table'}],
    last_compare_selection:{from:'effective-from',to:'effective-to',filters:{'running.v':[{column:'id',op:'=',values:['1']}]}},
  };
  const active = page.taskCompareExecution({...task,compare:'running'});
  assert.equal(active.event, '开始');
  assert.equal(active.time, 'current-start');
  assert.equal(active.kind, '手动执行 · 全量校验');
  assert.equal(active.objects, '1 个对象');
  assert.equal(active.criteria, '覆盖 1 个对象 · 水位 effective-from 至 effective-to');

  const previous = page.taskCompareExecution({...task,compare:'equal',last_compare_selection:{}});
  assert.equal(previous.event, '完成');
  assert.equal(previous.time, 'last-finish');
  assert.equal(previous.kind, '手动执行 · 快速校验');
  assert.equal(previous.objects, '2 个对象');
  assert.equal(previous.criteria, '未限定字段或水位');
  const legacy = page.taskCompareExecution({compare:'equal',last_compared_at:'last-finish'});
  assert.equal(legacy.objects, '执行对象未记录');
  assert.equal(legacy.criteria, '执行时的条件未记录');
  assert.equal(page.taskCompareExecution({objects:task.objects,compare_from:'current setting'}), undefined);
});

test('the comparison list never exposes a prior query as the current list after a read failure', async () => {
  const requests = [];
  const page = panel([
    'lastComparePage', 'comparePageFailure', 'pendingComparePageQuery', 'compareListRequestID', 'comparePageFilters',
    'comparePageQuery', 'currentComparePage', 'comparePageError', 'comparePageTotal', 'loadComparePage', 'applyCompareSettingsReceipt',
  ], {
    compareSearch: ref('old'), comparePage: ref(1), comparePageSize: ref(10), mode: ref('compare'), tasks: ref([]), URLSearchParams, Error,
    publicMessage: message => message, syncAPI: path => new Promise((resolve, reject) => requests.push({path, resolve, reject})),
  });
  const read = code => vm.runInContext(code, page);
  const initial = page.loadComparePage();
  requests[0].resolve({items:[{id:'old-result'}],total:5});
  await initial;
  const old = page.loadComparePage();
  read("compareSearch.value = 'new target'");
  const current = page.loadComparePage();
  assert.match(requests[2].path, /search=new\+target/);
  requests[2].reject(Error('cannot refresh'));
  await current;
  requests[1].resolve({items:[{id:'late-old-result'}],total:1});
  await old;
  assert.equal(read('comparePageError.value'), 'cannot refresh');
  assert.equal(read('currentComparePage.value'), undefined);
  assert.equal(read('comparePageTotal.value'), 0);

  const retry = page.loadComparePage();
  requests[3].resolve({items:[{id:'new-result',compare:'equal',last_compare_selection:{from:'prior'}}],total:1});
  await retry;
  const refresh = page.loadComparePage();
  requests[4].reject(Error('connection lost'));
  await refresh;
  assert.equal(read('currentComparePage.value.items[0].id'), 'new-result');
  assert.equal(read('comparePageError.value'), 'connection lost');

  const beforeSave = page.loadComparePage();
  page.applyCompareSettingsReceipt({id:'new-result', compare_recent_days:7, compare:'repaired', last_compare_selection:{from:'older snapshot'}});
  assert.equal(read('currentComparePage.value.items[0].compare_recent_days'), 7);
  assert.equal(read('currentComparePage.value.items[0].compare'), 'equal');
  assert.equal(read('currentComparePage.value.items[0].last_compare_selection.from'), 'prior');
  requests[5].resolve({items:[{id:'new-result',compare_recent_days:1}],total:1});
  await beforeSave;
  assert.equal(read('currentComparePage.value.items[0].compare_recent_days'), 7);
  requests[6].resolve({items:[{id:'new-result',compare_recent_days:7}],total:1});
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(read('comparePageError.value'), '');
});

test('task detail keeps only the current task and tab receipt through navigation and retry', async () => {
  const requests = [];
  const page = panel(['taskDetailScope', 'detailRead', 'detailReadID', 'detailTaskVersion', 'resetDetailRead', 'loadDetail'], {
    mode: ref('detail'), selectedID: ref('orders'), detailTab: ref('logs'), detailText: ref(''),
    diagnostics: ref(null), compareProgress: ref(null), diffFiles: ref([]), progress: ref(null),
    statistics: ref(null), statisticsRequestID: 0, statisticsError: ref(''), taskPreflight: ref(null),
    Error, publicMessage: message => message,
    syncAPI: path => new Promise((resolve, reject) => requests.push({path, resolve, reject})),
  });
  const read = code => vm.runInContext(code, page);
  const oldLogs = page.loadDetail();
  read("detailTab.value = 'diff'");
  const diff = page.loadDetail();
  assert.equal(requests[1].path, '/tasks/orders/diff');
  requests[1].resolve({log:'orders diff', files:['orders.csv']});
  await diff;
  requests[0].resolve({text:'late orders runtime log'});
  await oldLogs;
  assert.equal(read('detailText.value'), 'orders diff');
  assert.equal(read('diffFiles.value[0]'), 'orders.csv');

  read("progress.value = {source: 'orders'}; statistics.value = {task_id: 'orders'}; selectedID.value = 'payments'");
  assert.equal(read('progress.value'), null);
  assert.equal(read('statistics.value'), null);
  assert.equal(read('compareProgress.value'), null);
  assert.equal(read('diffFiles.value.length'), 0);
  assert.equal(read('detailText.value'), '');
  const first = page.loadDetail();
  requests[2].reject(new Error('temporarily unavailable'));
  await first;
  assert.equal(read('detailRead.value.ready'), false);
  assert.equal(read('detailRead.value.error'), 'temporarily unavailable');
  const retry = page.loadDetail();
  assert.equal(read('detailRead.value.pending'), true);
  requests[3].resolve({log:'payments diff', files:[]});
  await retry;
  assert.equal(read('detailRead.value.ready'), true);
  assert.equal(read('detailRead.value.error'), '');

  const refresh = page.loadDetail();
  requests[4].reject(new Error('refresh failed'));
  await refresh;
  assert.equal(read('detailRead.value.error'), 'refresh failed');
  assert.equal(read('detailRead.value.ready'), true);
  assert.equal(read('detailText.value'), 'payments diff');
  const left = page.loadDetail();
  read("mode.value = 'tasks'; mode.value = 'detail'");
  const reopened = page.loadDetail();
  requests[6].resolve({log:'payments after return', files:[]});
  await reopened;
  requests[5].reject(new Error('late failure from previous visit'));
  await left;
  assert.equal(read('detailRead.value.error'), '');
  assert.equal(read('detailText.value'), 'payments after return');
});

test('the empty task environment checks Prometheus on expansion and distinguishes connection states', async () => {
  let requests = 0;
  let config = { url: '', status: 'disabled' };
  const page = panel(['metricsConfigLoading', 'metricsConfigReadFailed', 'metricsDraftChanged',
    'metricsConnectionState', 'loadMetricsConfig', 'loadEnvironmentMetrics'], {
    busy: ref(''), metricsConfig: ref(null), metricsURL: ref(''),
    syncAPI: async path => {
      assert.equal(path, '/metrics/config');
      requests++;
      if (!config) throw Error('offline');
      return config;
    },
  });
  const state = () => vm.runInContext('metricsConnectionState.value', page);
  const expand = open => page.loadEnvironmentMetrics({ currentTarget: { open } });
  await expand(false);
  assert.equal(requests, 0);
  assert.equal(state(), '待检测');
  const opening = expand(true);
  assert.equal(state(), '检测中');
  await opening;
  assert.equal(state(), '未配置（可选）');
  config = { url: 'http://prometheus.test:9090', status: 'unavailable' };
  await expand(true);
  assert.equal(state(), '连接失败');
  config = { ...config, status: 'healthy' };
  await expand(true);
  assert.equal(state(), '连接正常');
  config = null;
  await expand(true);
  assert.equal(state(), '状态暂不可用');
  assert.match(source, /<details class="sync-card sync-environment-summary" @toggle="loadEnvironmentMetrics">/);
  assert.match(source, /Prometheus <small>{{ metricsConnectionState }}<\/small>/);
});

test('settings distinguish a rejected candidate from the effective Prometheus address', async () => {
  const signals = [];
  const old = 'http://previous.test:9090';
  const draft = 'http://candidate.test:9090';
  let config = { url: old, status: 'healthy' };
  let accepted = false;
  let probeAvailable = true;
  const bindings = {
    props: { canManage: true }, busy: ref(''), error: ref(''), metricsConfig: ref(config), metricsURL: ref(draft),
    signal: value => signals.push(value), fail: error => { throw error; }, refreshMonitoring: async () => {},
    syncAPI: async (_path, method, body) => {
      if (!method) {
        if (!probeAvailable) throw Error('offline');
        return config;
      }
      assert.equal(body.url, draft);
      // The recovered response can report a healthy fallback without probing it.
      if (!accepted) return { change: 'recovered', url: old, status: 'healthy', error: 'candidate unreachable' };
      config = { url: draft, status: 'healthy' };
      return { ...config, change: 'applied' };
    },
  };
  const page = panel(['metricsConfigLoading', 'metricsConfigReadFailed', 'metricsCandidateError', 'metricsDraftChanged', 'metricsConnectionState', 'loadMetricsConfig', 'saveMetricsConfig'], bindings);
  await page.loadMetricsConfig();
  assert.equal(bindings.metricsURL.value, draft);
  probeAvailable = false;
  await page.saveMetricsConfig();
  assert.equal(bindings.metricsConfig.value.url, old);
  assert.equal(bindings.metricsURL.value, draft);
  assert.equal(vm.runInContext('metricsCandidateError.value', page), 'candidate unreachable');
  assert.equal(vm.runInContext('metricsConnectionState.value', page), '状态暂不可用');
  assert.deepEqual(signals, []);

  accepted = true;
  await page.saveMetricsConfig();
  assert.equal(bindings.metricsConfig.value.url, draft);
  assert.equal(vm.runInContext('metricsDraftChanged.value', page), false);
  assert.deepEqual(signals, ['Prometheus 新地址已生效']);
});


test('monitor history stays tied to the task and range through retries and late responses', async () => {
  const requests = [];
  const page = panel([
    'historyReceipt', 'historyFailure', 'pendingHistoryScope', 'historyRange', 'historyRequestID',
    'historyScope', 'metricHistory', 'historyLoading', 'historyError', 'loadMetricHistory',
  ], {
    mode: ref('monitor'), metricsTask: ref({id:'orders'}), Error,
    syncAPI: path => new Promise((resolve, reject) => requests.push({path, resolve, reject})),
  });
  const read = code => vm.runInContext(code, page);
  const orders = page.loadMetricHistory();
  await page.loadMetricHistory();
  assert.equal(requests.length, 1, 'manual and automatic refresh share the same request');
  requests[0].resolve({task_id:'orders',range:'1h',points:[{source_rows:7}]});
  await orders;
  assert.equal(read('metricHistory.value.points[0].source_rows'), 7);

  const obsolete = page.loadMetricHistory();
  read('historyRange.value = "6h"');
  assert.equal(read('metricHistory.value'), undefined);
  assert.equal(read('historyLoading.value'), false);
  const sixHours = page.loadMetricHistory();
  assert.equal(requests[2].path, '/tasks/orders/history?range=6h');
  requests[1].reject(Error('obsolete response'));
  await obsolete;
  assert.equal(read('historyError.value'), '');
  assert.equal(read('historyLoading.value'), true);
  requests[2].resolve({task_id:'orders',range:'1h',points:[]});
  await sixHours;
  assert.match(read('historyError.value'), /不一致/);
  assert.equal(read('metricHistory.value'), undefined);

  const retry = page.loadMetricHistory();
  requests[3].resolve({task_id:'orders',range:'6h',points:[]});
  await retry;
  assert.equal(read('historyError.value'), '');
  const refresh = page.loadMetricHistory();
  requests[4].reject(Error('offline'));
  await refresh;
  assert.equal(read('historyError.value'), 'offline');
  assert.equal(read('metricHistory.value.range'), '6h', 'keep the last successful query for this scope');

  const canceled = page.loadMetricHistory();
  read('metricsTask.value = {id:"payments"}');
  assert.equal(read('metricHistory.value'), undefined);
  assert.equal(read('historyError.value'), '');
  read('metricsTask.value = {id:"orders"}');
  requests[5].resolve({task_id:'orders',range:'6h',points:[{source_rows:999}]});
  await canceled;
  assert.equal(read('metricHistory.value.points.length'), 0, 'returning to the same scope does not revalidate a canceled request');
});

test('removing a failed table submits only its source and keeps the task stopped', async () => {
  const task = { id: 'sync1', can_remove_failed_table: true, objects: [{source:'db.keep'},{source:'db.bad'}] };
  const updated = {...task, state:'stopped', objects: task.objects.slice(0,1)};
  const requests = [], tasks = ref([task]);
  const ctx = panel(['removeFailedTable','canRemoveFailedTable','statisticsRequestID'], {
    selectedTask:computed(()=>tasks.value[0]), canManageSelectedTask:ref(true), selectedID:ref(task.id), tasks,
    busy:ref(''),error:ref(''),statistics:ref({}),progress:ref({}),taskPreflight:ref({}),signal(){},
    window:{confirm:()=>true}, translate:text=>text, syncAPI:async(path,method,body)=>{ requests.push([path,method,JSON.stringify(body)]);return updated; },
  });
  await ctx.removeFailedTable('db.bad');
  await ctx.removeFailedTable('db.keep');
  assert.deepEqual(requests,[['/tasks/sync1/objects','POST','{"remove_source":"db.bad"}']]);
  assert.equal(tasks.value[0].objects.length,1);
});

test('CE full copy stays selected across target changes and does not need watermark polling', () => {
  const form = reactive({ engine: 'tidb', captureMode: 'log', targetEngine: 'tidb' });
  const capabilities = ref({ table_snapshot_ready: true, watermark_ready: false });
  const page = panel(['setCaptureMode', 'setTargetEngine', 'captureModeSupport', 'supportsWatermark'], {
    form, capabilities, communityEdition: true, mode: ref('create'), availableTargetEngines: ref(['tidb', 'postgres']),
    normalizeCapturePolicies() {}, clearCreateCatalog() {}, targetValidationAttempted: ref(false), manualTargetEntry: ref(false),
  });
  page.setCaptureMode('snapshot');
  page.setTargetEngine('postgres');
  assert.equal(form.captureMode, 'snapshot');
  assert.equal(form.targetTableMode, 'auto');
  assert.equal(page.captureModeSupport('watermark'), false);
  assert.match(source, /<SyncDeleteFields v-if="!formSnapshot"/);
  assert.match(source, /v-if="!formSnapshot && \(formRowKey\(object\)/);
});

test('a TiDB default schema edit reaches loaded objects and preserves per-table overrides', () => {
  const form = {engine:'tidb',targetSchema:'',targetSchemaDefault:''};
  const catalog = ref([{name:'sales.orders',targetSchema:'sales'}, {name:'audit.log',targetSchema:'manual'}]);
  const page = panel(['changeTargetSchema'], {form,catalog});
  page.changeTargetSchema({target:{value:'archive'}});
  assert.deepEqual(catalog.value.map(o=>o.targetSchema),['archive','manual']);
  page.changeTargetSchema({target:{value:''}});
  assert.deepEqual(catalog.value.map(o=>o.targetSchema),['sales','manual']);
});

test('running task submits only the newly selected table and keeps the original mapping', async () => {
  const task = { id: 'sales', state: 'running', can_add_table: true, engine: 'mysql',
    objects: [{source:'sales.a', target_schema:'dest', target_table:'a'}],
    added_tables: [{object:{source:'sales.b'}}] };
  const selectedTask = ref(task), objectEditorOpen = ref(false), objectEditCatalog = ref([]);
  const calls = [];
  const page = panel(['displayedObjects','openObjectEditor','selectAddedTable','saveObjectEditor','tableCount'], {
    selectedTask, canManageSelectedTask: ref(true), addingTable: ref(false), busy: ref(''), error: ref(''),
    objectEditorOpen, objectEditCatalog, objectEditFilter: ref(''), objectEditSchema: ref(''),
    prepareCatalog: (items, saved, schema) => {
      assert.equal(saved.length, 0);
      assert.equal(schema, 'dest');
      return items;
    },
    taskWatermark: () => false, taskOffline: () => false, signal: () => {},
    buildSyncObjects: catalog => catalog.filter(item => item.checked).map(item => ({source:item.name})),
    fail: err => { throw err; },
    loadTasks: async () => selectedTask.value.added_tables.push({object:{source:'sales.d'}}),
    syncAPI: async (path, method, data) => {
      if (path.endsWith('/catalog')) return ['a','b','c','d'].map(name => ({kind:'table', name:'sales.'+name}));
      calls.push([path, method, data.object.source]);
    },
  });
  await page.openObjectEditor(true);
  assert.deepEqual(Array.from(objectEditCatalog.value, item => item.name), ['sales.c','sales.d']);
  page.selectAddedTable(objectEditCatalog.value[0]);
  page.selectAddedTable(objectEditCatalog.value[1]);
  await page.saveObjectEditor();
  assert.deepEqual(calls, [['/tasks/sales/add-table','POST','sales.d']]);
  assert.equal(objectEditorOpen.value, false);
  assert.equal(page.tableCount(selectedTask.value), 3);
  assert.equal(task.objects.length, 1);
});

test('compare dialog includes added tables by default and submits only the chosen mappings', async () => {
  const original = { kind: 'table', source: 'db.orders', target_schema: 'dst', target_table: 'orders' };
  const added = { ...original, source: 'db.customers', target_table: 'customers' };
  const task = { id: 'sales', objects: [original], added_tables: [{ object: added }] };
  const compareCandidate = ref(null), compareObjectSearch = ref(''), compareSelectedKeys = ref(new Set());
  const selection = await readFile(new URL('../src/sync/compare-selection.ts', import.meta.url), 'utf8');
  const exports = {};
  vm.runInNewContext(ts.transpileModule(selection, { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 } }).outputText, { exports });
  let submitted;
  const page = panel(['displayedObjects', 'compareOptions', 'filteredCompareObjects', 'compareTask', 'setComparePreset',
    'toggleCompareObject', 'selectedCompareObjectCount', 'confirmCompareSelection', 'taskDestination'], {
    ...exports, compareCandidate, compareObjectSearch, compareSelectedKeys, compareObjectKind: ref('all'),
    compareRecheck: ref(false), compareMissingCount: ref(0), compareDialog: ref(null), nextTick,
    props: {canManage:true}, ordinaryTask: () => true, document: {}, HTMLElement: class {},
    mode: ref('detail'), selectedID: ref(task.id), detailTab: ref('diff'),
    runTask: async (_, id, body) => { submitted = body.objects.map(o => o.source); },
  });
  page.compareTask(task);
  assert.equal(vm.runInContext('selectedCompareObjectCount.value', page), 2);
  assert.match(page.taskDestination(task), /2 个对象/);
  compareObjectSearch.value = 'dst.customers';
  assert.equal(vm.runInContext('filteredCompareObjects.value[0].source', page), added.source);
  page.setComparePreset('none');
  page.toggleCompareObject(added, true);
  await page.confirmCompareSelection();
  assert.deepEqual(Array.from(submitted), [added.source]);
  page.compareTask({...task, last_compare_objects:[original]}, true);
  assert.equal(vm.runInContext('selectedCompareObjectCount.value', page), 1);
});

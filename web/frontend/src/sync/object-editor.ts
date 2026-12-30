// Copyright 2026 TenSafe, Inc.
export type SyncKind = 'table' | 'view';
export type CatalogCategory = 'business' | 'internal';

// Match the forward source name, never a schema or a user-defined target
// alias. Keep this exact list in sync with reverse admission on the server.
const syncMetadataNames = new Set([
  'external_source_checkpoint', 'external_source_incarnation', 'external_source_mssql_capture',
  'external_source_row_key_deletes', 'external_source_row_key_gates', 'external_source_watermarks',
  'external_source_snapshot_progress', 'external_source_oracle_dictionary', 'external_source_write_counters',
  'es_snapshot_progress',
]);
export function isSyncMetadata(name: string): boolean {
  return syncMetadataNames.has(name.slice(name.lastIndexOf('.') + 1).toLowerCase());
}

export interface DiscoveredCatalogObject {
  name: string;
  kind: SyncKind;
  category?: CatalogCategory;
  selectable?: boolean;
  reason?: string;
}


export interface EditableCatalogObject {
  name: string;
  kind: SyncKind;
  category: CatalogCategory;
  selectable: boolean;
  reason: string;
  checked: boolean;
  targetSchema: string;
  targetTable: string;
  key: string;
  /** The key the object had before its row key was turned on. */
  keyBeforeRowKey?: string;
  /** Columns that order the copy of an object keyed by row hash, so that a stopped copy resumes. */
  snapshotKey?: string;
  columnsText: string;
  ignoredColumnsText: string;
  ignoredTargetColumnsText?: string;
  argumentFunctionsText?: string;
  columnTypesText: string;
  softDelete?: boolean;
  exchangeTypeColumn?: string;
  /** The watermark column of a table of a watermark task; empty lets the engine choose. */
  watermark: string;
  /** The definition of a MySQL or SQL Server View the source account cannot read. */
  definition?: string;
}

export type CaptureMode = 'log' | 'watermark' | 'snapshot';

export interface ExchangeType { column?: string; soft_delete?: boolean }

export interface SavedSyncObject {
  exchange_type?: ExchangeType;
  source: string;
  kind: SyncKind;
  target_schema: string;
  target_table: string;
  key?: string[];
  columns?: Record<string, string>;
  ignore_columns?: string[];
  ignore_target_columns?: string[];
  oracle_argument_functions?: string[];
  column_types?: Record<string, string>;
  watermark?: string;
  snapshot_key?: string[];
  definition?: string;
}

export function parseAssignments(value: string, label: string): Record<string, string> | undefined {
  const entries = value.split(/\r?\n/).map(line => line.trim()).filter(Boolean);
  if (!entries.length) return undefined;
  const mapping: Record<string, string> = {};
  for (const entry of entries) {
    const separator = entry.indexOf('=');
    const source = entry.slice(0, separator).trim();
    const target = entry.slice(separator + 1).trim();
    if (separator < 1 || !source || !target) throw new Error(`${label}格式应为“源列=目标值”，每行一项`);
    if (source in mapping) throw new Error(`${label}中源列 ${source} 重复`);
    mapping[source] = target;
  }
  return mapping;
}

function assignmentText(mapping?: Record<string, string>) {
  return Object.entries(mapping || {}).map(([source, target]) => `${source}=${target}`).join('\n');
}

export function prepareCatalog(
  discovered: DiscoveredCatalogObject[],
  saved: SavedSyncObject[],
  defaultSchema: string,
  engine = '',
  defaultTargetColumns = true,
): EditableCatalogObject[] {
  const savedBySource = new Map(saved.map(object => [object.source, object]));
  const merged: Array<DiscoveredCatalogObject & { category: CatalogCategory; selectable: boolean; reason: string }> = discovered.filter(item => item.kind === 'table').map(item => ({
    ...item,
    category: isSyncMetadata(item.name) ? 'internal' : item.category || 'business',
    selectable: item.selectable !== false,
    reason: item.reason || (isSyncMetadata(item.name) ? '同步内部表，需单独勾选。' : ''),
  }));
  for (const object of saved) {
    if (!merged.some(item => item.name === object.source)) {
      merged.push({
        name: object.source,
        kind: object.kind,
        category: 'business',
        selectable: false,
        reason: '源库目录中未发现该对象；可以取消选择移除，取消后不能重新选择',
      });
    }
  }
  return merged.map(item => {
    const existing = savedBySource.get(item.name);
    return {
      ...item,
      kind: existing?.kind || item.kind,
      checked: !!existing,
      targetSchema: existing?.target_schema || defaultSchema,
      targetTable: existing?.target_table || item.name.split('.').slice(-1)[0]?.toLowerCase() || '',
      key: existing?.key?.join(', ') || '',
      columnsText: assignmentText(existing?.columns),
      argumentFunctionsText: existing?.oracle_argument_functions?.join(", ") || "",
      ignoredColumnsText: existing?.ignore_columns?.join(', ') || '',
      ignoredTargetColumnsText: existing ? existing.ignore_target_columns?.join(', ') || ''
        : defaultTargetColumns && !targetColumnsUnavailable(item, engine) ? 'data_upload_ts' : '',
      columnTypesText: assignmentText(existing?.column_types),
      softDelete: !!existing?.exchange_type && existing.exchange_type.soft_delete !== false,
      exchangeTypeColumn: existing?.exchange_type?.column || 'exchange_type',
      watermark: existing?.watermark || '',
      snapshotKey: existing?.snapshot_key?.join(', ') || '',
      definition: existing?.definition || '',
    };
  });
}

export function filterCatalogObjects(catalog: EditableCatalogObject[], showSystemObjects: boolean) {
  return catalog.filter(object => showSystemObjects || object.category !== 'internal');
}

export function setCatalogSelection(catalog: EditableCatalogObject[], checked: boolean, viewUnavailable = false) {
  for (const object of catalog) {
    if (checked && (!object.selectable || isSyncMetadata(object.name) || (object.kind === 'view' && viewUnavailable))) continue;
    object.checked = checked;
  }
}

export function targetMappingIssues(objects: readonly Pick<SavedSyncObject, 'target_schema' | 'target_table'>[]): ('' | 'missing' | 'duplicate')[] {
  const keys = objects.map(object => object.target_schema && object.target_table
    ? `${object.target_schema.toLowerCase()}.${object.target_table.toLowerCase()}` : '');
  const seen = new Set<string>();
  const duplicates = new Set<string>();
  for (const key of keys) {
    if (!key) continue;
    if (seen.has(key)) duplicates.add(key);
    else seen.add(key);
  }
  return keys.map(key => !key ? 'missing' : duplicates.has(key) ? 'duplicate' : '');
}

// offline：本地数据文件导入，视图来自视图导出的物化结果；不读定义，唯一键可不填（不填按整行行键 _cdc_row_key）
export function buildSyncObjects(catalog: EditableCatalogObject[], engine: string, captureMode: CaptureMode = 'log', offline = false): SavedSyncObject[] {
  const snapshot = captureMode === 'snapshot' && !offline;
  const directRead = captureMode === 'watermark' || captureMode === 'snapshot';
  const watermark = captureMode === 'watermark';
  const objects = catalog.filter(object => object.checked).map(entry => {
    if (entry.kind !== 'table') throw new Error('开源版仅支持普通表同步');
    const object = snapshot && entry.kind === 'table' ? { ...entry, softDelete: false, key: '', snapshotKey: '' } : entry;
    return {
      ...(object.softDelete ? { exchange_type: buildExchangeType(object, engine) } : {}),
      source: object.name,
      kind: object.kind,
      target_schema: object.targetSchema.trim(),
      target_table: object.targetTable.trim(),
      // A watermark task reads a table without a primary key by the key named here.
      key: snapshot ? undefined : engine === 'mssql' || directRead || isRowKey(object.key) ? object.key.split(',').map(value => value.trim()).filter(Boolean) : undefined,
      columns: parseAssignments(object.columnsText, `${object.name} 列改名`),
      ignore_columns: object.ignoredColumnsText.split(/[,，\r\n]+/).map(value => value.trim()).filter(Boolean),
      ignore_target_columns: buildIgnoreTargetColumns(object, engine),

      column_types: parseAssignments(object.columnTypesText, `${object.name} 目标类型`),
      watermark: watermark ? (object.watermark || '').trim() || undefined : undefined,
      // the copy of an object keyed by row hash resumes in the order of these
      // when the watermark source copies it
      ...(directRead && isRowKey(object.key) && keyColumns(object.snapshotKey || '').length ? { snapshot_key: keyColumns(object.snapshotKey || '') } : {}),
    };
  });
  if (!objects.length) throw new Error('请至少选择一张表');
  const issues = targetMappingIssues(objects);
  if (issues.includes('missing')) throw new Error('已选对象都需要填写目标 Schema 和目标表');
  if (issues.includes('duplicate')) throw new Error('多个源对象不能写入同一张目标表，请调整目标映射');
  return objects;
}

/** Why soft deletion cannot be enabled for this object. */
export function softDeleteUnavailable(object: EditableCatalogObject, engine: string): string {
  if (engine === 'tidb') return 'TiDB 原生链路暂不支持软删除';
  if (object.kind === 'view' && ['cache', 'dameng'].includes(engine)) return '该视图采用整表清空重载，暂不支持软删除';
  return '';
}

export function targetColumnsUnavailable(object: { kind: SyncKind }, engine: string): string {
  if (object.kind === 'view' && ['cache', 'dameng'].includes(engine)) return '该视图采用整表清空重载，暂不支持保留下游维护字段';
  return '';
}

function buildIgnoreTargetColumns(object: EditableCatalogObject, engine: string): string[] {
  const names = (object.ignoredTargetColumnsText || '').split(/[,，\r\n]+/).map(value => value.trim()).filter(Boolean);
  if (!names.length) return [];
  const unavailable = targetColumnsUnavailable(object, engine);
  if (unavailable) throw new Error(`${object.name}：${unavailable}`);
  const seen = new Set<string>();
  const columns = parseAssignments(object.columnsText, `${object.name} 列改名`) || {};
  const mapped = Object.values(columns).map(name => name.toLowerCase());
  const keys = keyColumns(object.key).map(name => (Object.entries(columns).find(([source]) => source.toLowerCase() === name.toLowerCase())?.[1] || name).toLowerCase());
  for (const name of names) {
    const lower = name.toLowerCase();
    if (!/^[A-Za-z_][A-Za-z0-9_$]{0,63}$/.test(name) || seen.has(lower)) throw new Error(`${object.name}：下游维护字段无效或重复：${name}`);
    seen.add(lower);
    if (lower === ROW_KEY || keys.includes(lower)) throw new Error(`${object.name}：下游维护字段不能是唯一键：${name}`);
    if (mapped.includes(lower)) throw new Error(`${object.name}：源字段不能映射到下游维护字段：${name}`);
    if (object.softDelete && lower === (object.exchangeTypeColumn || 'exchange_type').trim().toLowerCase()) throw new Error(`${object.name}：下游维护字段不能是操作标记列：${name}`);
  }
  return names;
}

function buildExchangeType(object: EditableCatalogObject, engine: string): ExchangeType | undefined {
  if (!object.softDelete) return undefined;
  const unavailable = softDeleteUnavailable(object, engine);
  if (unavailable) throw new Error(`${object.name}：${unavailable}`);
  const column = (object.exchangeTypeColumn || '').trim();
  if (!/^[A-Za-z_][A-Za-z0-9_$]{0,63}$/.test(column)) throw new Error(`${object.name}：请填写有效的操作标记列`);
  const columns = parseAssignments(object.columnsText, `${object.name} 列改名`) || {};
  if (Object.values(columns).some(target => target.toLowerCase() === column.toLowerCase())) throw new Error(`${object.name}：操作标记列不能映射源字段`);
  if (keyColumns(object.key).some(key => (Object.entries(columns).find(([source]) => source.toLowerCase() === key.toLowerCase())?.[1] || key).toLowerCase() === column.toLowerCase())) throw new Error(`${object.name}：操作标记列不能是唯一键`);
  return { column, soft_delete: true };
}

/**
 * The hidden key column of an object without a reliable key of its rows:
 * TiCDC keys each row by a hash of its whole content, NULLs and duplicate
 * rows included.
 */
export const ROW_KEY = '_cdc_row_key';

/** Whether a key text names the row key. */
export function isRowKey(key: string): boolean {
  const columns = keyColumns(key);
  return columns.length === 1 && columns[0].toLowerCase() === ROW_KEY;
}

/** Engines whose log CDC follows the changes of tables keyed by row hash. */
const ROW_KEY_LOG_TABLES = ['oracle', 'mssql', 'mysql', 'postgres', 'dameng'];
export function rowKeySupported(engine: string, kind: SyncKind, mode: CaptureMode | 'hybrid'): boolean {
  return kind === 'table' && (mode !== 'log' || ROW_KEY_LOG_TABLES.includes(engine));
}

export function rowKeyBehavior(mode: CaptureMode | 'hybrid'): string {
  if (mode === 'log') return '日志 CDC 跟随增量';
  if (mode === 'hybrid') return '全量后交给日志 CDC 跟随增量（交接时按日志起点比对修复）';
  if (mode === 'watermark') return '水位轮询只做全量，不跟随增量';
  return '全量同步只做全量';
}

/** Whether a copy of an object keyed by row hash resumes by its snapshot key: the watermark source copies it. */
export function rowKeyResumes(mode: CaptureMode | 'hybrid'): boolean {
  return mode === 'watermark' || mode === 'hybrid' || mode === 'snapshot';
}

/** Turns the row key of an object on, or back to the key it had. */
export function setRowKey(object: EditableCatalogObject, on: boolean) {
  if (on === isRowKey(object.key)) return;
  if (on) {
    object.keyBeforeRowKey = object.key;
    // the key it had orders the copy, unless columns are named already
    if (!object.snapshotKey?.trim()) object.snapshotKey = object.key;
    object.key = ROW_KEY;
    return;
  }
  object.key = object.keyBeforeRowKey ?? '';
  object.keyBeforeRowKey = undefined;
}

/** Key columns of a key text, as the user separates them. */
export function keyColumns(key: string): string[] {
  return key.split(/[,，]/).map(column => column.trim()).filter(Boolean);
}

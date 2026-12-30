// Copyright 2026 TenSafe, Inc.
import { isSyncMetadata } from './object-editor';

// Never convert a TSO, SCN or LSN to a JavaScript number.
export interface IncrementalStart {
  mode: 'current' | 'time' | 'position';
  time?: string;
  zone?: string;
  position?: string;
  slot?: string;
  resolved?: string;
  identity?: string;
  proof?: string;
  gc_safe_point?: string;
  resolved_at?: string;
  baseline_confirmed: boolean;
}

export const positionExamples = {
  tidb: 'TSO · 471468400553230378',
  oracle: 'SCN · 105215470',
  mysql: 'binlog · mysql-bin.000123:45678',
  postgres: 'LSN · 0/16B6C50',
  mssql: 'LSN · 00000023000001D80001',
};

export function startRequest(engine: string, start: IncrementalStart): IncrementalStart {
  const data: IncrementalStart = { mode: start.mode, baseline_confirmed: false };
  if (start.mode === 'position') data.position = start.position?.trim();
  if (start.mode === 'time') {
    data.time = start.time?.trim().replace('T', ' ');
    if (data.time?.length === 16) data.time += ':00';
    if (data.time?.includes('.')) data.time = data.time.padEnd(23, '0');
    data.zone = start.zone?.trim() || 'Asia/Shanghai';
  }
  if (engine === 'postgres') data.slot = start.slot?.trim();
  return data;
}

export interface CutoverObject {
  kind: 'table' | 'view';
  source: string;
  target_schema: string;
  target_table: string;
  columns?: Record<string, string>;
  column_types?: Record<string, string>;
  ignore_columns?: string[];
  ignore_target_columns?: string[];
  key?: string[];
  exchange_type?: unknown;
}

export function reverseMappings(objects: CutoverObject[], includedMetadata: readonly string[] = []) {
  const seen = new Set<string>();
  return objects.map(o => {
    const [table, schema] = o.source.split('.').reverse();
    const source = o.target_schema + '.' + o.target_table;
    if (o.kind !== 'table' || !schema || !table || seen.has(source) || o.exchange_type || o.key?.length ||
      Object.keys(o.columns ?? {}).length || Object.keys(o.column_types ?? {}).length ||
      o.ignore_columns?.length || o.ignore_target_columns?.length) {
      throw new Error('仅支持普通表一一反转。请核实列改名、忽略列、类型覆盖和键覆盖。');
    }
    seen.add(source);
    return { source, kind: 'table', target_schema: schema, target_table: table };
  }).filter((_, index) => !isSyncMetadata(objects[index].source) || includedMetadata.includes(objects[index].source));
}

export interface ReverseDataSource {
  id: string;
  type: string;
  endpoint: { address: string; user: string };
  enabled: boolean;
  password_set: boolean;
}

export interface ReverseAccount {
  user: string;
  password: string;
  editing: boolean;
}

export function reverseCredential(id: string | undefined, engine: string, address: string, user: string,
  sources: ReverseDataSource[], state: 'loading' | 'ready' | 'failed') {
  if (!id) return 'temporary';
  if (state !== 'ready') return state;
  const ds = sources.find(item => item.id === id);
  if (!ds || !ds.enabled || ds.type !== engine) return 'unavailable';
  if (!ds.password_set) return 'missing';
  if (ds.endpoint.address !== address || ds.endpoint.user !== user.trim()) return 'changed';
  return 'saved';
}

// Only the server resolves the saved password. Never forward a stale override.
export function reverseEndpoint<T extends { user: string; password?: string }>(
  endpoint: T, account: ReverseAccount, mode: ReturnType<typeof reverseCredential>,
) {
  const { password: _ignored, ...connection } = endpoint;
  const user = account.user.trim();
  if (!user || mode === 'loading' || mode === 'failed' || mode === 'unavailable') return null;
  if (mode === 'saved' && !account.editing) return { ...connection, user };
  if (!account.password) return null;
  return { ...connection, user, password: account.password };
}

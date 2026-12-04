// Copyright 2026 TenSafe, Inc.
export interface CompareFilter { column: string; op: string; values?: string[] }
export type CompareFilters = Record<string, CompareFilter[]>;
export interface CompareColumn { name: string; type: string }

export const compareOperators = [
  ['eq', '等于'], ['ne', '不等于'], ['gt', '大于'], ['ge', '大于等于'],
  ['lt', '小于'], ['le', '小于等于'], ['between', '介于（含边界）'],
  ['in', '属于列表'], ['not_in', '不属于列表'], ['is_null', '为空'], ['is_not_null', '非空'],
];

export function filterValueCount(op: string): number {
  if (op === 'is_null' || op === 'is_not_null') return 0;
  return op === 'between' ? 2 : 1;
}

export function filterInputType(type = '', engine = ''): 'date' | 'datetime-local' | 'text' {
  const t = type.toUpperCase();
  if (t === 'DATE') return engine === 'oracle' ? 'datetime-local' : 'date';
  if (engine === 'mssql' && t === 'TIMESTAMP') return 'text';
  // SQL Server timestamp is binary rowversion; metadata names it accordingly.
  return /DATETIME|TIMESTAMP/.test(t) ? 'datetime-local' : 'text';
}

export function compareFilterSummary(filters?: CompareFilters): string {
  const entries = Object.entries(filters || {}).filter(([, list]) => list.length);
  if (!entries.length) return '未设置字段条件';
  return `${entries.length} 个对象 · ${entries.reduce((n, [, list]) => n + list.length, 0)} 条过滤条件`;
}

export function normalizeCompareFilters(filters: CompareFilters): CompareFilters {
  const result: CompareFilters = {};
  for (const [source, list] of Object.entries(filters)) {
    if (!list.length) continue;
    result[source] = list.map(filter => {
      const column = filter.column.trim();
      if (!column) throw new Error(`${source}：请选择过滤字段`);
      if (!compareOperators.some(([op]) => op === filter.op)) throw new Error('请选择有效的运算符');
      const values = filter.values || [];
      const many = filter.op === 'in' || filter.op === 'not_in';
      if (many ? !values.length : values.length !== filterValueCount(filter.op)) throw new Error(`${source}：请填写过滤值`);
      return { column, op: filter.op, values: [...values] };
    });
  }
  return result;
}

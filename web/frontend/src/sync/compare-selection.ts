// Copyright 2026 TenSafe, Inc.
export type CompareObjectKind = 'table' | 'view';

export interface CompareSelectableObject {
  source: string;
  kind: CompareObjectKind;
}

export interface CompareObjectRef {
  source: string;
  kind: CompareObjectKind;
}

export type CompareSelectionPreset = 'all' | CompareObjectKind | 'none';

export function compareObjectKey(object: CompareSelectableObject): string {
  return `${object.kind}\u0000${object.source}`;
}

export function compareSelection(
  objects: CompareSelectableObject[],
  preset: CompareSelectionPreset,
): Set<string> {
  return new Set(objects
    .filter(object => preset === 'all' || object.kind === preset)
    .map(compareObjectKey));
}

export function compareRecheckSelection(
  objects: CompareSelectableObject[],
  previous?: CompareObjectRef[] | null,
): { keys: Set<string>; missing: number } {
  const available = compareSelection(objects, 'all');
  if (!previous) return { keys: available, missing: 0 };
  const requested = new Set(previous.map(compareObjectKey));
  const keys = new Set([...requested].filter(key => available.has(key)));
  return { keys, missing: requested.size - keys.size };
}

export function selectedCompareObjects(
  objects: CompareSelectableObject[],
  selected: ReadonlySet<string>,
): CompareObjectRef[] {
  return objects
    .filter(object => selected.has(compareObjectKey(object)))
    .map(({ source, kind }) => ({ source, kind }));
}

export function compareObjectScope(total: number, selected?: CompareObjectRef[] | null): string {
  if (selected == null) return `全部 ${total} 个对象`;
  const tables = selected.filter(object => object.kind === 'table').length;
  const views = selected.length - tables;
  return `已选 ${selected.length}/${total} 个 · ${tables} 表 · ${views} 视图`;
}

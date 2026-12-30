// Copyright 2026 TenSafe, Inc.
import { computed, ref, shallowRef, watch, type ComputedRef } from 'vue';

export interface TargetName {
  target_schema: string;
  target_table: string;
}
export interface TargetMapping extends TargetName { source: string }
export interface TargetMatch extends TargetMapping {
  status: 'exact' | 'matched' | 'missing' | 'ambiguous';
  candidates?: TargetName[];
  detail?: string;
}
export interface TargetNameReport {
  items: TargetMatch[];
  changed: number;
  unresolved: number;
  proof?: string;
}

export function sameTarget(a: TargetName, b: TargetName) {
  return a.target_schema === b.target_schema && a.target_table === b.target_table;
}

export function resolvedTarget(item: TargetMatch) {
  return item.status === 'exact' || item.status === 'matched';
}

// A partial response must never authorize saving a different set of tables.
export function checkTargetReport(report: TargetNameReport, objects: TargetMapping[]) {
  const sources = new Set(objects.map(o => o.source));
  if (!objects.length || objects.length !== report.items?.length || report.items.some(item =>
    !sources.delete(item.source) || (resolvedTarget(item)
      ? !item.target_schema?.trim() || !item.target_table?.trim()
      : item.status !== 'missing' && item.status !== 'ambiguous')
  ) || report.items.filter(item => !resolvedTarget(item)).length !== report.unresolved) {
    throw new Error('目标表识别结果不完整，请重新识别。');
  }
  return report;
}

export function targetMappings(objects: TargetMapping[]) {
  return objects.map(({ source, target_schema, target_table }) => ({ source, target_schema, target_table }));
}

export function useCreateTargetNames<T extends { objects: TargetMapping[] }>(
  request: ComputedRef<T | null>,
  resolve: (input: T) => Promise<TargetNameReport>,
  apply: (source: string, target: TargetName) => void,
) {
  const retry = ref(0);
  const current = computed(() => request.value && { request: request.value, retry: retry.value });
  const accepted = shallowRef<typeof current.value>(null);
  const report = shallowRef<TargetNameReport>();
  const error = ref('');
  const items = computed(() => new Map(report.value?.items.map(item => [item.source, item])));
  const ready = computed(() => !!current.value && accepted.value === current.value && report.value?.unresolved === 0);

  watch(current, (input, _, onCleanup) => {
    // Applying the real spellings changes the request itself. Do not re-query
    // that same selection or replace its "matched" badges with "exact".
    if (input && input === accepted.value) return;
    accepted.value = null;
    report.value = undefined;
    error.value = '';
    if (!input) return;
    let cancelled = false;
    const timer = setTimeout(async () => {
      try {
        const result = await resolve(input.request);
        if (cancelled || current.value !== input) return;
        checkTargetReport(result, input.request.objects);
        for (const item of result.items) {
          if (item.status === 'matched') apply(item.source, item);
        }
        report.value = result;
        accepted.value = current.value;
      } catch (e) {
        if (!cancelled && current.value === input) error.value = e instanceof Error ? e.message : String(e);
      }
    }, 450);
    onCleanup(() => { cancelled = true; clearTimeout(timer); });
  }, { immediate: true });

  return { ready, report, items, error, retry: () => retry.value++ };
}

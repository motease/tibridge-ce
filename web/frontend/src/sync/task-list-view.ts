// Copyright 2026 TenSafe, Inc.
interface TaskListView {
  search: string;
  state: string;
  kind: string;
  source: string;
  page: number;
  pageSize: number;
}

const defaults: TaskListView = { search: '', state: 'all', kind: 'all', source: '', page: 1, pageSize: 10 };
const states = new Set(['all', 'running', 'completed', 'paused', 'stopped', 'failed', 'interrupted']);
const kinds = new Set(['all', 'formal', 'test']);
const pageSizes = new Set([10, 20, 50]);
const storageKey = (scope: string) => `ticdc.sync.task-list.v1:${scope}`;

export function readTaskListView(scope?: string): TaskListView {
  if (!scope) return { ...defaults };
  try {
    const raw = sessionStorage.getItem(storageKey(scope));
    if (!raw || raw.length > 8192) return { ...defaults };
    const view = JSON.parse(raw);
    return {
      search: typeof view?.search === 'string' ? view.search : defaults.search,
      state: states.has(view?.state) ? view.state : defaults.state,
      kind: kinds.has(view?.kind) ? view.kind : defaults.kind,
      source: typeof view?.source === 'string' ? view.source : defaults.source,
      page: Number.isSafeInteger(view?.page) && view.page >= 1 && view.page <= 1_000_000 ? view.page : defaults.page,
      pageSize: pageSizes.has(view?.pageSize) ? view.pageSize : defaults.pageSize,
    };
  } catch { return { ...defaults }; }
}

export function saveTaskListView(scope: string | undefined, view: TaskListView) {
  if (!scope) return;
  try {
    const raw = JSON.stringify(view);
    if (raw.length > 8192) sessionStorage.removeItem(storageKey(scope));
    else sessionStorage.setItem(storageKey(scope), raw);
  } catch { /* The live task list still works when browser storage is unavailable. */ }
}

<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, onMounted, onUnmounted, ref } from 'vue';
import { getAuthToken } from '../api/client';
import { communityEdition } from '../edition';
import { debugQuerySummary, type DebugQuery } from '../sync/debug-query';
import { copyToClipboard } from '../utils/clipboard';
type DebugEvent = { time: string; category: string; event: string; kind: string; details: Record<string, unknown> };
type DebugCapabilities = { debug_supported: boolean; logminer_supported: boolean };
const props = defineProps<{ taskId: string; engine: string; runtimePolicyReady: boolean }>();
const report = ref<{ queries: DebugQuery[]; events: DebugEvent[]; partial: boolean }>();
const taskDebug = ref<DebugCapabilities>();
const categoryOptions = [{ key: 'sql', label: '完整 SQL' }, { key: 'view', label: '视图轮次' }, { key: 'logminer', label: '日志采集' }, { key: 'checkpoint', label: '检查点' }, { key: 'selfheal', label: '自愈' }] as const;
const selectedCategory = ref<typeof categoryOptions[number]['key']>('sql');
const loading = ref(false), error = ref(''), automatic = ref(true), visible = ref(20);
const activeDebugPolicy = computed(() => props.runtimePolicyReady && taskDebug.value?.debug_supported === true);
const recordedQueries = computed(() => (report.value?.queries || []).filter(query => !communityEdition || query.kind !== 'view'));
const recordedEvents = computed(() => (report.value?.events || []).filter(event => !communityEdition || event.kind !== 'view'));
const categories = computed(() => {
  if (!communityEdition) return categoryOptions;
  return categoryOptions.filter(({ key }) => {
    if (key === 'view' || key === 'selfheal') return false;
    if (key === 'sql') return recordedQueries.value.length > 0 || (activeDebugPolicy.value && props.engine === 'oracle');
    return recordedEvents.value.some(event => event.category === key) ||
      (activeDebugPolicy.value && (key === 'checkpoint' || taskDebug.value?.logminer_supported === true));
  });
});
const category = computed(() => categories.value.some(option => option.key === selectedCategory.value) ? selectedCategory.value : categories.value[0]?.key);
const events = computed(() => recordedEvents.value.filter(event => event.category === category.value).slice(0, 100));
const queries = computed(() => recordedQueries.value.slice(0, visible.value).map(query => ({ ...query, summary: debugQuerySummary(query) })));
const copyMessage = ref('');
let timer: ReturnType<typeof setInterval> | undefined;
let controller: AbortController | undefined;
async function load() {
  if (loading.value) return;
  loading.value = true;
  controller = new AbortController();
  try {
    const base = `${import.meta.env.VITE_API_BASE || ''}/api/ticdc/tasks/${encodeURIComponent(props.taskId)}`;
    const init = { headers: { Authorization: `Bearer ${getAuthToken()}` }, signal: controller.signal };
    const policy = communityEdition && props.runtimePolicyReady
      ? fetch(`${base}/runtime-policy`, init).then(async response => response.ok ? await response.json() as DebugCapabilities : undefined).catch(() => undefined)
      : undefined;
    const response = await fetch(`${base}/debug-logs`, init);
    const value = await response.json();
    if (!response.ok) throw Error(value.error || '读取诊断日志失败');
    report.value = value; error.value = '';
    taskDebug.value = await policy;
  } catch (e) { if ((e as Error).name !== 'AbortError') error.value = (e as Error).message; }
  finally { loading.value = false; }
}
onMounted(() => {
  void load();
  timer = setInterval(() => {
    if (automatic.value && (!communityEdition || props.runtimePolicyReady)) void load();
  }, 5000);
});
onUnmounted(() => { if (timer) clearInterval(timer); controller?.abort(); });
function pretty(value: unknown) { return JSON.stringify(value, null, 2); }
function localTime(value: string) {
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString('zh-CN', { hour12: false });
}
async function copySQL(sql: string) {
  copyMessage.value = await copyToClipboard(sql) ? '完整 SQL 已复制' : '复制失败，请选中下方 SQL 文本复制。';
}
</script>

<template>
  <section v-if="categories.length" class="debug-logs" aria-label="分类诊断日志">
    <header><strong>分类诊断日志</strong><label v-if="!communityEdition || activeDebugPolicy"><input type="checkbox" v-model="automatic" /> 每 5 秒刷新</label><button :disabled="loading" @click="load">刷新诊断日志</button></header>
    <p v-if="!communityEdition || activeDebugPolicy">在配置页的“实时运行策略”中开启调试模式并选择类别。这里读取每个进程最近 4 MiB 日志，最多显示 200 条查询、500 条其他事件；历史和轮转文件可通过下方“下载日志”获取。</p>
    <p v-else>此处可查看最近已记录的诊断日志。运行日志及轮转文件可通过下方“下载日志”获取。</p>
    <p v-if="report?.partial" role="status">当前为最近日志窗口。<template v-if="categories.some(option => option.key === 'sql')">缺少 SQL 片段时会明确标记，</template>请下载完整日志查阅。</p>
    <nav><button v-for="option in categories" :key="option.key" :class="{ active: category === option.key }" @click="selectedCategory = option.key">{{ option.label }}</button></nav>
    <template v-if="category === 'sql'">
      <p v-if="!recordedQueries.length">暂无 SQL 调试记录。开启后，新发出的查询才会被记录。</p>
      <details v-for="query in queries" :key="query.kind + query.id">
        <summary>{{ localTime(query.time) }} · {{ query.started?.view || '源端查询' }} · {{ query.summary.phase }} · {{ query.summary.result }} · {{ query.summary.elapsed }}<span v-if="query.finished?.error"> · 失败</span></summary>
        <div class="query-result" aria-label="查询结果说明">
          <strong>{{ query.summary.status }} · {{ query.summary.result }}</strong>
          <p v-if="query.summary.empty">{{ communityEdition ? '本次查询没有匹配记录。' : '本次查询没有匹配记录，不代表整个视图没有数据。' }}</p>
          <p v-if="query.finished?.error" class="warning">{{ query.finished.error }}</p>
          <dl><div><dt>总耗时</dt><dd>{{ query.summary.elapsed }}</dd></div><div><dt>发起查询耗时</dt><dd>{{ query.summary.queryElapsed }}</dd></div><div><dt>取结果耗时</dt><dd>{{ query.summary.fetchElapsed }}</dd></div><div><dt>本轮时间预算</dt><dd>{{ query.summary.budget }}</dd></div><div><dt>读取位置</dt><dd>{{ query.summary.scn }}</dd></div></dl>
          <p v-if="query.summary.scnNote">{{ query.summary.scnNote }}</p>
          <p>发起查询耗时包含驱动调用和网络等待；总耗时还包含取结果、处理及关闭结果集的时间。时间预算是限额，不是实际耗时。</p>
        </div>
        <p v-if="!query.finished">当前窗口尚无结束记录：可能仍在执行、调试已关闭或日志已轮转。</p>
        <template v-if="query.rendered_sql"><header><strong>完整 SQL（已代入参数）</strong><button @click="copySQL(query.rendered_sql)">复制完整 SQL</button></header><pre aria-label="已代入参数的完整 SQL">{{ query.rendered_sql }}</pre><p v-if="query.summary.sessionNote">{{ query.summary.sessionNote }}</p></template>
        <template v-else><p class="warning">{{ query.sql_render_note || '暂未生成参数合并 SQL，请查看原始 SQL 与参数。' }}</p><pre v-if="query.sql" aria-label="原始 SQL 文本">{{ query.sql }}</pre></template>
        <details><summary>技术详情（原始 SQL、参数、查询编号）</summary><p>查询编号和计划摘要用于关联日志，不是错误；以下保留原始记录。</p><pre>{{ query.sql }}</pre><p v-if="query.sql && !query.sql_complete" class="warning">SQL 片段不完整。</p><template v-if="query.binds"><strong>原始参数 {{ query.binds_complete ? '' : '（片段不完整）' }}</strong><pre>{{ query.binds }}</pre></template><pre>{{ pretty({ started: query.started, finished: query.finished }) }}</pre></details>
      </details>
      <p v-if="copyMessage" role="status">{{ copyMessage }}</p>
      <button v-if="recordedQueries.length > visible" @click="visible += 20">再显示 20 条查询</button>
    </template>
    <template v-else><p v-if="!events.length">当前窗口没有此类诊断记录。</p><details v-for="(event, index) in events" :key="event.time + index"><summary>{{ event.time }} · {{ event.kind }} · {{ event.event }}</summary><pre>{{ pretty(event.details) }}</pre></details></template>
    <p v-if="error" role="alert" class="warning">{{ error }}</p>
  </section>
</template>

<style scoped>
.query-result{margin:14px 0;padding:16px;border:1px solid #cbd5e1;border-radius:8px}.query-result dl{display:flex;flex-wrap:wrap;gap:16px 28px;font-size:13px}.query-result dt{opacity:.7}.query-result dd{margin:4px 0 0;font-weight:600}
.debug-logs{margin:18px 0;padding:22px;border:1px solid #cbd5e1;border-radius:12px;background:var(--panel,#fff);color:var(--text,#172b3a)}header{display:flex;align-items:center;gap:18px;flex-wrap:wrap}header strong{font-size:18px;margin-right:auto}p{font-size:13px;line-height:1.7;opacity:.8}nav{display:flex;gap:8px;flex-wrap:wrap;margin:18px 0}button{padding:8px 12px;border:1px solid #cbd5e1;border-radius:6px;background:transparent;color:inherit;cursor:pointer}button.active{background:#0e8394;color:#fff;border-color:#0e8394}details{border-top:1px solid #e2e8f0;padding:12px 0}summary{cursor:pointer;font-size:13px;overflow-wrap:anywhere}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:650px;overflow:auto;padding:16px;background:#f1f5f9;border-radius:6px;font-size:12px;line-height:1.6}.warning{color:#c2410c}
</style>

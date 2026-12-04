<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { reactive, ref } from 'vue';

interface Statement { instance: number; sql_id: string; plan_hash_value: number; module: string; executions: number; elapsed_seconds: number; elapsed_per_exec: number; cpu_seconds: number; buffer_gets_per_exec: number; disk_reads_per_exec: number; rows_per_exec: number; first_load_time?: string; last_active_time?: string; sql_text: string; running: number }
interface Report { user: string; modules: string[]; all_nodes: boolean; min_seconds: number; limit: number; statements: Statement[]; collected_at: string }
interface FullText { sql_id: string; text: string; length: number; truncated: boolean }
const props = defineProps<{ report: Report | null; error?: string; loading?: boolean; loadText: (sqlID: string) => Promise<FullText> }>();
defineEmits<{ refresh: [] }>();

const expanded = ref<Record<string, boolean>>({});
const fullTexts = reactive<Record<string, FullText | string>>({});
function key(s: Statement) { return `${s.instance}-${s.sql_id}-${s.plan_hash_value}`; }
function seconds(value: number) {
  if (!Number.isFinite(value) || value <= 0) return '0 秒';
  if (value < 60) return `${value < 10 ? value.toFixed(2) : value.toFixed(1)} 秒`;
  const h = Math.floor(value / 3600), m = Math.floor((value % 3600) / 60), s = Math.round(value % 60);
  return h ? `${h} 小时 ${m} 分` : `${m} 分 ${s} 秒`;
}
function count(value: number) {
  if (!Number.isFinite(value)) return '—';
  return value >= 100 ? Math.round(value).toLocaleString() : value >= 1 ? value.toFixed(1) : value.toFixed(2);
}
// V$SQL.SQL_TEXT holds the first 1000 bytes; the full text is read on demand.
async function loadFull(s: Statement) {
  if (typeof fullTexts[s.sql_id] === 'object') return;
  fullTexts[s.sql_id] = '读取完整 SQL…';
  try { fullTexts[s.sql_id] = await props.loadText(s.sql_id); }
  catch (e) { fullTexts[s.sql_id] = `完整 SQL 暂不可读，显示前 1000 字节：${e instanceof Error ? e.message : String(e)}`; }
}
async function toggle(s: Statement) {
  const id = key(s);
  expanded.value = { ...expanded.value, [id]: !expanded.value[id] };
  if (expanded.value[id]) await loadFull(s);
}
async function copySQL(s: Statement) {
  await loadFull(s);
  const full = fullTexts[s.sql_id];
  if (typeof full !== 'object' || full.truncated) {
    expanded.value = { ...expanded.value, [key(s)]: true };
    return;
  }
  await copy(full.text);
}
function shownText(s: Statement) {
  const full = fullTexts[s.sql_id];
  return typeof full === 'object' ? full.text : s.sql_text;
}
function localTime(value: string) { return value ? new Date(value).toLocaleString() : '—'; }
async function copy(text: string) { try { await navigator.clipboard.writeText(text); } catch { /* the text stays selectable */ } }
</script>

<template>
  <section class="slow-sql-card">
    <header>
      <div><strong>源库慢 SQL（按任务）</strong><small>本任务同步进程（MODULE 为 {{ report?.modules?.join(' / ') || '任务应用名' }} 及其隔离对象进程）在源库共享池中的语句，按总耗时排序，仅列平均耗时 ≥ {{ report?.min_seconds ?? 1 }} 秒的前 {{ report?.limit ?? 20 }} 条；不读取绑定变量值<template v-if="report && !report.all_nodes">（仅当前实例，未授权 GV$ 视图）</template></small></div>
      <button type="button" @click="$emit('refresh')">{{ loading ? '读取中…' : '刷新' }}</button>
    </header>
    <p v-if="error" class="slow-sql-error">慢 SQL 暂不可读：{{ error }}</p>
    <template v-else-if="report">
      <p v-if="!report.statements.length" class="slow-sql-empty">共享池中没有本任务平均耗时 ≥ {{ report.min_seconds }} 秒的语句。<small>采集于 {{ localTime(report.collected_at) }}</small></p>
      <template v-else>
        <p class="slow-sql-summary"><small>采集于 {{ localTime(report.collected_at) }} · 统计值为语句进入共享池以来的累计值，被挤出共享池后清零</small></p>
        <div class="slow-sql-scroll"><table>
          <thead><tr><th>SQL_ID</th><th>执行次数</th><th>总耗时</th><th>平均耗时</th><th>逻辑读/次</th><th>物理读/次</th><th>行数/次</th><th>最后执行</th><th>执行中</th><th>SQL</th></tr></thead>
          <tbody><tr v-for="s in report.statements" :key="key(s)" :class="{ running: s.running > 0 }">
            <td class="mono">{{ s.sql_id }}<small>@{{ s.instance }} · 计划 {{ s.plan_hash_value }}</small><small>{{ s.module }}</small></td>
            <td>{{ s.executions.toLocaleString() }}</td>
            <td>{{ seconds(s.elapsed_seconds) }}<small>CPU {{ seconds(s.cpu_seconds) }}</small></td>
            <td><b>{{ seconds(s.elapsed_per_exec) }}</b></td>
            <td>{{ count(s.buffer_gets_per_exec) }}</td>
            <td>{{ count(s.disk_reads_per_exec) }}</td>
            <td>{{ count(s.rows_per_exec) }}</td>
            <td>{{ s.last_active_time || '—' }}<small v-if="s.first_load_time">首次 {{ s.first_load_time }}</small></td>
            <td><span v-if="s.running" class="slow-sql-running">{{ s.running }}</span><template v-else>0</template></td>
            <td class="sql">
              <div :class="['slow-sql-text', { open: expanded[key(s)] }]" role="button" tabindex="0"
                :aria-expanded="!!expanded[key(s)]" :aria-label="expanded[key(s)] ? '收起 SQL' : '展开完整 SQL'"
                @click="toggle(s)" @keydown.enter.prevent="toggle(s)" @keydown.space.prevent="toggle(s)">{{ shownText(s) }}</div>
              <small v-if="expanded[key(s)] && typeof fullTexts[s.sql_id] === 'string'">{{ fullTexts[s.sql_id] }}</small>
              <small v-else-if="expanded[key(s)] && typeof fullTexts[s.sql_id] === 'object' && (fullTexts[s.sql_id] as FullText).truncated">已截断显示，原文共 {{ (fullTexts[s.sql_id] as FullText).length.toLocaleString() }} 字符</small>
              <span class="slow-sql-actions"><button type="button" @click="toggle(s)" :aria-expanded="!!expanded[key(s)]">{{ expanded[key(s)] ? '收起' : '展开完整 SQL' }}</button><button type="button" @click="copySQL(s)">复制完整 SQL</button></span>
            </td>
          </tr></tbody>
        </table></div>
      </template>
    </template>
    <p v-else class="slow-sql-empty">{{ loading ? '正在读取源库慢 SQL…' : '尚未读取。' }}</p>
  </section>
</template>

<style scoped>
.slow-sql-card{margin:14px 0;padding:16px;border:1px solid var(--line);border-radius:8px;background:var(--panel-3)}
.slow-sql-card header{display:flex;align-items:start;justify-content:space-between;gap:12px;margin-bottom:10px}.slow-sql-card header>div{display:grid;gap:4px}.slow-sql-card header strong{font-size:15px}.slow-sql-card header small,.slow-sql-empty,.slow-sql-summary small{color:var(--muted);font-size:12px}
.slow-sql-card button{border:0;background:transparent;color:var(--accent);font:inherit;font-weight:600;cursor:pointer;white-space:nowrap;padding:0}
.slow-sql-error{color:#b46415;font-size:12px;line-height:1.5}
.slow-sql-summary{margin:0 0 8px}.slow-sql-empty small{display:block;margin-top:4px}
.slow-sql-scroll{overflow-x:auto}.slow-sql-card table{width:100%;border-collapse:collapse;font-size:12px}.slow-sql-card th,.slow-sql-card td{padding:8px 10px;text-align:left;border-top:1px solid var(--line);vertical-align:top}.slow-sql-card th{color:var(--muted);font-weight:600;white-space:nowrap}.slow-sql-card td small{display:block;color:var(--muted);margin-top:2px}.mono{font-family:monospace}
.slow-sql-card td.sql{min-width:320px;max-width:520px}.slow-sql-text{font-family:monospace;word-break:break-all;white-space:pre-wrap;line-height:1.6;display:-webkit-box;-webkit-box-orient:vertical;-webkit-line-clamp:2;max-height:3.2em;overflow:hidden;cursor:pointer}.slow-sql-text.open{display:block;-webkit-line-clamp:unset;max-height:none;cursor:text}.slow-sql-text:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.slow-sql-actions{display:flex;gap:10px;margin-top:4px}
.slow-sql-running{display:inline-block;padding:2px 6px;border-radius:4px;background:#d6efe0;color:#196c3b;font-weight:700}
tr.running td{background:rgba(25,108,59,.05)}
@media(max-width:650px){.slow-sql-card table{min-width:980px}}
</style>

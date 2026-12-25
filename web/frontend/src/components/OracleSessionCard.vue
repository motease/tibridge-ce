<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, nextTick, ref } from 'vue';
import { activeOracleTaskSessions, oracleOperationName, oracleOperationPercent } from '../sync/oracle-progress';

interface Session { instance: number; sid: number; serial: number; status: string; owner: string; owner_task?: string; task_id?: string; coordinator?: string; machine: string; program: string; process: string; module?: string; logon_time: string; call_seconds: number; event?: string; wait_class?: string; sql_id?: string; sql_text?: string; operation?: string; target?: string; done?: number; total?: number; units?: string; remaining_seconds?: number; kill_sql?: string }
interface Report { user: string; host: string; all_nodes: boolean; sessions: Session[]; collected_at: string; px_error?: string; stop_check?: { state: string; detail: string; sessions: number; active: number; parallel: number } }
interface FullText { sql_id: string; text: string; length: number; truncated: boolean }
const props = defineProps<{ report: Report | null; error?: string; loading?: boolean; loadText?: (sqlID: string) => Promise<FullText> }>();
defineEmits<{ refresh: [] }>();
const showIdle = ref(false);
const ownerLabel: Record<string, string> = { task: '本任务', other_task: '其他任务', residual: '残留会话', local: '本机其他进程', external: '其他客户端' };
const ownerOrder: Record<string, number> = { residual: 0, task: 1, other_task: 2, local: 3, external: 4 };
const residuals = computed(() => (props.report?.sessions || []).filter(s => s.owner === 'residual'));
const killStatements = computed(() => residuals.value.filter(s => s.kill_sql).map(s => s.kill_sql).join('\n'));
const sessions = computed(() => (props.report?.sessions || [])
  .filter(s => showIdle.value || s.status === 'ACTIVE' || s.owner === 'residual')
  .slice().sort((a, b) => (ownerOrder[a.owner] ?? 9) - (ownerOrder[b.owner] ?? 9) || b.call_seconds - a.call_seconds));
const counts = computed(() => {
  const out: Record<string, number> = {};
  for (const s of props.report?.sessions || []) out[s.owner] = (out[s.owner] || 0) + 1;
  return out;
});
const idleCount = computed(() => (props.report?.sessions || []).filter(s => s.status !== 'ACTIVE' && s.owner !== 'residual').length);
const taskQueries = computed(() => activeOracleTaskSessions(props.report?.sessions || [])
  .map(session => ({ session, percent: oracleOperationPercent(session) })));
function duration(seconds?: number) {
  if (!seconds || seconds < 0) return '0 秒';
  const h = Math.floor(seconds / 3600), m = Math.floor((seconds % 3600) / 60), s = seconds % 60;
  return h ? `${h} 小时 ${m} 分` : m ? `${m} 分 ${s} 秒` : `${s} 秒`;
}
function longOp(s: Session) {
  const percent = oracleOperationPercent(s);
  if (percent === null) return '';
  return `${oracleOperationName(s.operation)} ${s.target || ''} ${percent.toFixed(1)}%${s.remaining_seconds ? `，约剩 ${duration(s.remaining_seconds)}` : ''}`;
}
function units(value?: string) { return value?.toLowerCase() === 'blocks' ? '数据块' : value || '工作量'; }
function localTime(value: string) { return value ? new Date(value).toLocaleString() : '—'; }
async function copy(text: string) { try { await navigator.clipboard.writeText(text); } catch { /* the text stays selectable */ } }
// The full text of a session's statement, from the task's SQL text endpoint.
const sqlCopy = ref<Record<string, string>>({});
const sqlFallback = ref<Record<string, string>>({});
function sessionKey(s: Session) { return `${s.instance}-${s.sid}-${s.serial}`; }
async function copyFullSQL(s: Session) {
  if (!s.sql_id || !props.loadText) return;
  const key = sessionKey(s);
  const show = (message: string) => {
    sqlCopy.value = { ...sqlCopy.value, [key]: message };
    window.setTimeout(() => { if (sqlCopy.value[key] === message) { const next = { ...sqlCopy.value }; delete next[key]; sqlCopy.value = next; } }, 3000);
  };
  sqlCopy.value = { ...sqlCopy.value, [key]: '读取中…' };
  let text: string;
  try {
    const full = await props.loadText(s.sql_id);
    text = full.text + (full.truncated ? `\n-- 已截断：原文共 ${full.length} 字符` : '');
  } catch (e) {
    show(`读取失败：${e instanceof Error ? e.message : String(e)}`);
    return;
  }
  try {
    await navigator.clipboard.writeText(text);
    show('已复制');
  } catch {
    // The clipboard was refused: show the text selected, for Ctrl+C.
    sqlFallback.value = { ...sqlFallback.value, [key]: text };
    show('剪贴板不可用，请手动复制');
    await nextTick();
    const area = document.getElementById(`session-sql-${key}`) as HTMLTextAreaElement | null;
    area?.focus();
    area?.select();
  }
}
function closeFallback(s: Session) { const next = { ...sqlFallback.value }; delete next[sessionKey(s)]; sqlFallback.value = next; }
</script>

<template>
  <section class="session-card">
    <header>
      <div><strong>Oracle 源库会话</strong><small>源库用户 {{ report?.user || '—' }} 的会话：等待事件、本次调用已执行时长与长操作进度；客户端进程已退出的为残留会话<template v-if="report && !report.all_nodes">（仅当前实例，未授权 GV$ 视图）</template></small></div>
      <button type="button" @click="$emit('refresh')">{{ loading ? '读取中…' : '刷新' }}</button>
    </header>
    <p v-if="error" class="session-error">会话暂不可读：{{ error }}</p>
    <template v-else-if="report">
      <div v-if="report.stop_check" class="session-residual" role="status"><strong>停止后的源端确认</strong>：{{ report.stop_check.detail }}<small v-if="report.stop_check.sessions"> 会话 {{ report.stop_check.sessions }} · 活动 {{ report.stop_check.active }} · PX {{ report.stop_check.parallel }}</small></div>
      <p v-if="report.px_error" class="session-error">{{ report.px_error }}</p>
      <section v-if="taskQueries.length" class="source-query-progress" aria-label="本任务源端查询进度">
        <strong>源端查询进度</strong>
        <small>仅表示 Oracle 当前扫描、排序等操作的进度，不代表同步完成度；操作切换时会重新计数。</small>
        <div v-for="{ session: s, percent } in taskQueries" :key="sessionKey(s)" class="source-query-operation">
          <div class="source-query-title"><span>{{ oracleOperationName(s.operation) }}<b v-if="s.target"> · {{ s.target }}</b></span><strong>{{ percent === null ? '暂无百分比' : `${percent.toFixed(1)}%` }}</strong></div>
          <progress v-if="percent !== null" :value="percent" max="100" :aria-label="`${s.target || s.operation} 当前操作进度`"></progress>
          <small v-if="percent !== null">{{ (s.done || 0).toLocaleString() }} / {{ (s.total || 0).toLocaleString() }} {{ units(s.units) }}<template v-if="s.remaining_seconds && s.remaining_seconds > 0"> · 当前操作预计还需 {{ duration(s.remaining_seconds) }}</template></small>
          <small v-else>Oracle 暂未报告可量化的长操作进度。</small>
          <small>本次调用已执行 {{ duration(s.call_seconds) }} · 等待事件：{{ s.event || '—' }} · 会话 {{ s.sid }},{{ s.serial }},@{{ s.instance }}</small>
        </div>
      </section>
      <p class="session-summary">
        <span v-for="(label, owner) in ownerLabel" :key="owner" :class="['session-owner', owner]">{{ label }} {{ counts[owner] || 0 }}</span>
        <label><input v-model="showIdle" type="checkbox"> 显示空闲会话（{{ idleCount }}）</label>
        <small>采集于 {{ localTime(report.collected_at) }}</small>
      </p>
      <div v-if="residuals.length" class="session-residual">
        <strong>发现 {{ residuals.length }} 个残留会话</strong>：本机客户端 PID 已不存在，Oracle 会话仍可见；空闲会话不等于仍在执行查询。下列语句仅针对已确认任务归属的协调会话，请 DBA 核对后执行：
        <pre v-if="killStatements">{{ killStatements }}</pre>
        <button v-if="killStatements" type="button" @click="copy(killStatements)">复制语句</button>
      </div>
      <p v-if="!sessions.length" class="session-empty">没有活动会话。</p>
      <div v-else class="session-scroll"><table>
        <thead><tr><th>归属</th><th>会话</th><th>本次调用</th><th>等待事件</th><th>SQL</th><th>长操作</th></tr></thead>
        <tbody><tr v-for="s in sessions" :key="`${s.instance}-${s.sid}-${s.serial}`" :class="s.owner">
          <td><span :class="['session-owner', s.owner]">{{ ownerLabel[s.owner] || s.owner }}</span><small v-if="s.owner_task">{{ s.owner_task }}</small><small>{{ s.program }} · PID {{ s.process || '—' }}</small></td>
          <td class="mono">{{ s.sid }},{{ s.serial }},@{{ s.instance }}<small>{{ s.status === 'ACTIVE' ? '活动' : '空闲' }} · 登录 {{ s.logon_time }}</small><small v-if="s.machine">{{ s.machine }}</small><small v-if="s.coordinator">PX 协调会话 {{ s.coordinator }}</small></td>
          <td>{{ duration(s.call_seconds) }}</td>
          <td>{{ s.event || '—' }}<small v-if="s.wait_class">{{ s.wait_class }}</small></td>
          <td class="sql"><span class="mono">{{ s.sql_id || '—' }}</span><small v-if="s.sql_text">{{ s.sql_text }}</small>
            <span v-if="s.sql_id && loadText" class="session-sql-copy"><button type="button" @click="copyFullSQL(s)">复制完整 SQL</button><em v-if="sqlCopy[sessionKey(s)]">{{ sqlCopy[sessionKey(s)] }}</em></span>
            <span v-if="sqlFallback[sessionKey(s)]" class="session-sql-fallback"><textarea :id="`session-sql-${sessionKey(s)}`" readonly rows="6" :value="sqlFallback[sessionKey(s)]" @focus="($event.target as HTMLTextAreaElement).select()"></textarea><button type="button" data-i18n-context="dialog" @click="closeFallback(s)">关闭</button></span></td>
          <td>{{ longOp(s) || '—' }}</td>
        </tr></tbody>
      </table></div>
    </template>
    <p v-else class="session-empty">{{ loading ? '正在读取源库会话…' : '尚未读取。' }}</p>
  </section>
</template>

<style scoped>
.session-card{margin:14px 0;padding:16px;border:1px solid var(--line);border-radius:8px;background:var(--panel-3)}
.session-card header{display:flex;align-items:start;justify-content:space-between;gap:12px;margin-bottom:10px}.session-card header>div{display:grid;gap:4px}.session-card header strong{font-size:15px}.session-card header small,.session-empty,.session-summary small{color:var(--muted);font-size:12px}
.session-card button{border:0;background:transparent;color:var(--accent);font:inherit;font-weight:600;cursor:pointer;white-space:nowrap}
.session-error{color:#b46415;font-size:12px;line-height:1.5}
.source-query-progress{display:grid;gap:6px;padding:12px;margin-bottom:14px;border:1px solid var(--line);border-radius:7px;background:var(--panel)}.source-query-progress>strong{font-size:14px}.source-query-progress small{display:block;color:var(--muted);font-size:12px;line-height:1.6}.source-query-operation{display:grid;gap:4px;padding-top:8px}.source-query-title{display:flex;justify-content:space-between;gap:12px;font-size:13px;overflow-wrap:anywhere}.source-query-title strong{color:var(--accent);white-space:nowrap}.source-query-title b{font-weight:600}.source-query-operation progress{width:100%;height:12px;accent-color:var(--accent)}
.session-summary{display:flex;flex-wrap:wrap;gap:8px;align-items:center;font-size:12px;margin:0 0 10px}.session-summary label{display:flex;gap:4px;align-items:center;color:var(--muted)}
.session-owner{display:inline-block;padding:2px 6px;border-radius:4px;background:var(--line);font-size:11px;font-weight:700}.session-owner.task{background:#d6efe0;color:#196c3b}.session-owner.residual{background:#f8d7d3;color:#9b2a1d}.session-owner.other_task{background:#dfe8f7;color:#2c5291}
.session-residual{border:1px solid #e2a59c;background:#fff4f2;border-radius:7px;padding:10px 12px;margin-bottom:10px;font-size:12px;line-height:1.6}.session-residual pre{margin:6px 0;white-space:pre-wrap;font-size:12px}
.session-scroll{overflow-x:auto}.session-card table{width:100%;border-collapse:collapse;font-size:12px}.session-card th,.session-card td{padding:8px 10px;text-align:left;border-top:1px solid var(--line);vertical-align:top}.session-card th{color:var(--muted);font-weight:600}.session-card td small{display:block;color:var(--muted);margin-top:2px}.session-card td.sql small{max-width:420px;word-break:break-all}.mono{font-family:monospace}
tr.residual td{background:#fff8f6}
.session-sql-copy{display:flex;gap:8px;align-items:center;margin-top:4px}.session-sql-copy em{font-style:normal;color:var(--muted);font-size:11px;max-width:360px;word-break:break-all}
.session-sql-fallback{display:grid;gap:4px;margin-top:4px}.session-sql-fallback textarea{width:100%;min-width:320px;font:12px monospace}.session-sql-fallback button{justify-self:start}
@media(max-width:650px){.session-card table{min-width:820px}}
</style>

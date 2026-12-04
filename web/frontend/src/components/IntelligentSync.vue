<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, onMounted, onUnmounted, ref } from 'vue';
import { getAuthToken } from '../api/client';
import type { SCNSyncStatus, SCNRecoveryReport } from '../sync/scn-point';

type Config = { enabled: boolean; paused?: boolean; interval_minutes: number; lag_threshold_minutes: number; cooldown_minutes: number };
type Baseline = { complete: boolean; method: string; used_scn?: boolean | null; snapshot_scn?: string; completed_at?: string; evidence?: string };
type Report = { baselines?: Record<string, Baseline>; config: Config; status: SCNSyncStatus; eligible: boolean; reason?: string; mode?: string; mode_hint?: string };
const props = defineProps<{ taskId: string; canManage: boolean }>();
const emit = defineEmits<{ saved: []; updated: [report: SCNRecoveryReport] }>();
const report = ref<Report>();
const draft = ref<Config>({ enabled: false, interval_minutes: 15, lag_threshold_minutes: 15, cooldown_minutes: 15 });
const editing = ref(false), busy = ref(false), error = ref(''), notice = ref('');
const active = computed(() => ['requested', 'running'].includes(report.value?.status.state || ''));
const label = computed(() => ({ requested: '等待执行', running: '正在补差', completed: '上轮补差完成', failed: '上轮未完成' }[report.value?.status.state || ''] || (report.value?.config.enabled ? '等待触发条件' : '自动补差未开启')));
const points = computed(() => [...new Set([...Object.keys(report.value?.status.lower || {}), ...Object.keys(report.value?.status.upper || {})])]);
const time = (value?: string) => value ? new Date(value).toLocaleString() : '—';
async function request(action: string, method = 'GET', body?: unknown) {
  const response = await fetch(`${import.meta.env.VITE_API_BASE || ''}/api/ticdc/tasks/${encodeURIComponent(props.taskId)}/${action}`, {
    method, headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${getAuthToken()}` }, body: body === undefined ? undefined : JSON.stringify(body),
  });
  const value = await response.json();
  if (!response.ok) throw new Error(value.error || 'SCN 同步请求失败');
  return value;
}
let sequence = 0;
async function load() {
  const seq = ++sequence;
  try {
    const next: Report = await request('intelligent-sync');
    if (seq !== sequence) return;
    error.value = '';
    report.value = next;
    emit('updated', { taskID: props.taskId, status: next.status });
    if (!editing.value) draft.value = { ...next.config };
  } catch (e) { if (seq === sequence) error.value = (e as Error).message; }
}
async function act(action: 'save' | 'run' | 'stop') {
  if (busy.value) return;
  ++sequence; busy.value = true; error.value = ''; notice.value = '';
  try {
    await request(action === 'save' ? 'intelligent-sync' : action === 'run' ? 'scn-sync' : 'stop', 'POST', action === 'save' ? draft.value : undefined);
    if (action === 'save') editing.value = false;
    notice.value = action === 'save' ? '配置已保存。首次全量完成后才会参与调度。' : action === 'run' ? '请求已受理；引擎将选择本轮 SCN，并在完成后公布结果。' : '已请求停止本轮；成功基线未推进，下次补差会重新核对目标结果。';
    emit('saved'); await load();
  } catch (e) { error.value = (e as Error).message; }
  finally { busy.value = false; }
}
let timer: ReturnType<typeof setInterval> | undefined;
onMounted(() => { void load(); timer = setInterval(() => { if (!busy.value) void load(); }, 5000); });
onUnmounted(() => { ++sequence; if (timer) clearInterval(timer); });
</script>

<template>
  <section class="intelligent-sync" aria-label="智能同步">
    <header><div><strong>智能同步 · SCN 差异补齐</strong><p>首次全量完成后，可手动补差，或在增量持续落后时自动追平。</p></div><span role="status">{{ label }}</span></header>
    <div class="actions">
      <button class="primary" :disabled="!canManage || !report?.eligible || busy || active" @click="act('run')">{{ active ? '补差中…' : '立即补差' }}</button>
      <button v-if="active && report?.status.mode !== 'native'" :disabled="!canManage || busy" @click="act('stop')">停止本轮</button>
      <span class="schedule">{{ report?.config.enabled ? `自动补差已开启 · 全量间隔 ${report.config.interval_minutes} 分钟` : report?.config.paused ? '自动补差已暂停' : '自动补差未开启' }}</span>
    </div>
    <dl><dt>最近成功</dt><dd>{{ time(report?.status.last_success_at) }}</dd><dt v-if="report?.status.started_at">最近触发</dt><dd v-if="report?.status.started_at">{{ report.status.trigger === 'manual' ? '手动' : '自动' }} · {{ time(report.status.started_at) }}</dd></dl>
    <dl v-if="report?.status.baseline"><template v-for="(scn, kind) in report.status.baseline" :key="kind"><dt>{{ kind === 'view' ? '视图' : '表' }}成功 SCN</dt><dd>{{ scn }}</dd></template></dl>
    <p v-if="report?.mode_hint" class="rule">{{ report.mode_hint }}</p>
    <p v-if="report?.reason && !active" class="rule">{{ report.reason }}</p>
    <details class="configuration">
      <summary>同步设置与基线详情{{ editing ? ' · 有未保存的修改' : '' }}</summary>
      <p class="rule">首次全量进行中禁止补差。正常增量推进时不自动触发；已完成的仅全量任务在上一轮结束后等待配置间隔，再同步新结果。</p>
      <div class="settings">
        <label class="toggle"><input v-model="draft.enabled" type="checkbox" :disabled="!canManage || busy" @change="editing = true" />开启自动补差</label>
        <label>仅全量任务同步间隔（分钟）<input v-model.number="draft.interval_minutes" type="number" min="1" max="10080" :disabled="!canManage || busy" @input="editing = true" /></label>
        <label>增量停滞且落后阈值（分钟）<input v-model.number="draft.lag_threshold_minutes" type="number" min="1" max="10080" :disabled="!canManage || busy" @input="editing = true" /></label>
        <label>补差冷却时间（分钟）<input v-model.number="draft.cooldown_minutes" type="number" min="1" max="10080" :disabled="!canManage || busy" @input="editing = true" /></label>
      </div>
      <div class="actions"><button :disabled="!canManage || !editing || busy" @click="act('save')">保存配置</button><span v-if="editing" class="schedule">修改后请保存，重新进入页面会读取已保存的策略。</span></div>
      <table v-if="report?.baselines && Object.keys(report.baselines).length" aria-label="首次全量基线"><thead><tr><th>首次全量基线</th><th>是否使用固定 SCN</th><th>全量 SCN / 完成时间</th></tr></thead><tbody><tr v-for="(baseline, kind) in report.baselines" :key="kind"><td>{{ kind === 'view' ? '视图' : '表' }} · {{ baseline.complete ? '已完成' : '尚无完成证明' }}<small v-if="baseline.evidence">{{ baseline.evidence }}</small></td><td>{{ baseline.used_scn === true ? '是 · 固定 SCN 快照' : baseline.used_scn === false ? '否 · 普通全量读取' : '未知 · 历史证据不足' }}</td><td>{{ baseline.snapshot_scn || '未记录固定 SCN' }}<small>{{ time(baseline.completed_at) }}</small></td></tr></tbody></table>
      <table v-if="points.length"><thead><tr><th>同步对象类型</th><th>上轮基线 L</th><th>本轮成功边界 H</th></tr></thead><tbody><tr v-for="kind in points" :key="kind"><td>{{ kind === 'view' ? '视图' : '表' }}</td><td>{{ report?.status.lower?.[kind] || '—' }}</td><td>{{ report?.status.upper?.[kind] || '待本轮成功发布' }}</td></tr></tbody></table>
      <p class="hint">系统自动选择可读 SCN，完整读取源结果，只写入新增、变化及删除的差异。全部修复并校验成功后才推进结果基线；失败时保留成功基线，下一轮重新核对实际目标。每轮会完整读取源对象，请按规模设置间隔。</p>
      <p class="hint">兼容视图中的 SYSDATE、ROWNUM、业务函数及 DBLink 按源库实际返回结果同步；SCN 标记读取轮次，不保证函数或远端结果的严格时点一致性。函数内部异常处理仍遵循源库行为。</p>
    </details>
    <p v-if="notice" class="notice" role="status">{{ notice }}</p>
    <p v-if="error || report?.status.error" class="error" role="alert">{{ error || report?.status.error }}</p>
  </section>
</template>

<style scoped>
.intelligent-sync{margin:16px 0;padding:20px;min-width:0;max-width:100%;border:1px solid var(--line);border-radius:12px;background:var(--panel);color:var(--text)}
.intelligent-sync header{display:flex;justify-content:space-between;gap:16px;align-items:flex-start;flex-wrap:wrap}.intelligent-sync header strong{font-size:16px}.intelligent-sync header p,.hint,.rule{font-size:13px;line-height:1.65;color:var(--muted);white-space:normal;overflow-wrap:anywhere}.intelligent-sync header p{margin:6px 0}.intelligent-sync header span{font-size:12px;white-space:nowrap;background:var(--panel-2);padding:6px 10px;border:1px solid var(--line);border-radius:20px;color:var(--accent)}
.rule{padding:10px 12px;background:var(--panel-2);border-radius:6px}.settings{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:16px;margin:18px 0}.settings label{display:flex;min-width:0;flex-direction:column;gap:8px;font-size:13px}.settings .toggle{flex-direction:row;align-items:center}.settings input[type=checkbox]{accent-color:var(--accent)}.settings input[type=number]{padding:8px;border:1px solid var(--line);border-radius:6px;max-width:180px;background:var(--panel-3);color:var(--text)}
.actions{display:flex;flex-wrap:wrap;align-items:center;gap:10px;margin:12px 0}.schedule{font-size:12px;color:var(--muted)}.configuration{border-top:1px solid var(--line);margin-top:16px;padding-top:12px}.configuration summary{cursor:pointer;color:var(--accent);font-size:13px}.configuration table{margin-top:16px}.actions button{padding:5px 10px;font-size:12px;line-height:1.5;border:1px solid var(--line);border-radius:6px;background:var(--panel-2);color:var(--text);cursor:pointer}.actions .primary{background:var(--accent);color:var(--bg);border-color:var(--accent)}.actions button:disabled{opacity:.5;cursor:not-allowed}.hint{margin:12px 0}.notice{color:var(--green)}.error{color:var(--red);font-size:13px;overflow-wrap:anywhere}.intelligent-sync dl{display:flex;flex-wrap:wrap;gap:8px;font-size:13px}.intelligent-sync dd{margin:0 20px 0 0}
.intelligent-sync table{width:100%;min-width:0;table-layout:fixed;border-collapse:collapse;font-size:13px;text-align:left}.intelligent-sync td small{display:block;color:var(--muted);line-height:1.6;margin-top:5px}.intelligent-sync th,.intelligent-sync td{padding:9px;border-bottom:1px solid var(--line);color:var(--text);white-space:normal;overflow-wrap:anywhere}.intelligent-sync th{color:var(--muted)}
@media(max-width:700px){.intelligent-sync{padding:12px}.settings{grid-template-columns:1fr 1fr}}
</style>

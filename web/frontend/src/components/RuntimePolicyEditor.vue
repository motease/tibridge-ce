<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, onMounted, onUnmounted, ref } from 'vue';
import { getAuthToken } from '../api/client';

type DebugPolicy = { enabled: boolean; sql: boolean; bind_values: boolean; query_timing: boolean; logminer: boolean; checkpoint: boolean; self_heal: boolean };
const defaultDebug = (): DebugPolicy => ({ enabled: false, sql: props.engine === 'oracle', bind_values: false, query_timing: props.engine === 'oracle', logminer: false, checkpoint: true, self_heal: !!report.value?.scn_repair_supported });
type Policy = { snapshot_speed: string; self_heal_mode: string; debug: DebugPolicy; [key: string]: string | number | DebugPolicy };
type Report = { debug_supported: boolean; scn_repair_supported: boolean; scn_repair_reason?: string; logminer_supported: boolean; ready: boolean; applied: boolean; reason?: string; desired: { version: number; revision: number; policy: Policy }; processes: Record<string, { pid: number; applied_revision: number; error?: string }> };
const props = defineProps<{ taskId: string; engine: string; state: string; canManage: boolean }>();
const emit = defineEmits<{ saved: [] }>();
const report = ref<Report>();
const draft = ref<Policy>();
const editing = ref(false), saving = ref(false), error = ref('');
const disabled = computed(() => !props.canManage || props.state !== 'running' || !report.value?.ready || saving.value);
const processErrors = computed(() => Object.entries(report.value?.processes || {}).filter(([, p]) => p.error));
const debugControls = computed(() => [
  { key: 'sql', label: '完整源端 SQL', hint: '记录实际执行语句；长 SQL 自动分片，在日志页还原全文。', show: props.engine === 'oracle' },
  { key: 'bind_values', label: 'SQL 绑定值', hint: '包含业务字段值；默认关闭。连接密码继续脱敏。', show: props.engine === 'oracle' },
  { key: 'query_timing', label: 'SQL 耗时与结果统计', hint: '查询 ID、执行及取数耗时、返回行数和失败原因。', show: props.engine === 'oracle' },
  { key: 'logminer', label: '日志采集窗口', hint: '起止 SCN、安全边界、挖掘耗时及后续等待。', show: report.value?.logminer_supported },
  { key: 'checkpoint', label: '检查点持久化', hint: '已落盘位置和目标已刷新的序号，确认推进边界。', show: true },
  { key: 'self_heal', label: '自愈校验与修复', hint: '校验结果、修复代次、journal 执行及新旧 SCN 边界。', show: report.value?.scn_repair_supported },
].filter(option => option.show));
function debugChanged(key: string, event: Event) {
  changed(); if (draft.value) draft.value.debug[key as keyof DebugPolicy] = (event.target as HTMLInputElement).checked;
}
const controls = [
  ['self_heal_interval_ms', '定期差异校验（分钟，0 关闭）', 60000],
  ['logminer_duty', '日志采集负载比例（0～1）', 1],
  ['logminer_max_delay_ms', '日志采集最长等待（秒）', 1000],
  ['logminer_lag_ms', '日志安全延迟（秒）', 1000],
  ['view_catchup_cooldown_ms', '自愈冷却时间（分钟）', 60000],
] as const;
const visibleControls = computed(() => controls.filter(([key]) => {
  if (key.startsWith('logminer_')) return report.value?.logminer_supported;
  return report.value?.scn_repair_supported;
}));
async function request(method = 'GET', body?: unknown): Promise<Report> {
  const response = await fetch(`${import.meta.env.VITE_API_BASE || ''}/api/ticdc/tasks/${encodeURIComponent(props.taskId)}/runtime-policy`, {
    method, headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${getAuthToken()}` }, body: body === undefined ? undefined : JSON.stringify(body),
  });
  const value = await response.json();
  if (!response.ok) throw new Error(value.error || '读取运行时策略失败');
  return value;
}
let timer: ReturnType<typeof setInterval> | undefined;
let requestSequence = 0;
async function load() {
  const sequence = ++requestSequence;
  try {
    const next = await request();
    if (sequence !== requestSequence) return;
    report.value = next;
    if (!editing.value) draft.value = { ...next.desired.policy, debug: next.desired.policy.debug ? { ...next.desired.policy.debug } : defaultDebug() };
    if (!editing.value) error.value = '';
  } catch (e) { if (sequence === requestSequence) error.value = (e as Error).message; }
}
let editRevision: number | undefined;
function changed() { if (!editing.value) editRevision = report.value?.desired.revision; editing.value = true; }
function numberChanged(key: string, multiplier: number, event: Event) {
  changed(); if (draft.value) draft.value[key] = Number((event.target as HTMLInputElement).value) * multiplier;
}
async function save() {
  if (!report.value || !draft.value) return;
  ++requestSequence;
  saving.value = true; error.value = '';
  try {
    report.value = await request('POST', { version: 1, revision: editRevision ?? report.value.desired.revision, policy: { ...draft.value, debug: report.value.debug_supported ? draft.value.debug : undefined } });
    editing.value = false; editRevision = undefined; emit('saved');
  } catch (e) { error.value = (e as Error).message; }
  finally { saving.value = false; }
}
onMounted(() => { void load(); timer = setInterval(() => { if (!saving.value) void load(); }, 2000); });
onUnmounted(() => { ++requestSequence; if (timer) clearInterval(timer); });
</script>

<template>
  <section class="runtime-policy" aria-label="实时运行策略">
    <header><div><strong>实时运行策略</strong><p>保存后持久保留，通常 1 秒内由引擎接收；任务重启后继续使用。</p></div><span v-if="report" :class="{ applied: report.applied }">{{ report.applied ? `已生效 · 版本 ${report.desired.revision}` : report.ready ? `已保存 · 等待引擎应用版本 ${report.desired.revision}` : '热更新暂不可用' }}</span></header>
    <p v-if="report?.reason" class="notice">{{ report.reason }}</p>
    <p v-if="state !== 'running'" class="notice">任务已停止或暂停，请使用下方普通配置；启动后可在这里实时调整。</p>
    <fieldset v-if="draft" :disabled="disabled">
      <div class="fields">
        <label><span>速度档位</span><select aria-label="速度档位" v-model="draft.snapshot_speed" @change="changed"><option value="low">低速</option><option value="medium">中速</option><option value="high">高速</option></select></label>
        <template v-if="engine === 'oracle'">
          <label v-if="report?.scn_repair_supported || draft.self_heal_mode === 'auto'"><span>SCN 指纹自愈</span><select aria-label="SCN 指纹自愈" v-model="draft.self_heal_mode" @change="changed"><option value="off">关闭</option><option value="auto" :disabled="!report?.scn_repair_supported">按条件自动执行</option><option v-if="report?.desired.policy.self_heal_mode === 'legacy'" value="legacy">沿用旧策略</option></select></label>
          <label v-for="[key, label, multiplier] in visibleControls" :key="key"><span>{{ label }}</span><input type="number" :aria-label="label" :min="key.endsWith('_duty') ? 0.01 : 0" :max="key.endsWith('_duty') ? 1 : undefined" :step="key.endsWith('_duty') ? 0.01 : 1" :value="Number(draft[key]) / multiplier" @input="numberChanged(key, multiplier, $event)" /></label>
        </template>
      </div>
      <div class="debug-options" v-if="report?.debug_supported">
        <label class="debug-toggle"><input type="checkbox" aria-label="调试模式" :checked="draft.debug.enabled" @change="debugChanged('enabled', $event)" /><strong>调试模式</strong></label>
        <p class="notice">可随时开关并持久保存。开启后按所选类别写入详细日志；关闭后停止新增调试记录，已记录内容保留。完整 SQL 中的字面值也可能包含业务数据。</p>
        <div class="fields">
          <label v-for="option in debugControls" :key="option.key" class="debug-option"><span class="debug-toggle"><input type="checkbox" :aria-label="option.label" :checked="draft.debug[option.key as keyof DebugPolicy]" @change="debugChanged(option.key, $event)" /><span>{{ option.label }}</span></span><small>{{ option.hint }}</small></label>
        </div>
        <p class="notice">在任务的“运行日志”页查看 SQL 全文和分类诊断；下载日志时一起包含。详细记录会增加日志量与 I/O，建议只选本次排查需要的类别。</p>
      </div>
      <p v-else class="notice">当前进程未声明分类调试能力；升级引擎并启动一次后可使用。</p>
      <button :disabled="!editing || saving" @click="save">{{ saving ? '正在保存…' : '保存并实时应用' }}</button>
    </fieldset>
    <p v-if="engine === 'oracle' && report?.ready && !report.scn_repair_supported" class="notice">{{ report.scn_repair_reason || '当前采集模式不支持 SCN 指纹自愈热切换' }}。</p>
    <p class="notice">速度热更新调整批次行数和读取节流；写入线程数和在途内存预算保持本次启动配置。调度参数在下一批或下一轮使用，正在执行的 SQL 保留原预算。关闭自愈阻止新修复，已开始写入的修复先完成。</p>
    <p class="notice">连接、映射、主键、采集协议、计算计划、并行线程与内存布局需停止任务后修改。</p>
    <p v-for="[kind, process] in processErrors" :key="kind" class="error">{{ kind }}：{{ process.error }}（当前仍执行版本 {{ process.applied_revision }}）</p>
    <p v-if="error" class="error" role="alert">{{ error }}</p>
  </section>
</template>

<style scoped>
.runtime-policy { margin: 18px 0; padding: 22px; border: 1px solid var(--border, #cbd5e1); border-radius: 12px; background: var(--panel, #fff); color: var(--text, #172b3a); }
header { display:flex; justify-content:space-between; gap:16px; align-items:flex-start; } header strong {font-size:18px;} header p, .notice {font-size:13px;line-height:1.6;opacity:.8;} header>span {font-size:13px;color:#a16207;} header>span.applied {color:#15803d;}
fieldset {border:0;padding:0;margin:14px 0 0;} .fields {display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:16px;} label {display:flex;flex-direction:column;gap:8px;font-size:13px;} input,select {padding:10px;border-radius:6px;border:1px solid #cbd5e1;background:transparent;color:inherit;} button {margin-top:20px;padding:10px 18px;border:0;border-radius:6px;background:#0e8394;color:white;cursor:pointer;} button:disabled {opacity:.5;cursor:default;}.error{color:#c2410c;font-size:13px;}
.debug-options {border-top:1px solid #cbd5e1;margin-top:24px;padding-top:20px}.debug-toggle{display:flex;flex-direction:row;align-items:center;gap:10px}.debug-toggle input{width:18px;height:18px;flex:none}.debug-option small{line-height:1.6;opacity:.75}
</style>

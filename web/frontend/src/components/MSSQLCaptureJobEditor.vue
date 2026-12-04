<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { ref, watch } from 'vue';
import { getAuthToken } from '../api/client';
interface Job { source_address: string; source_database: string; polling_interval_seconds: number; continuous: boolean; running: boolean; collected_at: string; managed_tasks: { id: string; name: string }[] }
const props = defineProps<{ taskId: string; canManage: boolean }>();
const job = ref<Job | null>(null);
const interval = ref(5);
const confirmed = ref(false);
const busy = ref(false);
const error = ref('');
const success = ref('');
let generation = 0;
async function request(id: string, config?: object): Promise<Job> {
  const response = await fetch(`/api/ticdc/tasks/${encodeURIComponent(id)}/capture-job`, {
    method: config ? 'POST' : 'GET', headers: { Authorization: `Bearer ${getAuthToken()}`, 'Content-Type': 'application/json' },
    body: config ? JSON.stringify(config) : undefined,
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || '无法读取或修改源库 CDC 捕获作业');
  return result;
}
async function load() {
  const id = props.taskId, token = ++generation;
  busy.value = true; error.value = ''; success.value = ''; confirmed.value = false;
  try {
    const result = await request(id);
    if (token !== generation) return;
    job.value = result; interval.value = result.polling_interval_seconds;
  } catch (e) { if (token === generation) { job.value = null; error.value = e instanceof Error ? e.message : String(e); } }
  finally { if (token === generation) busy.value = false; }
}
async function save() {
  if (!job.value || !props.canManage || busy.value) return;
  if (!Number.isInteger(interval.value) || interval.value < 1 || interval.value > 86400) { error.value = '请输入 1–86400 秒的整数'; return; }
  if (!confirmed.value) { error.value = '请确认修改范围及捕获作业重启'; return; }
  const id = props.taskId, token = ++generation;
  const payload = { polling_interval_seconds: interval.value, expected_polling_interval_seconds: job.value.polling_interval_seconds, confirm_shared_source: true };
  busy.value = true; error.value = ''; success.value = '';
  try {
    const result = await request(id, payload);
    if (token !== generation) return;
    job.value = result; interval.value = result.polling_interval_seconds; confirmed.value = false;
    success.value = `源库轮询间隔已设为 ${result.polling_interval_seconds} 秒，捕获作业已启动。`;
  } catch (e) {
    if (token !== generation) return;
    job.value = null;
    error.value = (e instanceof Error ? e.message : String(e)) + '；请重新读取源库状态，确认实际配置与作业状态。';
  } finally { if (token === generation) busy.value = false; }
}
watch(() => props.taskId, () => { job.value = null; void load(); }, { immediate: true });
</script>

<template>
  <section class="capture-job-editor">
    <header><div><strong>源库 CDC 捕获作业</strong><small>控制 SQL Server 把事务日志采集到 CDC 表的等待间隔；与 TiCDC 读取 CDC 表的轮询参数分别配置</small></div><button type="button" :disabled="busy" @click="load">{{ busy ? '处理中…' : '读取当前设置' }}</button></header>
    <p v-if="error" role="alert" class="error">{{ error }}</p>
    <p v-if="success" role="status" class="success">{{ success }}</p>
    <template v-if="job">
      <p>源库：{{ job.source_address }} / {{ job.source_database }} · 当前 {{ job.polling_interval_seconds }} 秒 · 捕获作业{{ job.running ? '运行中' : '已停止' }}</p>
      <label class="interval">源库 CDC 轮询间隔（秒）<input v-model.number="interval" type="number" min="1" max="86400" step="1" :disabled="busy || !canManage" /></label>
      <small>建议从 5 秒调至 1 秒后观察延迟、源库 CPU 与逻辑读；更频繁采集可能增加源库压力。</small>
      <p class="scope">这是源库级设置，影响该数据库的全部 CDC 读者，包括平台外的任务。当前受管任务：{{ job.managed_tasks.map(task => task.name).join('、') || '—' }}。重启捕获作业会短暂停止源端采集，不会重置同步任务检查点。</p>
      <p v-if="!job.continuous" class="error">作业未开启连续采集，请先由 DBA 检查 continuous 设置。</p>
      <label class="confirm"><input v-model="confirmed" type="checkbox" :disabled="busy || !canManage" />确认修改同一源库的全部 CDC 读者，并重启捕获作业</label>
      <button class="save" type="button" :disabled="busy || !canManage || !confirmed || !job.continuous" @click="save">{{ busy ? '保存并重启中…' : '保存并重启捕获作业' }}</button>
      <small>仅执行当前源库的 CDC 作业过程，需要源库管理权限；修改会写入平台审计。</small>
    </template>
  </section>
</template>

<style scoped>
.capture-job-editor{border:1px solid var(--line);border-radius:8px;padding:18px;margin:16px 0;background:var(--panel-3)}header{display:flex;justify-content:space-between;gap:16px;align-items:center}header>div{display:grid;gap:6px}strong{font-size:16px}small{display:block;color:var(--muted);line-height:1.6;font-size:12px}p{font-size:13px;line-height:1.6}.scope{color:var(--muted)}button{font:inherit;border:1px solid var(--line);border-radius:6px;padding:9px 14px;color:var(--accent);background:var(--panel);cursor:pointer;white-space:nowrap}button:disabled{opacity:.5;cursor:default}.interval{display:grid;gap:8px;max-width:360px;font-size:13px;margin:14px 0 6px}input[type=number]{border:1px solid var(--line);border-radius:6px;padding:10px;background:var(--panel);color:var(--text);font:inherit}.confirm{display:flex;gap:8px;align-items:center;font-size:13px;margin:14px 0}.save{background:var(--accent);color:white;margin-bottom:8px}.error{color:#b46415}.success{color:#198754}@media(max-width:650px){header{align-items:flex-start;flex-wrap:wrap}}
</style>

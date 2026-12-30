<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { reverseCredential, reverseEndpoint, reverseMappings, startRequest, type ReverseDataSource, type CutoverObject, type IncrementalStart } from '../sync/incremental';
import { isSyncMetadata } from '../sync/object-editor';
import SyncIncrementalStart from './SyncIncrementalStart.vue';
import SyncFailureReport from './SyncFailureReport.vue';

interface Endpoint { address: string; user: string; database?: string; service?: string; pdb_service?: string }
interface Task {
  id: string; name: string; engine: string; target_engine?: string; state: string; auto_resume?: boolean;
  reverse_of?: string; source: Endpoint; target: Endpoint; objects: CutoverObject[]; added_tables?: unknown[];
  source_data_source_id?: string; target_data_source_id?: string; last_compared_at?: string;
  compare?: string; last_started_at?: string;
}
interface Binding { table: string; column: string; sequence: string; shared?: boolean; reserved_through?: string }
interface Report {
  ready: boolean; checked_at: string; checkpoint_ts?: string; start_ts: string;
  stop_ts: string; fence_at?: string; feed_state?: string;
  bindings?: Binding[]; checks: {name: string; status: 'passed' | 'confirmed' | 'pending' | 'blocked'; detail?: string; sql?: string}[];
}
const props = defineProps<{ dataSources?: ReverseDataSource[]; sourceState?: 'loading' | 'ready' | 'failed'; task: Task; canManage: boolean; api: <T>(path: string, method: string, data?: unknown) => Promise<T> }>();
const emit = defineEmits<{ open: [id: string]; compare: [] }>();
const running = ref(false);
const error = ref('');
const initial = ref<IncrementalStart>({ mode: 'position', baseline_confirmed: false });
const resolved = ref<IncrementalStart | null>(null);
const forwardStopped = computed(() => !!props.task.last_started_at && ['paused', 'stopped', 'completed'].includes(props.task.state) && !props.task.auto_resume);
const creation = reactive({
  name: props.task.name + ' · ' + '反向增量', id: 'return_' + Date.now(),
  cdc: '', pd: '',
  source: { user: props.task.target.user, password: '', editing: false },
  target: { user: props.task.source.user, password: '', editing: false },
});
const sides = ['source', 'target'] as const;
type Side = typeof sides[number];
const credentials = computed<Record<Side, ReturnType<typeof reverseCredential>>>(() => {
  const t = props.task;
  const status = (id: string | undefined, engine: string, endpoint: Endpoint, side: Side): ReturnType<typeof reverseCredential> =>
    reverseCredential(id, engine, endpoint.address, creation[side].user, props.dataSources ?? [], props.sourceState ?? 'ready');
  return {
    source: status(t.target_data_source_id, 'tidb', t.target, 'source'),
    target: status(t.source_data_source_id, t.engine, t.source, 'target'),
  };
});
const endpoints = computed(() => ({
  source: reverseEndpoint(props.task.target, creation.source, credentials.value.source),
  target: reverseEndpoint(props.task.source, creation.target, credentials.value.target),
}));
function togglePassword(side: Side) {
  const account = creation[side];
  account.password = '';
  account.editing = !account.editing;
}
for (const side of sides) {
  watch([() => creation[side].user, () => credentials.value[side]], () => {
    creation[side].password = '';
    creation[side].editing = false;
  }, { flush: 'sync' });
}
const metadata = computed(() => props.task.objects.filter(o => isSyncMetadata(o.source)));
const includedMetadata = ref<string[]>([]);
watch(() => props.task.id, () => { includedMetadata.value = []; });
const mappings = computed(() => {
  try { return { objects: reverseMappings(props.task.objects, includedMetadata.value) }; }
  catch (e) { return { error: (e as Error).message }; }
});
const discoveryKey = computed(() => {
  const t = props.task;
  if (!props.canManage || t.reverse_of || !forwardStopped.value || t.added_tables?.length || !mappings.value.objects) return '';
  return JSON.stringify([t.id, t.last_started_at, t.target.address, t.target_data_source_id]);
});
const detecting = ref(false);
const discoveryHint = ref('');
const edited = { cdc: false, pd: false };
const readyToResolve = computed(() => !!mappings.value.objects?.length && !!creation.cdc.trim() && !!endpoints.value.source && !!endpoints.value.target && !detecting.value);
interface DiscoveredAddresses { tidb_cdc_address?: string; tidb_pd_address?: string }
let generation = 0;
async function discoverAddresses() {
  const ticket = ++generation;
  detecting.value = !!discoveryKey.value;
  discoveryHint.value = '';
  if (!detecting.value) return;
  try {
    const result = await props.api<DiscoveredAddresses>('/tasks/' + encodeURIComponent(props.task.id) + '/reverse-endpoints', 'POST');
    if (ticket !== generation) return;
    if (!edited.cdc) creation.cdc = result.tidb_cdc_address || '';
    if (!edited.pd) creation.pd = result.tidb_pd_address || '';
    if (!creation.cdc) discoveryHint.value = '未能确定 TiCDC API，请手动填写。';
  } catch {
    if (ticket === generation) discoveryHint.value = '自动识别失败，请手动填写。';
  } finally {
    if (ticket === generation) detecting.value = false;
  }
}
function resetAddresses() {
  edited.cdc = edited.pd = false;
  creation.cdc = creation.pd = '';
  error.value = '';
  void discoverAddresses();
}
watch(discoveryKey, resetAddresses);
const report = ref<Report>();
const request = reactive({
  bindings: [] as Binding[], stop_ts: '', writes_isolated: false, external_verified: false,
  allocators_reviewed: false, no_sequences: false,
});
const fence = ref<Report>();
const caughtUp = computed(() => {
  const point = fence.value;
  return point?.feed_state === 'normal' && point.stop_ts === request.stop_ts && /^\d+$/.test(point.stop_ts) &&
    !!point.checkpoint_ts && /^\d+$/.test(point.checkpoint_ts) && BigInt(point.checkpoint_ts) >= BigInt(point.stop_ts);
});
watch(() => props.task.last_started_at, () => {
  fence.value = undefined;
  request.stop_ts = '';
});
const labels = { passed: '通过', confirmed: '已人工确认', pending: '待人工确认', blocked: '未通过' };
const tables = computed(() => props.task.objects.map(o => o.target_schema + '.' + o.target_table));
const scope = computed(() => [credentials.value, includedMetadata.value, props.task.source_data_source_id, props.task.target_data_source_id,
  props.task.state, props.task.last_compared_at, props.task.compare, props.task.last_started_at, props.task.auto_resume, props.task.objects].map(v => JSON.stringify(v)).join('/'));
watch([creation, initial, scope], () => { resolved.value = null; }, { deep: true, flush: 'sync' });
watch([request, scope], () => { report.value = undefined; }, { deep: true, flush: 'sync' });
watch(scope, () => {
  request.writes_isolated = request.external_verified = request.allocators_reviewed = request.no_sequences = false;
});
function addBinding() {
  request.bindings.push({ table: tables.value.find(t => !request.bindings.some(b => b.table === t)) || '', column: '', sequence: '' });
}
async function execute(action: () => Promise<void>) {
  if (running.value || !props.canManage) return;
  running.value = true;
  error.value = '';
  try { await action(); }
  catch (e) { error.value = (e as Error).message; }
  finally { running.value = false; }
}
async function reverse(resolve: boolean) {
  await execute(async () => {
    if (!forwardStopped.value || !mappings.value.objects?.length || (!resolve && !resolved.value?.baseline_confirmed)) return;
    const { source, target } = endpoints.value;
    if (!source || !target) throw new Error('请先确认两端账号和密码。');
    const t = props.task;
    const before = scope.value;
    const payload = {
      id: creation.id, name: creation.name.trim(), reverse_of: t.id, engine: 'tidb', target_engine: t.engine, capture_mode: 'log',
      target_table_mode: 'existing', schema_recovery: 'off', snapshot_speed: 'medium', snapshot_concurrency: 1,
      source_data_source_id: t.target_data_source_id, target_data_source_id: t.source_data_source_id,
      source,
      target: { ...target, service: t.source.pdb_service || t.source.service, password: !resolve && 'password' in target ? target.password : undefined },
      objects: mappings.value.objects, tidb_cdc_address: creation.cdc.trim(), tidb_pd_address: creation.pd.trim(), tidb_time_zone: 'UTC',
      incremental: resolve ? startRequest('tidb', initial.value) : resolved.value,
    };
    if (resolve) {
      resolved.value = null;
      const point = await props.api<IncrementalStart>('/incremental/resolve', 'POST', payload);
      if (before === scope.value) resolved.value = { ...point, baseline_confirmed: false };
    } else {
      // Never let a rejected (possibly expired) preview be resubmitted.
      resolved.value = null;
      const created = await props.api<Task>('/tasks', 'POST', payload);
      creation.source.password = creation.target.password = '';
      emit('open', created.id);
    }
  });
}
async function inspect(action: 'load' | 'capture' | 'refresh' | 'check' = 'check') {
  await execute(async () => {
    report.value = undefined;
    const before = scope.value;
    const body = action === 'check' ? request : action === 'capture'
      ? { capture_fence: true, writes_isolated: request.writes_isolated } : { load: true };
    const result = await props.api<Report>('/tasks/' + encodeURIComponent(props.task.id) + '/rollback-check', 'POST', body);
    if (before !== scope.value) { error.value = '任务状态已变更，请重新检查。'; return; }
    if (action === 'check') report.value = result;
    else {
      if (action === 'load') request.bindings = result.bindings || [];
      if (result.fence_at && result.stop_ts) {
        request.stop_ts = result.stop_ts;
        fence.value = result;
      }
    }
  });
}
onMounted(() => {
  if (props.task.reverse_of && props.canManage) void inspect('load');
  else if (discoveryKey.value) void discoverAddresses();
});
function download() {
  if (!report.value) return;
  const url = URL.createObjectURL(new Blob([JSON.stringify(report.value, null, 2)], { type: 'application/json' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = props.task.id + '-rollback.json';
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
</script>
<template>
  <section class="rollback">
    <p v-if="!canManage">需要任务管理权限。</p>
    <fieldset v-else-if="!task.reverse_of" :disabled="running">
      <h3>创建反向增量任务</h3>
      <p v-if="!forwardStopped" class="blocked">请先运行正向任务，追平后暂停或停止，并关闭自动重启。</p>
      <p v-else-if="task.added_tables?.length" class="blocked">正向任务仍有未完成交接的新增表，请先完成交接并重新核对反向映射</p>
      <p v-else-if="mappings.error" class="blocked">{{ mappings.error }}</p>
      <template v-else>
        <div class="route">{{ task.target.address }} → {{ task.source.address }}</div>
        <details><summary>核对反向表映射（{{ mappings.objects?.length }}）</summary>
          <div v-for="o in mappings.objects" :key="o.source">{{ o.source }} → {{ o.target_schema }}.{{ o.target_table }}</div>
        </details>
        <details v-if="metadata.length" class="metadata">
          <summary>同步内部表（已排除 {{ metadata.length - includedMetadata.length }} / {{ metadata.length }}）</summary>
          <small>仅勾选确认需要回写的内部表。</small>
          <label v-for="o in metadata" :key="o.source" class="check">
            <input v-model="includedMetadata" type="checkbox" :value="o.source" />
            <span>{{ o.target_schema }}.{{ o.target_table }} → {{ o.source }}</span>
          </label>
        </details>
        <p v-if="!mappings.objects?.length" class="blocked">请至少选择一张表</p>
        <div class="fields">
          <label>任务名称<input v-model="creation.name" /></label>
          <label>TiCDC API<input v-model="creation.cdc" @input="edited.cdc = true; discoveryHint = ''" placeholder="http://host:8300" /></label>
          <label>PD<input v-model="creation.pd" @input="edited.pd = true" placeholder="http://host:2379" /></label>
        </div>
        <div class="discovery">
          <span role="status">{{ detecting ? '正在识别地址…' : discoveryHint }}</span>
          <button v-if="!detecting" type="button" class="sync-link" @click="resetAddresses">重新识别地址</button>
        </div>
        <div class="accounts">
          <div v-for="side in sides" :key="side" class="account">
            <label>{{ side === 'source' ? 'TiDB 读取账号' : '回写账号' }}
              <input v-model="creation[side].user" autocomplete="off" />
            </label>
            <div class="credential">
              <div class="password-state" role="status">
                <template v-if="credentials[side] === 'saved'">
                  <span v-if="!creation[side].editing" class="passed">已复用正向任务的数据源密码</span>
                  <span v-else>仅修改本次反向任务的密码</span>
                  <button type="button" class="sync-link" :aria-expanded="creation[side].editing" @click="togglePassword(side)">
                    {{ creation[side].editing ? '恢复复用' : '修改密码' }}
                  </button>
                </template>
                <span v-else-if="credentials[side] === 'temporary'">临时连接，请输入密码。</span>
                <span v-else-if="credentials[side] === 'changed'">连接或账号已变更，请输入对应密码。</span>
                <span v-else-if="credentials[side] === 'missing'">数据源未保存密码，请输入密码。</span>
                <span v-else-if="credentials[side] === 'loading'">正在核对数据源…</span>
                <span v-else-if="credentials[side] === 'failed'" class="blocked">无法核实数据源，请刷新后重试。</span>
                <span v-else class="blocked">请检查正向任务的数据源是否存在、已启用且类型匹配。</span>
              </div>
              <label v-if="creation[side].editing || ['temporary', 'changed', 'missing'].includes(credentials[side])">
                {{ side === 'source' ? '源库密码' : '目标库密码' }}
                <input v-model="creation[side].password" type="password" autocomplete="new-password" required />
              </label>
            </div>
          </div>
        </div>
        <SyncIncrementalStart v-model="initial" v-model:resolved="resolved" engine="tidb" reverse :disabled="running" :resolve-disabled="!readyToResolve" @resolve="reverse(true)" />
        <button type="button" class="sync-button primary" :disabled="running || !readyToResolve || !resolved?.baseline_confirmed" @click="reverse(false)">创建反向增量任务</button>
      </template>
    </fieldset>
    <fieldset v-else :disabled="running">
      <h3>回退检查</h3>
      <p><span>正向任务</span> <button class="sync-link" type="button" @click="emit('open', task.reverse_of)">{{ task.reverse_of }}</button></p>
      <p>停写后记录 TiDB 位点，等待反向追平并暂停，再对全部对象执行无过滤校验。此检查不会切换应用或修改数据库。</p>
      <label class="check"><input v-model="request.writes_isolated" type="checkbox" />应用与后台写入已隔离</label>
      <div class="fields">
        <label>停写 TSO<input v-model.trim="request.stop_ts" inputmode="numeric" placeholder="471468410330939403" /></label>
        <button v-if="task.state === 'running'" type="button" class="sync-button"
          :disabled="!request.writes_isolated" @click="inspect('capture')">读取停写 TSO</button>
        <button v-if="task.state === 'running' && fence" type="button" class="sync-button" @click="inspect('refresh')">刷新检查点</button>
        <button v-if="task.state !== 'running'" type="button" class="sync-button" @click="emit('compare')">前往数据校验</button>
      </div>
      <div v-if="fence" class="binding" role="status">
        <div><span>已记录停写 TSO</span> <code>{{ fence.stop_ts }}</code> · {{ fence.fence_at }}</div>
        <template v-if="task.state === 'running'">
          <div><span>反向检查点</span> <code>{{ fence.checkpoint_ts || '—' }}</code></div>
          <span v-if="caughtUp" class="passed">已追平。请暂停反向任务，再执行全表校验和回退检查。</span>
          <span v-else>等待反向追平。请保持停写，刷新检查点后再暂停。</span>
        </template>
        <p v-if="fence.stop_ts !== request.stop_ts" class="blocked">手工填写的位点不得早于已记录的停写 TSO。</p>
      </div>
      <template v-if="task.target_engine === 'oracle'">
        <h4>Oracle 取号安全</h4>
        <p>登记所有原业务序列。检查会保存关联和最新报告。共享、缓存、触发器和复杂取号规则需要 DBA 单独处理。</p>
        <div v-for="(b, i) in request.bindings" :key="i" class="fields binding">
          <label>目标表<select v-model="b.table"><option v-for="t in tables" :key="t">{{ t }}</option></select></label>
          <label>主键字段<input v-model.trim="b.column" placeholder="ID" /></label>
          <label>业务序列<input v-model.trim="b.sequence" placeholder="APP.ORDER_SEQ" /></label>
          <label>应用预留号段上界<input v-model.trim="b.reserved_through" placeholder="可选" /></label>
          <label class="check"><input v-model="b.shared" type="checkbox" />共享序列</label>
          <button type="button" class="sync-link" @click="request.bindings.splice(i, 1)">移除</button>
        </div>
        <button type="button" class="sync-button" :disabled="request.no_sequences || request.bindings.length >= tables.length" @click="addBinding">登记序列</button>
        <label v-if="!request.bindings.length" class="check"><input v-model="request.no_sequences" type="checkbox" />已确认业务不使用 Oracle 序列</label>
      </template>
      <h4>人工确认</h4>
      <label class="check"><input v-model="request.external_verified" type="checkbox" />外部支付与结算已核对</label>
      <label class="check"><input v-model="request.allocators_reviewed" type="checkbox" />取号方式、缓存与预留号段已核实</label>
      <button type="button" class="sync-button primary" @click="inspect()">执行回退检查</button>
    </fieldset>
    <p v-if="running" role="status">正在核实…</p>
    <div v-if="error" class="blocked" role="alert"><SyncFailureReport :message="error" /></div>
    <section v-if="report" aria-live="polite">
      <h3 :class="report.ready ? 'passed' : 'blocked'">{{ report.ready ? '本次检查通过，可安排受控试单' : '暂不允许放行' }}</h3>
      <p>{{ report.checked_at }}</p>
      <article v-for="(item, i) in report.checks" :key="i">
        <div><strong :class="item.status">{{ labels[item.status] }}</strong> {{ item.name }}</div>
        <small v-if="item.detail">{{ item.detail }}</small>
        <details v-if="item.sql"><summary>查看修复 SQL，仅供 DBA 审核</summary>
          <p>请先确认独享序列、隔离写入并复核预留号段。取号操作不可回滚，执行后须重新检查。</p>
          <pre>{{ item.sql }}</pre>
        </details>
      </article>
      <button type="button" class="sync-button" @click="download">下载回退报告</button>
    </section>
  </section>
</template>
<style scoped>
.rollback { padding:16px 20px; font-size:14px; line-height:1.6; color:var(--text); overflow-wrap:anywhere }
fieldset { border:0; padding:0; margin:0; min-width:0 }
h3,h4 { margin:8px 0 }
.route { display:inline-block; color:var(--muted); margin-right:16px }
.route + details { display:inline-block; vertical-align:top }
.route + details[open] { display:block }
.metadata { margin:6px 0; font-size:13px }
.metadata small { font-size:inherit }
.discovery { display:flex; justify-content:flex-end; align-items:center; flex-wrap:wrap; gap:8px; margin:-10px 0 10px; font-size:13px; color:var(--muted) }
p,small { margin:8px 0; color:var(--muted) }
.fields { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(220px,100%),1fr)); gap:12px; align-items:end; margin:16px 0 }
.accounts { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(410px,100%),1fr)); gap:12px; margin:16px 0 6px }
.account { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(180px,100%),1fr)); gap:12px; padding:12px; border:1px solid var(--line); border-radius:8px; align-items:start }
.credential { display:grid; gap:6px; align-self:center }
.password-state { display:flex; align-items:center; flex-wrap:wrap; gap:4px 10px; font-size:13px }
.fields label,.account label { display:grid; min-width:0; gap:6px }
input:not([type=checkbox]),select { border:1px solid var(--line); background:var(--panel); color:var(--text); padding:9px; min-width:0; border-radius:6px }
.binding,article { background:var(--panel-2); padding:12px; margin-bottom:8px; border-radius:8px; border:1px solid var(--line) }
strong { display:inline-block; min-width:92px }
label.check input[type=checkbox] { width:16px; height:16px; min-height:0; flex:none; margin:0; padding:0 }
label.check { display:flex; gap:8px; align-items:center; margin:9px 0 }
.blocked { color:var(--red) }
.passed,.confirmed { color:var(--green) }
.pending { color:var(--muted) }
summary { cursor:pointer; color:var(--accent) }
pre { overflow:auto; padding:12px; white-space:pre-wrap; font-size:13px }
</style>

<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { intlLocale, t } from '../i18n';
import { publicMessage } from '../sync/usability';
import { stopBlocksStart, type StopResult } from '../sync/task-lifecycle';

interface LogMiner {
  activity: 'reading' | 'completed' | 'failed' | 'stopped' | 'monitoring' | 'waiting';
  wait_kind?: 'thread' | 'standby' | 'safe';
  wait_seconds?: number;
  recorded_at?: string;
  window_at?: string;
  writer_at?: string;
  window_start_scn?: string;
  window_end_scn?: string;
  rows?: number;
  read_seconds?: number;
  consume_seconds?: number;
  sink_seconds?: number;
  backlog_rows?: number;
  inflight_txns?: number;
  open_txns?: number;
  low_scn?: string;
  readable_scn?: string;
  collected_scn?: string;
  durable_scn?: string;
  restart_scn?: string;
  durable_at?: string;
  remaining_scns?: number;
}
const props = defineProps<{
  task: { id: string; state: string; engine: string; stop_result?: StopResult };
  progress?: { state: string; logminer?: LogMiner | null } | null;
  canManage: boolean;
  busy: boolean;
  api: <T>(path: string, method: string) => Promise<T>;
}>();
const emit = defineEmits<{ verified: [] }>();
const checking = ref(false);
const error = ref('');
watch(() => [props.task.id, props.task.state], () => { error.value = ''; });
async function verify() {
  const id = props.task.id;
  checking.value = true;
  error.value = '';
  try {
    await props.api('/tasks/' + encodeURIComponent(id) + '/verify-stop', 'POST');
    if (props.task.id === id) emit('verified');
  } catch (e) {
    if (props.task.id === id) error.value = publicMessage(e instanceof Error ? e.message : String(e));
  } finally {
    checking.value = false;
  }
}
const result = computed(() => ['paused', 'stopped'].includes(props.task.state) ? props.task.stop_result : undefined);
const showReplayWarning = computed(() => props.task.engine === 'tidb' && result.value?.method === 'forced'
  && result.value.checkpoint_status === 'confirmed' && result.value.points?.some(point => point.position.startsWith('tso:')));
const miner = computed(() => props.task.engine === 'oracle' ? props.progress?.logminer : undefined);
const method = { graceful: '正常退出', forced: '强制结束进程', timeout: '超时后自行退出', abnormal: '进程异常退出' };
const reason = { missing: '尚未发现持久化位点', invalid: '断点格式无效或与上次确认的位点不符', incomplete: '位点信息不完整，请逐项复核', read_failed: '位点读取或身份校验失败',
  legacy: '旧版本尚未核实持久化位点', interrupted: '管理服务重启中断了启停确认', unobserved: '工作进程已提前退出，请核实位点',
  exit_unverified: '上次未能确认工作进程退出或远端暂停' };
const recoveryHint = computed(() => {
  switch (result.value?.reason) {
    case 'missing':
    case 'invalid':
    case 'incomplete':
      return '启动和恢复已禁用。请管理员核对任务和目标数据，从可信备份还原匹配的断点后再核实。请勿猜测位点或直接使用初始起点。';
    case 'read_failed':
      return '启动和恢复已禁用。请管理员检查断点访问权限、连接及任务身份，再重新核实断点。';
    default:
      return '启动和恢复已禁用。请管理员核实断点后再续传。';
  }
});
const activity = {
  reading: '正在读取日志', completed: '最近窗口处理完成', failed: '最近窗口处理失败',
  stopped: '已停止采集', monitoring: '正在监测日志位点', waiting: '正在等待日志',
};
const wait = { thread: '等待重做日志线程', standby: '等待备库归档和可读数据', safe: '等待首个安全读取位点' };
function count(v?: number) { return v == null ? '—' : v.toLocaleString(intlLocale()); }
function duration(v?: number) {
  if (v == null) return '—';
  return v > 0 && v < 1 ? (v * 1000).toLocaleString(intlLocale(), { maximumFractionDigits: 3 }) + ' ms'
    : v.toLocaleString(intlLocale(), { maximumFractionDigits: 3 }) + ' s';
}
function stamp(at?: string) { return at ? new Date(at).toLocaleString(intlLocale(), { hour12: false }) : '—'; }
</script>

<template>
  <section v-if="task.state === 'failed' && stopBlocksStart(task)" class="diagnostic pending" role="status">
    <header><b>{{ t('断点待确认') }}</b></header>
    <p>{{ t('启动和恢复已禁用。请管理员先点击“停止”复查本地工作进程。任务停稳后，再在同步进度页核实断点。') }}</p>
  </section>
  <section v-if="result" class="diagnostic" :class="{ pending: result.checkpoint_status !== 'confirmed' }" role="status">
    <header>
      <strong>{{ t(result.operation === 'pause' ? '暂停结果' : '停止结果') }} · {{ t(method[result.method]) }}</strong>
      <b>{{ t(result.checkpoint_status === 'confirmed' ? '已回读持久化断点' : '断点待确认') }}</b>
    </header>
    <p v-if="result.reason && reason[result.reason]">{{ t(reason[result.reason]) }}</p>
    <p v-if="stopBlocksStart(task)">{{ t(recoveryHint) }}</p>
    <p v-if="canManage && result.checkpoint_status === 'pending'">
      <button type="button" class="sync-button" :disabled="busy || checking" @click="verify">{{ t(checking ? '正在回读断点' : '重新核实断点') }}</button>
      <span v-if="error" role="alert">{{ error }}</span>
    </p>
    <p v-for="point in result.checkpoint_status === 'confirmed' ? result.points : []" :key="point.applier_name || point.position">
      <code v-if="point.applier_name">{{ point.applier_name }}</code>
      <code>{{ point.position }}</code>
      <span>{{ t(point.position.startsWith('tso:') ? '位点对应时间' : '断点更新时间') }} {{ stamp(point.updated_at) }}</span>
    </p>
    <p v-if="showReplayWarning" class="warn">{{ t('恢复时，目标端已提交但尚未被该断点覆盖的事务可能重放。请核对业务数据和写入记录。') }}</p>
    <small>{{ t('回读时间') }} {{ stamp(result.checked_at) }} · {{ t('恢复前请单独核实是否追平停写位点。') }}</small>
  </section>

  <section v-if="miner" class="diagnostic">
    <header>
      <strong>{{ t('LogMiner 增量追平') }}</strong>
      <span>{{ t(task.state === 'running' ? activity[miner.activity] : '最近采集记录') }} · {{ stamp(miner.recorded_at) }}</span>
    </header>
    <dl>
      <div><dt>{{ t('可读 SCN 上限') }}</dt><dd>{{ miner.readable_scn || '—' }}</dd></div>
      <div><dt>{{ t('已采集 SCN') }}</dt><dd>{{ miner.collected_scn || '—' }}</dd></div>
      <div><dt>{{ t('完整持久化 SCN') }}</dt><dd>{{ miner.durable_scn || '—' }}</dd></div>
      <div><dt>{{ t('与可读上限的 SCN 差值') }}</dt><dd>{{ count(miner.remaining_scns) }}</dd></div>
    </dl>
    <p v-if="miner.wait_kind"><span>{{ t(wait[miner.wait_kind]) }}</span> {{ duration(miner.wait_seconds) }}</p>
    <p v-if="miner.window_end_scn">
      {{ t('最近成功窗口') }} <code>{{ miner.window_start_scn }} – {{ miner.window_end_scn }}</code>
      <span>{{ t('日志记录数') }} {{ count(miner.rows) }}</span> <small>{{ stamp(miner.window_at) }}</small>
    </p>
    <dl>
      <div><dt>{{ t('窗口读取与准备') }}</dt><dd>{{ duration(miner.read_seconds) }}</dd></div>
      <div><dt>{{ t('窗口解析与处理') }}</dt><dd>{{ duration(miner.consume_seconds) }}</dd></div>
      <div><dt>{{ t('源端未提交事务') }}</dt><dd>{{ count(miner.open_txns) }}</dd></div>
      <div><dt>{{ t('待确认事务') }}</dt><dd>{{ count(miner.inflight_txns) }}</dd></div>
      <div><dt>{{ t('待写入行数') }}</dt><dd>{{ count(miner.backlog_rows) }}</dd></div>
      <div><dt>{{ t('最近批次写入确认（含排队）') }}</dt><dd>{{ duration(miner.sink_seconds) }}</dd></div>
    </dl>
    <small>{{ t('最早可读 SCN') }} {{ miner.low_scn || '—' }} · {{ t('恢复起点 SCN') }} {{ miner.restart_scn || '—' }} · {{ t('断点更新时间') }} {{ stamp(miner.durable_at) }} · {{ t('写入采样时间') }} {{ stamp(miner.writer_at) }}</small>
    <small>{{ t('各阶段独立采样。窗口耗时不代表单笔交易延迟，SCN 差值不代表积压行数。') }}</small>
  </section>
</template>

<style scoped>
.diagnostic { color: var(--text); border: 1px solid var(--line); padding: 14px 16px; border-radius: 8px; display: grid; gap: 10px; font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }
header, p { display: flex; align-items: baseline; flex-wrap: wrap; gap: 6px 14px; margin: 0; font-size: 14px; }
header { justify-content: space-between; }
header b { color: var(--green); }
.pending header b { color: var(--red); }
dl { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 154px), 1fr)); gap: 10px; margin: 0; }
dt, small, header span { font-size: 13px; color: var(--muted); }
dd { font-size: 15px; font-weight: 600; margin: 4px 0 0; }
code { white-space: normal; font-size: 14px; }
</style>

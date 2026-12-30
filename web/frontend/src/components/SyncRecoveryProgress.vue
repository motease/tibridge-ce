<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { recoveryProgress, structureOperations, type RecoveryTask, type RecoveryTelemetry, type RecoveryPreflight, type StageProgress } from '../sync/recovery-progress';
import { hasNativeBreakdown, nativeCount, nativeFrontierLabel, type NativeFrontier, type NativeWrites } from '../sync/progress-state';
import { publicMessage } from '../sync/usability';
import SyncFailureReport from './SyncFailureReport.vue';
const props = defineProps<{
  task: RecoveryTask; stages?: StageProgress; phases?: RecoveryTelemetry['phases']; telemetry?: RecoveryTelemetry;
  preflight?: RecoveryPreflight | null; snapshotReadRows?: number; nativeWrites?: NativeWrites; frontier?: NativeFrontier;
}>();
const now = ref(Date.now());
const writes = computed(() => props.nativeWrites ?? props.stages?.native_writes);
const breakdownPartial = computed(() => writes.value?.partial || writes.value?.table_partial);
const frontierLabel = computed(() => props.frontier && nativeFrontierLabel(props.frontier, props.task.state, now.value));
watch(() => [props.task.state, props.task.auto_resume, props.task.next_restart_at] as const, ([state, resume, next], _, onCleanup) => {
  now.value = Date.now();
  if (state === 'running' || state === 'resetting' || (resume && next && !props.task.error?.includes('结构同步失败（') && ['failed', 'interrupted'].includes(state))) {
    const timer = setInterval(() => { now.value = Date.now(); }, 1000);
    onCleanup(() => clearInterval(timer));
  }
}, { immediate: true });
const status = computed(() => {
  const phases = { ...props.telemetry?.phases };
  for (const [kind, phase] of Object.entries(props.phases || {})) {
    if (!phases[kind] || (phase.recorded_at || '') >= (phases[kind].recorded_at || '')) phases[kind] = phase;
  }
  return recoveryProgress(props.task, { ...props.telemetry, phases }, props.preflight, now.value);
});
const snapshotPercent = computed(() => status.value?.snapshot && Object.keys(props.telemetry?.processes ?? props.phases ?? {}).length <= 1 ? status.value.progress : undefined);
const objectStages = computed(() => {
  if (props.task.incremental) return [];
  const stages = props.stages;
  const total = stages && stages.objects > 0 ? stages.objects : undefined;
  return [
    { kind: 'structure', title: '结构同步', summary: stages ? `${stages.prepared} / ${stages.objects} 个对象就绪` : '等待读取进度',
      value: stages?.prepared, max: total, label: '已准备对象' },
    { kind: 'snapshot', title: '全量复制', summary: stages ? `${stages.copied} / ${stages.objects} 个对象已复制` : '等待读取进度',
      value: snapshotPercent.value ?? stages?.copied, max: snapshotPercent.value !== undefined ? 100 : total, label: '全量复制进度' },
  ];
});
const elapsed = computed(() => {
  const start = Date.parse(status.value?.since || '');
  return Number.isFinite(start) ? `${Math.max(0, Math.floor((now.value - start) / 60000))} 分钟` : '未记录';
});
const count = new Intl.NumberFormat('zh-CN');
function rows(value?: number | null) {
  return props.stages?.write_counters_partial ? '历史计数不完整' : value == null ? '待采样' : count.format(value) + ' 行';
}
function localTime(value?: string) { return value ? new Date(value).toLocaleString('zh-CN', { hour12: false }) : '等待更新'; }
</script>
<template>
  <section class="stage-grid" aria-label="同步阶段进度">
    <article v-if="task.incremental"><h3>已有数据基线</h3><strong>已跳过全量复制</strong><span>{{ task.incremental.resolved }}</span></article>
    <article v-for="stage in objectStages" :key="stage.kind" :class="stage.kind + '-stage'">
      <h3>{{ stage.title }}</h3>
      <strong>{{ stage.summary }}</strong>
      <progress v-if="stage.max !== undefined && stage.value !== undefined" :value="stage.value" :max="stage.max" :aria-label="stage.label" />
      <template v-if="stage.kind === 'structure'">
        <span v-for="(run, i) in stages?.structure" :key="i">
          {{ structureOperations[run.operation] }} · 已处理 {{ run.checked }} / {{ run.total }}<template v-if="run.failed"> · <b class="failure">{{ run.failed }} 项失败</b></template><template v-if="run.current && task.state === 'running'"> · {{ run.current }}</template>
        </span>
      </template>
      <template v-else>
        <span v-if="snapshotReadRows !== undefined && !status?.snapshot">快照读取 {{ rows(snapshotReadRows) }}</span>
        <span v-else-if="stages?.snapshot_history_missing">历史全量写入行数未记录</span>
        <span v-else>累计写入 {{ rows(stages?.snapshot_written) }}</span>
        <span v-if="status?.snapshot && (!stages || stages.copied < stages.objects)">{{ status.detail }}<template v-if="status.progress !== undefined"> · {{ status.progress.toFixed(1) }}%</template></span>
      </template>
    </article>
    <article>
      <h3>增量写入</h3>
      <template v-if="!task.full_sync_only && writes">
        <strong v-if="writes.rows != null">{{ nativeCount(writes.rows, writes.partial) }} 行</strong>
        <strong v-else>暂无写入统计</strong>
        <span v-if="hasNativeBreakdown(writes)">
          新增 {{ nativeCount(writes.inserted_rows, breakdownPartial) }} · 更新 {{ nativeCount(writes.updated_rows, breakdownPartial) }} · 删除 {{ nativeCount(writes.deleted_rows, breakdownPartial) }}
        </span>
        <span v-else-if="writes.rows != null">累计写入的变更行数</span>
      </template>
      <template v-else>
        <strong>{{ task.full_sync_only ? '仅全量任务' : rows(stages?.change_written) }}</strong>
        <span v-if="!task.full_sync_only && stages?.change_written != null">累计写入的变更行数</span>
      </template>
    </article>
    <article v-if="frontier && !task.full_sync_only">
      <h3>增量追平</h3>
      <strong>{{ frontierLabel }}</strong>
      <div class="positions">
        <span>采集位点</span><code>{{ frontier.resolved_ts }}</code>
        <span>持久化位点</span><code>{{ frontier.checkpoint_ts }}</code>
      </div>
      <span v-if="frontierLabel === '追赶中'">位点时间差 {{ frontier.lag_ms.toLocaleString() }} 毫秒</span>
    </article>
  </section>
  <section v-if="status && !status.snapshot" class="recovery-progress" :class="{ terminal: !status.active }" aria-label="任务状态">
    <SyncFailureReport :message="task.state === 'failed' ? task.error : undefined">
      <strong>{{ status.title }}</strong>
      <p>{{ publicMessage(status.detail) }}</p>
    </SyncFailureReport>
    <progress v-if="status.progress !== undefined" :value="status.progress" max="100" aria-label="当前阶段进度" />
    <p>下一步：{{ status.next }}</p>
    <small v-if="status.active">{{ status.estimate }}<template v-if="status.since"> · 已耗时 {{ elapsed }}</template> · 最近更新 {{ localTime(status.updated) }}</small>
  </section>
</template>
<style scoped>
.stage-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 210px), 1fr)); gap: 12px; }
.stage-grid article, .recovery-progress { padding: 14px 16px; border: 1px solid var(--line); border-radius: 8px; background: transparent; color: var(--text); }
.stage-grid article { display: flex; flex-direction: column; align-items: stretch; gap: 8px; }
.stage-grid h3, .stage-grid span, .recovery-progress small { margin: 0; color: var(--muted); font-size: 13px; font-weight: 400; }
.stage-grid strong { font-size: 16px; font-variant-numeric: tabular-nums; }
.positions { display:grid; grid-template-columns:auto 1fr; align-items:baseline; gap:4px 8px; font-size:13px }
.positions code { overflow-wrap:anywhere }
.structure-stage { --progress-color: var(--blue); }
.snapshot-stage { --progress-color: var(--green); }
.failure, .terminal > strong { color: var(--red); }
.terminal p { white-space: pre-line; }
progress { appearance: none; width: 100%; height: 5px; border: 0; border-radius: 4px; overflow: hidden; background: var(--line); color: var(--progress-color, var(--accent)); }
progress::-webkit-progress-bar { background: var(--line); }
progress::-webkit-progress-value { background: var(--progress-color, var(--accent)); }
progress::-moz-progress-bar { background: var(--progress-color, var(--accent)); }
.recovery-progress p { margin: 8px 0; font-size: 14px; overflow-wrap: anywhere; }
</style>

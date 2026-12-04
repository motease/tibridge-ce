<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { behindText, taskScnPoints } from '../sync/scn-point';
import type { ScnCheckpoint } from '../sync/scn-point';
import { formatSystemTime } from '../utils/time';

const props = defineProps<{ taskId: string; checkpoints?: ScnCheckpoint[]; checkpointError?: string }>();
// The checkpoints are re-read with the panel, so the lag is measured then.
const state = computed(() => taskScnPoints(props.taskId, props.checkpoints));
const snapshotting = computed(() => (props.checkpoints || []).some(point => (point.position_file || '').startsWith('snapshot:')));
</script>

<template>
  <section class="scn-point" role="status">
    <template v-if="state.slowest">
      <p class="scn-headline">
        已同步到 SCN <b class="mono">{{ state.slowest.scn }}</b>，源库提交时间 <b>{{ state.slowest.commitTime || '未知' }}</b>，落后 <b class="scn-behind">{{ behindText(state.slowest.behindSeconds) }}</b>
      </p>
      <small>{{ state.points.length > 1 ? `取 ${state.points.length} 个同步进程中最慢的一个（${state.slowest.label}）；` : '' }}落后 = 当前时间 − 已同步的最后一个源库事务提交时间（按浏览器时区换算），源库空闲时也会增长 · 检查点更新于 {{ formatSystemTime(state.slowest.updatedAt) }}</small>
      <table v-if="state.points.length > 1">
        <thead><tr><th>同步进程</th><th>SCN</th><th>源库提交时间</th><th>落后</th><th>检查点更新</th></tr></thead>
        <tbody><tr v-for="point in state.points" :key="point.applier" :class="{ slowest: point === state.slowest }">
          <td>{{ point.label }}<small class="mono">{{ point.applier }}</small></td>
          <td class="mono">{{ point.scn }}</td>
          <td>{{ point.commitTime || '未知' }}</td>
          <td>{{ behindText(point.behindSeconds) }}</td>
          <td>{{ formatSystemTime(point.updatedAt) }}</td>
        </tr></tbody>
      </table>
    </template>
    <p v-else class="scn-empty">{{ checkpointError ? `SCN 检查点暂不可读：${checkpointError}` : snapshotting ? '全量快照进行中，尚未进入 SCN 增量同步。' : '尚无 SCN 检查点。' }}</p>
  </section>
</template>

<style scoped>
.scn-point{display:grid;gap:6px;margin:0 0 14px;padding:12px 16px;border:1px solid var(--line);border-left:4px solid var(--accent);border-radius:8px;background:var(--panel-3);font-size:12px}
.scn-headline{margin:0;font-size:15px;line-height:1.6}.scn-headline b{font-weight:700}.scn-behind{color:var(--orange)}
.scn-point small,.scn-empty{color:var(--muted)}.scn-empty{margin:0}
.scn-point table{width:100%;border-collapse:collapse;margin-top:4px}.scn-point th,.scn-point td{padding:6px 8px;text-align:left;border-top:1px solid var(--line);vertical-align:top}.scn-point th{color:var(--muted);font-weight:600}.scn-point td small{display:block}
tr.slowest td{font-weight:700}
.mono{font-family:monospace}
@media(max-width:650px){.scn-point{overflow-x:auto}.scn-point table{min-width:560px}}
</style>

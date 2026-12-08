<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { activePipelineIncident, pipelineStatusLabel } from '../sync/progress-state';
import type { PipelineHealth } from '../sync/progress-state';
import { formatSystemTime } from '../utils/time';

const props = defineProps<{ telemetry?: { state: string; collected_at: string; pipeline_health?: Record<string, PipelineHealth> }; lastComparedAt?: string }>();
defineEmits<{ logs: [] }>();
const incident = computed(() => activePipelineIncident(props.telemetry));
</script>

<template>
  <section v-if="incident" class="pipeline-notice" :class="incident.status" role="status">
    <template v-if="incident.source_cdc">
      <strong>{{ pipelineStatusLabel(telemetry) }}</strong>
      <p v-if="incident.capture_instance">捕获实例 {{ incident.capture_instance }}</p>
      <p v-if="incident.status === 'waiting'">源端发布有效的 LSN 后，任务会自动继续。</p>
      <pre v-else-if="incident.last_error">{{ incident.last_error }}</pre>
    </template>
    <template v-else>
      <strong>{{ pipelineStatusLabel(telemetry) }} · 管道内部恢复尝试 {{ incident.retry_count }} 次</strong>
      <p>已持续 {{ Math.floor(incident.duration_seconds / 60) }} 分 {{ Math.floor(incident.duration_seconds % 60) }} 秒。进程存活不能证明采集正常；检查点推进或结构恢复完成后，此提示会自动解除。</p>
      <details v-if="incident.last_error"><summary>最近失败原因（脱敏）</summary><pre>{{ incident.last_error }}</pre></details>
    </template>
    <small>状态采集 {{ formatSystemTime(telemetry?.collected_at) }}<span v-if="lastComparedAt"> · 上次校验 {{ formatSystemTime(lastComparedAt) }}，不能代表恢复期间的数据一致性</span></small>
    <button type="button" @click="$emit('logs')">查看运行日志</button>
  </section>
</template>

<style scoped>
.pipeline-notice{display:grid;gap:8px;padding:16px;border:1px solid var(--orange);border-radius:8px;background:color-mix(in srgb,var(--orange) 7%,var(--panel));font-size:12px}
.pipeline-notice.blocked{border-color:var(--red)}
.pipeline-notice strong{color:var(--orange)}
.pipeline-notice.blocked strong{color:var(--red)}
.pipeline-notice p{margin:0;line-height:1.6}.pipeline-notice small{color:var(--muted)}
.pipeline-notice summary{cursor:pointer}.pipeline-notice pre{margin:0;white-space:pre-wrap;overflow-wrap:anywhere;max-height:220px;overflow:auto}
.pipeline-notice button{justify-self:start;border:0;padding:0;background:none;color:var(--accent);font:inherit;cursor:pointer}
</style>

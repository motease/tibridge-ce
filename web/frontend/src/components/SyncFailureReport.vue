<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { structureFailureReport } from '../sync/structure-failures';
import { publicMessage } from '../sync/usability';
const props = defineProps<{ message?: string }>();
const report = computed(() => structureFailureReport(props.message));
// Keep the engine's diagnostic code searchable when localizing its text.
function displayReason(reason: string) {
  const code = reason.match(/^\[CDC:Err\w+\]/)?.[0] ?? '';
  return code + publicMessage(reason.slice(code.length));
}
</script>
<template>
  <div v-if="report" class="failure-report">
    <strong>{{ publicMessage(report.heading) }}</strong>
    <details v-for="group in report.groups" :key="group.label">
      <summary>{{ publicMessage(group.label) }} <b>{{ group.failures.length }} 项</b></summary>
      <div v-for="(item, index) in group.failures" :key="index" class="failure-row">
        <code>{{ item.object }}</code>
        <span>{{ displayReason(item.reason) }}</span>
      </div>
    </details>
  </div>
  <slot v-else>{{ publicMessage(message) }}</slot>
</template>
<style scoped>
.failure-report { min-width:0; width:100%; font-size:13px; line-height:1.55; overflow-wrap:anywhere }
.failure-report details { margin-top:6px; border-top:1px solid var(--line) }
.failure-report summary { display:list-item; cursor:pointer; padding-top:6px; color:var(--text) }
.failure-report b { margin-left:6px; white-space:nowrap; color:var(--red) }
.failure-row { display:grid; gap:3px; margin:8px 0 8px 14px }
.failure-row code { color:var(--text); white-space:normal }
.failure-row span { color:var(--muted); white-space:pre-wrap; font-size:12px }
</style>

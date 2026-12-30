<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { positionExamples, type IncrementalStart } from '../sync/incremental';

defineProps<{ engine: keyof typeof positionExamples; reverse?: boolean; editing?: boolean; disabled?: boolean; resolveDisabled?: boolean }>();
const emit = defineEmits<{ resolve: [] }>();
const start = defineModel<IncrementalStart>({ required: true });
const resolved = defineModel<IncrementalStart | null>('resolved', { required: true });
</script>

<template>
  <section class="incremental-start">
    <header><strong>仅增量起点</strong><small v-if="!reverse && !editing">保留目标表已有数据。任务启动后从已确认的位点读取变更，恢复时沿用断点。</small></header>
    <div class="fields">
      <label>起点方式
        <select v-model="start.mode" :disabled="disabled" @change="resolved = null">
          <option value="current">读取当前位点</option>
          <option value="position">指定原生位点</option>
          <option v-if="!reverse" value="time">指定时间</option>
        </select>
      </label>
      <label v-if="start.mode === 'position'">原生位点
        <input v-model.trim="start.position" :disabled="disabled" :placeholder="positionExamples[engine]" @input="resolved = null" />
      </label>
      <template v-if="start.mode === 'time'">
        <label>起始时间<input v-model="start.time" :disabled="disabled" type="datetime-local" step="0.001" @input="resolved = null" /></label>
        <label>时区<input v-model.trim="start.zone" :disabled="disabled" placeholder="Asia/Shanghai" @input="resolved = null" /></label>
      </template>
      <label v-if="engine === 'postgres'">专用 pgoutput 复制槽
        <input v-model.trim="start.slot" :disabled="disabled" placeholder="orders_cdc" @input="resolved = null" />
      </label>
      <button class="sync-button" type="button" :disabled="disabled || resolveDisabled" @click="emit('resolve')">{{ resolved ? '重新读取位点' : '解析并核实位点' }}</button>
    </div>
    <small v-if="engine === 'postgres'">请预建专用逻辑复制槽。按时间定位还需要同名发布包含所选表。</small>
    <small v-if="!reverse && start.mode === 'current'">当前位点在点击解析时固定。请先停写并完成基线核对。</small>
    <small v-if="start.mode === 'time'">时间只用于定位。请确认解析出的原生位点与目标基线一致。</small>
    <div v-if="resolved?.resolved" class="preview">
      <span>起始位点</span><code>{{ resolved.resolved }}</code><template v-if="engine === 'tidb' && resolved.gc_safe_point">
        <span>GC 安全点</span><code>{{ resolved.gc_safe_point }}</code><span class="verified">已通过核验</span>
      </template>
      <span v-else-if="!reverse">{{ resolved.resolved_at }}</span>
      <label class="baseline-confirm">
        <input v-model="resolved.baseline_confirmed" type="checkbox" :disabled="disabled" />
        <span>{{ reverse || editing ? '我已确认停写、两端数据一致且日志覆盖起点。' : '我已确认目标表与此位点的数据一致，并已核实源日志保留范围。' }}</span>
      </label>
    </div>
  </section>
</template>
<style scoped>
.incremental-start { display:grid; gap:12px; border:1px solid var(--line); border-radius:8px; padding:16px; margin:14px 0; color:var(--text); background:var(--panel-2) }
header,.fields label { display:grid; gap:6px; font-size:14px }
small,.preview { font-size:13px; color:var(--muted); line-height:1.6 }
.fields { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(210px,100%),1fr)); gap:12px; align-items:end }
input:not([type=checkbox]),select { border:1px solid var(--line); background:var(--panel); color:var(--text); padding:9px; min-width:0; border-radius:6px }
.preview { display:flex; gap:10px; flex-wrap:wrap }
.preview .verified { color:var(--accent) }
.preview code { color:var(--text); font-size:14px; overflow-wrap:anywhere }
.preview .baseline-confirm { display:flex; align-items:center; gap:8px; flex-basis:100%; margin:0; color:var(--text); cursor:pointer }
.preview .baseline-confirm input[type=checkbox] { flex:0 0 16px; width:16px; height:16px; min-height:0; margin:0; padding:0; accent-color:var(--accent) }
</style>

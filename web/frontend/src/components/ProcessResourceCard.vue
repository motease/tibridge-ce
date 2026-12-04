<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
export interface ProcessResources { pid: number; collected_at: string; rss_bytes?: number; cpu_percent?: number; heap_bytes: number; live_heap_bytes: number; go_memory_bytes: number; heap_goal_bytes: number; go_memory_limit_bytes: number; task_memory_limit_bytes: number; gc_cpu_percent?: number; gc_cycles: number; high_memory_seconds: number }
defineProps<{ processes?: Record<string, { pid?: number; up: boolean; resources?: ProcessResources }> }>();
const mib = (n?: number) => n == null ? '暂无采样' : `${(n / 1048576).toFixed(1)} MiB`;
const percent = (n?: number) => n == null ? '暂无采样' : `${n.toFixed(1)}%`;
</script>

<template>
  <section class="process-resources" aria-label="采集器资源">
    <strong>采集器资源</strong>
    <p>采样间隔 15 秒。CPU 100% 表示占用一个核；这里显示采集进程自身资源，数据库资源另行统计。</p>
    <div v-for="(process, kind) in processes" :key="kind" class="process-resource-item">
      <b>{{ kind === 'view' ? '视图' : '表' }}进程 · PID {{ process.pid || '—' }}</b>
      <template v-if="process.up && process.resources">
        <div class="resource-values">
          <span>RSS <b>{{ mib(process.resources.rss_bytes) }}</b></span>
          <span>CPU <b>{{ percent(process.resources.cpu_percent) }}</b></span>
          <span>Go 堆 <b>{{ mib(process.resources.heap_bytes) }}</b></span>
          <span>GC CPU <b>{{ percent(process.resources.gc_cpu_percent) }}</b></span>
          <span>GC 后存活堆 <b>{{ mib(process.resources.live_heap_bytes) }}</b></span>
          <span>任务上限 <b>{{ process.resources.task_memory_limit_bytes > 0 ? mib(process.resources.task_memory_limit_bytes) : '未启用进程保护' }}</b></span>
        </div>
        <p v-if="process.resources.high_memory_seconds >= 120" class="resource-warning" role="status">内存持续接近上限，已达 {{ Math.floor(process.resources.high_memory_seconds) }} 秒。请结合 GC、吞吐和主机余量调整有限预算；避免反复重启或持续压低缓存。</p>
      </template>
      <p v-else>{{ process.up ? '资源指标暂不可用：等待新采样或升级采集器。' : '进程未运行，不显示历史采样为当前值。' }}</p>
    </div>
    <p>优先保持同步速率；主机余量允许时可适当提高内存上限。上限仍用于阻止持续无界增长，0 会关闭该保护。隔离模式下此卡片显示协调进程，不代表所有工作进程的合计。</p>
  </section>
</template>

<style scoped>
.process-resources { padding: 16px; border: 1px solid #d8e4e0; border-radius: 10px; margin: 12px 0; }
.process-resources p { font-size: 12px; color: #65766f; margin: 8px 0; }
.process-resource-item { margin-top: 12px; }
.resource-values { display: flex; flex-wrap: wrap; gap: 12px 24px; margin-top: 10px; }
.resource-values span { display: grid; gap: 4px; font-size: 12px; }
.process-resources .resource-warning { color: #9b5717; }
</style>

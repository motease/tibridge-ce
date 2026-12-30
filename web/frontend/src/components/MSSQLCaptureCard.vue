<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
interface Usage { task_id: string; task_name: string; applier_name: string; source_table: string; capture_instance: string; state: string; start_lsn: string; detail?: string; updated_at: string }
interface CaptureTable { source_table: string; usages: Usage[]; waiting: boolean; advice?: string }
interface Report { source_address: string; source_database: string; tables: CaptureTable[]; pending?: string[]; collected_at: string }
defineProps<{ report: Report | null; error?: string; loading?: boolean }>();
defineEmits<{ refresh: [] }>();
const stateLabel: Record<string, string> = { reading: '读取中', next: '待切换', released: '已释放', waiting: '等待空位' };
function localTime(value: string) { return value ? new Date(value).toLocaleString() : '—'; }
</script>

<template>
  <section class="capture-card">
    <header><div><strong>SQL Server CDC 捕获实例</strong><small>按源表汇总当前源库的所有受管同步进程；停止的进程仍可能需要原实例恢复</small></div><button type="button" @click="$emit('refresh')">{{ loading ? '刷新中…' : '刷新状态' }}</button></header>
    <p v-if="error" class="capture-error">状态暂不可用：{{ error }}</p>
    <p v-else-if="report?.pending?.length" class="capture-empty" role="status">正在等待首次启动的进程登记捕获实例。登记完成前，平台不会自动停用实例。<br />{{ report.pending.join(' / ') }}</p>
    <p v-else-if="!report?.tables.length" class="capture-empty">{{ loading ? '正在读取捕获实例…' : '暂无进程上报的捕获实例。任务启动后会显示。' }}</p>
    <div v-for="table in report?.tables || []" :key="table.source_table" class="capture-table" :class="{ waiting: table.waiting }">
      <div class="capture-table-head"><strong>{{ table.source_table }}</strong><span v-if="table.waiting" class="capture-wait">等待捕获空位</span></div>
      <p v-if="table.waiting && table.advice" class="capture-advice">{{ table.advice }}</p>
      <div class="capture-scroll"><table><thead><tr><th>进程 / 任务</th><th>捕获实例</th><th>状态</th><th>起点 LSN</th><th>更新时间</th></tr></thead><tbody><tr v-for="usage in table.usages" :key="`${usage.applier_name}-${usage.capture_instance}`"><td><b>{{ usage.applier_name }}</b><small>{{ usage.task_name }}</small></td><td>{{ usage.capture_instance || '等待新实例' }}<small v-if="usage.detail">{{ usage.detail }}</small></td><td><span class="capture-state" :class="usage.state">{{ stateLabel[usage.state] || usage.state }}</span></td><td class="mono">{{ usage.start_lsn || '—' }}</td><td>{{ localTime(usage.updated_at) }}</td></tr></tbody></table></div>
    </div>
  </section>
</template>

<style scoped>
.capture-card{margin:14px 0;padding:16px;border:1px solid var(--line);border-radius:8px;background:var(--panel-3)}
.capture-card header{display:flex;align-items:start;justify-content:space-between;gap:12px;margin-bottom:10px}.capture-card header>div{display:grid;gap:4px}.capture-card header strong{font-size:15px}.capture-card header small,.capture-empty{color:var(--muted);font-size:12px}.capture-card button{border:0;background:transparent;color:var(--accent);font:inherit;font-weight:600;cursor:pointer;white-space:nowrap}
.capture-error,.capture-advice{color:#b46415;font-size:12px;line-height:1.5}.capture-table{border:1px solid var(--line);border-radius:7px;margin-top:10px;overflow:hidden}.capture-table.waiting{border-color:#dda347;background:#fffaf0}.capture-table-head{display:flex;gap:10px;align-items:center;padding:10px 12px}.capture-table-head strong{font-size:13px}.capture-wait{padding:3px 7px;border-radius:4px;background:#f8dca9;color:#845000;font-size:11px;font-weight:700}.capture-advice{margin:0;padding:0 12px 10px}.capture-scroll{overflow-x:auto}.capture-card table{width:100%;border-collapse:collapse;font-size:12px}.capture-card th,.capture-card td{padding:9px 12px;text-align:left;border-top:1px solid var(--line);vertical-align:top}.capture-card th{color:var(--muted);font-weight:600}.capture-card td small{display:block;color:var(--muted);margin-top:2px}.capture-card td.mono{font-family:monospace}.capture-state{font-weight:600}.capture-state.reading{color:#198754}.capture-state.next,.capture-state.waiting{color:#aa6a0d}.capture-state.released{color:var(--muted)}
@media(max-width:650px){.capture-card header{align-items:start}.capture-card table{min-width:690px}}
</style>

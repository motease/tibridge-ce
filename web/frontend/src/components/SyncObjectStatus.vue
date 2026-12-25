<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { t } from '../i18n';
import { isSnapshotting, objectStageName, objectStateName, type ObjectRuntimeReport } from '../sync/object-status';
const props = defineProps<{ report?: ObjectRuntimeReport; taskState?: string; canManage: boolean; busy?: boolean }>();
const emit = defineEmits<{ retry: [source: string] }>();
const filter = ref('all');
const expanded = ref(false);
const filterTouched = ref(false);
const page = ref(1);
const rows = computed(() => [...(props.report?.objects || [])].filter(o => filter.value === 'all' || o.state === 'failed').sort((a,b) => Number(b.state === 'failed') - Number(a.state === 'failed')));
const pages = computed(() => Math.max(1, Math.ceil(rows.value.length / 10)));
const visible = computed(() => rows.value.slice((page.value-1)*10, page.value*10));
const awaitingReport = computed(() => props.report?.objects.filter(o => o.state === 'unknown').length || 0);
const snapshotting = computed(() => props.report?.objects.filter(isSnapshotting).length || 0);
watch(filter, () => page.value = 1);
watch(() => props.report?.partial, partial => { if (partial && !filterTouched.value) filter.value = 'failed'; }, { immediate: true });
watch(pages, () => page.value = Math.min(page.value, pages.value));
function updatedAt(value?: string) {
  if (!value) return '等待引擎首次报告';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? '时间不可确定' : date.toLocaleString('zh-CN', { hour12: false });
}
function retry(source: string, target: string) {
  if (window.confirm(t(`修复后重试 ${source}？\n该对象将从新快照重新全量，替换目标表 ${target} 的数据，再接续增量。其他对象继续同步。`))) emit('retry', source);
}
</script>
<template>
  <section v-if="report?.enabled" class="object-status" :class="{ partial: report.partial }" aria-label="同步对象状态">
    <div class="object-head"><div><strong>{{ report.partial ? '部分对象异常' : '逐对象同步状态' }}</strong><p>失败 {{ report.failed }} · 检查中 {{ report.initializing - snapshotting }} · 全量同步 {{ snapshotting }} · 增量监听 {{ report.running }}<template v-if="awaitingReport"> · 等待状态报告 {{ awaitingReport }}</template> · 共 {{ report.objects.length }} 个</p></div><div class="object-head-actions"><select v-if="expanded" v-model="filter" aria-label="对象状态筛选" @change="filterTouched = true"><option value="all">全部对象</option><option value="failed">仅失败对象</option></select><button type="button" :aria-expanded="expanded" @click="expanded = !expanded">{{ expanded ? '收起对象' : '展开对象' }} <span aria-hidden="true">{{ expanded ? '▴' : '▾' }}</span></button></div></div>
    <p v-if="expanded && awaitingReport && ['running', 'starting'].includes(taskState || '')">引擎尚未报告 {{ awaitingReport }} 个对象的状态；不代表这些对象未初始化。可查看运行日志了解视图分析和目标建表进度。</p>
    <p v-if="report.partial" role="alert"><template v-if="!expanded">有 {{ report.failed }} 个对象失败，展开查看原因与恢复操作。</template><template v-else>失败对象尚未完成同步。<template v-if="taskState === 'running'">其他可初始化对象继续运行；请修复下列失败原因后单独重试。</template><template v-else>任务当前未运行；恢复任务后可重试失败对象。</template></template></p>
    <p v-if="report.error" role="alert">{{ report.error }}</p>
    <div v-if="expanded" class="object-table"><table><thead><tr><th>源对象 / 目标表</th><th>状态</th><th>失败原因与恢复</th></tr></thead><tbody><tr v-for="obj in visible" :key="`${obj.kind}:${obj.source}`"><td><b>{{ obj.source }}</b><small>{{ obj.kind === 'view' ? '视图' : '表' }} → {{ obj.target }}</small><small v-if="obj.key?.length">唯一键：{{ obj.key.join(' + ') }}</small></td><td :class="{ bad: obj.state === 'failed' }">{{ objectStateName(obj) }}<small v-if="obj.stage">阶段：{{ objectStageName(obj.stage) }}</small></td><td><template v-if="obj.state === 'failed'"><p>{{ obj.reason || '请查看该对象的运行日志' }}</p><small v-if="obj.code">错误代码：{{ obj.code }}</small><button type="button" :disabled="!canManage || busy || taskState !== 'running' || obj.retry_pending" @click="retry(obj.source, obj.target)">{{ obj.retry_pending ? '等待引擎处理重试' : '修复后重试此对象' }}</button></template><span v-else>{{ obj.retry_pending ? '已提交重试，等待确认' : '—' }}</span></td></tr></tbody></table></div>
    <div v-if="expanded" class="object-pages"><small>状态更新：{{ updatedAt(report.updated_at) }}</small><div v-if="pages > 1"><button :disabled="page <= 1" @click="page--">上一页</button><span>{{ page }} / {{ pages }}</span><button :disabled="page >= pages" @click="page++">下一页</button></div></div>
  </section>
</template>
<style scoped>
.object-status{margin:16px 0;padding:16px;border:1px solid var(--border);border-radius:8px;background:var(--panel);font-size:13px}.object-status.partial{border-color:var(--orange)}.object-status.partial>.object-head strong,.bad{color:var(--orange)}.object-head,.object-pages,.object-pages>div{display:flex;align-items:center;justify-content:space-between;gap:12px}.object-head-actions{display:flex;align-items:center;gap:8px;flex-shrink:0}.object-head p{margin:6px 0;color:var(--muted)}.object-table{overflow:auto;margin:12px 0}.object-table table{width:100%;border-collapse:collapse}.object-table th,.object-table td{text-align:left;vertical-align:top;padding:12px;border-bottom:1px solid var(--border)}.object-table small{display:block;color:var(--muted);margin-top:6px}.object-table td p{margin:0;white-space:pre-wrap;overflow-wrap:anywhere;max-width:640px}.object-status button,.object-status select{font:inherit;padding:7px 10px;border:1px solid var(--border);border-radius:6px;background:var(--panel);color:var(--accent);cursor:pointer}.object-status button:disabled{opacity:.5;cursor:default}.object-pages small{color:var(--muted)}@media(max-width:700px){.object-head,.object-pages{align-items:flex-start;flex-direction:column}}
</style>

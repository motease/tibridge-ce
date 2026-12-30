<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { resolvedTarget, sameTarget, targetMappings, type TargetMapping, type TargetMatch, type TargetNameReport } from '../sync/target-names';

const props = defineProps<{ objects: TargetMapping[]; report?: TargetNameReport; busy: boolean }>();
const emit = defineEmits<{
  preview: [objects: TargetMapping[]];
  save: [objects: TargetMapping[], proof: string];
  cancel: [];
}>();
interface Row extends TargetMapping {
  original: TargetMapping;
  match: TargetMatch;
  editing: boolean;
}
const rows = ref<Row[]>([]);
const displayRows = computed(() => [...rows.value].sort((a, b) => priority(a) - priority(b)));
const proof = ref('');
const confirmed = ref(false);
const changed = computed(() => rows.value.filter(row => !sameTarget(row, row.original)).length);
const canSave = computed(() => !!proof.value && !props.report?.unresolved && changed.value > 0 && !props.busy);
function invalidate() {
  confirmed.value = false;
  proof.value = '';
}
function priority(row: Row) {
  return !resolvedTarget(row.match) ? 0 : sameTarget(row.match, row.original) ? 2 : 1;
}
watch(() => props.report, report => {
  invalidate();
  if (!report) return;
  const originals = new Map(targetMappings(props.objects).map(o => [o.source, o]));
  rows.value = report.items.map(match => {
    const original = originals.get(match.source)!;
    const { target_schema, target_table } = resolvedTarget(match) ? match : original;
    return { source: match.source, target_schema, target_table, original, match, editing: false };
  });
  proof.value = report.proof || '';
}, { immediate: true });

function choose(row: Row, event: Event) {
  const candidate = row.match.candidates?.[Number((event.target as HTMLSelectElement).value)];
  if (!candidate) return;
  invalidate();
  row.target_schema = candidate.target_schema;
  row.target_table = candidate.target_table;
}
function preview() {
  invalidate();
  emit('preview', targetMappings(rows.value));
}
function save() {
  if (!canSave.value || !confirmed.value) return;
  // Keep the signed order, even though the UI lists changed rows first.
  emit('save', targetMappings(props.report!.items), proof.value);
  invalidate();
}
</script>

<template>
  <div class="target-names">
    <header>
      <strong>重新识别目标表</strong>
      <span v-if="report" role="status">共 {{ rows.length }} 张，变更 {{ changed }} 张，待处理 {{ report.unresolved }} 张。</span>
      <span v-else-if="busy" role="status">正在识别目标表…</span>
    </header>
    <template v-if="report">
      <small>仅调整 Schema 和表名的大小写。保存后保留原增量起点，需手动启动。</small>
      <div class="mapping-table" tabindex="0" role="region" aria-label="目标映射预览">
        <table>
          <thead><tr><th>源对象</th><th>原目标表</th><th>识别结果</th><th>操作</th></tr></thead>
          <tbody>
            <tr v-for="row in displayRows" :key="row.source">
              <th scope="row" translate="no">{{ row.source }}</th>
              <td translate="no">{{ row.original.target_schema }}.{{ row.original.target_table }}</td>
              <td :class="{ changed: !sameTarget(row, row.original) }">
                <span v-if="row.match.status === 'missing'" class="warning">未找到目标表，请检查映射和权限。</span>
                <select v-else-if="row.match.status === 'ambiguous'" :disabled="busy" :aria-label="`选择 ${row.source} 的目标表`"
                  :value="row.match.candidates?.findIndex(c => sameTarget(row, c)) ?? -1" @change="choose(row, $event)">
                  <option disabled :value="-1">存在多个匹配，请选择目标表</option>
                  <option v-for="(c, index) in row.match.candidates" :key="index" :value="index" translate="no">{{ c.target_schema }}.{{ c.target_table }}</option>
                </select>
                <div v-else-if="row.editing" class="inputs">
                  <input v-model.trim="row.target_schema" :aria-label="`修改 ${row.source} 的目标 Schema`" :disabled="busy" @input="invalidate" />
                  <input v-model.trim="row.target_table" :aria-label="`修改 ${row.source} 的目标表名`" :disabled="busy" @input="invalidate" />
                </div>
                <span v-else translate="no">{{ row.target_schema }}.{{ row.target_table }}</span>
              </td>
              <td><button v-if="resolvedTarget(row.match) && !row.editing" type="button" class="sync-link"
                :aria-label="`修改 ${row.source} 的目标映射`" :disabled="busy" @click="row.editing = true">修改</button></td>
            </tr>
          </tbody>
        </table>
      </div>
      <small v-if="report.items.some(item => item.status === 'missing')" class="warning">如需改用其他表，请核对数据基线后新建任务。</small>
      <label v-if="canSave"><input v-model="confirmed" type="checkbox" />我已核对目标映射和原增量起点的数据基线。</label>
      <small v-else-if="!proof && !busy && !report.unresolved">请重新预览后再确认保存。</small>
    </template>
    <footer>
      <button type="button" class="sync-button primary" :disabled="!canSave || !confirmed" @click="save">保存映射</button>
      <button type="button" class="sync-button" :disabled="busy" @click="preview">重新预览</button>
      <button type="button" class="sync-button" :disabled="busy" @click="emit('cancel')">取消</button>
    </footer>
  </div>
</template>
<style scoped>
.target-names{display:grid;gap:12px;padding:16px;margin:14px 0;color:var(--text);background:var(--panel-2);border:1px solid var(--line);border-radius:8px;font-size:14px}
header,footer,label,.inputs{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
header span,small{font-size:13px;color:var(--muted)}
.warning{color:var(--orange)}
.mapping-table{min-width:0;max-height:360px;overflow:auto;background:var(--panel);border:1px solid var(--line);border-radius:6px}
table{width:100%;table-layout:fixed;border-spacing:0;font-size:13px}
th,td{padding:8px;text-align:left;overflow-wrap:anywhere;border-bottom:1px solid var(--line)}
thead th{position:sticky;top:0;background:var(--panel-2);color:var(--muted)}
thead th:last-child{width:64px}
tbody th{font-weight:400}
.changed{color:var(--accent);font-weight:600}
input:not([type=checkbox]),select{min-width:0;width:100%;padding:6px;background:var(--panel);border:1px solid var(--line);color:var(--text);border-radius:5px}
label input[type=checkbox]{flex:0 0 16px;width:16px;height:16px;min-height:0;padding:0;margin:0;accent-color:var(--accent)}
@media(max-width:720px){table{min-width:620px}}
</style>

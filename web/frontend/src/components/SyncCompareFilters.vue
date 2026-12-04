<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { compareOperators, filterInputType, filterValueCount, normalizeCompareFilters, type CompareColumn, type CompareFilter, type CompareFilters } from '../sync/compare-filters';

const props = defineProps<{
  name: string;
  engine: string;
  objects: Array<{ source: string; kind: string }>;
  filters?: CompareFilters;
  loadColumns: (source: string) => Promise<CompareColumn[]>;
  save: (filters: CompareFilters) => Promise<void>;
}>();
const emit = defineEmits<{ close: [] }>();
const draft = ref<CompareFilters>(JSON.parse(JSON.stringify(props.filters || {})));
const dirty = computed(() => JSON.stringify(draft.value) !== JSON.stringify(props.filters || {}));
const source = ref(props.objects[0]?.source || '');
const columns = ref<CompareColumn[]>([]);
const loading = ref(false);
const saving = ref(false);
const error = ref('');
const columnError = ref('');
const rows = computed(() => draft.value[source.value] || []);
let request = 0;
watch(draft, () => { error.value = ''; }, { deep: true });
watch(source, async value => {
  const current = ++request;
  columns.value = []; loading.value = true; columnError.value = '';
  try { const result = await props.loadColumns(value); if (current === request) columns.value = result; }
  catch (e) { if (current === request) columnError.value = `字段列表读取失败，可手动填写源字段名：${e instanceof Error ? e.message : e}`; }
  finally { if (current === request) loading.value = false; }
}, { immediate: true });

function add() { (draft.value[source.value] ||= []).push({ column: '', op: 'eq', values: [''] }); }
function changeOperator(filter: CompareFilter) { filter.values = Array(filterValueCount(filter.op)).fill(''); }
function valueType(filter: CompareFilter) {
  return filterInputType(columns.value.find(column => column.name === filter.column)?.type, props.engine);
}
function displayValue(filter: CompareFilter, index: number) {
  const value = filter.values?.[index] || '';
  return valueType(filter) === 'datetime-local' ? value.replace(' ', 'T') : value;
}
function setValue(filter: CompareFilter, index: number, event: Event) {
  const value = (event.target as HTMLInputElement).value;
  (filter.values ||= [])[index] = valueType(filter) === 'datetime-local' ? value.replace('T', ' ') : value;
}
async function save() {
  saving.value = true; error.value = '';
  try { await props.save(normalizeCompareFilters(draft.value)); emit('close'); }
  catch (e) { error.value = e instanceof Error ? e.message : String(e); }
  finally { saving.value = false; }
}
</script>

<template>
  <Teleport to="body">
    <div class="compare-filter-backdrop" @click.self="!saving && emit('close')" @keydown.esc.stop="!saving && emit('close')">
      <section class="compare-filter-dialog" role="dialog" aria-modal="true" aria-labelledby="compare-filter-title">
        <header><h2 id="compare-filter-title">任务默认校验条件</h2><p>{{ name }}</p><p><strong>保存后会更新这条任务的默认条件，影响后续手动校验和定时校验。</strong> 保存设置不会立即发起校验。</p></header>
        <div class="compare-filter-body">
          <label>源表 / 源视图<select v-model="source" aria-label="过滤对象"><option v-for="object in objects" :key="object.source" :value="object.source">{{ object.source }}（{{ draft[object.source]?.length || 0 }} 条条件）</option></select></label>
          <p>同一对象的多个条件按“且”组合；无条件的对象校验全部数据。设置字段条件后使用这些条件替代原水位时间范围，不改变同步规则。</p>
          <small v-if="loading">正在读取字段…</small><p v-if="columnError" class="filter-warning">{{ columnError }}</p>
          <datalist id="compare-filter-columns"><option v-for="column in columns" :key="column.name" :value="column.name">{{ column.type }}</option></datalist>
          <div v-for="(filter, index) in rows" :key="index" class="compare-filter-row">
            <label>字段<input v-model="filter.column" list="compare-filter-columns" aria-label="过滤字段" placeholder="选择或输入源字段名" /></label>
            <label>条件<select v-model="filter.op" aria-label="过滤运算符" @change="changeOperator(filter)"><option v-for="[op, label] in compareOperators" :key="op" :value="op">{{ label }}</option></select></label>
            <label v-if="filter.op === 'in' || filter.op === 'not_in'">值（每行一个）<textarea :value="filter.values?.join('\n')" aria-label="过滤值列表" @input="filter.values = ($event.target as HTMLTextAreaElement).value.split('\n')" /></label>
            <div v-else class="compare-filter-values"><label v-for="valueIndex in filterValueCount(filter.op)" :key="valueIndex">{{ filter.op === 'between' ? valueIndex === 1 ? '开始 / 最小值' : '截止 / 最大值' : '值' }}<input :type="valueType(filter)" step="1" :value="displayValue(filter, valueIndex - 1)" :aria-label="`过滤值 ${valueIndex}`" @input="setValue(filter, valueIndex - 1, $event)" /></label></div>
            <button type="button" @click="rows.splice(index, 1)">删除</button>
          </div>
          <button type="button" @click="add">＋ 添加条件</button>
          <p v-if="error" class="filter-error" role="alert">{{ error }}</p>
        </div>
        <footer><button :disabled="saving" @click="emit('close')">取消</button><button :disabled="saving || !dirty" class="primary" @click="save">{{ saving ? '保存中…' : '保存默认条件' }}</button></footer>
      </section>
    </div>
  </Teleport>
</template>

<style scoped>
.compare-filter-backdrop{position:fixed;inset:0;z-index:200;background:#0009;display:flex;align-items:center;justify-content:center;padding:24px;color:var(--text)}
.compare-filter-dialog{width:min(960px,100%);max-height:90vh;overflow:auto;background:var(--panel);border:1px solid var(--line);border-radius:12px}
header,.compare-filter-body,footer{padding:20px}header{border-bottom:1px solid var(--line)}h2{margin:0 0 8px;font-size:20px}p,small{font-size:12px;color:var(--muted);line-height:1.7}label{display:grid;gap:6px;font-size:12px}
input,select,textarea,button{font:inherit;color:var(--text);background:var(--panel-3);border:1px solid var(--line);border-radius:5px;padding:8px;min-width:0}button{cursor:pointer}button:disabled{opacity:.5;cursor:wait}.compare-filter-row{display:grid;grid-template-columns:minmax(130px,1fr) 140px minmax(200px,2fr) auto;align-items:end;gap:10px;margin:16px 0}.compare-filter-values{display:flex;gap:8px}.compare-filter-values label{flex:1;min-width:0}textarea{min-height:64px}footer{display:flex;justify-content:flex-end;gap:10px;border-top:1px solid var(--line)}.primary{background:var(--accent);color:#fff}.filter-error{color:var(--red,#e66)}.filter-warning{color:var(--orange)}@media(max-width:650px){.compare-filter-row{grid-template-columns:1fr}.compare-filter-values{flex-wrap:wrap}}
</style>

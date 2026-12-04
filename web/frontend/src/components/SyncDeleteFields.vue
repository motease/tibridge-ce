<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { softDeleteUnavailable, type EditableCatalogObject } from '../sync/object-editor';

const props = defineProps<{ object: EditableCatalogObject; engine?: string }>();
const unavailable = computed(() => softDeleteUnavailable(props.object, props.engine || ''));
</script>

<template>
  <div class="sync-delete-fields">
    <label>删除处理方式
      <select v-model="object.softDelete" aria-label="删除处理方式">
        <option :value="false">物理删除</option>
        <option :value="true" :disabled="!!unavailable">软删除</option>
      </select>
    </label>
    <label v-if="object.softDelete">操作标记列
      <input v-model="object.exchangeTypeColumn" aria-label="操作标记列" placeholder="exchange_type" />
    </label>
    <p v-if="unavailable">{{ unavailable }}</p>
    <p v-else-if="object.softDelete">源记录删除后保留目标记录，将标记列设为 DELETE。自动建表会一并创建标记列；使用已有表或自定义建表 SQL 时须包含该列（建议 VARCHAR(16)）。标记列不能作为唯一键或映射源字段。</p>
  </div>
</template>

<style scoped>
.sync-delete-fields { display: flex; flex-wrap: wrap; align-items: start; gap: 10px 16px; margin: 12px 0; }
label { display: flex; flex-direction: column; gap: 6px; font-size: 13px; }
select, input { box-sizing: border-box; min-width: 180px; padding: 8px 10px; border: 1px solid var(--line); border-radius: 6px; background: var(--panel); color: var(--text); font: inherit; }
p { flex-basis: 100%; margin: 0; color: var(--muted); font-size: 12px; line-height: 1.6; }
</style>

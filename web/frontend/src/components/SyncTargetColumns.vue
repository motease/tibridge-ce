<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { targetColumnsUnavailable, type EditableCatalogObject } from '../sync/object-editor';

const props = defineProps<{ object: EditableCatalogObject; engine?: string }>();
const unavailable = computed(() => targetColumnsUnavailable(props.object, props.engine || ''));
</script>

<template>
  <div class="sync-target-columns">
    <label>下游维护字段（可选）
      <input v-model="object.ignoredTargetColumnsText" :disabled="!!unavailable" aria-label="下游维护字段" placeholder="data_upload_ts, remark" />
    </label>
    <p v-if="unavailable">{{ unavailable }}</p>
    <p v-else>填写目标列名，多个字段用逗号分隔。同步和数据比对忽略这些字段，同主键更新保留原值；目标表没有该列时跳过，不会自动建列。新增行依赖目标列的默认值或允许为空。不能填写唯一键、操作标记列或仍由源端同步的字段。</p>
    <p v-if="engine === 'tidb' && object.ignoredTargetColumnsText?.trim()">TiDB 源的增量同步需要源端 TiCDC 服务支持下游维护字段。启动预检会检查该能力。</p>
  </div>
</template>

<style scoped>
.sync-target-columns { margin: 12px 0; }
label { display: flex; flex-direction: column; gap: 6px; font-size: 13px; }
input { box-sizing: border-box; width: 100%; max-width: 600px; padding: 8px 10px; border: 1px solid var(--line); border-radius: 6px; background: var(--panel); color: var(--text); font: inherit; }
p { margin: 6px 0 0; color: var(--muted); font-size: 12px; line-height: 1.6; }
</style>

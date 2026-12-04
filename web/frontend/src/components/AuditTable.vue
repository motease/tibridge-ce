<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { Archive, Download, RotateCcw, Search, ShieldCheck } from '@lucide/vue';
import { reactive } from 'vue';
import type { AuditBackupPolicy, AuditEntry, AuditIntegrity, AuditQuery, AuditRetention } from '../types';
import { formatSystemTime } from '../utils/time';

defineProps<{
  entries: AuditEntry[];
  integrity: AuditIntegrity;
  retention: AuditRetention;
  backup: AuditBackupPolicy;
  canExport: boolean;
  busyFormat: string;
}>();

const emit = defineEmits<{
  export: [format: 'csv' | 'json'];
  search: [query: AuditQuery];
}>();

const filters = reactive<AuditQuery>({
  actor: '',
  action: '',
  target: '',
  result: '',
  severity: '',
  plane: '',
  sourceIp: '',
  from: '',
  to: '',
});

function submitSearch() {
  emit('search', { ...filters });
}

function resetSearch() {
  filters.actor = '';
  filters.action = '';
  filters.target = '';
  filters.result = '';
  filters.severity = '';
  filters.plane = '';
  filters.sourceIp = '';
  filters.from = '';
  filters.to = '';
  emit('search', {});
}

function shortHash(hash: string) {
  if (!hash) return '-';
  return hash.replace(/^sha256:/, '').slice(0, 12);
}
</script>

<template>
  <section class="panel table-panel audit-panel">
    <header class="panel__header">
      <div>
        <h2>审计日志</h2>
        <p>最近变更与安全事件</p>
      </div>
      <div class="panel-actions">
        <button
          class="text-button"
          type="button"
          :disabled="!canExport || busyFormat === 'csv'"
          :title="canExport ? '导出 CSV' : '当前账号无审计导出权限'"
          @click="$emit('export', 'csv')"
        >
          <Download :size="14" />
          <span>CSV</span>
        </button>
        <button
          class="text-button"
          type="button"
          :disabled="!canExport || busyFormat === 'json'"
          :title="canExport ? '导出 JSON' : '当前账号无审计导出权限'"
          @click="$emit('export', 'json')"
        >
          <Download :size="14" />
          <span>JSON</span>
        </button>
      </div>
    </header>

    <div class="audit-retention">
      <article>
        <ShieldCheck :size="15" />
        <span>留存</span>
        <strong>{{ retention.retentionDays }} 天</strong>
        <small>热数据 {{ retention.hotDays }} 天</small>
      </article>
      <article>
        <ShieldCheck :size="15" />
        <span>完整性</span>
        <strong>{{ retention.integrityMode }}</strong>
        <small>{{ retention.status }}</small>
      </article>
      <article>
        <ShieldCheck :size="15" />
        <span>链校验</span>
        <strong :class="`status-${integrity.status}`">{{ integrity.status }}</strong>
        <small>{{ shortHash(integrity.headHash) }} · {{ integrity.verifiedEntries }} 条</small>
      </article>
      <article>
        <ShieldCheck :size="15" />
        <span>容量阈值</span>
        <strong>{{ retention.capacityThreshold }}%</strong>
        <small>{{ formatSystemTime(retention.lastArchiveAt) }}</small>
      </article>
      <article>
        <Archive :size="15" />
        <span>备份</span>
        <strong>{{ backup.status }}</strong>
        <small>RPO {{ backup.rpoHours }}h · {{ backup.schedule }}</small>
      </article>
      <article>
        <Archive :size="15" />
        <span>恢复演练</span>
        <strong>{{ backup.enabled ? 'enabled' : 'disabled' }}</strong>
        <small>{{ formatSystemTime(backup.lastRestoreTestAt) }}</small>
      </article>
    </div>

    <form class="audit-filter" @submit.prevent="submitSearch">
      <input v-model="filters.actor" placeholder="操作者" />
      <input v-model="filters.action" placeholder="动作" />
      <input v-model="filters.target" placeholder="对象" />
      <select v-model="filters.severity" aria-label="级别">
        <option value="">全部级别</option>
        <option value="high">high</option>
        <option value="medium">medium</option>
        <option value="info">info</option>
      </select>
      <select v-model="filters.plane" aria-label="平面">
        <option value="">全部平面</option>
        <option value="管理面">管理面</option>
        <option value="控制面">控制面</option>
        <option value="审计面">审计面</option>
      </select>
      <input v-model="filters.sourceIp" placeholder="来源 IP" />
      <input v-model="filters.from" type="datetime-local" aria-label="开始时间" />
      <input v-model="filters.to" type="datetime-local" aria-label="结束时间" />
      <button class="primary-button" type="submit" title="查询审计日志">
        <Search :size="14" />
        <span>查询</span>
      </button>
      <button class="text-button" type="button" title="重置查询" @click="resetSearch">
        <RotateCcw :size="14" />
        <span>重置</span>
      </button>
    </form>

    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>时间</th>
            <th>操作者</th>
            <th>平面</th>
            <th>动作</th>
            <th>对象</th>
            <th>结果</th>
            <th>来源</th>
            <th>哈希</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="entry in entries" :key="entry.id">
            <td>{{ formatSystemTime(entry.at) }}</td>
            <td>{{ entry.actor }}</td>
            <td>{{ entry.plane }}</td>
            <td>
              <strong :class="`severity-${entry.severity}`">{{ entry.action }}</strong>
            </td>
            <td>{{ entry.target }}</td>
            <td>{{ entry.result }}</td>
            <td>{{ entry.sourceIp }}</td>
            <td><code>{{ shortHash(entry.hash) }}</code></td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>
</template>

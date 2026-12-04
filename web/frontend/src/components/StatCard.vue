<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { Activity, AlertTriangle, CheckCircle2, Gauge, ShieldAlert } from '@lucide/vue';
import type { Metric } from '../types';

defineProps<{ metric: Metric }>();

const icons = {
  good: Activity,
  warn: AlertTriangle,
  risk: ShieldAlert,
  info: Gauge,
};
</script>

<template>
  <article class="stat-card" :class="`tone-${metric.tone}`">
    <div class="stat-card__label">
      <component :is="icons[metric.tone] ?? CheckCircle2" :size="15" />
      <span>{{ metric.label }}</span>
    </div>
    <strong>{{ metric.value }}</strong>
    <small>{{ metric.delta }}</small>
  </article>
</template>


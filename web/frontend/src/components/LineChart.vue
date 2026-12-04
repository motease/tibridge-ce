<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import type { SeriesPoint } from '../types';

const props = defineProps<{
  points: SeriesPoint[];
  color?: string;
}>();

const viewBox = '0 0 640 220';
const path = computed(() => {
  if (!props.points.length) return '';
  const max = Math.max(...props.points.map((point) => point.value), 1);
  const step = 640 / Math.max(props.points.length - 1, 1);
  return props.points
    .map((point, index) => {
      const x = index * step;
      const y = 190 - (point.value / max) * 150;
      return `${index === 0 ? 'M' : 'L'} ${x.toFixed(1)} ${y.toFixed(1)}`;
    })
    .join(' ');
});
</script>

<template>
  <div class="line-chart" aria-label="实时流量趋势">
    <svg :viewBox="viewBox" role="img">
      <defs>
        <linearGradient id="trafficGlow" x1="0" x2="0" y1="0" y2="1">
          <stop offset="0%" stop-color="#4da3ff" stop-opacity="0.34" />
          <stop offset="100%" stop-color="#22c7d8" stop-opacity="0" />
        </linearGradient>
      </defs>
      <g class="chart-grid">
        <line v-for="line in 5" :key="line" x1="0" x2="640" :y1="line * 38" :y2="line * 38" />
      </g>
      <path :d="`${path} L 640 220 L 0 220 Z`" fill="url(#trafficGlow)" />
      <path :d="path" :stroke="color ?? '#4da3ff'" fill="none" stroke-width="4" stroke-linecap="round" stroke-linejoin="round" />
      <circle
        v-for="(point, index) in points"
        :key="point.label"
        :cx="index * (640 / Math.max(points.length - 1, 1))"
        :cy="190 - (point.value / Math.max(...points.map((item) => item.value), 1)) * 150"
        r="4"
        fill="#22c7d8"
      />
    </svg>
    <div class="chart-labels">
      <span v-for="point in points" :key="point.label">{{ point.label }}</span>
    </div>
  </div>
</template>

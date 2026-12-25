<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { LineChart } from 'echarts/charts';
import { DataZoomComponent, GridComponent, LegendComponent, MarkAreaComponent, TooltipComponent } from 'echarts/components';
import { init, use } from 'echarts/core';
import { CanvasRenderer } from 'echarts/renderers';
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { locale, t } from '../i18n';

export interface MetricChartSeries {
  name: string;
  color: string;
  data: Array<number | null>;
  axis?: 0 | 1;
  dashed?: boolean;
}

const props = defineProps<{
  title: string;
  timestamps: string[];
  series: MetricChartSeries[];
  unit?: string;
  secondaryUnit?: string;
  windowFrom?: string;
  windowTo?: string;
  inactiveRegions?: Array<{ from: number; to: number; label: string }>;
}>();

use([LineChart, DataZoomComponent, GridComponent, LegendComponent, MarkAreaComponent, TooltipComponent, CanvasRenderer]);

const chartRoot = ref<HTMLDivElement | null>(null);
let chart: ReturnType<typeof init> | null = null;
let observer: ResizeObserver | null = null;
const hasUsableData = computed(() => props.series.some(item => item.data.some(value => typeof value === 'number' && Number.isFinite(value))));

function renderChart() {
  if (!chartRoot.value) return;
  if (!chart) chart = init(chartRoot.value, undefined, { renderer: 'canvas' });
  const windowStart = props.windowFrom ? Date.parse(props.windowFrom) : undefined;
  const windowEnd = props.windowTo ? Date.parse(props.windowTo) : undefined;
  const windowMilliseconds = windowStart !== undefined && windowEnd !== undefined ? windowEnd - windowStart : 0;
  const minimumTickInterval = windowMilliseconds > 24 * 60 * 60 * 1000
    ? 24 * 60 * 60 * 1000
    : windowMilliseconds > 6 * 60 * 60 * 1000
      ? 6 * 60 * 60 * 1000
      : windowMilliseconds > 60 * 60 * 1000
        ? 60 * 60 * 1000
        : 15 * 60 * 1000;
  const axes = [{ type: 'value', name: t(props.unit || ''), splitNumber: 4, scale: true }];
  if (props.series.some(item => item.axis === 1)) {
    axes.push({ type: 'value', name: t(props.secondaryUnit || ''), splitNumber: 4, scale: true });
  }
  chart.setOption({
    animationDuration: 260,
    color: props.series.map(item => item.color),
    grid: { left: 52, right: axes.length > 1 ? 52 : 22, top: 48, bottom: props.timestamps.length > 48 ? 54 : 32 },
    legend: { top: 4, left: 0, itemWidth: 14, itemHeight: 7, textStyle: { color: '#607086', fontSize: 11 } },
    tooltip: {
      trigger: 'axis',
      confine: true,
      formatter: (params: unknown) => {
        const items = Array.isArray(params) ? params : [];
        const rawTime = items[0]?.axisValue || '';
        const date = new Date(rawTime);
        const title = Number.isNaN(date.getTime()) ? rawTime : new Intl.DateTimeFormat('zh-CN', {
          year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
        }).format(date);
        return [title, ...items.map(item => {
          const rawValue = Array.isArray(item.value) ? item.value[1] : item.value;
          const value = typeof rawValue === 'number' && Number.isFinite(rawValue)
            ? rawValue.toLocaleString('zh-CN', { maximumFractionDigits: 2 })
            : '—';
          return `${item.marker || ''}${item.seriesName}   <b>${value}</b>`;
        })].join('<br/>');
      },
    },
    xAxis: {
      type: 'time',
      min: windowStart,
      max: windowEnd,
      splitNumber: 4,
      minInterval: minimumTickInterval,
      axisLabel: {
        color: '#7a899b',
        fontSize: 10,
        margin: 10,
        hideOverlap: true,
        showMinLabel: true,
        showMaxLabel: true,
        formatter: (value: string | number) => {
          const date = new Date(value);
          if (Number.isNaN(date.getTime())) return value;
          const options: Intl.DateTimeFormatOptions = windowMilliseconds > 24 * 60 * 60 * 1000
            ? { month: '2-digit', day: '2-digit' }
            : windowMilliseconds > 6 * 60 * 60 * 1000
              ? { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false }
              : { hour: '2-digit', minute: '2-digit', hour12: false };
          return new Intl.DateTimeFormat('zh-CN', options).format(date);
        },
      },
      axisLine: { lineStyle: { color: '#d8e1ea' } },
      axisTick: { show: false },
    },
    yAxis: axes.map((axis, index) => ({
      ...axis,
      position: index === 1 ? 'right' : 'left',
      axisLabel: { color: '#7a899b', fontSize: 10 },
      splitLine: { lineStyle: { color: '#edf1f5' } },
    })),
    dataZoom: props.timestamps.length > 48 ? [{ type: 'inside', start: 0, end: 100 }, { type: 'slider', start: 0, end: 100, height: 15, bottom: 6, borderColor: 'transparent', fillerColor: 'rgba(19,139,155,.16)' }] : [],
    series: props.series.map((item, seriesIndex) => ({
      name: t(item.name),
      type: 'line',
      yAxisIndex: item.axis || 0,
      data: item.data.map((value, index) => [Date.parse(props.timestamps[index]), value]),
      connectNulls: false,
      showSymbol: props.timestamps.length < 25,
      symbolSize: 5,
      smooth: 0.18,
      lineStyle: { width: 2, type: item.dashed ? 'dashed' : 'solid' },
      markArea: seriesIndex === 0 && props.inactiveRegions?.length ? {
        silent: true,
        itemStyle: { color: 'rgba(135,148,164,.10)' },
        label: { color: '#6d7886', fontSize: 10, position: 'insideTop' },
        data: props.inactiveRegions.map(region => [{ name: t(region.label), xAxis: region.from }, { xAxis: region.to }]),
      } : undefined,
      emphasis: { focus: 'series' },
    })),
  }, { notMerge: true });
}

// the canvas is outside the DOM translator's reach, so labels go through t()
watch(() => [props.timestamps, props.series, props.windowFrom, props.windowTo, props.inactiveRegions, locale.value], () => nextTick(renderChart), { deep: true });

onMounted(() => {
  renderChart();
  observer = new ResizeObserver(() => chart?.resize());
  if (chartRoot.value) observer.observe(chartRoot.value);
});

onBeforeUnmount(() => {
  observer?.disconnect();
  chart?.dispose();
});
</script>

<template>
  <article class="metric-history-chart">
    <h3>{{ title }}</h3>
    <div ref="chartRoot" class="metric-history-chart__canvas" :class="{ 'is-empty': !hasUsableData }"></div>
    <div v-if="!hasUsableData" class="metric-history-chart__empty">当前区间暂无有效指标</div>
  </article>
</template>

<style scoped>
.metric-history-chart{position:relative;min-width:0;padding:14px 14px 8px;border:1px solid var(--line);border-radius:8px;background:var(--panel-2)}
.metric-history-chart h3{margin:0 0 4px;font-size:13px;color:var(--text)}
.metric-history-chart__canvas{width:100%;height:260px}
.metric-history-chart__canvas.is-empty{opacity:.35}
.metric-history-chart__empty{position:absolute;inset:50% 14px auto;transform:translateY(-50%);text-align:center;color:var(--muted);font-size:12px}
</style>

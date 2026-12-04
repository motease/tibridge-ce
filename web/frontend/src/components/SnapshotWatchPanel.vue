<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed } from 'vue';
import { durationText, firstRowBlockSeconds, firstRowBlockers, hybridCounts, snapshotObjectProgress, snapshotPrepareLines, snapshotResumeLines, snapshotSourceName, snapshotStallSeconds, snapshotWatchAlerts, snapshotWatchHeadline, snapshotWatchStalled, type SnapshotObjectTiming, type SnapshotWatch } from '../sync/snapshot-watch';
const props = defineProps<{ watches?: Record<string, SnapshotWatch>; taskState?: string }>();
const kindName = (kind: string) => kind === 'view' ? '视图同步' : '表同步';
const entries = computed(() => Object.entries(props.watches || {}).filter(([, watch]) => watch && (watch.state || watch.hybrid || watch.serial_resume || watch.whole_reads?.length || watch.slowest_copied?.length)));
const live = computed(() => ['running', 'starting'].includes(props.taskState || ''));
const blocked = (watch: SnapshotWatch) => live.value && (watch.state === 'blocking' || snapshotWatchAlerts(watch).length > 0);
const rowBlocked = (watch: SnapshotWatch, item: SnapshotObjectTiming) => item.no_row_yet ? firstRowBlockers(watch).includes(item) : snapshotWatchStalled(watch);
</script>
<template>
  <section v-if="entries.length" class="snapshot-watch" aria-label="全量对象进度">
    <article v-for="[kind, watch] in entries" :key="kind" :class="{ blocked: blocked(watch) }">
      <header>
        <strong>{{ kindName(kind) }} · {{ snapshotSourceName(watch.source) }}</strong>
        <small v-if="watch.objects && watch.state !== 'preparing'">已完成 {{ watch.copied }} / {{ watch.objects }} 个对象<template v-if="watch.state !== 'done'"> · 复制中 {{ watch.copying?.length || 0 }} · 排队 {{ watch.waiting }}</template><template v-if="watch.workers"> · 并发 {{ watch.workers }}</template></small>
      </header>
      <ul v-if="live && snapshotPrepareLines(watch).length" class="stage" aria-label="全量准备">
        <li v-for="text in snapshotPrepareLines(watch)" :key="text">{{ text }}</li>
      </ul>
      <ul v-if="snapshotResumeLines(watch).length" class="stage" aria-label="断点续传">
        <li v-for="text in snapshotResumeLines(watch)" :key="text">{{ text }}</li>
      </ul>
      <p v-if="live && snapshotObjectProgress(watch)" class="muted">{{ snapshotObjectProgress(watch) }}</p>
      <p v-if="watch.serial_resume" role="alert" class="warn">断点为旧的串行全量模式：本次会继续逐个对象复制，并行全量（全量并发度）需要重新全量后才生效。</p>
      <template v-if="live"><p v-for="text in snapshotWatchAlerts(watch)" :key="text" role="alert" class="headline">{{ text }}</p><p v-if="!snapshotWatchAlerts(watch).length && snapshotWatchHeadline(watch)" class="headline">{{ snapshotWatchHeadline(watch) }}</p></template>
      <p v-else-if="!live && watch.state === 'done'" class="headline">{{ snapshotWatchHeadline(watch) }}</p>
      <table v-if="watch.state !== 'done' && watch.copying?.length">
        <thead><tr><th>正在复制的对象</th><th>已复制行数</th><th>已用时</th></tr></thead>
        <tbody><tr v-for="item in watch.copying" :key="item.name" :class="{ stall: rowBlocked(watch, item) }"><td><b>{{ item.name }}</b></td><td><span v-if="item.no_row_yet" :class="{ muted: !rowBlocked(watch, item) }">等待首行</span><template v-else>{{ item.rows.toLocaleString() }}</template></td><td>{{ durationText(item.seconds) }}</td></tr></tbody>
      </table>
      <small v-if="watch.state !== 'done' && watch.copying?.length && (watch.unchanged_seconds || 0) > 0 && !snapshotWatchStalled(watch)" class="muted">已 {{ durationText(watch.unchanged_seconds) }} 无行数变化；超过 {{ durationText(snapshotStallSeconds) }} 标为堵点。“等待首行”的对象仍在切片规划、取水位或源库排序计算，不计入行数推进；全量只剩它们时，等待超过 {{ durationText(firstRowBlockSeconds) }} 标为堵点。</small>
      <div v-if="watch.hybrid" class="hybrid">
        <template v-if="watch.hybrid.finished">混合全量完成：全部 {{ watch.hybrid.objects }} 个对象已转实时增量<template v-if="watch.hybrid.seconds"> · 用时 {{ durationText(watch.hybrid.seconds) }}</template><template v-if="watch.hybrid.spilled_changes"> · 期间暂存变更 {{ watch.hybrid.spilled_changes.toLocaleString() }} 条</template></template>
        <template v-else>混合全量：全量中 {{ hybridCounts(watch.hybrid).snapshot }} · 追增量中 {{ hybridCounts(watch.hybrid).catchingUp }} · 实时同步 {{ hybridCounts(watch.hybrid).streaming }}（共 {{ watch.hybrid.objects }} 个对象<template v-if="watch.hybrid.resumed">，断点续传</template>）</template>
        <small v-if="!watch.hybrid.finished && watch.hybrid.catching_up?.length">追增量中：{{ watch.hybrid.catching_up.join('、') }}</small>
        <details v-if="watch.hybrid.streaming?.length"><summary>本次已转实时同步的对象（{{ watch.hybrid.streaming.length }}）</summary><p>{{ watch.hybrid.streaming.join('、') }}</p></details>
      </div>
      <div v-if="watch.whole_reads?.length" class="note">切片规划超过 2 分钟，改为整读：{{ watch.whole_reads.join('、') }}</div>
      <details v-if="watch.slowest_copied?.length || watch.slow_plans?.length || watch.slow_watermarks?.length || watch.preparations?.length">
        <summary>耗时明细</summary>
        <ul>
          <li v-for="item in watch.slowest_copied" :key="'c' + item.name">复制 {{ item.name }}：{{ item.rows.toLocaleString() }} 行，{{ durationText(item.seconds) }}</li>
          <li v-for="item in watch.slow_plans" :key="'p' + item.name">切片规划 {{ item.name }}：{{ durationText(item.seconds) }}</li>
          <li v-for="item in watch.slow_watermarks" :key="'w' + item.name">取水位 {{ item.name }}：{{ durationText(item.seconds) }}</li>
          <li v-for="item in watch.preparations" :key="'s' + item.step">准备 {{ item.step }}：{{ item.objects }} 个对象，并发 {{ item.concurrency }}，{{ durationText(item.seconds) }}<template v-if="item.slowest_object">，最慢 {{ item.slowest_object }}（{{ durationText(item.slowest_seconds) }}）</template></li>
        </ul>
      </details>
    </article>
  </section>
</template>
<style scoped>
.snapshot-watch{display:grid;gap:12px;margin:16px 0;font-size:13px}.snapshot-watch article{padding:16px;border:1px solid var(--border);border-radius:8px;background:var(--panel)}.snapshot-watch article.blocked{border-color:var(--orange)}.snapshot-watch header{display:flex;justify-content:space-between;align-items:baseline;gap:12px;flex-wrap:wrap}.snapshot-watch header small,.muted{color:var(--muted)}.snapshot-watch p{margin:8px 0}.blocked .headline,.warn{color:var(--orange);font-weight:600}.snapshot-watch table{width:100%;border-collapse:collapse;margin:8px 0}.snapshot-watch th,.snapshot-watch td{text-align:left;padding:8px;border-bottom:1px solid var(--border)}.snapshot-watch td b{overflow-wrap:anywhere}tr.stall td{color:var(--orange)}.note{margin:8px 0;color:var(--muted)}.hybrid{margin:8px 0;padding:8px 10px;border-left:3px solid var(--border)}.hybrid small{display:block;margin-top:4px;color:var(--muted);overflow-wrap:anywhere}.hybrid p{margin:4px 0;color:var(--muted);overflow-wrap:anywhere}.snapshot-watch details{margin-top:8px}.stage{margin:8px 0;padding:8px 10px 8px 26px;border-left:3px solid var(--border)}.stage li{margin:2px 0}.snapshot-watch ul{margin:6px 0;padding-left:18px;color:var(--muted)}
</style>

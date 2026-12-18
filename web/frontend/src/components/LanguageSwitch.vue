<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { Languages } from '@lucide/vue';
import { locale, localeOptions, setLocale } from '../i18n';
</script>

<template>
  <!-- translate="no": each option names itself in its own language -->
  <div class="language-switch" role="group" aria-label="Language / 语言" translate="no">
    <Languages :size="14" aria-hidden="true" />
    <button
      v-for="option in localeOptions"
      :key="option.id"
      type="button"
      :class="{ active: locale === option.id }"
      :aria-pressed="locale === option.id"
      :lang="option.id"
      :title="option.label"
      @click="setLocale(option.id)"
    >
      {{ option.short }}
    </button>
  </div>
</template>

<style scoped>
.language-switch{display:inline-flex;align-items:center;gap:2px;height:34px;padding:0 3px 0 8px;border:1px solid var(--line);border-radius:5px;background:var(--panel-2);color:var(--muted)}
.language-switch svg{margin-right:3px}
.language-switch button{min-width:30px;height:26px;padding:0 6px;border:0;border-radius:4px;background:transparent;color:var(--muted);font-size:12px;font-weight:600;cursor:pointer}
.language-switch button:hover{color:var(--text)}
.language-switch button.active{background:var(--accent);color:#fff}
.language-switch button:focus-visible{outline:2px solid var(--accent);outline-offset:1px}
</style>

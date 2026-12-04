<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { GitBranch, ShieldCheck, UserCog } from '@lucide/vue';
import type { GovernanceSummary } from '../types';

defineProps<{
  governance: GovernanceSummary;
}>();
</script>

<template>
  <section class="panel governance-panel">
    <header class="panel__header">
      <div>
        <h2>三权分离</h2>
        <p>系统管理权、安全管理权、审计监督权</p>
      </div>
      <ShieldCheck :size="18" />
    </header>

    <div class="governance-planes">
      <article v-for="plane in governance.planes" :key="plane.id" :class="`plane-${plane.id}`">
        <div class="plane-head">
          <div class="plane-icon">
            <UserCog :size="18" />
          </div>
          <div>
            <strong>{{ plane.name }}</strong>
            <span>{{ plane.ownerRole }} · {{ plane.kind }}</span>
          </div>
        </div>
        <p>{{ plane.description }}</p>
        <small>{{ plane.boundary }}</small>
        <div class="plane-controls">
          <span v-for="control in plane.controls" :key="control">{{ control }}</span>
        </div>
      </article>
    </div>

    <div class="boundary-list">
      <article v-for="boundary in governance.boundaries" :key="boundary.id">
        <GitBranch :size="15" />
        <div>
          <strong>{{ boundary.rule }}</strong>
          <span>{{ boundary.from }} → {{ boundary.to }}</span>
          <small>{{ boundary.enforcement }}</small>
        </div>
        <em>{{ boundary.status }}</em>
      </article>
    </div>

    <div class="approval-strip">
      <article v-for="approval in governance.pendingApprovals" :key="approval.id">
        <span>{{ approval.status }}</span>
        <strong>{{ approval.change }}</strong>
        <small>{{ approval.requester }} → {{ approval.requiredRole }} · {{ approval.desiredStatus }} · {{ approval.age }}</small>
      </article>
    </div>

  </section>
</template>

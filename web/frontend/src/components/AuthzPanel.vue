<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import { computed, ref, watch } from 'vue';
import { FileClock, KeyRound, LockKeyhole, Power, PowerOff, ShieldCheck, ShieldOff, UserPlus, UsersRound } from '@lucide/vue';
import type { AuthPolicy, ChangePasswordRequest, MFASetupResponse, Role, StorageInfo, User, UserCreateRequest, UserUpdateRequest } from '../types';
import { formatSystemTime } from '../utils/time';

const props = defineProps<{
  user: User;
  users: User[];
  roles: Role[];
  policy: AuthPolicy;
  storage: StorageInfo;
  canManage: boolean;
  busyUser: string;
  mfaSetup: MFASetupResponse | null;
}>();

const emit = defineEmits<{
  toggleUser: [id: string];
  createUser: [payload: UserCreateRequest];
  updateUser: [id: string, payload: UserUpdateRequest];
  resetPassword: [id: string, password: string];
  lockUser: [id: string];
  unlockUser: [id: string];
  changePassword: [payload: ChangePasswordRequest];
  setupMfa: [];
  enableMfa: [code: string];
  disableMfa: [code: string];
}>();

const createForm = ref({
  username: '',
  displayName: '',
  email: '',
  password: 'Security2026',
  roleId: 'security-auditor',
});
const selectedUserId = ref('');
const editForm = ref({
  displayName: '',
  email: '',
  roleId: '',
});
const resetPasswordValue = ref('Reset2026A');
const passwordForm = ref({
  currentPassword: '',
  newPassword: 'Better2026A',
});
const mfaCode = ref('');

const selectedUser = computed(() => props.users.find((item) => item.id === selectedUserId.value));
const selectedPasswordState = computed(() => {
  const account = selectedUser.value;
  if (!account) return [];
  return [
    { label: '口令状态', value: account.mustChangePassword ? '需修改' : '正常' },
    { label: 'MFA', value: account.mfaEnabled ? '已启用' : '未启用' },
    { label: '变更时间', value: formatSystemTime(account.passwordChangedAt, '-') },
    { label: '失败次数', value: `${account.failedLogins}` },
  ];
});

const mfaBusy = computed(() => props.busyUser === `mfa:${props.user.id}`);

watch(
  () => props.users,
  (users) => {
    if (!selectedUserId.value && users.length > 0) {
      selectUser(users[0]);
    }
  },
  { immediate: true },
);

watch(selectedUser, (account) => {
  if (account) {
    editForm.value.displayName = account.displayName;
    editForm.value.email = account.email;
    editForm.value.roleId = account.roles[0]?.id ?? '';
  }
});

function hasPermission(permission: string) {
  return props.user.permissions.includes('*') || props.user.permissions.includes(permission);
}

const catalogStats = computed(() => {
  const counts = new Map<string, number>();
  for (const item of props.policy.permissionCatalog) {
    const layer = item.layer || item.permission.split(':')[0] || 'other';
    counts.set(layer, (counts.get(layer) ?? 0) + 1);
  }
  const labels: Record<string, string> = {
    page: '页面',
    action: '动作',
    data: '数据',
    config: '配置',
    scope: '范围',
    other: '其他',
  };
  const order = ['page', 'action', 'data', 'config', 'scope', 'other'];
  return order
    .filter((layer) => counts.has(layer))
    .map((layer) => ({ layer, label: labels[layer] ?? layer, count: counts.get(layer) ?? 0 }));
});

const highRiskPermissionCount = computed(
  () => props.policy.permissionCatalog.filter((item) => item.risk === 'high').length,
);

const approvalPermissionCount = computed(
  () => props.policy.permissionCatalog.filter((item) => item.approvalRequired).length,
);

function isLocked(account: User) {
  return account.lockedUntil ? Date.parse(account.lockedUntil) > Date.now() : false;
}

function accountState(account: User) {
  if (isLocked(account)) return 'locked';
  return account.status;
}

function accountStateLabel(account: User) {
  if (isLocked(account)) return 'locked';
  return account.status;
}

function formatDate(value?: string) {
  return formatSystemTime(value, '从未登录');
}

function selectUser(account: User) {
  selectedUserId.value = account.id;
  editForm.value.displayName = account.displayName;
  editForm.value.email = account.email;
  editForm.value.roleId = account.roles[0]?.id ?? '';
}

function submitCreate() {
  emit('createUser', {
    username: createForm.value.username,
    displayName: createForm.value.displayName,
    email: createForm.value.email,
    password: createForm.value.password,
    roleIds: [createForm.value.roleId],
  });
  createForm.value = {
    username: '',
    displayName: '',
    email: '',
    password: 'Security2026',
    roleId: 'security-auditor',
  };
}

function submitUpdate() {
  if (!selectedUser.value) return;
  emit('updateUser', selectedUser.value.id, {
    displayName: editForm.value.displayName,
    email: editForm.value.email,
    roleIds: [editForm.value.roleId],
  });
}

function submitResetPassword() {
  if (!selectedUser.value) return;
  emit('resetPassword', selectedUser.value.id, resetPasswordValue.value);
}

function submitChangePassword() {
  emit('changePassword', {
    currentPassword: passwordForm.value.currentPassword,
    newPassword: passwordForm.value.newPassword,
  });
  passwordForm.value.currentPassword = '';
}

function submitEnableMFA() {
  emit('enableMfa', mfaCode.value);
  mfaCode.value = '';
}

function submitDisableMFA() {
  emit('disableMfa', mfaCode.value);
  mfaCode.value = '';
}
</script>

<template>
  <section class="panel authz-panel">
    <header class="panel__header">
      <div>
        <h2>用户认证与权限</h2>
        <p>登录态、角色、页面访问与功能权限</p>
      </div>
      <LockKeyhole :size="18" />
    </header>

    <div class="authz-layout">
      <article class="identity-card">
        <div class="identity-avatar">
          <ShieldCheck :size="20" />
        </div>
        <div>
          <strong>{{ user.displayName }}</strong>
          <span>{{ user.username }} · {{ user.email }}</span>
        </div>
      </article>

      <div class="account-list">
        <div class="authz-title">
          <UsersRound :size="15" />
          <span>账号目录</span>
        </div>
        <article v-for="account in users" :key="account.id">
          <div>
            <strong>{{ account.displayName }}</strong>
            <small>{{ account.username }} · {{ account.email }}</small>
            <div class="account-flags">
              <span v-if="account.mustChangePassword">默认口令</span>
              <span v-if="account.mfaEnabled">MFA</span>
              <span v-if="account.failedLogins">{{ account.failedLogins }} 次失败</span>
              <span>{{ formatDate(account.lastLoginAt) }}</span>
            </div>
          </div>
          <span :class="`account-${accountState(account)}`">{{ accountStateLabel(account) }}</span>
          <button
            class="icon-button account-toggle"
            type="button"
            :disabled="!canManage || busyUser === account.id || account.id === user.id"
            :title="account.status === 'active' ? '禁用账号' : '启用账号'"
            @click="$emit('toggleUser', account.id)"
          >
            <PowerOff v-if="account.status === 'active'" :size="15" />
            <Power v-else :size="15" />
          </button>
          <button
            class="icon-button account-toggle"
            type="button"
            :disabled="!canManage || busyUser === account.id || account.id === user.id"
            :title="isLocked(account) ? '解锁账号' : '锁定账号'"
            @click="isLocked(account) ? emit('unlockUser', account.id) : emit('lockUser', account.id)"
          >
            <ShieldCheck v-if="isLocked(account)" :size="15" />
            <ShieldOff v-else :size="15" />
          </button>
        </article>
      </div>

      <div class="auth-policy-card">
        <div class="authz-title">
          <LockKeyhole :size="15" />
          <span>登录保护</span>
        </div>
        <div class="policy-metrics">
          <span><strong>{{ policy.passwordPolicy.minLength }}</strong><small>最短位数</small></span>
          <span><strong>{{ policy.sessionPolicy.maxFailures }}</strong><small>失败锁定</small></span>
          <span><strong>{{ policy.sessionPolicy.idleTimeoutMinutes }}m</strong><small>空闲退出</small></span>
          <span><strong>{{ policy.sessionPolicy.mfaEnabled ? 'TOTP' : '-' }}</strong><small>双因子</small></span>
        </div>
        <div class="policy-flags">
          <span v-if="policy.passwordPolicy.requireUpper">大写</span>
          <span v-if="policy.passwordPolicy.requireLower">小写</span>
          <span v-if="policy.passwordPolicy.requireNumber">数字</span>
          <span v-if="policy.passwordPolicy.requireSymbol">符号</span>
          <span v-if="policy.passwordPolicy.rejectWeak">弱口令拦截</span>
          <span v-if="policy.sessionPolicy.mfaEnabled">{{ policy.sessionPolicy.mfaIssuer }}</span>
        </div>
      </div>

      <div class="auth-policy-card">
        <div class="authz-title">
          <FileClock :size="15" />
          <span>审计留存</span>
        </div>
        <div class="policy-metrics">
          <span><strong>{{ policy.auditPolicy.retentionDays }}</strong><small>留存天数</small></span>
          <span><strong>{{ policy.auditPolicy.queryKeys.length }}</strong><small>查询键</small></span>
          <span><strong>{{ policy.auditPolicy.managedEventTypes.length }}</strong><small>管理事件</small></span>
        </div>
        <div class="policy-flags">
          <span v-for="key in policy.auditPolicy.queryKeys" :key="key">{{ key }}</span>
        </div>
      </div>

      <div class="catalog-card">
        <div class="authz-title">
          <ShieldCheck :size="15" />
          <span>权限目录</span>
        </div>
        <div class="catalog-stats">
          <span v-for="stat in catalogStats" :key="stat.layer">
            <strong>{{ stat.count }}</strong>
            <small>{{ stat.label }}</small>
          </span>
        </div>
        <div class="policy-flags">
          <span>{{ highRiskPermissionCount }} 高风险</span>
          <span>{{ approvalPermissionCount }} 需审批</span>
        </div>
      </div>

      <div class="account-admin-card">
        <div class="authz-title">
          <UserPlus :size="15" />
          <span>账号维护</span>
        </div>

        <form class="account-form" @submit.prevent="submitCreate">
          <strong>新建账号</strong>
          <input v-model="createForm.username" :disabled="!canManage" required placeholder="用户名" />
          <input v-model="createForm.displayName" :disabled="!canManage" required placeholder="显示名" />
          <input v-model="createForm.email" :disabled="!canManage" required placeholder="邮箱" />
          <input v-model="createForm.password" :disabled="!canManage" required type="password" placeholder="初始密码" />
          <select v-model="createForm.roleId" :disabled="!canManage">
            <option v-for="role in roles" :key="role.id" :value="role.id">{{ role.name }}</option>
          </select>
          <button class="primary-button" type="submit" :disabled="!canManage || busyUser === 'create'">
            <UserPlus :size="14" />
            <span>创建</span>
          </button>
        </form>

        <form class="account-form" @submit.prevent="submitUpdate">
          <strong>编辑账号</strong>
          <select v-model="selectedUserId" :disabled="!canManage">
            <option v-for="account in users" :key="account.id" :value="account.id">{{ account.displayName }}</option>
          </select>
          <input v-model="editForm.displayName" :disabled="!canManage || !selectedUser" required placeholder="显示名" />
          <input v-model="editForm.email" :disabled="!canManage || !selectedUser" required placeholder="邮箱" />
          <select v-model="editForm.roleId" :disabled="!canManage || !selectedUser">
            <option v-for="role in roles" :key="role.id" :value="role.id">{{ role.name }}</option>
          </select>
          <div v-if="selectedUser" class="account-security-strip">
            <span v-for="item in selectedPasswordState" :key="item.label">
              <small>{{ item.label }}</small>
              <strong>{{ item.value }}</strong>
            </span>
          </div>
          <div class="account-actions">
            <button class="primary-button" type="submit" :disabled="!canManage || !selectedUser || busyUser === selectedUserId">
              <ShieldCheck :size="14" />
              <span>保存</span>
            </button>
            <input v-model="resetPasswordValue" :disabled="!canManage || !selectedUser" type="password" placeholder="重置密码" />
            <button class="text-button" type="button" :disabled="!canManage || !selectedUser || busyUser === selectedUserId" @click="submitResetPassword">
              <KeyRound :size="14" />
              <span>重置</span>
            </button>
          </div>
        </form>

        <form class="account-form change-password-form" @submit.prevent="submitChangePassword">
          <strong>本人改密</strong>
          <input v-model="passwordForm.currentPassword" required type="password" placeholder="当前密码" />
          <input v-model="passwordForm.newPassword" required type="password" placeholder="新密码" />
          <button class="primary-button" type="submit" :disabled="busyUser === user.id">
            <KeyRound :size="14" />
            <span>更新</span>
          </button>
        </form>

        <form class="account-form mfa-form" @submit.prevent="user.mfaEnabled ? submitDisableMFA() : submitEnableMFA()">
          <strong>本人 MFA</strong>
          <div class="mfa-state">
            <small>状态</small>
            <span>{{ user.mfaEnabled ? '已启用' : '未启用' }}</span>
          </div>
          <button class="text-button" type="button" :disabled="mfaBusy || user.mfaEnabled" @click="$emit('setupMfa')">
            <KeyRound :size="14" />
            <span>生成密钥</span>
          </button>
          <div v-if="mfaSetup" class="mfa-secret-box">
            <small>{{ mfaSetup.issuer }} · {{ mfaSetup.account }}</small>
            <strong>{{ mfaSetup.secret }}</strong>
            <em>{{ mfaSetup.otpAuthUrl }}</em>
          </div>
          <input v-model="mfaCode" required autocomplete="one-time-code" inputmode="numeric" maxlength="6" placeholder="动态口令" />
          <button class="primary-button" type="submit" :disabled="mfaBusy || (!user.mfaEnabled && !mfaSetup)">
            <ShieldCheck :size="14" />
            <span data-i18n-context="toggle">{{ user.mfaEnabled ? '关闭' : '启用' }}</span>
          </button>
        </form>
      </div>

      <div class="role-list">
        <div class="authz-title">
          <UsersRound :size="15" />
          <span>当前角色</span>
        </div>
        <article v-for="role in user.roles" :key="role.id">
          <strong>{{ role.name }}</strong>
          <small>{{ policy.roles.find((item) => item.id === role.id)?.description }}</small>
        </article>
      </div>

      <div class="role-directory">
        <div class="authz-title">
          <ShieldCheck :size="15" />
          <span>角色权限</span>
        </div>
        <article v-for="role in roles" :key="role.id">
          <div>
            <strong>{{ role.name }}</strong>
            <small>{{ role.description }}</small>
          </div>
          <em>{{ role.permissions.length }}</em>
        </article>
      </div>

      <div class="provider-list">
        <div class="authz-title">
          <KeyRound :size="15" />
          <span>认证源</span>
        </div>
        <article v-for="provider in policy.providers" :key="provider.id">
          <div>
            <strong>{{ provider.name }}</strong>
            <small>{{ provider.description }}</small>
          </div>
          <span :class="`provider-${provider.status}`">{{ provider.status }}</span>
        </article>
      </div>

      <div class="storage-card">
        <div class="authz-title">
          <KeyRound :size="15" />
          <span>数据库支持</span>
        </div>
        <strong>{{ storage.driver }}</strong>
        <small>{{ storage.status }}<template v-if="storage.dsn"> · {{ storage.dsn }}</template></small>
        <p v-if="storage.error">{{ storage.error }}</p>
        <div class="storage-drivers">
          <span v-for="driver in storage.supported" :key="driver">{{ driver }}</span>
        </div>
      </div>

      <div class="permission-list">
        <div class="authz-title">
          <ShieldCheck :size="15" />
          <span>页面权限</span>
        </div>
        <span
          v-for="page in policy.pages"
          :key="page.id"
          class="permission-chip"
          :class="{ allowed: hasPermission(page.permission), denied: !hasPermission(page.permission) }"
        >
          {{ page.name }}
        </span>
      </div>

      <div class="permission-list">
        <div class="authz-title">
          <LockKeyhole :size="15" />
          <span>功能权限</span>
        </div>
        <span
          v-for="action in policy.actions"
          :key="action.id"
          class="permission-chip"
          :class="{ allowed: hasPermission(action.permission), denied: !hasPermission(action.permission) }"
        >
          {{ action.name }}
        </span>
      </div>
    </div>
  </section>
</template>

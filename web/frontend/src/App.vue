<script setup lang="ts">
// Copyright 2026 TenSafe, Inc.
import {
  Activity,
  ChevronRight,
  FileDiff,
  Gauge,
  ListFilter,
  Menu,
  LogOut,
  LockKeyhole,
  MonitorDot,
  PlugZap,
  DatabaseZap,
  Moon,
  RefreshCw,
  Settings,
  ShieldCheck,
  ShieldOff,
  Sun,
  Table2,
  X,
} from '@lucide/vue';
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue';
import { api, getAuthToken, setAuthToken } from './api/client';
import AuthzPanel from './components/AuthzPanel.vue';
import AuditTable from './components/AuditTable.vue';
import GovernancePanel from './components/GovernancePanel.vue';
import LanguageSwitch from './components/LanguageSwitch.vue';
import LineChart from './components/LineChart.vue';
import SyncPanel from './components/SyncPanel.vue';
import StatCard from './components/StatCard.vue';
import { communityEdition } from './edition';
import {
  fallbackAudit,
  fallbackAuditBackup,
  fallbackAuditIntegrity,
  fallbackAuditRetention,
  fallbackCompliance,
  fallbackGovernance,
  fallbackOverview,
} from './data/fallback';
import type {
  AuthPolicy,
  AuditBackupPolicy,
  AuditEntry,
  AuditIntegrity,
  AuditQuery,
  AuditRetention,
  CaptchaChallenge,
  ChangePasswordRequest,
  ComplianceBaseline,
  GovernanceSummary,
  MFASetupResponse,
  Overview,
  Role,
  StorageInfo,
  User,
  UserCreateRequest,
  UserUpdateRequest,
} from './types';

const productSubtitle = '企业数据复制平台';

const syncNavCategory = { id: 'sync', label: '数据同步', path: '/sync/tasks', icon: DatabaseZap, permission: 'page:control' };
const connectionsNavCategory = { id: 'syncDataSources', label: '连接管理', path: '/sync/datasources', icon: PlugZap, permission: 'page:control' };
const navItems = [
  ...(communityEdition ? [connectionsNavCategory, syncNavCategory] : [syncNavCategory, connectionsNavCategory]),
  { id: 'syncCompare', label: '数据校验', path: '/sync/compare', icon: FileDiff, permission: 'page:control' },
  { id: 'syncSettings', label: '系统配置', path: '/sync/settings', icon: Settings, permission: 'page:control' },
];

function navIDFromPath(path: string) {
  const area = path.split('?')[0].split('/').filter(Boolean)[1];
  if (area === 'compare') return 'syncCompare';
  if (area === 'datasources') return 'syncDataSources';
  if (area === 'monitor') return 'syncMonitor';
  if (area === 'settings') return 'syncSettings';
  return 'sync';
}

type ThemeID = 'graphite-cyan' | 'corporate-gray';

const themeOptions = [
  { id: 'graphite-cyan' as ThemeID, label: '石墨青蓝', icon: Moon },
  { id: 'corporate-gray' as ThemeID, label: '云岫银灰', icon: Sun },
];
const themeStorageKey = 'security-product.theme';

function initialTheme(): ThemeID {
  const saved = window.localStorage.getItem(themeStorageKey);
  return saved === 'corporate-gray' ? 'corporate-gray' : 'graphite-cyan';
}

function currentBrowserRoute() {
  return window.location.pathname + window.location.search;
}

const syncNavItems = [
  { label: '同步任务', path: '/sync/tasks', icon: Table2 },
  { label: '运行监控', path: '/sync/monitor', icon: MonitorDot },
];
const routePath = ref(currentBrowserRoute());
const syncNavParent = computed(() => {
  const [path, query] = routePath.value.split('?');
  if (path === '/sync/monitor' || path.startsWith('/sync/tasks/') && new URLSearchParams(query).get('from') === 'monitor') return '/sync/monitor';
  return '/sync/tasks';
});
const sidebarOpen = ref(false);
const sidebarToggle = ref<HTMLButtonElement>();
const workspace = ref<HTMLElement>();
const activeNav = ref(navIDFromPath(routePath.value));
const activeTheme = ref<ThemeID>(initialTheme());
const themeMenuOpen = ref(false);
const authLoading = ref(true);
const loginLoading = ref(false);
const loading = ref(true);
const lastSynced = ref('正在同步');
const error = ref('');
const loginError = ref('');
const busyUser = ref('');
const busyAuditExport = ref('');
const loginForm = ref({ username: '', password: '', captchaAnswer: '' });
const localPreview = !communityEdition && import.meta.env.DEV && ['127.0.0.1', 'localhost'].includes(window.location.hostname);

const currentUser = ref<User | null>(null);
const managedUsers = ref<User[]>([]);
const managedRoles = ref<Role[]>([]);
const authPolicy = ref<AuthPolicy>({
  providers: [],
  roles: [],
  pages: [],
  actions: [],
  permissionCatalog: [],
  passwordPolicy: {
    minLength: 8,
    requireUpper: true,
    requireLower: true,
    requireNumber: true,
    requireSymbol: false,
    rejectWeak: true,
    history: 5,
    expiresDays: 90,
  },
  sessionPolicy: {
    ttlMinutes: 480,
    idleTimeoutMinutes: 30,
    maxFailures: 5,
    lockMinutes: 15,
    captchaTtlMinutes: 5,
    captchaEnabled: true,
    mfaEnabled: true,
    mfaIssuer: 'Security Product Console',
    mfaDriftSteps: 1,
  },
  auditPolicy: {
    retentionDays: 183,
    queryKeys: [],
    managedEventTypes: [],
    securityEventTypes: [],
  },
});
const captcha = ref<CaptchaChallenge | null>(null);
const mfaSetup = ref<MFASetupResponse | null>(null);
const storage = ref<StorageInfo>({ driver: 'memory', status: 'memory', dsn: '', supported: ['mysql', 'pgsql', 'sqlite'] });
const governance = ref<GovernanceSummary>(fallbackGovernance);
const overview = ref<Overview>(fallbackOverview);
const audit = ref<AuditEntry[]>(fallbackAudit);
const auditQuery = ref<AuditQuery>({});
const auditIntegrity = ref<AuditIntegrity>(fallbackAuditIntegrity);
const auditRetention = ref<AuditRetention>(fallbackAuditRetention);
const auditBackup = ref<AuditBackupPolicy>(fallbackAuditBackup);
const compliance = ref<ComplianceBaseline>(fallbackCompliance);

const visibleNavItems = computed(() => navItems.filter((item) => hasPermission(item.permission)));
const activeNavGroup = computed(() => activeNav.value === 'syncMonitor' ? 'sync' : activeNav.value);
const activeNavItem = computed(() => visibleNavItems.value.find((item) => item.id === activeNavGroup.value));
const activeNavChild = computed(() => {
  if (activeNavGroup.value === 'sync') return syncNavItems.find(item => item.path === syncNavParent.value)?.label;
  return undefined;
});
const isSyncPage = computed(() => ['sync', 'syncDataSources', 'syncCompare', 'syncMonitor', 'syncSettings'].includes(activeNav.value));
const currentTheme = computed(() => themeOptions.find((item) => item.id === activeTheme.value) ?? themeOptions[0]);
const canRefresh = computed(() => hasPermission('action:refresh'));
const canManageSync = computed(() => hasPermission('action:sync.manage'));
const canExportAudit = computed(() => hasPermission('action:audit.export'));
const canManageUsers = computed(() => hasPermission('action:user.manage'));
// Until the challenge arrives the login form does not know whether the
// server asks for a captcha: it shows a neutral loading line, not a captcha
// box, and a failed load offers a retry instead of spinning on.
const captchaLoading = ref(false);
const captchaError = ref('');
const captchaRequired = computed(() => captcha.value?.enabled !== false);

function hasPermission(permission: string) {
  const permissions = currentUser.value?.permissions ?? [];
  return permissions.includes('*') || permissions.includes(permission);
}

function pageVisible(id: string, permission: string) {
  return activeNav.value === id && hasPermission(permission);
}

function applyTheme(theme: ThemeID) {
  document.documentElement.dataset.theme = theme;
  document.documentElement.style.colorScheme = theme === 'corporate-gray' ? 'light' : 'dark';
}

function setTheme(theme: ThemeID) {
  activeTheme.value = theme;
  themeMenuOpen.value = false;
  window.localStorage.setItem(themeStorageKey, theme);
  applyTheme(theme);
}

function ensureActiveNav() {
  if (!activeNavItem.value && visibleNavItems.value.length > 0) {
    activeNav.value = visibleNavItems.value[0].id;
  }
}

function applyRoute(path: string, replace = false) {
  const requested = new URL(path, window.location.origin);
  if (requested.pathname === '/sync/tasks' && requested.searchParams.has('view')) {
    if (requested.searchParams.get('view') === 'create') requested.pathname = '/sync/tasks/new';
    requested.searchParams.delete('view');
    requested.searchParams.delete('draft');
    requested.searchParams.delete('run');
    requested.searchParams.delete('new');
  }
  const normalized = /^\/sync\/(tasks|datasources|compare|monitor|settings)(?:\/|$)/.test(requested.pathname) ? requested.pathname + requested.search : '/sync/tasks';
  if (currentBrowserRoute() !== normalized) {
    window.history[replace ? 'replaceState' : 'pushState']({}, '', normalized);
  }
  routePath.value = normalized;
  activeNav.value = navIDFromPath(normalized);
  document.title = `${activeNavChild.value || activeNavItem.value?.label || '数据同步'} · TiBridge｜${productSubtitle}`;
}

function activateNav(path: string) {
  const moveFocus = sidebarOpen.value && !!sidebarToggle.value?.offsetParent;
  sidebarOpen.value = false;
  applyRoute(path);
  if (moveFocus) void nextTick(() => workspace.value?.focus());
}

function closeSidebarFromKeyboard(event: KeyboardEvent) {
  if (!sidebarOpen.value || !sidebarToggle.value?.offsetParent) return;
  event.preventDefault();
  sidebarOpen.value = false;
  sidebarToggle.value.focus();
}

function handlePopState() {
  sidebarOpen.value = false;
  routePath.value = currentBrowserRoute();
  activeNav.value = navIDFromPath(routePath.value);
  document.title = `${activeNavChild.value || activeNavItem.value?.label || '数据同步'} · TiBridge｜${productSubtitle}`;
}

async function loadData() {
  if (!currentUser.value) {
    loading.value = false;
    return;
  }

  loading.value = true;
  error.value = '';
  try {
    const requests: Promise<void>[] = [];
    if (hasPermission('page:overview')) {
      requests.push(api.overview().then((data) => { overview.value = data; }));
      requests.push(api.governance().then((data) => { governance.value = data; }));
    }
    if (hasPermission('data:audit.read')) {
      requests.push(api.audit(auditQuery.value).then((data) => { audit.value = data; }));
      requests.push(api.auditIntegrity().then((data) => { auditIntegrity.value = data; }));
    }
    if (hasPermission('data:audit.read') || hasPermission('page:settings')) {
      requests.push(api.auditRetention().then((data) => { auditRetention.value = data; }));
      requests.push(api.auditBackup().then((data) => { auditBackup.value = data; }));
    }
    if (hasPermission('page:users') || hasPermission('page:settings')) {
      requests.push(api.users().then((data) => { managedUsers.value = data; }));
      requests.push(api.roles().then((data) => { managedRoles.value = data; }));
      requests.push(api.storage().then((data) => { storage.value = data; }));
    }
    if (hasPermission('page:settings')) {
      requests.push(api.complianceBaseline().then((data) => { compliance.value = data; }));
    }
    await Promise.all(requests);
    lastSynced.value = new Intl.DateTimeFormat('zh-CN', {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    }).format(new Date());
  } catch (requestError) {
    if (requestError instanceof Error && requestError.message.includes('authentication required')) {
      handleSessionExpired();
      return;
    }
    error.value = 'API 请求失败，请检查登录态或后端服务';
    console.warn(requestError);
  } finally {
    loading.value = false;
  }
}

async function bootstrapAuth() {
  authLoading.value = true;
  try {
    if (getAuthToken()) {
      const session = await api.me();
      currentUser.value = session.user;
      ensureActiveNav();
    } else {
      await loadCaptcha(4);
    }
  } catch {
    setAuthToken('');
    currentUser.value = null;
    await loadCaptcha(4);
  } finally {
    try {
      if (!currentUser.value && localPreview && captcha.value?.enabled === false) {
        loginForm.value.username = 'admin';
        loginForm.value.password = 'admin123';
        await login();
      }
      if (currentUser.value && hasPermission('page:control')) {
        applyRoute(currentBrowserRoute(), !window.location.pathname.startsWith('/sync/'));
      }
    } finally {
      authLoading.value = false;
      loading.value = false;
    }
  }
}

async function loadCaptcha(retries = 0) {
  captchaLoading.value = true;
  captchaError.value = '';
  try {
    for (let attempt = 0; ; attempt += 1) {
      try {
        captcha.value = await api.captcha();
        loginForm.value.captchaAnswer = '';
        return;
      } catch {
        // a server that is still starting answers a moment later
        if (attempt >= retries) {
          captcha.value = null;
          captchaError.value = '验证码加载失败，点击重试';
          return;
        }
        await new Promise(resolve => window.setTimeout(resolve, 1000 * (attempt + 1)));
      }
    }
  } finally {
    captchaLoading.value = false;
  }
}

async function login() {
  loginLoading.value = true;
  loginError.value = '';
  try {
    const session = await api.login(
      loginForm.value.username,
      loginForm.value.password,
      captcha.value?.id ?? '',
      captchaRequired.value ? loginForm.value.captchaAnswer : '',
    );
    setAuthToken(session.token);
    currentUser.value = session.user;
    ensureActiveNav();
    if (hasPermission('page:control')) applyRoute(currentBrowserRoute(), !window.location.pathname.startsWith('/sync/'));
  } catch {
    loginError.value = captchaRequired.value ? '用户名、密码或验证码错误' : '用户名或密码错误';
    await loadCaptcha();
  } finally {
    loginLoading.value = false;
  }
}

async function logout() {
  try {
    await api.logout();
  } catch {
    // Token may already be expired; local cleanup still applies.
  }
  setAuthToken('');
  currentUser.value = null;
  activeNav.value = 'sync';
  await loadCaptcha();
}

function handleSessionExpired() {
  setAuthToken('');
  currentUser.value = null;
  loginError.value = '登录已过期，请重新登录';
}

async function toggleUserStatus(id: string) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = id;
  try {
    const updated = await api.toggleUserStatus(id);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function createUser(payload: UserCreateRequest) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = 'create';
  try {
    const created = await api.createUser(payload);
    managedUsers.value = [...managedUsers.value, created].sort((left, right) =>
      left.username.localeCompare(right.username),
    );
    if (hasPermission('data:audit.read')) {
      await refreshAuditEvidence();
    }
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function updateUser(id: string, payload: UserUpdateRequest) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = id;
  try {
    const updated = await api.updateUser(id, payload);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function resetUserPassword(id: string, password: string) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = id;
  try {
    const updated = await api.resetUserPassword(id, password);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function lockUser(id: string) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = id;
  try {
    const updated = await api.lockUser(id);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function unlockUser(id: string) {
  if (!hasPermission('action:user.manage')) return;
  busyUser.value = id;
  try {
    const updated = await api.unlockUser(id);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function changePassword(payload: ChangePasswordRequest) {
  if (!currentUser.value) return;
  busyUser.value = currentUser.value.id;
  try {
    const updated = await api.changePassword(payload);
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function setupMFA() {
  if (!currentUser.value) return;
  busyUser.value = `mfa:${currentUser.value.id}`;
  try {
    mfaSetup.value = await api.mfaSetup();
    if (hasPermission('data:audit.read')) {
      await refreshAuditEvidence();
    }
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function enableMFA(code: string) {
  if (!currentUser.value) return;
  busyUser.value = `mfa:${currentUser.value.id}`;
  try {
    const updated = await api.mfaEnable(code);
    mfaSetup.value = null;
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function disableMFA(code: string) {
  if (!currentUser.value) return;
  busyUser.value = `mfa:${currentUser.value.id}`;
  try {
    const updated = await api.mfaDisable(code);
    mfaSetup.value = null;
    await syncUserChange(updated);
  } finally {
    window.setTimeout(() => {
      busyUser.value = '';
    }, 650);
  }
}

async function syncUserChange(updated: User) {
  managedUsers.value = managedUsers.value.map((user) => (user.id === updated.id ? updated : user));
  if (!managedUsers.value.some((user) => user.id === updated.id)) {
    managedUsers.value = [...managedUsers.value, updated].sort((left, right) =>
      left.username.localeCompare(right.username),
    );
  }
  if (currentUser.value?.id === updated.id) {
    currentUser.value = updated;
  }
  if (hasPermission('data:audit.read')) {
    await refreshAuditEvidence();
  }
}

async function refreshAuditEvidence(query: AuditQuery = auditQuery.value) {
  audit.value = await api.audit(query);
  auditIntegrity.value = await api.auditIntegrity();
  auditRetention.value = await api.auditRetention();
  auditBackup.value = await api.auditBackup();
}

async function syncSessionUser() {
  try {
    const session = await api.me();
    currentUser.value = session.user;
  } catch {
    handleSessionExpired();
  }
}

async function exportAudit(format: 'csv' | 'json') {
  if (!hasPermission('action:audit.export')) return;
  busyAuditExport.value = format;
  try {
    const blob = await api.auditExport(format, auditQuery.value);
    const url = window.URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `security-product-audit.${format}`;
    document.body.appendChild(link);
    link.click();
    link.remove();
    window.URL.revokeObjectURL(url);
  } finally {
    window.setTimeout(() => {
      busyAuditExport.value = '';
    }, 650);
  }
}

async function searchAudit(query: AuditQuery) {
  if (!hasPermission('data:audit.read')) return;
  auditQuery.value = query;
  await refreshAuditEvidence(query);
}

const sessionHeartbeat = window.setInterval(() => {
 if (currentUser.value?.id === 'u-admin' && routePath.value.startsWith('/sync')) void syncSessionUser();
}, 5 * 60 * 1000);
const webVersion = ref('');
const sidebarVersion = computed(() => {
  const version = webVersion.value.trim();
  const preview = !version || version.toLowerCase() === 'development';
  if (communityEdition) return `社区版 · ${preview ? '预览' : version}`;
  return preview ? '本地预览' : `版本 ${version}`;
});
onMounted(() => {
  applyTheme(activeTheme.value);
  void api.health().then(info => { webVersion.value = info.version ?? ''; }).catch(() => {});
  window.addEventListener('popstate', handlePopState);
  void bootstrapAuth();
});
onUnmounted(() => {window.removeEventListener('popstate', handlePopState);window.clearInterval(sessionHeartbeat);});
</script>

<template>
  <div v-if="authLoading" class="login-shell">
    <section class="login-card">
      <div class="brand login-brand">
        <div class="brand__mark">
          <ShieldOff :size="25" />
        </div>
        <div>
          <strong>TiBridge<sup class="brand__registered" aria-hidden="true">®</sup></strong>
          <span>{{ productSubtitle }}</span>
        </div>
      </div>
      <div class="login-loading">
        <RefreshCw :size="18" class="spinning" />
        <span>正在检查登录态</span>
      </div>
    </section>
  </div>

  <div v-else-if="!currentUser" class="login-shell">
    <section class="login-card">
      <div class="login-card__header">
        <div class="brand login-brand">
          <div class="brand__mark">
            <LockKeyhole :size="24" />
          </div>
          <div>
            <strong>TiBridge<sup class="brand__registered" aria-hidden="true">®</sup></strong>
            <span>{{ productSubtitle }}</span>
          </div>
        </div>
        <LanguageSwitch />
      </div>

      <form class="login-form" @submit.prevent="login">
        <div>
          <h1>用户认证</h1>
          <p>管理员登录后管理数据库同步任务</p>
        </div>

        <label>
          <span>用户名</span>
          <input v-model="loginForm.username" autocomplete="username" />
        </label>
        <label>
          <span>密码</span>
          <input v-model="loginForm.password" type="password" autocomplete="current-password" />
        </label>
        <div v-if="!captcha" class="captcha-pending" :class="{ failed: captchaError }">
          <RefreshCw :size="15" :class="{ spinning: captchaLoading }" />
          <span v-if="captchaError">{{ captchaError }}</span>
          <span v-else>正在加载验证码…</span>
          <button v-if="captchaError" type="button" class="captcha-retry" :disabled="captchaLoading" @click="loadCaptcha()">重试</button>
        </div>
        <label v-else-if="captchaRequired">
          <span>验证码</span>
          <div class="captcha-row">
            <input v-model="loginForm.captchaAnswer" autocomplete="one-time-code" />
            <button class="captcha-image" type="button" title="刷新验证码" :disabled="captchaLoading" @click="loadCaptcha()">
              <img :src="captcha.image" alt="验证码" />
            </button>
          </div>
        </label>
        <div v-else class="captcha-disabled">
          <ShieldCheck :size="15" />
          <span>验证码已临时关闭</span>
        </div>

        <button class="primary-button login-button" type="submit" :disabled="loginLoading">
          <RefreshCw v-if="loginLoading" :size="15" class="spinning" />
          <LockKeyhole v-else :size="15" />
          <span>登录</span>
        </button>
        <p v-if="loginError" class="login-error">{{ loginError }}</p>
      </form>

    </section>
  </div>

  <div v-else class="app-shell">
    <aside class="sidebar" :class="{ 'is-open': sidebarOpen }" @keydown.esc="closeSidebarFromKeyboard">
      <div class="sidebar-header">
        <div class="brand">
          <div class="brand__mark">
            <DatabaseZap :size="25" />
          </div>
          <div>
            <strong>TiBridge<sup class="brand__registered" aria-hidden="true">®</sup></strong>
            <span>{{ productSubtitle }}</span>
          </div>
        </div>
        <button ref="sidebarToggle" type="button" class="sidebar-toggle" :aria-expanded="sidebarOpen" aria-controls="main-navigation" @click="sidebarOpen = !sidebarOpen">
          <component :is="sidebarOpen ? X : Menu" :size="18" aria-hidden="true" />菜单
        </button>
      </div>

      <nav id="main-navigation" class="nav-list" aria-label="主导航">
        <div v-for="item in visibleNavItems" :key="item.id" class="nav-section" :class="{ 'has-children': item.id === 'sync' }">
          <a
            class="nav-item"
            :class="{ active: activeNavGroup === item.id }"
            :href="item.path"
            :aria-current="item.id !== 'sync' && activeNavGroup === item.id ? (activeNav === item.id ? 'page' : 'location') : undefined"
            @click.left.exact.prevent="activateNav(item.path)"
          >
            <component :is="item.icon" :size="18" aria-hidden="true" />
            <span>{{ item.label }}</span>
          </a>
          <div v-if="item.id === 'sync'" class="nav-children" role="group" aria-label="数据同步视图">
            <a v-for="child in syncNavItems" :key="child.path" :href="child.path"
              :aria-current="activeNavGroup === 'sync' && syncNavParent === child.path ? (routePath === child.path ? 'page' : 'location') : undefined"
              @click.left.exact.prevent="activateNav(child.path)">
              <component :is="child.icon" :size="16" aria-hidden="true" />{{ child.label }}
            </a>
          </div>
        </div>
      </nav>

      <div class="sidebar-footer">
        <small>{{ sidebarVersion }}</small>
        <small>© 2026 TenSafe, Inc.</small>
      </div>
    </aside>

    <main ref="workspace" class="workspace" tabindex="-1">
      <header class="topbar">
        <div class="breadcrumb">
          <span v-if="activeNavChild">{{ activeNavItem?.label }}</span>
          <ChevronRight v-if="activeNavChild" :size="14" aria-hidden="true" />
          <strong>{{ activeNavChild || activeNavItem?.label }}</strong>
        </div>
        <div class="topbar__actions">
          <button v-if="!isSyncPage" class="text-button" type="button">
            <ListFilter :size="15" />
            <span>全部范围</span>
          </button>
          <button v-if="!isSyncPage" class="text-button" type="button">
            <Activity :size="15" />
            <span>近 24 小时</span>
          </button>
          <button
            v-if="!isSyncPage"
            class="primary-button"
            type="button"
            :disabled="loading || !canRefresh"
            :title="canRefresh ? '刷新数据' : '当前账号无刷新权限'"
            @click="loadData"
          >
            <RefreshCw :size="15" :class="{ spinning: loading }" />
            <span>刷新</span>
          </button>
          <div class="user-menu">
            <div class="user-menu__identity">
              <strong>{{ currentUser.displayName }}</strong>
              <span>{{ currentUser.username }}</span>
            </div>
            <div class="user-menu__tools">
              <LanguageSwitch />
              <div class="theme-menu" :class="{ open: themeMenuOpen }">
                <button
                  class="icon-button theme-trigger"
                  type="button"
                  :aria-label="`当前主题：${currentTheme.label}`"
                  aria-haspopup="menu"
                  :aria-expanded="themeMenuOpen"
                  :title="`当前主题：${currentTheme.label}`"
                  @click="themeMenuOpen = !themeMenuOpen"
                  @keydown.esc="themeMenuOpen = false"
                >
                  <component :is="currentTheme.icon" :size="15" />
                </button>
                <div v-if="themeMenuOpen" class="theme-popover" role="menu" aria-label="主题切换">
                  <button
                    v-for="theme in themeOptions"
                    :key="theme.id"
                    class="theme-choice"
                    :class="{ active: activeTheme === theme.id }"
                    type="button"
                    role="menuitemradio"
                    :aria-checked="activeTheme === theme.id"
                    @click="setTheme(theme.id)"
                  >
                    <component :is="theme.icon" :size="14" />
                    <span>{{ theme.label }}</span>
                  </button>
                </div>
              </div>
              <button class="icon-button" type="button" aria-label="退出登录" title="退出登录" @click="logout">
                <LogOut :size="15" />
              </button>
            </div>
          </div>
        </div>
      </header>

      <section v-if="pageVisible('overview', 'page:overview')" class="summary-strip">
        <StatCard v-for="metric in overview.metrics" :key="metric.label" :metric="metric" />
      </section>

      <section class="dashboard-grid">
        <SyncPanel :key="currentUser?.id" :draft-scope="currentUser?.id" v-if="isSyncPage && hasPermission('page:control')" :can-manage="canManageSync" :route-path="routePath" :section="activeNav === 'syncDataSources' ? 'datasources' : activeNav === 'syncMonitor' ? 'monitor' : activeNav === 'syncCompare' ? 'compare' : activeNav === 'syncSettings' ? 'settings' : 'tasks'" @navigate="applyRoute" />
        <section v-if="pageVisible('overview', 'page:overview')" class="panel traffic-panel">
          <header class="panel__header">
            <div>
              <h1>总览</h1>
              <p>管理面、控制面、审计面和合规基线态势</p>
            </div>
            <div class="sync-state">
              <Gauge :size="16" />
              <span>{{ lastSynced }}</span>
            </div>
          </header>
          <LineChart :points="overview.traffic" />
          <div class="risk-board">
            <article v-for="risk in overview.risks" :key="risk.name" :class="`risk-${risk.severity}`">
              <span>{{ risk.name }}</span>
              <strong>{{ risk.count }}</strong>
            </article>
          </div>
        </section>

        <GovernancePanel
          v-if="pageVisible('overview', 'page:overview')"
          :governance="governance"
        />


        <AuthzPanel
          v-if="pageVisible('users', 'page:users')"
          :user="currentUser"
          :users="managedUsers"
          :roles="managedRoles"
          :policy="authPolicy"
          :storage="storage"
          :can-manage="canManageUsers"
          :busy-user="busyUser"
          :mfa-setup="mfaSetup"
          @toggle-user="toggleUserStatus"
          @create-user="createUser"
          @update-user="updateUser"
          @reset-password="resetUserPassword"
          @lock-user="lockUser"
          @unlock-user="unlockUser"
          @change-password="changePassword"
          @setup-mfa="setupMFA"
          @enable-mfa="enableMFA"
          @disable-mfa="disableMFA"
        />


        <section v-if="pageVisible('overview', 'page:overview')" class="panel region-panel">
          <header class="panel__header">
            <div>
              <h2>安全事件</h2>
              <p>母版内置样例统计</p>
            </div>
          </header>
          <div class="region-list">
            <article v-for="region in overview.regions" :key="region.name">
              <span>{{ region.name }}</span>
              <strong>{{ region.value.toLocaleString() }}</strong>
            </article>
          </div>
          <div class="compact-stats">
            <span>{{ governance.planes.length }} 个职责面</span>
            <span>{{ compliance.controls.length }} 个控制点</span>
            <span>{{ audit.length }} 条审计样例</span>
          </div>
        </section>

        <AuditTable
          v-if="pageVisible('audit', 'page:audit') && hasPermission('data:audit.read')"
          :entries="audit"
          :integrity="auditIntegrity"
          :retention="auditRetention"
          :backup="auditBackup"
          :can-export="canExportAudit"
          :busy-format="busyAuditExport"
          @search="searchAudit"
          @export="exportAudit"
        />
      </section>

      <p v-if="error" class="toast">{{ error }}</p>
    </main>
  </div>
</template>

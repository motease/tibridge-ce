// Copyright 2026 TenSafe, Inc.
import type {
  LoginSettings,
  AuditBackupPolicy,
  AuditEntry,
  AuditIntegrity,
  AuditQuery,
  AuditRetention,
  CaptchaChallenge,
  ChangePasswordRequest,
  ComplianceBaseline,
  GovernanceSummary,
  LicenseStatus,
  LoginResponse,
  MFASetupResponse,
  Overview,
  Role,
  StorageInfo,
  User,
  UserCreateRequest,
  UserUpdateRequest,
} from '../types';

const API_BASE = import.meta.env.VITE_API_BASE ?? '';
const TOKEN_KEY = 'security-product.auth.token';

let authToken = window.localStorage.getItem(TOKEN_KEY) ?? '';

export function getAuthToken() {
  return authToken;
}

export function setAuthToken(token: string) {
  authToken = token;
  if (token) {
    window.localStorage.setItem(TOKEN_KEY, token);
    return;
  }
  window.localStorage.removeItem(TOKEN_KEY);
}

async function download(path: string): Promise<Blob> {
  const headers = new Headers();
  if (authToken) {
    headers.set('Authorization', `Bearer ${authToken}`);
  }

  const response = await fetch(`${API_BASE}${path}`, { headers });
  if (!response.ok) {
    const text = await response.text();
    let message = text || response.statusText;
    try {
      const payload = JSON.parse(text) as { error?: string };
      message = payload.error || message;
    } catch { /* plain text response */ }
    throw new Error(message);
  }
  return response.blob();
}

export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  headers.set('Content-Type', 'application/json');
  if (authToken) {
    headers.set('Authorization', `Bearer ${authToken}`);
  }

  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers,
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || response.statusText);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return response.json() as Promise<T>;
}

function queryString(params: Record<string, string | undefined>) {
  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    const normalized = value?.trim();
    if (normalized) {
      search.set(key, normalized);
    }
  });
  const value = search.toString();
  return value ? `?${value}` : '';
}

function auditQueryString(query?: AuditQuery, base: Record<string, string | undefined> = {}) {
  return queryString({
    ...base,
    actor: query?.actor,
    action: query?.action,
    target: query?.target,
    result: query?.result,
    severity: query?.severity,
    plane: query?.plane,
    sourceIp: query?.sourceIp,
    from: query?.from,
    to: query?.to,
  });
}

export const api = {
  health: () => request<{ status: string; version: string; buildTime: string }>('/api/health'),
  captcha: () => request<CaptchaChallenge>('/api/auth/captcha'),
  login: (username: string, password: string, captchaId: string, captchaAnswer: string) =>
    request<LoginResponse>('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username, password, captchaId, captchaAnswer }),
    }),
  me: () => request<LoginResponse>('/api/auth/me'),
  logout: () => request<void>('/api/auth/logout', { method: 'POST' }),
  changePassword: (payload: ChangePasswordRequest) =>
    request<User>('/api/auth/change-password', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  mfaSetup: () => request<MFASetupResponse>('/api/auth/mfa/setup', { method: 'POST' }),
  mfaEnable: (code: string) =>
    request<User>('/api/auth/mfa/enable', {
      method: 'POST',
      body: JSON.stringify({ code }),
    }),
  mfaDisable: (code: string) =>
    request<User>('/api/auth/mfa/disable', {
      method: 'POST',
      body: JSON.stringify({ code }),
    }),
  storage: () => request<StorageInfo>('/api/storage'),
  license: () => request<LicenseStatus>('/api/license'),
  importLicense: (content: string) =>
    request<LicenseStatus>('/api/license/import', {
      method: 'POST',
      body: JSON.stringify({ content }),
    }),
  users: () => request<User[]>('/api/users'),
  createUser: (payload: UserCreateRequest) =>
    request<User>('/api/users/create', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateUser: (id: string, payload: UserUpdateRequest) =>
    request<User>(`/api/users/${id}/update`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  resetUserPassword: (id: string, password: string) =>
    request<User>(`/api/users/${id}/reset-password`, {
      method: 'POST',
      body: JSON.stringify({ password }),
    }),
  lockUser: (id: string) =>
    request<User>(`/api/users/${id}/lock`, { method: 'POST' }),
  unlockUser: (id: string) =>
    request<User>(`/api/users/${id}/unlock`, { method: 'POST' }),
  toggleUserStatus: (id: string) =>
    request<User>(`/api/users/${id}/toggle-status`, { method: 'POST' }),
  roles: () => request<Role[]>('/api/roles'),
  governance: () => request<GovernanceSummary>('/api/governance'),
  overview: () => request<Overview>('/api/overview'),
  complianceBaseline: () => request<ComplianceBaseline>('/api/compliance/baseline'),
  audit: (query?: AuditQuery) => request<AuditEntry[]>(`/api/audit${auditQueryString(query)}`),
  auditIntegrity: () => request<AuditIntegrity>('/api/audit/integrity'),
  auditRetention: () => request<AuditRetention>('/api/audit/retention'),
  loginSettings: () => request<LoginSettings>('/api/auth/login-settings'),
  updateLoginSettings: (captchaEnabled: boolean) =>
    request<LoginSettings>('/api/auth/login-settings', {
      method: 'PUT',
      body: JSON.stringify({ captchaEnabled }),
    }),
  auditBackup: () => request<AuditBackupPolicy>('/api/audit/backup'),
  auditExport: (format: 'csv' | 'json', query?: AuditQuery) =>
    download(`/api/audit/export${auditQueryString(query, { format })}`),
};

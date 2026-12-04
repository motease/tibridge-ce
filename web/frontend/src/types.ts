// Copyright 2026 TenSafe, Inc.
export type Tone = 'good' | 'warn' | 'risk' | 'info';

export interface Metric {
  label: string;
  value: string;
  delta: string;
  tone: Tone;
}

export interface ComplianceEvidence {
  kind: string;
  source: string;
  status: string;
}

export interface ComplianceControl {
  id: string;
  domain: string;
  requirement: string;
  standard: string;
  status: 'pass' | 'warn' | 'planned' | 'enabled' | string;
  risk: 'low' | 'medium' | 'high';
  ownerRole: string;
  evidence: ComplianceEvidence[];
  remediation: string;
}

export interface ComplianceAssessmentItem {
  id: string;
  standard: string;
  clause: string;
  domain: string;
  object: string;
  plane: string;
  requirement: string;
  status: 'pass' | 'warn' | 'planned' | string;
  risk: 'low' | 'medium' | 'high';
  ownerRole: string;
  controlIds: string[];
  evidence: ComplianceEvidence[];
  gap: string;
  nextAction: string;
}

export interface ComplianceBaseline {
  updatedAt: string;
  summary: Metric[];
  controls: ComplianceControl[];
  assessmentItems: ComplianceAssessmentItem[];
}

export interface SeriesPoint {
  label: string;
  value: number;
}

export interface RegionStat {
  name: string;
  value: number;
}

export interface RiskEvent {
  name: string;
  count: number;
  severity: 'high' | 'medium' | 'low';
}

export interface Overview {
  generatedAt: string;
  metrics: Metric[];
  traffic: SeriesPoint[];
  blocks: SeriesPoint[];
  regions: RegionStat[];
  risks: RiskEvent[];
}

export interface RoleRef {
  id: string;
  name: string;
}

export interface User {
  id: string;
  username: string;
  displayName: string;
  email: string;
  status: string;
  mustChangePassword: boolean;
  passwordChangedAt?: string;
  mfaEnabled?: boolean;
  mfaEnrolledAt?: string;
  lastLoginAt?: string;
  lockedUntil?: string;
  failedLogins: number;
  roles: RoleRef[];
  permissions: string[];
}

export interface Role {
  id: string;
  name: string;
  description: string;
  permissions: string[];
}

export interface AuthProvider {
  id: string;
  name: string;
  type: string;
  status: string;
  description: string;
}

export interface PermissionItem {
  id: string;
  name: string;
  description: string;
  permission: string;
  layer?: string;
  plane?: string;
  risk?: 'low' | 'medium' | 'high';
  approvalRequired?: boolean;
}

export interface PasswordPolicy {
  minLength: number;
  requireUpper: boolean;
  requireLower: boolean;
  requireNumber: boolean;
  requireSymbol: boolean;
  rejectWeak: boolean;
  history: number;
  expiresDays: number;
}

export interface SessionPolicy {
  ttlMinutes: number;
  idleTimeoutMinutes: number;
  maxFailures: number;
  lockMinutes: number;
  captchaTtlMinutes: number;
  captchaEnabled: boolean;
  mfaEnabled: boolean;
  mfaIssuer: string;
  mfaDriftSteps: number;
}

export interface AuditPolicy {
  retentionDays: number;
  queryKeys: string[];
  managedEventTypes: string[];
  securityEventTypes: string[];
}

export interface AuthPolicy {
  providers: AuthProvider[];
  roles: Role[];
  pages: PermissionItem[];
  actions: PermissionItem[];
  permissionCatalog: PermissionItem[];
  passwordPolicy: PasswordPolicy;
  sessionPolicy: SessionPolicy;
  auditPolicy: AuditPolicy;
}

export interface ChangePasswordRequest {
  currentPassword: string;
  newPassword: string;
}

export interface MFASetupResponse {
  secret: string;
  otpAuthUrl: string;
  issuer: string;
  account: string;
  expiresAt: string;
}

export interface UserCreateRequest {
  username: string;
  displayName: string;
  email: string;
  password: string;
  roleIds: string[];
}

export interface UserUpdateRequest {
  displayName: string;
  email: string;
  roleIds: string[];
}

export interface LoginResponse {
  token: string;
  expiresAt: string;
  user: User;
  providers: AuthProvider[];
}

export interface CaptchaChallenge {
  id: string;
  image: string;
  expiresAt: string;
  enabled: boolean;
}

export interface StorageInfo {
  driver: string;
  status: string;
  dsn: string;
  error?: string;
  supported: string[];
}

export interface GovernancePlane {
  id: string;
  name: string;
  kind: string;
  ownerRole: string;
  description: string;
  boundary: string;
  status: string;
  permissions: string[];
  controls: string[];
}

export interface DutyBoundary {
  id: string;
  from: string;
  to: string;
  rule: string;
  enforcement: string;
  status: string;
}

export interface ApprovalItem {
  id: string;
  ruleId: string;
  change: string;
  requester: string;
  requiredRole: string;
  desiredStatus: string;
  status: string;
  age: string;
  createdAt: string;
  resolvedAt?: string;
  reviewer?: string;
}

export interface PermissionRequest {
  id: string;
  requester: string;
  targetUser: string;
  permission: string;
  scope: string;
  reason: string;
  risk: 'low' | 'medium' | 'high';
  status: string;
  requestedAt: string;
  expiresAt: string;
  reviewer?: string;
  resolvedAt?: string;
}

export interface AccessReviewFinding {
  id: string;
  user: string;
  permission: string;
  risk: 'low' | 'medium' | 'high';
  decision: string;
  evidence: string;
}

export interface AccessReview {
  id: string;
  name: string;
  scope: string;
  ownerRole: string;
  status: string;
  dueAt: string;
  completedAt?: string;
  findings: AccessReviewFinding[];
}

export interface GovernanceSummary {
  planes: GovernancePlane[];
  boundaries: DutyBoundary[];
  pendingApprovals: ApprovalItem[];
  permissionRequests: PermissionRequest[];
  accessReviews: AccessReview[];
}

export interface AuditEntry {
  id: string;
  at: string;
  actor: string;
  action: string;
  target: string;
  result: string;
  severity: 'info' | 'medium' | 'high';
  plane: string;
  sourceIp: string;
  previousHash: string;
  hash: string;
}

export interface AuditQuery {
  actor?: string;
  action?: string;
  target?: string;
  result?: string;
  severity?: string;
  plane?: string;
  sourceIp?: string;
  from?: string;
  to?: string;
}

export interface LicenseStatus {
  state: 'trial' | 'imported' | 'expired' | 'over_limit' | 'disabled';
  source: 'trial' | 'imported' | 'disabled';
  licenseId: string;
  customer: string;
  issuedAt: string;
  expiresAt: string;
  daysRemaining: number;
  maxPipelines: number;
  managedPipelines: number;
  remainingPipelines: number;
  valid: boolean;
  canAddPipeline: boolean;
  message: string;
}

export interface AuditRetention {
  retentionDays: number;
  hotDays: number;
  archiveTarget: string;
  lastArchiveAt: string;
  capacityThreshold: number;
  integrityMode: string;
  status: string;
  queryKeys: string[];
  exportFormats: string[];
}

export interface LoginSettings {
  captchaEnabled: boolean;
  /** the server was started with -disable-captcha, which wins over captchaEnabled */
  captchaForcedOff: boolean;
  updatedAt?: string;
  updatedBy?: string;
}

export interface AuditBackupPolicy {
  enabled: boolean;
  schedule: string;
  target: string;
  lastBackupAt: string;
  lastRestoreTestAt: string;
  rpoHours: number;
  encryption: string;
  integrityMode: string;
  status: string;
}

export interface AuditIntegrity {
  mode: string;
  algorithm: string;
  status: string;
  headHash: string;
  tailHash: string;
  verifiedEntries: number;
  brokenAt: string;
  lastSealedAt: string;
}

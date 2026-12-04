// Copyright 2026 TenSafe, Inc.

package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	metadb "dbnginx-web/backend/internal/database"
	"dbnginx-web/backend/internal/model"
)

var (
	ErrCannotDisableCurrentUser = errors.New("cannot disable current user")
)

type AuditExport struct {
	ContentType string
	Filename    string
	Data        []byte
}

const (
	securityCounterAPIRequests       = "security_product_api_requests_total"
	securityCounterAPIGuardBlocked   = "security_product_api_guard_block_total"
	securityCounterAPIRateLimited    = "security_product_api_guard_rate_limited_total"
	securityCounterSQLInjectionBlock = "security_product_api_guard_sql_injection_block_total"
	securityCounterXSSBlock          = "security_product_api_guard_xss_block_total"
	securityCounterTraversalBlock    = "security_product_api_guard_path_traversal_block_total"
	securityCounterAPIWAFInspect     = "security_product_api_waf_inspect_total"
	securityCounterAPIWAFMatched     = "security_product_api_waf_match_total"
	securityCounterAPIWAFBlocked     = "security_product_api_waf_block_total"
	securityCounterAPIWAFError       = "security_product_api_waf_error_total"
	securityCounterAPIWAFFailOpen    = "security_product_api_waf_fail_open_total"
)

const (
	governanceTimeLayout = "2006-01-02 15:04:05"
)

type Store struct {
	mu                sync.RWMutex
	overview          model.Overview
	prom              model.PrometheusOverview
	services          []model.ServiceInstance
	routes            []model.Route
	policies          []model.Policy
	policyRules       []model.PolicyRule
	protection        model.ProtectionOverview
	audit             []model.AuditEntry
	admin             []model.AdminEndpoint
	governance        model.GovernanceSummary
	control           model.ControlPlaneOverview
	auditRetention    model.AuditRetention
	auditBackup       model.AuditBackupPolicy
	roles             map[string]model.Role
	users             map[string]account
	passwordHistory   map[string][]model.PasswordHistory
	mfaSetups         map[string]mfaSetupRecord
	sessions          map[string]sessionRecord
	captchas          map[string]captchaRecord
	captchaDisabled   bool
	loginSettings     model.LoginSettings
	loginAttempts     map[string]loginAttemptRecord
	authProviders     []model.AuthProvider
	pages             []model.PermissionItem
	actions           []model.PermissionItem
	permissions       []model.PermissionItem
	storage           model.StorageInfo
	repository        *metadb.Repository
	prometheus        *prometheusReader
	apiWAF            model.APIWAFRuntime
	securityCounters  map[string]int
	securityUpdatedAt string
	licenseManager    LicensePolicy
}

func NewStore(storage model.StorageInfo) *Store {
	now := time.Now()
	roles := demoRoles()
	accounts := demoAccounts(roles)
	store := &Store{
		roles: roles,
		users: accounts,
		passwordHistory: passwordHistoryFromAccounts(
			accountRecords(accounts),
			"seed",
			"builtin-seed",
		),
		mfaSetups:      map[string]mfaSetupRecord{},
		sessions:       map[string]sessionRecord{},
		captchas:       map[string]captchaRecord{},
		loginAttempts:  map[string]loginAttemptRecord{},
		authProviders:  demoProviders(),
		pages:          demoPages(),
		actions:        demoActions(),
		permissions:    demoPermissionCatalog(),
		storage:        storage,
		control:        demoControlPlane(),
		auditRetention: demoAuditRetention(),
		auditBackup:    demoAuditBackupPolicy(),
		loginSettings:  model.LoginSettings{CaptchaEnabled: true},
		protection:     demoProtectionOverview(now),
		apiWAF:         demoAPIWAFRuntime(),
		securityCounters: map[string]int{
			securityCounterAPIRequests:       0,
			securityCounterAPIGuardBlocked:   0,
			securityCounterAPIRateLimited:    0,
			securityCounterSQLInjectionBlock: 0,
			securityCounterXSSBlock:          0,
			securityCounterTraversalBlock:    0,
			securityCounterAPIWAFInspect:     0,
			securityCounterAPIWAFMatched:     0,
			securityCounterAPIWAFBlocked:     0,
			securityCounterAPIWAFError:       0,
			securityCounterAPIWAFFailOpen:    0,
		},
		securityUpdatedAt: now.Format(time.RFC3339),
		overview: model.Overview{
			GeneratedAt: now.Format(time.RFC3339),
			Metrics: []model.Metric{
				{Label: "职责面", Value: "3", Delta: "管理 / 控制 / 审计", Tone: "good"},
				{Label: "账号基线", Value: "5", Delta: "内置角色样板", Tone: "info"},
				{Label: "待审批", Value: "2", Delta: "权限 / 发布动作", Tone: "warn"},
				{Label: "审计事件", Value: "128", Delta: "哈希链保护", Tone: "good"},
				{Label: "合规缺口", Value: "2", Delta: "生产化收敛项", Tone: "warn"},
			},
			Traffic: []model.SeriesPoint{
				{Label: "00:00", Value: 27}, {Label: "03:00", Value: 31}, {Label: "06:00", Value: 25},
				{Label: "09:00", Value: 48}, {Label: "12:00", Value: 54}, {Label: "15:00", Value: 69},
				{Label: "18:00", Value: 62}, {Label: "21:00", Value: 74},
			},
			Blocks: []model.SeriesPoint{
				{Label: "认证失败", Value: 840}, {Label: "越权访问", Value: 316}, {Label: "高危变更", Value: 188},
				{Label: "配置校验", Value: 92}, {Label: "导出审计", Value: 63},
			},
			Regions: []model.RegionStat{
				{Name: "管理面事件", Value: 12800}, {Name: "控制面事件", Value: 8600},
				{Name: "审计面事件", Value: 4200}, {Name: "系统设置事件", Value: 2100},
			},
			Risks: []model.RiskEvent{
				{Name: "高权限账号待复核", Count: 18, Severity: "high"},
				{Name: "审计备份待演练", Count: 7, Severity: "medium"},
				{Name: "发布签名待接入", Count: 2, Severity: "high"},
			},
		},
		prom: model.PrometheusOverview{
			ScrapeEndpoint: "http://127.0.0.1:18082/metrics",
			JobName:        "security-product-framework",
			LastScrape:     "12s ago",
			Status:         "fallback",
			Source:         "demo",
			Metrics: []model.PrometheusMetric{
				{
					Name:        "up",
					Query:       "sum(up)",
					Unit:        "target",
					Value:       "4",
					Trend:       "+8.2%",
					Severity:    "info",
					Description: "Prometheus 当前可用采集目标数量，用于确认指标链路基础状态。",
					Series:      []model.SeriesPoint{{Label: "00:00", Value: 3200}, {Label: "04:00", Value: 2840}, {Label: "08:00", Value: 3980}, {Label: "12:00", Value: 4210}, {Label: "16:00", Value: 4715}},
				},
				{
					Name:        "security_product_api_requests_total",
					Query:       "increase(security_product_api_requests_total[5m])",
					Unit:        "req",
					Value:       "37",
					Trend:       "-3.1%",
					Severity:    "warn",
					Description: "管理 API 请求量，用于观察认证、控制、审计接口的访问趋势。",
					Series:      []model.SeriesPoint{{Label: "00:00", Value: 12}, {Label: "04:00", Value: 18}, {Label: "08:00", Value: 22}, {Label: "12:00", Value: 49}, {Label: "16:00", Value: 37}},
				},
				{
					Name:        "security_product_audit_events_total",
					Query:       "increase(security_product_audit_events_total[10m])",
					Unit:        "event",
					Value:       "0",
					Trend:       "stable",
					Severity:    "good",
					Description: auditCounterDescription,
					Series:      []model.SeriesPoint{{Label: "00:00", Value: 0}, {Label: "04:00", Value: 0}, {Label: "08:00", Value: 1}, {Label: "12:00", Value: 0}, {Label: "16:00", Value: 0}},
				},
				{
					Name:        "security_product_api_guard_block_total",
					Query:       "increase(security_product_api_guard_block_total[5m])",
					Unit:        "block",
					Value:       "3",
					Trend:       "+1",
					Severity:    "risk",
					Description: "API Guard 阻断计数，用于确认管理面自身安全防护是否持续生效。",
					Series:      []model.SeriesPoint{{Label: "00:00", Value: 0}, {Label: "04:00", Value: 1}, {Label: "08:00", Value: 1}, {Label: "12:00", Value: 2}, {Label: "16:00", Value: 3}},
				},
				{
					Name:        "security_product_api_waf_block_total",
					Query:       "increase(security_product_api_waf_block_total[5m])",
					Unit:        "block",
					Value:       "0",
					Trend:       "ready",
					Severity:    "info",
					Description: "外部 API WAF sidecar 阻断计数；未启用 sidecar 时保持为 0。",
					Series:      []model.SeriesPoint{{Label: "00:00", Value: 0}, {Label: "04:00", Value: 0}, {Label: "08:00", Value: 0}, {Label: "12:00", Value: 0}, {Label: "16:00", Value: 0}},
				},
			},
		},
		services: []model.ServiceInstance{},
		routes:   []model.Route{},
		policies: []model.Policy{
			{ID: "pol-finance", Name: "发布门禁基线", Scope: "控制面发布", Mode: "block", Rules: 128, Status: "enabled", UpdatedAt: "2026-07-05 16:42"},
			{ID: "pol-audit", Name: "审计留痕基线", Scope: "审计面证据", Mode: "observe", Rules: 86, Status: "enabled", UpdatedAt: "2026-07-05 13:12"},
			{ID: "pol-shadow", Name: "临时授权基线", Scope: "权限治理", Mode: "review", Rules: 42, Status: "enabled", UpdatedAt: "2026-07-04 20:06"},
		},
		policyRules: []model.PolicyRule{
			{ID: "rule-sqli-core", PolicyID: "pol-finance", Name: "生产发布审批", Category: "发布控制", Match: "release.stage == 'prod' and risk == 'high'", Action: "require audit-admin approval", Effect: "审批", Priority: 10, Status: "enabled", Owner: "安全操作员", Risk: "high", UpdatedAt: "2026-07-05 16:42"},
			{ID: "rule-tenant-rewrite", PolicyID: "pol-finance", Name: "配置签名校验", Category: "发布控制", Match: "release.manifest.signature missing", Action: "block + audit(high)", Effect: "阻断", Priority: 30, Status: "enabled", Owner: "安全操作员", Risk: "medium", UpdatedAt: "2026-07-05 16:18"},
			{ID: "rule-watermark", PolicyID: "pol-audit", Name: "审计导出留痕", Category: "审计增强", Match: "action == 'audit.export'", Action: "record hash-chain evidence", Effect: "观测", Priority: 40, Status: "enabled", Owner: "安全审计员", Risk: "low", UpdatedAt: "2026-07-05 13:12"},
			{ID: "rule-shadow-readonly", PolicyID: "pol-shadow", Name: "临时权限到期", Category: "访问控制", Match: "permission.grant.expires_at < now", Action: "revoke + audit", Effect: "回收", Priority: 20, Status: "enabled", Owner: "安全操作员", Risk: "medium", UpdatedAt: "2026-07-04 20:06"},
			{ID: "rule-breakglass", PolicyID: "pol-finance", Name: "应急变更门禁", Category: "审批控制", Match: "change.ticket startsWith 'INC-' and ttl < 30m", Action: "require audit-admin approval", Effect: "审批", Priority: 5, Status: "paused", Owner: "系统管理员", Risk: "high", UpdatedAt: "2026-07-05 10:08"},
		},
		audit: []model.AuditEntry{
			{ID: "au-10021", At: "2026-07-05 17:26:08", Actor: "secadmin", Action: "发布配置", Target: "安全产品母版基线", Result: "success", Severity: "info", Plane: "控制面", SourceIP: "192.0.2.10"},
			{ID: "au-10020", At: "2026-07-05 17:12:44", Actor: "system", Action: "拦截高危载荷", Target: "/api/auth/login", Result: "blocked", Severity: "high", Plane: "审计面", SourceIP: "192.0.2.11"},
			{ID: "au-10019", At: "2026-07-05 16:58:31", Actor: "release-gate", Action: "配置校验失败", Target: "release-manifest", Result: "failed", Severity: "medium", Plane: "控制面", SourceIP: "192.0.2.12"},
			{ID: "au-10018", At: "2026-07-05 16:34:12", Actor: "operator", Action: "临时权限回收", Target: "action:config.rollback", Result: "success", Severity: "info", Plane: "管理面", SourceIP: "192.0.2.13"},
		},
		admin: []model.AdminEndpoint{
			{Path: "/health", Method: "GET", Group: "运行态", Description: "进程健康检查", Risk: "safe"},
			{Path: "/ready", Method: "GET", Group: "运行态", Description: "运行时就绪检查", Risk: "safe"},
			{Path: "/stats", Method: "GET", Group: "监控", Description: "高层计数、审计和后端压力", Risk: "safe"},
			{Path: "/metrics", Method: "GET", Group: "监控", Description: "Prometheus 采集入口", Risk: "safe"},
			{Path: "/api/auth/me", Method: "GET", Group: "认证", Description: "当前会话与账号权限", Risk: "private"},
			{Path: "/api/control-plane", Method: "GET", Group: "控制面", Description: controlPlaneAdminDescription, Risk: "private"},
			configDraftAdminEndpoint(),
			releaseEvidenceAdminEndpoint(),
			{Path: "/api/protection", Method: "GET", Group: "防护", Description: "管理端防护运行态和 WAF 接入状态", Risk: "private"},
			{Path: "/api/audit/export", Method: "GET", Group: "审计", Description: "导出审计证据", Risk: "private"},
			{Path: "/api/audit", Method: "GET", Group: "审计", Description: "按条件查询审计事件", Risk: "private"},
		},
		governance: model.GovernanceSummary{
			Planes: []model.GovernancePlane{
				{ID: "system", Name: "系统管理权", Kind: "管理面", OwnerRole: "系统管理员", Description: "账号、认证源、存储和系统参数维护。", Boundary: "不能发布策略，不能删除或篡改审计。", Status: "enforced", Permissions: []string{"page:users", "page:settings", "page:control", "action:user.manage", "action:storage.configure", "action:config.validate"}, Controls: []string{"登录验证码", "角色授权", "数据库连接状态"}},
				{ID: "security", Name: "安全管理权", Kind: "控制面", OwnerRole: "安全操作员", Description: "配置草稿、发布计划、发布门禁、回滚点和安全基线维护。", Boundary: "不能管理账号，高风险发布和基线变更需要审计确认。", Status: "enforced", Permissions: []string{"page:control", "page:metrics", "action:config.validate", "action:config.publish", "action:config.rollback"}, Controls: []string{"配置版本", "发布门禁", "发布回滚", "Prometheus 查询", "API 风险分级"}},
				{ID: "audit", Name: "审计监督权", Kind: "审计面", OwnerRole: "安全审计员", Description: "独立查看安全事件、管理操作轨迹和导出证据。", Boundary: "只读监督，不具备控制面和账号变更权限。", Status: "enforced", Permissions: []string{"page:audit", "data:audit.read", "action:audit.export", "action:audit.retention.configure"}, Controls: []string{"不可变事件流", "高危操作留痕", "发布证据", "备份恢复演练"}},
			},
			Boundaries: []model.DutyBoundary{
				{ID: "bd-users-policy", From: "系统管理权", To: "安全管理权", Rule: "账号与发布分离", Enforcement: "系统管理员没有生产发布权限", Status: "active"},
				{ID: "bd-policy-audit", From: "安全管理权", To: "审计监督权", Rule: "高风险发布需审计确认", Enforcement: "risk=high 的发布动作进入审批队列", Status: "active"},
				{ID: "bd-audit-change", From: "审计监督权", To: "管理面", Rule: "审计只读不可变更控制面配置", Enforcement: "安全审计员不具备控制面写权限", Status: "active"},
			},
			PendingApprovals: []model.ApprovalItem{
				{ID: "ap-20260705-01", RuleID: "release-prod", Change: "生产发布申请", Requester: "secadmin", RequiredRole: "安全审计员", DesiredStatus: "approved", Status: "waiting", Age: "18m", CreatedAt: "2026-07-05 17:44:00"},
				{ID: "ap-20260705-02", RuleID: "baseline-hardening", Change: "安全基线变更申请", Requester: "sysadmin", RequiredRole: "安全操作员", DesiredStatus: "enabled", Status: "reviewing", Age: "42m", CreatedAt: "2026-07-05 17:20:00"},
			},
		},
	}
	store.admin = slices.DeleteFunc(store.admin, func(endpoint model.AdminEndpoint) bool { return endpoint.Path == "" })
	store.initAccessGovernance()
	store.audit = sealAuditChain(store.audit)
	return store
}

func (s *Store) UseLicenseManager(manager LicensePolicy) {
	s.mu.Lock()
	s.licenseManager = manager
	s.mu.Unlock()
}

func (s *Store) LicenseStatus(pipelines int) model.LicenseStatus {
	s.mu.RLock()
	manager := s.licenseManager
	s.mu.RUnlock()
	if manager == nil {
		return model.LicenseStatus{State: "disabled", Valid: true, CanAddPipeline: true, Message: "授权控制未启用"}
	}
	return manager.Status(pipelines)
}

func (s *Store) CheckLicenseValidity() error {
	s.mu.RLock()
	manager := s.licenseManager
	s.mu.RUnlock()
	if manager == nil {
		return nil
	}
	return manager.CheckValidity()
}

func (s *Store) CheckLicense(pipelines int) error {
	s.mu.RLock()
	manager := s.licenseManager
	s.mu.RUnlock()
	if manager == nil {
		return nil
	}
	return manager.Check(pipelines)
}

func (s *Store) ImportLicense(content []byte, actor, sourceIP string, pipelines int) (model.LicenseStatus, error) {
	s.mu.RLock()
	manager := s.licenseManager
	repository := s.repository
	s.mu.RUnlock()
	if manager == nil {
		return model.LicenseStatus{}, ErrLicenseInvalid
	}
	if _, err := manager.Import(content); err != nil {
		return model.LicenseStatus{}, err
	}
	status := manager.Status(pipelines)
	now := time.Now()
	entry := model.AuditEntry{
		ID: fmt.Sprintf("au-license-%d", now.UnixNano()), At: now.Format(governanceTimeLayout), Actor: actor,
		Action: "license.import", Target: status.LicenseID, Result: "success", Severity: "high", Plane: "管理面", SourceIP: sourceIP,
	}
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.SaveAuditEntry(context.Background(), entry); err != nil {
			return model.LicenseStatus{}, fmt.Errorf("保存授权导入审计: %w", err)
		}
	}
	s.mu.Lock()
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	s.mu.Unlock()
	return status, nil
}

func (s *Store) Health() model.Health {
	return model.Health{Status: "ok"}
}

func (s *Store) Overview() model.Overview {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.overview
}

func (s *Store) Prometheus() model.PrometheusOverview {
	return s.PrometheusContext(context.Background())
}

func (s *Store) PrometheusContext(ctx context.Context) model.PrometheusOverview {
	s.mu.RLock()
	overview := clonePrometheusOverview(s.prom)
	reader := s.prometheus
	if reader == nil {
		s.mu.RUnlock()
		return overview
	}
	s.mu.RUnlock()
	return reader.read(ctx, overview)
}

func (s *Store) UsePrometheus(cfg PrometheusConfig) error {
	reader, err := newPrometheusReader(cfg)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prometheus = reader
	if cfg.JobName != "" {
		s.prom.JobName = cfg.JobName
	}
	if reader != nil {
		s.prom.Source = reader.baseURL
		s.prom.ScrapeEndpoint = reader.baseURL + "/api/v1/query"
		s.prom.Status = "configured"
	}
	return nil
}

func (s *Store) QueryPrometheus(ctx context.Context, expression string) (model.PrometheusQueryResult, error) {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return model.PrometheusQueryResult{}, errors.New("prometheus query is required")
	}

	s.mu.RLock()
	reader := s.prometheus
	source := s.prom.Source
	if reader == nil {
		s.mu.RUnlock()
		return model.PrometheusQueryResult{
			Query:  expression,
			Source: source,
			Status: "not-configured",
		}, nil
	}
	source = reader.baseURL
	s.mu.RUnlock()

	samples, err := reader.querySamples(ctx, expression)
	if err != nil {
		return model.PrometheusQueryResult{
			Query:  expression,
			Source: source,
			Status: "read-error",
		}, nil
	}
	return model.PrometheusQueryResult{
		Query:   expression,
		Source:  source,
		Status:  "success",
		Samples: samples,
	}, nil
}

func (s *Store) AdminEndpoints() []model.AdminEndpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.AdminEndpoint(nil), s.admin...)
}

func (s *Store) Services() []model.ServiceInstance {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.ServiceInstance(nil), s.services...)
}

func (s *Store) RestartService(id string) (model.ServiceInstance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.services {
		if s.services[i].ID == id {
			s.services[i].Status = "restarting"
			s.services[i].LastCheck = "just now"
			return s.services[i], nil
		}
	}
	return model.ServiceInstance{}, errors.New("service not found")
}

func (s *Store) Routes() []model.Route {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.Route(nil), s.routes...)
}

func (s *Store) Policies() []model.Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	policies := append([]model.Policy(nil), s.policies...)
	counts := map[string]int{}
	for _, rule := range s.policyRules {
		counts[rule.PolicyID]++
	}
	for i := range policies {
		policies[i].Rules = counts[policies[i].ID]
	}
	return policies
}

func (s *Store) PolicyRules() []model.PolicyRule {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.PolicyRule(nil), s.policyRules...)
}

func (s *Store) Protection() model.ProtectionOverview {
	s.mu.RLock()
	defer s.mu.RUnlock()
	overview := cloneProtectionOverview(s.protection)
	overview.Runtime = s.protectionRuntimeLocked()
	return overview
}

func (s *Store) UseAPIWAFRuntime(runtime model.APIWAFRuntime) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apiWAF = runtime
	s.securityUpdatedAt = time.Now().Format(time.RFC3339)
}

func (s *Store) ComplianceBaseline() model.ComplianceBaseline {
	s.mu.RLock()
	defer s.mu.RUnlock()

	controls := s.complianceControlsLocked()
	assessmentItems := s.complianceAssessmentItemsLocked(controls)
	return model.ComplianceBaseline{
		UpdatedAt:       s.securityUpdatedAt,
		Summary:         complianceSummary(controls),
		Controls:        controls,
		AssessmentItems: assessmentItems,
	}
}

func (s *Store) complianceControlsLocked() []model.ComplianceControl {
	passwordPolicy := demoPasswordPolicy()
	sessionPolicy := demoSessionPolicy()
	sessionPolicy.CaptchaEnabled = !s.captchaOffLocked()
	passwordStats := passwordLifecycleStatsLocked(s.users, s.passwordHistory, passwordPolicy, time.Now())
	identityStatus := "pass"
	identityCaptchaStatus := "ready"
	identityRemediation := "保持验证码、失败锁定、密码复杂度、密码历史、过期轮换、MFA/TOTP 和账号状态审计开启。"
	if !sessionPolicy.CaptchaEnabled {
		identityStatus = "warn"
		identityCaptchaStatus = "warn"
		identityRemediation = "生产环境应启用登录验证码，并推动高权限账号启用 MFA/TOTP，保留失败锁定、密码轮换和登录审计证据。"
	}

	storageStatus := "pass"
	storageRisk := "low"
	storageEvidenceStatus := "ready"
	storageRemediation := "保持元数据库连接巡检、备份和访问审计。"
	if strings.EqualFold(s.storage.Status, "memory") || strings.EqualFold(s.storage.Driver, "memory") || strings.TrimSpace(s.storage.DSN) == "" {
		storageStatus = "warn"
		storageRisk = "medium"
		storageEvidenceStatus = "warn"
		storageRemediation = "生产基线应切换 MySQL、PostgreSQL 或 modernc SQLite 持久化存储，并纳入备份和权限控制。"
	}

	jsStatus := "planned"
	jsEvidenceStatus := "planned"
	jsRemediation := "接入前端构建摘要、source map 泄漏检查和浏览器 smoke 证据。"
	if s.protection.JSHardening.Status == "ready" {
		jsStatus = "pass"
		jsEvidenceStatus = "ready"
		jsRemediation = "保持构建清单、source map 泄漏检查和浏览器 smoke 作为生产发布阻断门禁。"
	}
	for _, capability := range s.protection.Capabilities {
		if capability.ID == "frontend-integrity" {
			if jsStatus != "pass" {
				jsStatus = capability.Status
			}
			if jsStatus == "enabled" || jsStatus == "ready" {
				jsEvidenceStatus = "ready"
				jsRemediation = "保持构建清单、回滚包和发布验收记录。"
			}
			break
		}
	}

	backupStatus := "pass"
	backupRisk := "high"
	backupEvidenceStatus := "ready"
	backupRemediation := "保持审计备份任务、加密存储、完整性校验和恢复演练记录。"
	if !s.auditBackup.Enabled || strings.TrimSpace(s.auditBackup.Target) == "" {
		backupStatus = "warn"
		backupRisk = "high"
		backupEvidenceStatus = "warn"
		backupRemediation = "生产环境必须启用审计备份，并配置外部备份目标、加密和恢复演练。"
	}
	onboardingChecks := 0
	for _, plan := range s.protection.Onboarding {
		onboardingChecks += len(plan.Checks)
	}

	return []model.ComplianceControl{
		{
			ID:          "identity-authentication",
			Domain:      "身份鉴别",
			Requirement: "管理台必须对登录用户进行唯一身份标识、口令策略校验、失败锁定、验证码和双因子鉴别防护。",
			Standard:    "GB/T 22239-2019 安全计算环境；GB 42250-2022 网络安全专用产品安全能力",
			Status:      identityStatus,
			Risk:        "high",
			OwnerRole:   "系统管理员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "policy", Source: fmt.Sprintf("password.min=%d history=%d expires=%dd", passwordPolicy.MinLength, passwordPolicy.History, passwordPolicy.ExpiresDays), Status: "ready"},
				{Kind: "history", Source: fmt.Sprintf("password_history users=%d entries=%d", passwordStats.HistoryUsers, passwordStats.HistoryEntries), Status: "ready"},
				{Kind: "rotation", Source: fmt.Sprintf("must_change=%d expired=%d", passwordStats.MustChange, passwordStats.Expired), Status: "ready"},
				{Kind: "mfa", Source: fmt.Sprintf("totp issuer=%s enabled_users=%d drift=±%d", sessionPolicy.MFAIssuer, passwordStats.MFAEnabled, sessionPolicy.MFADriftSteps), Status: "ready"},
				{Kind: "runtime", Source: fmt.Sprintf("captcha=%t ttl=%dm", sessionPolicy.CaptchaEnabled, sessionPolicy.CaptchaTTLMinutes), Status: identityCaptchaStatus},
				{Kind: "audit", Source: "auth.login.success / auth.login.failure / auth.password.change / auth.password.expired / auth.mfa.enable", Status: "ready"},
			},
			Remediation: identityRemediation,
		},
		{
			ID:          "access-control",
			Domain:      "访问控制",
			Requirement: "账号、页面、数据和高风险动作必须按系统管理、安全管理、安全审计三权分离授权。",
			Standard:    "GB/T 22239-2019 访问控制；GB/T 28448-2019 测评要求",
			Status:      "pass",
			Risk:        "high",
			OwnerRole:   "系统管理员",
			Evidence: append([]model.ComplianceEvidence{
				{Kind: "rbac", Source: fmt.Sprintf("roles=%d pages=%d actions=%d permissions=%d", len(s.roles), len(s.pages), len(s.actions), len(s.permissions)), Status: "ready"},
				{Kind: "control", Source: "authorize(page:*) / authorize(action:*)", Status: "ready"},
				{Kind: "approval", Source: "high-risk permissions require approval flag", Status: "ready"},
			}, s.accessGovernanceEvidenceLocked()...),
			Remediation: accessControlRemediation,
		},
		{
			ID:          "audit-accountability",
			Domain:      "安全审计",
			Requirement: "登录、配置、发布、导出、拦截和留存配置变更必须形成可查询、可导出的审计证据。",
			Standard:    "GB/T 22239-2019 安全审计；GB/T 28448-2019 测评要求",
			Status:      "pass",
			Risk:        "high",
			OwnerRole:   "安全审计员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "retention", Source: fmt.Sprintf("%dd hot=%dd integrity=%s", s.auditRetention.RetentionDays, s.auditRetention.HotDays, s.auditRetention.IntegrityMode), Status: "ready"},
				{Kind: "backup", Source: fmt.Sprintf("%s rpo=%dh", s.auditBackup.Target, s.auditBackup.RPOHours), Status: backupEvidenceStatus},
				{Kind: "api", Source: "/api/audit /api/audit/export /api/audit/retention /api/audit/backup /api/audit/integrity", Status: "ready"},
				{Kind: "audit", Source: "audit.retention.change / audit.backup.change / api.request.blocked", Status: "ready"},
				{Kind: "integrity", Source: "sha256-v1 previousHash/hash chain", Status: auditIntegritySummary(s.audit, s.auditRetention.IntegrityMode).Status},
			},
			Remediation: "生产环境应开启归档完整性校验，并定期抽样验证审计导出可读性。",
		},
		{
			ID:          "audit-backup-recovery",
			Domain:      "安全审计",
			Requirement: "审计记录必须具备外部备份、加密保护、完整性校验和恢复演练证据。",
			Standard:    "GB/T 22239-2019 安全审计；GB 42250-2022 自身安全审计和安全保障要求",
			Status:      backupStatus,
			Risk:        backupRisk,
			OwnerRole:   "安全审计员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "policy", Source: fmt.Sprintf("enabled=%t schedule=%s", s.auditBackup.Enabled, s.auditBackup.Schedule), Status: backupEvidenceStatus},
				{Kind: "target", Source: s.auditBackup.Target, Status: backupEvidenceStatus},
				{Kind: "crypto", Source: s.auditBackup.Encryption + " / " + s.auditBackup.IntegrityMode, Status: backupEvidenceStatus},
				{Kind: "restore-test", Source: s.auditBackup.LastRestoreTestAt, Status: backupEvidenceStatus},
			},
			Remediation: backupRemediation,
		},
		configurationGovernanceCheck(s.control),
		{
			ID:          "self-api-protection",
			Domain:      "API 防护",
			Requirement: "管理 API 入口必须限制跨域、请求体、访问频率和高危载荷，并能输出运行证据。",
			Standard:    "GB 42250-2022 网络安全专用产品安全能力；GB/T 22239-2019 入侵防范",
			Status:      "pass",
			Risk:        "medium",
			OwnerRole:   "安全操作员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "code", Source: "backend/internal/api/middleware.go", Status: "ready"},
				{Kind: "guard", Source: fmt.Sprintf("admin_endpoints=%d runtime_checks=%d", len(s.admin), onboardingChecks), Status: "ready"},
				{Kind: "metric", Source: "/metrics security_product_api_guard_*", Status: "ready"},
				{Kind: "audit", Source: "api.request.blocked", Status: "ready"},
			},
			Remediation: "接入生产反向代理后同步校验安全响应头、真实来源 IP 和限速窗口。",
		},
		{
			ID:          "sql-injection-protection",
			Domain:      "SQL 注入防护",
			Requirement: "元数据库访问不得拼接用户输入，管理 API 应对注入载荷阻断并留痕。",
			Standard:    "GB 42250-2022 网络安全专用产品安全能力；GB/T 22239-2019 恶意代码和攻击防范",
			Status:      "pass",
			Risk:        "high",
			OwnerRole:   "安全操作员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "code", Source: "backend/internal/database/repository.go placeholders", Status: "ready"},
				{Kind: "runtime", Source: "API Guard sql-injection detector", Status: "ready"},
				{Kind: "test", Source: "APIGuardBlocksSuspiciousLoginPayloadAndAudits", Status: "ready"},
			},
			Remediation: "新增 repository 方法必须使用占位符和白名单字段映射，并补 SQL 注入回归测试。",
		},
		{
			ID:          "js-hardening",
			Domain:      "前端完整性",
			Requirement: "管理台前端产物应具备安全响应头、构建清单、泄漏检查和发布验收证据。",
			Standard:    "GB 42250-2022 网络安全专用产品安全能力；GB/T 22239-2019 数据完整性与通信安全",
			Status:      jsStatus,
			Risk:        "medium",
			OwnerRole:   "安全操作员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "header", Source: "CSP / X-Frame-Options / X-Content-Type-Options", Status: "ready"},
				{Kind: "artifact", Source: "frontend integrity manifest", Status: jsEvidenceStatus},
				{Kind: "test", Source: "browser smoke + source map check", Status: jsEvidenceStatus},
			},
			Remediation: jsRemediation,
		},
		{
			ID:          "metrics-observability",
			Domain:      "监控取证",
			Requirement: "管理端和产品分支运行态指标统一进入 Prometheus，管理端仅通过只读查询展示。",
			Standard:    "GB/T 22239-2019 集中管控；GB/T 28448-2019 测评取证",
			Status:      "pass",
			Risk:        "medium",
			OwnerRole:   "系统管理员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "metric", Source: "component / collector -> prometheus -> management", Status: "ready"},
				{Kind: "api", Source: "/api/metrics/prometheus/query", Status: "ready"},
				{Kind: "endpoint", Source: "/metrics", Status: "ready"},
			},
			Remediation: "生产环境限制 Prometheus 和 /metrics 的网络访问范围，并固定 PromQL 白名单或查询审计。",
		},
		{
			ID:          "metadata-storage",
			Domain:      "元数据持久化",
			Requirement: "账号、角色、配置版本、审计留存和策略数据必须可持久化、可备份、可恢复。",
			Standard:    "GB/T 22239-2019 数据备份恢复；GB/T 28448-2019 测评要求",
			Status:      storageStatus,
			Risk:        storageRisk,
			OwnerRole:   "系统管理员",
			Evidence: []model.ComplianceEvidence{
				{Kind: "storage", Source: fmt.Sprintf("driver=%s status=%s dsn=%s", s.storage.Driver, s.storage.Status, storageDSNEvidence(s.storage.DSN)), Status: storageEvidenceStatus},
				{Kind: "support", Source: strings.Join(s.storage.Supported, " / "), Status: "ready"},
				{Kind: "driver", Source: "modernc.org/sqlite pure Go SQLite", Status: "ready"},
			},
			Remediation: storageRemediation,
		},
	}
}

func complianceSummary(controls []model.ComplianceControl) []model.Metric {
	counts := map[string]int{}
	evidence := 0
	for _, control := range controls {
		counts[control.Status]++
		evidence += len(control.Evidence)
	}
	return []model.Metric{
		{Label: "通过控制点", Value: fmt.Sprintf("%d", counts["pass"]+counts["enabled"]), Delta: "可作为当前基线证据", Tone: "good"},
		{Label: "待整改", Value: fmt.Sprintf("%d", counts["warn"]), Delta: "生产前需要关闭风险", Tone: "warn"},
		{Label: "规划中", Value: fmt.Sprintf("%d", counts["planned"]), Delta: "进入后续里程碑", Tone: "info"},
		{Label: "证据项", Value: fmt.Sprintf("%d", evidence), Delta: "策略 / 审计 / 指标 / 代码", Tone: "info"},
	}
}

func (s *Store) complianceAssessmentItemsLocked(controls []model.ComplianceControl) []model.ComplianceAssessmentItem {
	controlMap := map[string]model.ComplianceControl{}
	for _, control := range controls {
		controlMap[control.ID] = control
	}
	statusFor := func(ids ...string) string {
		status := "pass"
		for _, id := range ids {
			control, ok := controlMap[id]
			if !ok {
				return "planned"
			}
			if control.Status == "warn" || control.Status == "risk" || control.Status == "failed" {
				return "warn"
			}
			if control.Status == "planned" && status != "warn" {
				status = "planned"
			}
		}
		return status
	}
	evidenceFor := func(ids ...string) []model.ComplianceEvidence {
		evidence := []model.ComplianceEvidence{}
		for _, id := range ids {
			control, ok := controlMap[id]
			if !ok {
				continue
			}
			evidence = append(evidence, model.ComplianceEvidence{Kind: "control", Source: id, Status: control.Status})
			evidence = append(evidence, control.Evidence...)
		}
		return compactComplianceEvidence(evidence, 6)
	}

	return []model.ComplianceAssessmentItem{
		{
			ID:          "gbt20281-db-application-access",
			Standard:    "GB/T 20281-2020",
			Clause:      "7.2.3.3.2 数据库应用",
			Domain:      "数据库应用访问控制",
			Object:      "产品分支数据访问策略",
			Plane:       "控制面",
			Requirement: "按应用、运维工具、数据库用户、库表字段、SQL 关键字、返回内容和影响/返回行数设置访问控制策略。",
			Status:      "warn",
			Risk:        "high",
			OwnerRole:   "安全操作员",
			ControlIDs:  []string{"sql-injection-protection", "configuration-governance"},
			Evidence:    evidenceFor("sql-injection-protection", "configuration-governance"),
			Gap:         "母版只保留元数据库参数化访问和 API Guard 证据，具体数据库访问策略留给产品分支实现。",
			NextAction:  "产品分支按自身数据访问面补策略维度模型、配置生成器、代表性用例和策略解释证据。",
		},
		{
			ID:          "gbt20281-security-audit",
			Standard:    "GB/T 20281-2020",
			Clause:      "7.2.5.1 安全审计",
			Domain:      "安全审计",
			Object:      "管理面审计与产品分支安全事件",
			Plane:       "审计面",
			Requirement: "记录策略匹配、攻击行为、主体、客体、时间、结果，支持授权查询、导出、六个月以上留存和外部备份。",
			Status:      statusFor("audit-accountability", "audit-backup-recovery"),
			Risk:        "high",
			OwnerRole:   "安全审计员",
			ControlIDs:  []string{"audit-accountability", "audit-backup-recovery"},
			Evidence:    evidenceFor("audit-accountability", "audit-backup-recovery"),
			Gap:         "管理面审计、查询导出、hash-chain、留存和备份策略已具备；产品分支运行审计字段和外部日志服务器由分支接入。",
			NextAction:  "产品分支补安全事件接入、Syslog/日志服务器转发和容量阈值告警。",
		},
		{
			ID:          "gbt20281-identity-authentication",
			Standard:    "GB/T 20281-2020",
			Clause:      "7.3.1 身份识别与鉴别",
			Domain:      "身份鉴别",
			Object:      "管理台用户与远程管理会话",
			Plane:       "管理面",
			Requirement: "用户唯一标识，鉴别信息保密完整，失败处理、空闲超时、口令复杂度、默认口令修改、双因子鉴别和远程管理安全传输。",
			Status:      statusFor("identity-authentication"),
			Risk:        "high",
			OwnerRole:   "系统管理员",
			ControlIDs:  []string{"identity-authentication"},
			Evidence:    evidenceFor("identity-authentication"),
			Gap:         "账号唯一、口令策略、失败锁定、空闲超时、验证码和 TOTP 已具备；生产环境还缺高权限 MFA 强制、HTTPS 强制和来源 IP/CIDR 控制。",
			NextAction:  "补高权限 MFA 强制策略、HTTPS/明文入口关闭配置和登录来源限制。",
		},
		{
			ID:          "gbt20281-management-capability",
			Standard:    "GB/T 20281-2020",
			Clause:      "7.3.2 管理能力",
			Domain:      "管理能力",
			Object:      "三权分离与安全策略管理",
			Plane:       "管理面 / 控制面",
			Requirement: "授权管理员可配置安全参数、查询和修改安全策略、管理审计日志、升级产品、NTP 同步、日志服务器发送，并区分系统管理员/安全操作员/安全审计员。",
			Status:      "warn",
			Risk:        "high",
			OwnerRole:   "系统管理员",
			ControlIDs:  []string{"access-control", "configuration-governance"},
			Evidence:    evidenceFor("access-control", "configuration-governance"),
			Gap:         "三权分离、策略治理、审计管理和配置草稿已具备；NTP、Syslog、升级管理和真实策略有效性检测仍未闭环。",
			NextAction:  "补 NTP/Syslog/升级管理设置、策略有效性检测执行器和发布前测试报告。",
		},
		{
			ID:          "gbt20281-management-audit",
			Standard:    "GB/T 20281-2020",
			Clause:      "7.3.3 管理审计",
			Domain:      "管理审计",
			Object:      "管理员操作与模块异常",
			Plane:       "审计面",
			Requirement: "记录登录注销、系统启动、重要配置变更、管理员增删改、审计日志保存/删除和模块异常，且仅授权管理员可访问日志。",
			Status:      "warn",
			Risk:        "high",
			OwnerRole:   "安全审计员",
			ControlIDs:  []string{"audit-accountability", "access-control"},
			Evidence:    evidenceFor("audit-accountability", "access-control"),
			Gap:         "登录、账号、策略、配置、审批、导出已审计；系统启动、模块异常、审计归档任务执行和事件字典标准化还需补齐。",
			NextAction:  "补 system.start、module.abnormal、audit.archive.run 等事件类型和字段字典。",
		},
		{
			ID:          "gb42250-self-access-control",
			Standard:    "GB 42250-2022",
			Clause:      "自身访问控制 / 自身标识与鉴别",
			Domain:      "自身安全",
			Object:      "管理台自身 API 与页面",
			Plane:       "管理面",
			Requirement: "网络安全专用产品自身应具备身份鉴别、访问控制、权限分离和高风险操作控制。",
			Status:      statusFor("identity-authentication", "access-control"),
			Risk:        "high",
			OwnerRole:   "系统管理员",
			ControlIDs:  []string{"identity-authentication", "access-control"},
			Evidence:    evidenceFor("identity-authentication", "access-control"),
			Gap:         "自身认证、RBAC、审批、临时授权和周期复核已具备；生产前仍需启用验证码和高权限 MFA 强制。",
			NextAction:  "把生产 profile 设置为 captcha=true、high_privilege_mfa=required。",
		},
		{
			ID:          "gb42250-self-audit",
			Standard:    "GB 42250-2022",
			Clause:      "自身安全审计",
			Domain:      "自身安全审计",
			Object:      auditAssessmentObject,
			Plane:       "审计面",
			Requirement: "产品自身关键操作、安全事件和审计数据应可记录、查询、保护、备份和导出。",
			Status:      statusFor("audit-accountability", "audit-backup-recovery"),
			Risk:        "high",
			OwnerRole:   "安全审计员",
			ControlIDs:  []string{"audit-accountability", "audit-backup-recovery"},
			Evidence:    evidenceFor("audit-accountability", "audit-backup-recovery"),
			Gap:         auditAssessmentGap,
			NextAction:  "补审计归档任务、恢复演练附件和外部备份连通性检查。",
		},
		{
			ID:          "gb42250-security-function",
			Standard:    "GB 42250-2022",
			Clause:      "安全功能要求",
			Domain:      "安全功能",
			Object:      "管理面自身防护 / API Guard / 元数据访问",
			Plane:       "控制面",
			Requirement: "网络安全专用产品应具备与产品类别匹配的安全检测、防护、审计和运行证据能力。",
			Status:      statusFor("self-api-protection", "sql-injection-protection", "js-hardening", "metrics-observability"),
			Risk:        "high",
			OwnerRole:   "安全操作员",
			ControlIDs:  []string{"self-api-protection", "sql-injection-protection", "js-hardening", "metrics-observability"},
			Evidence:    evidenceFor("self-api-protection", "sql-injection-protection", "js-hardening", "metrics-observability"),
			Gap:         "母版只提供自身安全防护和接入契约，具体安全功能由产品分支补充。",
			NextAction:  "产品分支接入自身执行器、策略发布、运行事件采集和 Prometheus 查询模板。",
		},
		{
			ID:          "gb42250-communication-security",
			Standard:    "GB 42250-2022",
			Clause:      "通信安全 / 用户信息安全",
			Domain:      "通信安全",
			Object:      "远程管理入口与指标接口",
			Plane:       "管理面",
			Requirement: "远程管理和敏感信息传输应具备保密性、完整性保护，并可关闭不安全明文管理入口。",
			Status:      "warn",
			Risk:        "high",
			OwnerRole:   "系统管理员",
			ControlIDs:  []string{"identity-authentication", "self-api-protection"},
			Evidence:    evidenceFor("identity-authentication", "self-api-protection"),
			Gap:         "已有安全响应头、Cookie 和 API 防护；尚未提供 HTTPS 强制、证书配置、明文入口关闭和 Prometheus 网络访问范围配置。",
			NextAction:  "补 HTTPS/TLS 配置、secure cookie profile、明文入口关闭开关和 /metrics 网络 ACL。",
		},
		{
			ID:          "cert-config-management",
			Standard:    "认证实施细则 / GB 42250-2022",
			Clause:      "配置管理、产品一致性、发布前测试、脆弱性评定、供应链追溯",
			Domain:      "安全保障",
			Object:      "发布包与供应链证据",
			Plane:       "控制面",
			Requirement: "认证产品需要维护配置项列表，变更可追溯，发布前测试覆盖安全功能和自身安全，脆弱性和供应链要素可评定。",
			Status:      "warn",
			Risk:        "high",
			OwnerRole:   "安全操作员",
			ControlIDs:  []string{"configuration-governance", "js-hardening", "metadata-storage"},
			Evidence:    evidenceFor("configuration-governance", "js-hardening", "metadata-storage"),
			Gap:         "发布 manifest、GitRef、checksum、回滚点和 JS 加固门禁已具备；真实 Git provider、签名验签、SBOM、漏洞扫描和供应链清单仍需接入。",
			NextAction:  "接 Git provider、发布签名、SBOM、依赖漏洞扫描和配置项清单导出。",
		},
		{
			ID:          "gbt22239-data-backup-recovery",
			Standard:    "GB/T 22239-2019 / GB/T 28448-2019",
			Clause:      "数据备份恢复 / 测评取证",
			Domain:      "数据备份恢复",
			Object:      "元数据库、审计数据和配置版本",
			Plane:       "管理面 / 审计面",
			Requirement: "账号、配置、策略、审计和证据数据应可持久化、备份、恢复并保留测评证据。",
			Status:      statusFor("metadata-storage", "audit-backup-recovery"),
			Risk:        "medium",
			OwnerRole:   "系统管理员",
			ControlIDs:  []string{"metadata-storage", "audit-backup-recovery"},
			Evidence:    evidenceFor("metadata-storage", "audit-backup-recovery"),
			Gap:         "元数据库多驱动和审计备份策略已具备；当前开发环境仍可能为 memory，生产前必须切换持久化数据库并配置备份演练。",
			NextAction:  "生产 profile 固定 MySQL/PostgreSQL/SQLite DSN，补数据库备份、恢复演练和权限审计。",
		},
	}
}

func compactComplianceEvidence(source []model.ComplianceEvidence, limit int) []model.ComplianceEvidence {
	seen := map[string]bool{}
	result := []model.ComplianceEvidence{}
	for _, evidence := range source {
		key := evidence.Kind + "\x00" + evidence.Source
		if seen[key] {
			continue
		}
		seen[key] = true
		result = append(result, evidence)
		if limit > 0 && len(result) >= limit {
			break
		}
	}
	return result
}

func storageDSNEvidence(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return "memory"
	}
	if len(dsn) > 48 {
		return dsn[:45] + "..."
	}
	return dsn
}

func (s *Store) protectionRuntimeLocked() model.ProtectionRuntimeEvidence {
	return model.ProtectionRuntimeEvidence{
		Status:             "enabled",
		Mode:               "block",
		UpdatedAt:          s.securityUpdatedAt,
		PrometheusEndpoint: "/metrics",
		APIWAF:             cloneAPIWAFRuntime(s.apiWAF),
		Counters:           s.protectionRuntimeCountersLocked(),
		RecentEvents:       s.recentSecurityEventsLocked(5),
	}
}

func (s *Store) protectionRuntimeCountersLocked() []model.ProtectionRuntimeCounter {
	return []model.ProtectionRuntimeCounter{
		{Name: securityCounterAPIRequests, Label: "API 请求", Value: s.securityCounters[securityCounterAPIRequests], Unit: "req", Severity: "info", Description: "进入 /api/** 的受保护请求总数。"},
		{Name: securityCounterAPIGuardBlocked, Label: "载荷阻断", Value: s.securityCounters[securityCounterAPIGuardBlocked], Unit: "block", Severity: "risk", Description: "API Guard 拦截 SQL 注入、XSS、路径穿越等高危载荷。"},
		{Name: securityCounterAPIRateLimited, Label: "限速触发", Value: s.securityCounters[securityCounterAPIRateLimited], Unit: "limit", Severity: "warn", Description: "认证或管理 API 访问频率超过窗口阈值。"},
		{Name: securityCounterSQLInjectionBlock, Label: "SQL 注入", Value: s.securityCounters[securityCounterSQLInjectionBlock], Unit: "block", Severity: "risk", Description: "SQL 注入类载荷阻断计数。"},
		{Name: securityCounterXSSBlock, Label: "XSS", Value: s.securityCounters[securityCounterXSSBlock], Unit: "block", Severity: "risk", Description: "脚本注入和事件处理器注入载荷阻断计数。"},
		{Name: securityCounterTraversalBlock, Label: "路径穿越", Value: s.securityCounters[securityCounterTraversalBlock], Unit: "block", Severity: "warn", Description: "路径穿越类载荷阻断计数。"},
		{Name: securityCounterAPIWAFInspect, Label: "WAF 检测", Value: s.securityCounters[securityCounterAPIWAFInspect], Unit: "req", Severity: "info", Description: "外部 API WAF sidecar 检测请求数。"},
		{Name: securityCounterAPIWAFMatched, Label: "WAF 命中", Value: s.securityCounters[securityCounterAPIWAFMatched], Unit: "match", Severity: "warn", Description: "外部 API WAF 命中规则次数，log 和 block 模式都会计入。"},
		{Name: securityCounterAPIWAFBlocked, Label: "WAF 阻断", Value: s.securityCounters[securityCounterAPIWAFBlocked], Unit: "block", Severity: "risk", Description: "外部 API WAF 在 block 模式下阻断请求数。"},
		{Name: securityCounterAPIWAFError, Label: "WAF 异常", Value: s.securityCounters[securityCounterAPIWAFError], Unit: "err", Severity: "warn", Description: "外部 API WAF sidecar 调用失败次数。"},
		{Name: securityCounterAPIWAFFailOpen, Label: "WAF 放行", Value: s.securityCounters[securityCounterAPIWAFFailOpen], Unit: "open", Severity: "warn", Description: "外部 API WAF 异常时按 fail-open 策略放行次数。"},
	}
}

func (s *Store) recentSecurityEventsLocked(limit int) []model.AuditEntry {
	if limit <= 0 {
		return nil
	}
	events := make([]model.AuditEntry, 0, limit)
	for _, entry := range s.audit {
		if entry.Actor != "api-guard" && !strings.HasPrefix(entry.Action, "api.") {
			continue
		}
		events = append(events, entry)
		if len(events) == limit {
			break
		}
	}
	return events
}

func (s *Store) PrometheusMetrics() string {
	s.mu.RLock()
	counters := s.protectionRuntimeCountersLocked()
	s.mu.RUnlock()

	var out strings.Builder
	for _, counter := range counters {
		out.WriteString("# HELP ")
		out.WriteString(counter.Name)
		out.WriteByte(' ')
		out.WriteString(counter.Description)
		out.WriteByte('\n')
		out.WriteString("# TYPE ")
		out.WriteString(counter.Name)
		out.WriteString(" counter\n")
		out.WriteString(counter.Name)
		out.WriteByte(' ')
		out.WriteString(fmt.Sprintf("%d", counter.Value))
		out.WriteByte('\n')
	}
	return out.String()
}

func (s *Store) UseRepository(ctx context.Context, repository *metadb.Repository) error {
	return s.UseRepositoryWithInitialAdmin(ctx, repository, "", "")
}

func (s *Store) UseRepositoryWithInitialAdmin(ctx context.Context, repository *metadb.Repository, username, password string) error {
	if repository == nil {
		return nil
	}
	s.mu.RLock()
	seedRoles := copyRoles(s.roles)
	seedAccounts := accountRecords(s.users)
	seedRules := append([]model.PolicyRule(nil), s.policyRules...)
	seedAudit := append([]model.AuditEntry(nil), s.audit...)
	seedApprovals := append([]model.ApprovalItem(nil), s.governance.PendingApprovals...)
	accessSeeds := s.accessGovernanceSeedsLocked()
	seedControl := cloneControlPlane(s.control)
	seedAuditRetention := s.auditRetention
	seedAuditRetention.QueryKeys = append([]string(nil), seedAuditRetention.QueryKeys...)
	seedAuditRetention.ExportFormats = append([]string(nil), seedAuditRetention.ExportFormats...)
	seedAuditBackup := s.auditBackup
	seedLoginSettings := s.loginSettings
	s.mu.RUnlock()

	if err := repository.SeedRoles(ctx, seedRoles); err != nil {
		return err
	}
	if err := repository.SeedUserAccounts(ctx, seedAccounts, func(account *model.UserAccount) error {
		return configureInitialAdmin(account, seedAccounts, username, password)
	}); err != nil {
		return err
	}
	if err := repository.SeedPolicyRules(ctx, seedRules); err != nil {
		return err
	}
	if err := repository.SeedAuditEntries(ctx, seedAudit); err != nil {
		return err
	}
	if err := repository.SeedApprovals(ctx, seedApprovals); err != nil {
		return err
	}
	if err := seedAccessGovernance(ctx, repository, accessSeeds); err != nil {
		return err
	}
	if err := repository.SeedControlPlane(ctx, seedControl); err != nil {
		return err
	}
	if err := repository.SeedAuditRetention(ctx, seedAuditRetention); err != nil {
		return err
	}
	if err := repository.SeedAuditBackupPolicy(ctx, seedAuditBackup); err != nil {
		return err
	}
	if err := repository.SeedLoginSettings(ctx, seedLoginSettings); err != nil {
		return err
	}
	roles, err := repository.Roles(ctx)
	if err != nil {
		return err
	}
	accountRecords, err := repository.UserAccounts(ctx)
	if err != nil {
		return err
	}
	history := passwordHistoryFromAccounts(accountRecords, "seed", "builtin-seed")
	if err := repository.SeedPasswordHistory(ctx, passwordHistoryRecords(history)); err != nil {
		return err
	}
	passwordHistoryRecords, err := repository.PasswordHistory(ctx)
	if err != nil {
		return err
	}
	rules, err := repository.PolicyRules(ctx)
	if err != nil {
		return err
	}
	audit, err := repository.AuditEntries(ctx)
	if err != nil {
		return err
	}
	if sealedAudit, changed := sealAuditChainIfMissing(audit); changed {
		if err := repository.UpdateAuditIntegrity(ctx, sealedAudit); err != nil {
			return err
		}
		audit = sealedAudit
	}
	approvals, err := repository.Approvals(ctx)
	if err != nil {
		return err
	}
	accessState, err := loadAccessGovernance(ctx, repository)
	if err != nil {
		return err
	}
	control, err := repository.ControlPlaneState(ctx)
	if err != nil {
		return err
	}
	control.Drafts, err = loadConfigDrafts(ctx, repository)
	if err != nil {
		return err
	}
	control.Versions, err = repository.ConfigVersions(ctx)
	if err != nil {
		return err
	}
	control.Releases, err = repository.ReleasePlans(ctx)
	if err != nil {
		return err
	}
	auditRetention, err := repository.AuditRetention(ctx)
	if err != nil {
		return err
	}
	auditBackup, err := repository.AuditBackupPolicy(ctx)
	if err != nil {
		return err
	}
	loginSettings, err := repository.LoginSettings(ctx)
	if err != nil {
		return err
	}
	// Sessions are a convenience: an unreadable table means users log in
	// again, not that the server falls back to seed data.
	storedSessions, _ := repository.Sessions(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.repository = repository
	s.roles = roles
	s.users = accountsFromRecords(accountRecords, roles)
	s.passwordHistory = passwordHistoryFromRecords(passwordHistoryRecords)
	s.ensurePasswordHistoryLocked()
	s.policyRules = rules
	s.audit = audit
	s.governance.PendingApprovals = approvals
	s.governance.PermissionRequests = accessState.requests
	s.governance.AccessReviews = accessState.reviews
	s.control = control
	s.auditRetention = auditRetention
	s.auditBackup = auditBackup
	s.loginSettings = loginSettings
	s.refreshEffectivePermissionsLocked(time.Now())
	s.restoreSessionsLocked(storedSessions)
	return nil
}

func (s *Store) ControlPlane() model.ControlPlaneOverview {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return controlPlaneWithArtifacts(s.control)
}

func (s *Store) ConfigVersions() []model.ConfigVersion {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.ConfigVersion(nil), s.control.Versions...)
}

func (s *Store) ReleasePlans() []model.ReleasePlan {
	s.mu.RLock()
	defer s.mu.RUnlock()
	control := controlPlaneWithArtifacts(s.control)
	return control.Releases
}

func (s *Store) Audit() []model.AuditEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.AuditEntry(nil), s.audit...)
}

func (s *Store) AuditIntegrity() model.AuditIntegrity {
	s.mu.RLock()
	entries := append([]model.AuditEntry(nil), s.audit...)
	mode := s.auditRetention.IntegrityMode
	s.mu.RUnlock()
	return auditIntegritySummary(entries, mode)
}

func (s *Store) sealAuditEntrySnapshot(entry model.AuditEntry) model.AuditEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sealAuditEntryLocked(entry)
}

func (s *Store) sealAuditEntryLocked(entry model.AuditEntry) model.AuditEntry {
	previousHash := ""
	if len(s.audit) > 0 {
		previousHash = s.audit[0].Hash
	}
	return sealAuditEntry(entry, previousHash)
}

func sealAuditChain(entries []model.AuditEntry) []model.AuditEntry {
	sealed := append([]model.AuditEntry(nil), entries...)
	previousHash := ""
	for i := len(sealed) - 1; i >= 0; i-- {
		sealed[i] = sealAuditEntry(sealed[i], previousHash)
		previousHash = sealed[i].Hash
	}
	return sealed
}

func sealAuditChainIfMissing(entries []model.AuditEntry) ([]model.AuditEntry, bool) {
	for i, entry := range entries {
		if entry.Hash == "" || (i < len(entries)-1 && entry.PreviousHash == "") {
			return sealAuditChain(entries), true
		}
	}
	return append([]model.AuditEntry(nil), entries...), false
}

func sealAuditEntry(entry model.AuditEntry, previousHash string) model.AuditEntry {
	entry.PreviousHash = previousHash
	entry.Hash = auditEntryHash(entry, previousHash)
	return entry
}

func auditEntryHash(entry model.AuditEntry, previousHash string) string {
	payload := strings.Join([]string{
		entry.ID,
		entry.At,
		entry.Actor,
		entry.Action,
		entry.Target,
		entry.Result,
		entry.Severity,
		entry.Plane,
		entry.SourceIP,
		previousHash,
	}, "\x1f")
	sum := sha256.Sum256([]byte(payload))
	return fmt.Sprintf("sha256:%x", sum[:])
}

func auditIntegritySummary(entries []model.AuditEntry, mode string) model.AuditIntegrity {
	if strings.TrimSpace(mode) == "" {
		mode = "hash-chain"
	}
	summary := model.AuditIntegrity{
		Mode:      mode,
		Algorithm: "sha256-v1",
		Status:    "empty",
	}
	if len(entries) == 0 {
		return summary
	}

	summary.Status = "verified"
	summary.HeadHash = entries[0].Hash
	summary.TailHash = entries[len(entries)-1].Hash
	summary.LastSealedAt = entries[0].At
	previousHash := ""
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if entry.PreviousHash != previousHash || entry.Hash != auditEntryHash(entry, previousHash) {
			summary.Status = "broken"
			summary.BrokenAt = entry.ID
			return summary
		}
		summary.VerifiedEntries++
		previousHash = entry.Hash
	}
	return summary
}

func (s *Store) RecordAPIRequest(_ string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.incrementSecurityCounterLocked(securityCounterAPIRequests)
	s.securityUpdatedAt = time.Now().Format(time.RFC3339)
}

func (s *Store) RecordAPIWAFInspection() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.incrementSecurityCounterLocked(securityCounterAPIWAFInspect)
	s.securityUpdatedAt = time.Now().Format(time.RFC3339)
}

func (s *Store) RecordSecurityEvent(actor, action, target, result, severity, sourceIP string) {
	if strings.TrimSpace(actor) == "" {
		actor = "system"
	}
	if strings.TrimSpace(severity) == "" {
		severity = "medium"
	}
	if strings.TrimSpace(sourceIP) == "" {
		sourceIP = "unknown"
	}
	now := time.Now()
	entry := model.AuditEntry{
		ID:       fmt.Sprintf("au-%d", now.UnixNano()),
		At:       now.Format("2006-01-02 15:04:05"),
		Actor:    actor,
		Action:   action,
		Target:   target,
		Result:   result,
		Severity: severity,
		Plane:    "审计面",
		SourceIP: sourceIP,
	}

	s.mu.RLock()
	repository := s.repository
	s.mu.RUnlock()
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		_ = repository.CreateAuditEntry(context.Background(), entry)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.incrementSecurityEventCountersLocked(action, result)
	s.securityUpdatedAt = now.Format(time.RFC3339)
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
}

func (s *Store) incrementSecurityEventCountersLocked(action, result string) {
	switch action {
	case "api.request.blocked":
		s.incrementSecurityCounterLocked(securityCounterAPIGuardBlocked)
		switch result {
		case "sql-injection":
			s.incrementSecurityCounterLocked(securityCounterSQLInjectionBlock)
		case "xss":
			s.incrementSecurityCounterLocked(securityCounterXSSBlock)
		case "path-traversal":
			s.incrementSecurityCounterLocked(securityCounterTraversalBlock)
		}
	case "api.rate_limit":
		s.incrementSecurityCounterLocked(securityCounterAPIRateLimited)
	case "api.waf.matched":
		s.incrementSecurityCounterLocked(securityCounterAPIWAFMatched)
	case "api.waf.blocked":
		s.incrementSecurityCounterLocked(securityCounterAPIWAFMatched)
		s.incrementSecurityCounterLocked(securityCounterAPIWAFBlocked)
	case "api.waf.error":
		s.incrementSecurityCounterLocked(securityCounterAPIWAFError)
		if strings.HasPrefix(result, "fail-open:") {
			s.incrementSecurityCounterLocked(securityCounterAPIWAFFailOpen)
		}
	}
}

func (s *Store) incrementSecurityCounterLocked(name string) {
	if s.securityCounters == nil {
		s.securityCounters = map[string]int{}
	}
	s.securityCounters[name]++
}

func (s *Store) AuditFiltered(query model.AuditQuery) []model.AuditEntry {
	s.mu.RLock()
	entries := append([]model.AuditEntry(nil), s.audit...)
	s.mu.RUnlock()
	return filterAuditEntries(entries, query)
}

func (s *Store) AuditRetention() model.AuditRetention {
	s.mu.RLock()
	defer s.mu.RUnlock()
	retention := s.auditRetention
	retention.QueryKeys = append([]string(nil), retention.QueryKeys...)
	retention.ExportFormats = append([]string(nil), retention.ExportFormats...)
	return retention
}

func (s *Store) AuditBackupPolicy() model.AuditBackupPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.auditBackup
}

func (s *Store) ExportAudit(format string) (AuditExport, error) {
	return exportAuditEntries(format, s.Audit())
}

func (s *Store) ExportAuditFiltered(format string, query model.AuditQuery) (AuditExport, error) {
	return exportAuditEntries(format, s.AuditFiltered(query))
}

func exportAuditEntries(format string, entries []model.AuditEntry) (AuditExport, error) {
	switch format {
	case "", "json":
		data, err := json.MarshalIndent(entries, "", "  ")
		if err != nil {
			return AuditExport{}, err
		}
		return AuditExport{
			ContentType: "application/json; charset=utf-8",
			Filename:    "security-product-audit.json",
			Data:        append(data, '\n'),
		}, nil
	case "csv":
		var buffer bytes.Buffer
		writer := csv.NewWriter(&buffer)
		if err := writer.Write([]string{"id", "at", "actor", "plane", "action", "target", "result", "severity", "source_ip", "previous_hash", "hash"}); err != nil {
			return AuditExport{}, err
		}
		for _, entry := range entries {
			if err := writer.Write([]string{entry.ID, entry.At, entry.Actor, entry.Plane, entry.Action, entry.Target, entry.Result, entry.Severity, entry.SourceIP, entry.PreviousHash, entry.Hash}); err != nil {
				return AuditExport{}, err
			}
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			return AuditExport{}, err
		}
		return AuditExport{
			ContentType: "text/csv; charset=utf-8",
			Filename:    "security-product-audit.csv",
			Data:        buffer.Bytes(),
		}, nil
	default:
		return AuditExport{}, errors.New("unsupported audit export format")
	}
}

func (s *Store) ToggleUserStatus(id, actor string) (model.User, error) {
	s.mu.RLock()
	key := ""
	var updated model.User
	for username, account := range s.users {
		if account.User.ID == id {
			key = username
			updated = account.User
			break
		}
	}
	repository := s.repository
	s.mu.RUnlock()
	if key == "" {
		return model.User{}, errors.New("user not found")
	}

	nextStatus := "active"
	if updated.Status == "active" {
		if strings.EqualFold(updated.Username, actor) {
			return model.User{}, ErrCannotDisableCurrentUser
		}
		nextStatus = "disabled"
	}
	updated.Status = nextStatus

	now := time.Now()
	severity := "info"
	if nextStatus == "disabled" {
		severity = "medium"
	}
	entry := model.AuditEntry{
		ID:       fmt.Sprintf("au-%d", now.UnixNano()),
		At:       now.Format("2006-01-02 15:04:05"),
		Actor:    actor,
		Action:   "user.status.change",
		Target:   updated.Username,
		Result:   nextStatus,
		Severity: severity,
		Plane:    "管理面",
		SourceIP: "127.0.0.1",
	}
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserStatusWithAudit(context.Background(), updated, entry); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return model.User{}, errors.New("user not found")
			}
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	account := s.users[key]
	account.User.Status = nextStatus
	updated = account.User
	s.users[key] = account
	if nextStatus != "active" {
		s.invalidateUserSessionsLocked(updated.ID)
	}
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return updated, nil
}

func (s *Store) Storage() model.StorageInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.storage
}

func (s *Store) Governance() model.GovernanceSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneGovernanceSummary(s.governance)
}

func demoControlPlane() model.ControlPlaneOverview {
	return model.ControlPlaneOverview{
		LastPublishedVersion: "v2026.07.05-3",
		LastPublishedAt:      "2026-07-05 17:26:08",
		ValidationStatus:     "pass",
		Drafts:               demoConfigDrafts(),
		Versions: []model.ConfigVersion{
			{
				ID:        "cfgv-20260705-3",
				Version:   "v2026.07.05-3",
				DraftID:   "draft-security-baseline",
				GitRef:    "main@da61445",
				Checksum:  "sha256:5c9a4e2d",
				Author:    "secadmin",
				CreatedAt: "2026-07-05 17:20",
				Status:    "published",
			},
			{
				ID:        "cfgv-20260705-2",
				Version:   "v2026.07.05-2",
				DraftID:   "draft-security-baseline",
				GitRef:    "main@82953ed",
				Checksum:  "sha256:1ac0b81f",
				Author:    "sysadmin",
				CreatedAt: "2026-07-05 14:02",
				Status:    "rollback-ready",
			},
		},
		Releases: []model.ReleasePlan{
			{
				ID:              "rel-20260705-3",
				Name:            "母版基线发布",
				VersionID:       "cfgv-20260705-3",
				Target:          "security-product-framework",
				Stage:           "prod",
				Status:          "published",
				Requester:       "secadmin",
				Approver:        "auditor",
				CreatedAt:       "2026-07-05 17:18",
				Window:          "2026-07-05 17:20-17:35",
				RollbackVersion: "v2026.07.05-2",
				Checks: []model.ReleaseCheck{
					{Name: "config validate", Status: "pass", Evidence: "baseline syntax ok"},
					{Name: "release gate", Status: "pass", Evidence: "auth/rbac/audit checks accepted"},
					{Name: "approval", Status: "pass", Evidence: "auditor approved ap-20260705-01"},
					{Name: "rollback point", Status: "ready", Evidence: "v2026.07.05-2"},
				},
			},
			{
				ID:              "rel-20260705-shadow",
				Name:            "发布门禁灰度",
				VersionID:       "cfgv-20260705-4",
				Target:          "security-product-framework",
				Stage:           "gray",
				Status:          "waiting",
				Requester:       "operator",
				Approver:        "安全操作员",
				CreatedAt:       "2026-07-05 18:03",
				Window:          "2026-07-05 22:00-22:20",
				RollbackVersion: "v2026.07.05-3",
				Checks: []model.ReleaseCheck{
					{Name: "config validate", Status: "pass", Evidence: "baseline syntax ok"},
					{Name: "Prometheus smoke", Status: "waiting", Evidence: "management_api_requests_total available"},
					{Name: "approval", Status: "waiting", Evidence: "security-admin required"},
				},
			},
		},
	}
}

func demoAuditRetention() model.AuditRetention {
	return model.AuditRetention{
		RetentionDays:     183,
		HotDays:           30,
		ArchiveTarget:     "s3://security-product-audit-evidence/prod",
		LastArchiveAt:     "2026-07-05 23:30:00",
		CapacityThreshold: 80,
		IntegrityMode:     "hash-chain",
		Status:            "protected",
		QueryKeys:         []string{"at", "actor", "action", "target", "result", "severity", "plane", "source_ip"},
		ExportFormats:     []string{"json", "csv"},
	}
}

func demoAuditBackupPolicy() model.AuditBackupPolicy {
	return model.AuditBackupPolicy{
		Enabled:           true,
		Schedule:          "daily 23:30",
		Target:            "s3://security-product-audit-evidence/prod",
		LastBackupAt:      "2026-07-05 23:30:00",
		LastRestoreTestAt: "2026-07-01 10:15:00",
		RPOHours:          24,
		Encryption:        "AES-256 + KMS",
		IntegrityMode:     "sha256 hash-chain",
		Status:            "protected",
	}
}

func demoAPIWAFRuntime() model.APIWAFRuntime {
	return model.APIWAFRuntime{
		Status:       "disabled",
		Mode:         "off",
		Engine:       "coraza-crs-compatible",
		ServiceURL:   "",
		TimeoutMS:    75,
		FailOpen:     true,
		MaxBodyBytes: 64 << 10,
		SkipPaths:    []string{},
		Deployment:   "内建 API Guard",
		Evidence:     "DBNGINX_WEB_WAF_MODE=off",
	}
}

func demoProtectionOverview(now time.Time) model.ProtectionOverview {
	return model.ProtectionOverview{
		UpdatedAt: now.Format(time.RFC3339),
		Summary: []model.Metric{
			{Label: "自身入口", Value: "3", Delta: "Web / API / metadata", Tone: "info"},
			{Label: "基础防护", Value: "6/6", Delta: "认证 / API / WAF / 参数化 / 审计 / 指标", Tone: "good"},
			{Label: "阻断模式", Value: "1+1", Delta: "API Guard / 可选 WAF", Tone: "risk"},
			{Label: "证据链", Value: "6", Delta: "安全头/权限/审计/指标/测试/发布", Tone: "info"},
		},
		Topology: model.ProtectionTopology{
			Model:   "管理端自身请求 -> API Guard -> 可选 WAF sidecar -> RBAC -> 元数据层；组件/采集器 -> Prometheus -> 管理端",
			Summary: "母版保留管理端自身防护、外部 WAF 接入契约和证据链，具体 CRS 规则包由产品分支部署。",
			Flow: []model.ProtectionFlowStep{
				{ID: "web-console", Stage: "Web", Component: "Vue 管理台", Status: "baseline", Description: "登录、会话、页面权限和安全响应头作为母版共用能力。", Evidence: "CSP / X-Frame-Options / RBAC"},
				{ID: "api-guard", Stage: "API", Component: "内建 API Guard", Status: "enabled", Description: "限制 CORS、请求体、频率和常见高危载荷。", Evidence: "middleware / api.request.blocked"},
				{ID: "api-waf-sidecar", Stage: "API", Component: "外部 API WAF", Status: "ready", Description: "兼容 Coraza/CRS sidecar 的 /inspect 协议，支持 log/block、超时和 fail-open。", Evidence: "DBNGINX_WEB_WAF_* / api.waf.*"},
				{ID: "metadata", Stage: "元数据", Component: "参数化 repository", Status: "ready", Description: "MySQL、PostgreSQL、SQLite 元数据访问统一走占位符参数。", Evidence: "database/sql repository"},
				{ID: "prometheus", Stage: "监控取证", Component: "Prometheus 查询", Status: "ready", Description: "管理端只读查询 Prometheus；采集和存储由外部链路负责。", Evidence: "/api/metrics/prometheus/query"},
				auditProtectionFlowStep(),
			},
			Telemetry: []model.ProtectionTelemetryLink{
				{ID: "api-guard-prometheus", Source: "管理端 /metrics", Path: "管理端 -> Prometheus -> 管理端查询", Query: "increase(security_product_api_guard_block_total[5m])", Status: "enabled", Evidence: "/metrics security_product_api_guard_*"},
				{ID: "api-waf-prometheus", Source: "外部 WAF sidecar", Path: "sidecar -> Prometheus -> 管理端查询", Query: "increase(security_product_api_waf_block_total[5m])", Status: "ready", Evidence: "/metrics security_product_api_waf_*"},
				{ID: "component-prometheus", Source: "产品分支组件 /metrics", Path: "组件/采集器 -> Prometheus -> 管理端查询", Query: "sum(up)", Status: "planned", Evidence: "product branch metric templates"},
			},
		},
		Onboarding: []model.ProtectionOnboardingPlan{
			{
				ID:            "bp-onboard-console",
				SystemID:      "security-product-console",
				Name:          "管理端自身防护基线",
				OwnerRole:     "安全操作员",
				Stage:         "baseline",
				Status:        "ready",
				Risk:          "high",
				Target:        "self-hosted / management",
				DesiredMode:   "security headers + API block + metadata parameterization",
				GitRef:        "baseline/security-product-framework",
				ConfigDraftID: "draft-security-baseline",
				ApprovalID:    "ap-20260705-01",
				PrometheusJob: "security-product-framework",
				UpdatedAt:     "2026-07-06 21:40",
				Checks: []model.ProtectionOnboardingCheck{
					{ID: "console-api-guard", Name: "API Guard 阻断", Plane: "管理面", Status: "enabled", Gate: "block", Evidence: "CORS / body limit / rate limit / api.request.blocked", Remediation: "生产反向代理上线后复核来源 IP 和限速窗口。"},
					{ID: "console-waf-sidecar", Name: "外部 WAF 接入", Plane: "管理面", Status: "ready", Gate: "log-first", Evidence: "DBNGINX_WEB_WAF_SERVICE_URL / api.waf.*", Remediation: "首次接入 Coraza/CRS 建议先 log 模式观察命中规则，再按接口调 exclusions 后切 block。"},
					{ID: "console-metadata", Name: "参数化元数据访问", Plane: "控制面", Status: "ready", Gate: "block", Evidence: "database/sql placeholders", Remediation: "新增 repository 方法必须补注入回归测试。"},
					{ID: "console-prometheus", Name: "指标取证", Plane: "审计面", Status: "ready", Gate: "warn", Evidence: "/metrics security_product_api_guard_*", Remediation: "生产环境限制 /metrics 只对 Prometheus 内网开放。"},
				},
			},
		},
		Systems: []model.BusinessSystemProtection{
			{
				ID:          "security-product-console",
				Name:        "安全产品基础框架管理端",
				Owner:       "产品平台组",
				Environment: "self-hosted",
				Status:      "protected",
				Risk:        "high",
				Description: "母版自身先具备认证、页面权限、API Guard、审计查询、配置发布和元数据访问防护。",
				EntryPoints: []model.ProtectionEntryPoint{
					{Kind: "web", Name: "Vue 管理台", Address: "/ + static assets", Protocol: "https/http + CSP"},
					{Kind: "api", Name: "管理 API", Address: "/api/**", Protocol: "json + session"},
					{Kind: "db", Name: "元数据访问", Address: "database/sql repository", Protocol: "mysql / pgsql / sqlite"},
				},
				Bindings: []model.ProtectionBinding{
					{CapabilityID: "frontend-integrity", Name: "前端完整性", Surface: "web", Mode: "release-gate", Status: "ready", Coverage: "安全响应头、构建清单、source map 泄漏检查和浏览器 smoke", Evidence: "security headers / integrity manifest / browser smoke", LastCheckedAt: "2026-07-06 21:10"},
					{CapabilityID: "edge-api-protection", Name: "API 防护", Surface: "api", Mode: "block", Status: "enabled", Coverage: "API Guard 已限制 CORS、请求体、频率和常见攻击载荷；可选接入 Coraza/CRS sidecar", Evidence: "middleware / api.request.blocked / api.waf.*", LastCheckedAt: "2026-07-06 20:20"},
					{CapabilityID: "metadata-sqli-protection", Name: "元数据注入防护", Surface: "db", Mode: "block", Status: "enabled", Coverage: "元数据库访问使用参数化查询，API Guard 拦截常见注入载荷", Evidence: "repository placeholders / API Guard / 单元测试", LastCheckedAt: "2026-07-06 20:20"},
				},
			},
		},
		JSHardening: demoJSHardeningProfile(),
		Capabilities: []model.ProtectionCapability{
			{
				ID:             "metadata-sqli-protection",
				Name:           "元数据注入防护",
				Category:       "输入与数据访问防护",
				Provider:       "内建 API Guard / database/sql",
				Deployment:     "参数化 repository + 输入探测 + 审计留痕",
				Status:         "enabled",
				Mode:           "block",
				Risk:           "high",
				Scope:          "管理端 API / 元数据访问面",
				OwnerRole:      "安全操作员",
				Description:    "管理 API 边界拦截常见注入载荷，元数据库访问统一走参数化 repository；产品分支可继承该模式扩展到自身数据面。",
				ControlSurface: "api middleware / repository placeholders / audit api.request.blocked",
				Controls: []model.ProtectionControl{
					{ID: "input-api-guard", Name: "载荷探测", Plane: "管理面", Status: "ready", Description: "登录、用户、审计配置等管理 API 拦截常见高危载荷。"},
					{ID: "parameterized-repository", Name: "参数化访问", Plane: "控制面", Status: "ready", Description: "MySQL、PostgreSQL、SQLite 元数据库读写使用占位符参数。"},
					{ID: "input-audit", Name: "拦截留痕", Plane: "审计面", Status: "ready", Description: "API Guard 阻断写入 api.request.blocked 审计事件。"},
				},
				Metrics: []model.ProtectionMetricRef{
					{Name: "security_product_api_guard_block_total", Query: "increase(security_product_api_guard_block_total[5m])", Unit: "block", Severity: "risk", Description: "管理端 API Guard 阻断计数。"},
					{Name: "security_product_audit_events_total", Query: "increase(security_product_audit_events_total{action=\"api.request.blocked\"}[5m])", Unit: "event", Severity: "info", Description: "API Guard 审计事件计数。"},
				},
				Evidence: []model.ProtectionEvidence{
					{Name: "API Guard 中间件", Kind: "code", Source: "backend/internal/api/middleware.go", Status: "ready"},
					{Name: "参数化 repository", Kind: "code", Source: "backend/internal/database/repository.go", Status: "ready"},
					{Name: "拦截审计", Kind: "audit", Source: "审计日志 api.request.blocked", Status: "ready"},
				},
				Templates: []model.ProtectionTemplate{
					{ID: "tpl-input-fingerprint", Name: "输入载荷阻断", Category: "输入防护", Match: "payload matches injection / xss / traversal", Action: "block + audit(high)", Risk: "high", RequiresApproval: true},
					{ID: "tpl-parameterized-access", Name: "参数化访问约束", Category: "数据访问", Match: "metadata write API", Action: "repository placeholders only", Risk: "high", RequiresApproval: true},
				},
			},
			{
				ID:             "frontend-integrity",
				Name:           "前端完整性",
				Category:       "前端发布安全",
				Provider:       "内建发布门禁",
				Deployment:     "build manifest + source map check + browser smoke",
				Status:         "ready",
				Mode:           "release-gate",
				Risk:           "medium",
				Scope:          "管理端前端构建产物",
				OwnerRole:      "安全操作员",
				Description:    "母版保留前端安全响应头、构建清单、source map 泄漏检查和浏览器 smoke 契约；具体加固执行器由产品分支接入。",
				ControlSurface: "security headers / integrity manifest / release smoke",
				Controls: []model.ProtectionControl{
					{ID: "frontend-security-headers", Name: "安全响应头", Plane: "管理面", Status: "ready", Description: "CSP、X-Frame-Options、nosniff 和权限策略随服务端统一下发。"},
					{ID: "frontend-build-manifest", Name: "构建清单", Plane: "控制面", Status: "ready", Description: "发布必须记录版本、checksum、输入输出目录和构建摘要。"},
					{ID: "frontend-leak-check", Name: "泄漏检查", Plane: "审计面", Status: "ready", Description: "发布必须检查 source map 和浏览器 smoke 结果。"},
				},
				Metrics: []model.ProtectionMetricRef{
					{Name: "security_product_frontend_smoke_failures_total", Query: "increase(security_product_frontend_smoke_failures_total[30m])", Unit: "fail", Severity: "warn", Description: "发布前浏览器 smoke 失败次数。"},
				},
				Evidence: []model.ProtectionEvidence{
					{Name: "构建清单", Kind: "artifact", Source: "release manifest", Status: "ready"},
					{Name: "浏览器 smoke", Kind: "test", Source: "发布验收必过", Status: "ready"},
					{Name: "CSP/SRI 兼容性", Kind: "check", Source: "安全头检查", Status: "ready"},
				},
				Templates: []model.ProtectionTemplate{
					{ID: "tpl-frontend-integrity", Name: "前端完整性门禁", Category: "前端发布安全", Match: "build.artifact == 'dist'", Action: "manifest + leak-check + smoke", Risk: "medium", RequiresApproval: false},
				},
			},
			{
				ID:             "edge-api-protection",
				Name:           "API 防护",
				Category:       "API 防护",
				Provider:       "内建 API Guard / 可选 Coraza CRS sidecar",
				Deployment:     "CORS allowlist + body limit + rate limit + input detection + external /inspect",
				Status:         "enabled",
				Mode:           "block",
				Risk:           "medium",
				Scope:          "管理端 /api/**",
				OwnerRole:      "安全操作员",
				Description:    "管理 API 具备受限跨域、请求体上限、登录/API 限速和常见攻击载荷阻断；产品分支可接入 Coraza/CRS sidecar 做更完整的 API 注入防护。",
				ControlSurface: "api middleware + external WAF /inspect + audit api.request.blocked/api.waf.* + Prometheus-ready metrics",
				Controls: []model.ProtectionControl{
					{ID: "api-cors", Name: "受限跨域", Plane: "管理面", Status: "ready", Description: "默认拒绝非同源/非本机开发来源，支持环境变量白名单。"},
					{ID: "api-rate-limit", Name: "限流策略", Plane: "控制面", Status: "ready", Description: "认证接口和管理 API 按来源地址限制访问频率。"},
					{ID: "api-payload-guard", Name: "载荷检测", Plane: "审计面", Status: "ready", Description: "阻断常见 SQL 注入、XSS 和路径穿越载荷并写审计。"},
					{ID: "api-waf-sidecar", Name: "外部 WAF", Plane: "管理面", Status: "ready", Description: "通过 DBNGINX_WEB_WAF_* 接入兼容 JSVMP/Coraza 的 /inspect sidecar。"},
				},
				Metrics: []model.ProtectionMetricRef{
					{Name: "security_product_api_guard_block_total", Query: "increase(security_product_api_guard_block_total[5m])", Unit: "block", Severity: "risk", Description: "API Guard 阻断次数。"},
					{Name: "security_product_api_guard_rate_limited_total", Query: "increase(security_product_api_guard_rate_limited_total[5m])", Unit: "limit", Severity: "warn", Description: "限流触发次数。"},
					{Name: "security_product_api_waf_block_total", Query: "increase(security_product_api_waf_block_total[5m])", Unit: "block", Severity: "risk", Description: "外部 API WAF 阻断次数。"},
					{Name: "security_product_api_waf_error_total", Query: "increase(security_product_api_waf_error_total[5m])", Unit: "err", Severity: "warn", Description: "外部 API WAF sidecar 调用异常次数。"},
				},
				Evidence: []model.ProtectionEvidence{
					{Name: "API Guard 中间件", Kind: "code", Source: "backend/internal/api/middleware.go", Status: "ready"},
					{Name: "WAF sidecar 适配", Kind: "code", Source: "backend/internal/api/waf.go", Status: "ready"},
					{Name: "拦截审计", Kind: "audit", Source: "审计日志 api.request.blocked", Status: "ready"},
					{Name: "Prometheus 查询", Kind: "metric", Source: "component --> prometheus --> management", Status: "planned"},
				},
				Templates: []model.ProtectionTemplate{
					{ID: "tpl-api-basic-guard", Name: "基础 API Guard", Category: "API 防护", Match: "/api/**", Action: "cors allowlist + body limit + rate limit", Risk: "medium", RequiresApproval: false},
					{ID: "tpl-api-waf-sidecar", Name: "Coraza/CRS 接入", Category: "API 防护", Match: "/api/**", Action: "log first -> tune -> block", Risk: "high", RequiresApproval: true},
				},
			},
		},
	}
}

func demoJSHardeningProfile() model.JSHardeningProfile {
	return model.JSHardeningProfile{
		Status:          "ready",
		Mode:            "frontend release gate",
		Preset:          "baseline",
		RuntimeMode:     "module",
		InputDir:        "./frontend/dist",
		OutputDir:       "./frontend/dist",
		BaseURL:         "/",
		SeedRef:         "release.version + build checksum",
		SummaryArtifact: "frontend-integrity.json",
		SourceMapPolicy: "fail release when *.map is present in production output",
		CSPPolicy:       "server security headers must keep frame-ancestors none",
		SRIHandling:     "record or recalculate SRI when enabled by product branch",
		ReleaseGate:     "block",
		LastBuildAt:     "等待生产流水线",
		Rollback:        "保留上一版 dist，回滚时切回 last published artifact",
		Commands: []model.JSHardeningCommand{
			{Name: "build", Command: "npm run build"},
			{Name: "manifest", Command: "generate frontend-integrity.json with checksums"},
			{Name: "leak-check", Command: "find ./dist -name '*.map' -print -quit && exit 1 || true"},
			{Name: "smoke", Command: "npm run production:smoke"},
		},
		Checks: []model.JSHardeningCheck{
			{ID: "js-profile-locked", Name: "前端发布参数", Plane: "控制面", Status: "pass", Gate: "block", Evidence: "release version + checksum + dist manifest", Remediation: publishEvidenceRemediation},
			{ID: "js-summary-required", Name: "构建清单", Plane: "控制面", Status: "ready", Gate: "block", Evidence: "frontend-integrity.json 必须随发布包归档", Remediation: "缺失清单时阻断生产发布。"},
			{ID: "js-source-map-strip", Name: "source map 泄漏检查", Plane: "审计面", Status: "pass", Gate: "block", Evidence: "production output must not contain *.map", Remediation: "发现 source map 或原始静态词时停止发布并重新构建。"},
			{ID: "js-csp-sri", Name: "CSP/SRI 兼容", Plane: "管理面", Status: "pass", Gate: "block", Evidence: "CSP / X-Frame-Options / nosniff headers + SRI recalculation policy", Remediation: "保护后必须重算 SRI 或移除过期 SRI。"},
			{ID: "js-browser-smoke", Name: "浏览器 smoke", Plane: "审计面", Status: "ready", Gate: "block", Evidence: "production smoke must pass before publish", Remediation: "失败时回滚到上一版 dist。"},
		},
	}
}

func cloneControlPlane(source model.ControlPlaneOverview) model.ControlPlaneOverview {
	source.Drafts = cloneConfigDrafts(source.Drafts)
	source.Versions = append([]model.ConfigVersion(nil), source.Versions...)
	source.Releases = cloneReleasePlans(source.Releases)
	return source
}

func controlPlaneWithArtifacts(source model.ControlPlaneOverview) model.ControlPlaneOverview {
	control := cloneControlPlane(source)
	for i := range control.Releases {
		version, found := configVersionByID(control.Versions, control.Releases[i].VersionID)
		control.Releases[i].Artifact = releaseArtifact(control.Releases[i], version, found)
	}
	return control
}

func configVersionByID(versions []model.ConfigVersion, id string) (model.ConfigVersion, bool) {
	for _, version := range versions {
		if version.ID == id {
			return version, true
		}
	}
	return model.ConfigVersion{}, false
}

func releaseArtifact(release model.ReleasePlan, version model.ConfigVersion, versionFound bool) model.ReleaseArtifact {
	gitRef := version.GitRef
	configChecksum := version.Checksum
	if !versionFound {
		gitRef = "pending"
		configChecksum = "pending"
	}
	status := releaseVerificationStatus(release, versionFound)
	signatureStatus := "pending"
	if status == "verified" {
		signatureStatus = "manifest-hash-verified"
	}
	if status == "blocked" || status == "failed" {
		signatureStatus = "blocked"
	}
	return model.ReleaseArtifact{
		ManifestID:         "manifest-" + release.ID,
		PackageName:        releasePackageName(release, version, versionFound),
		FormatVersion:      "release-manifest/v1",
		GitRef:             gitRef,
		ConfigChecksum:     configChecksum,
		ManifestChecksum:   releaseManifestChecksum(release, version, versionFound),
		ApprovalRef:        releaseApprovalRef(release.Checks),
		SignatureStatus:    signatureStatus,
		SignatureAlgorithm: "sha256 manifest digest; external signature pending",
		VerificationStatus: status,
		GeneratedAt:        release.CreatedAt,
		Retention:          "audit-retention + git history",
	}
}

func releasePackageName(release model.ReleasePlan, version model.ConfigVersion, versionFound bool) string {
	versionName := release.VersionID
	if versionFound && strings.TrimSpace(version.Version) != "" {
		versionName = version.Version
	}
	target := strings.ReplaceAll(strings.ToLower(release.Target), " ", "-")
	versionName = strings.ReplaceAll(strings.ToLower(versionName), " ", "-")
	return fmt.Sprintf("security-product-%s-%s-release.json", target, versionName)
}

func releaseManifestChecksum(release model.ReleasePlan, version model.ConfigVersion, versionFound bool) string {
	payload := struct {
		ReleaseID       string               `json:"releaseId"`
		VersionID       string               `json:"versionId"`
		VersionFound    bool                 `json:"versionFound"`
		GitRef          string               `json:"gitRef"`
		ConfigChecksum  string               `json:"configChecksum"`
		Target          string               `json:"target"`
		Stage           string               `json:"stage"`
		Status          string               `json:"status"`
		Approver        string               `json:"approver"`
		RollbackVersion string               `json:"rollbackVersion"`
		Checks          []model.ReleaseCheck `json:"checks"`
	}{
		ReleaseID:       release.ID,
		VersionID:       release.VersionID,
		VersionFound:    versionFound,
		GitRef:          version.GitRef,
		ConfigChecksum:  version.Checksum,
		Target:          release.Target,
		Stage:           release.Stage,
		Status:          release.Status,
		Approver:        release.Approver,
		RollbackVersion: release.RollbackVersion,
		Checks:          append([]model.ReleaseCheck(nil), release.Checks...),
	}
	data, _ := json.Marshal(payload)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("sha256:%x", sum[:])
}

func releaseVerificationStatus(release model.ReleasePlan, versionFound bool) string {
	if !versionFound {
		return "blocked"
	}
	if strings.EqualFold(release.Status, "published") && releaseChecksSatisfied(release.Checks) {
		return "verified"
	}
	for _, check := range release.Checks {
		if strings.EqualFold(check.Status, "failed") || strings.EqualFold(check.Status, "error") {
			return "failed"
		}
	}
	return "waiting"
}

func releaseChecksSatisfied(checks []model.ReleaseCheck) bool {
	if len(checks) == 0 {
		return false
	}
	for _, check := range checks {
		status := strings.ToLower(strings.TrimSpace(check.Status))
		if status != "pass" && status != "ready" {
			return false
		}
	}
	return true
}

func releaseApprovalRef(checks []model.ReleaseCheck) string {
	for _, check := range checks {
		if strings.EqualFold(check.Name, "approval") && strings.TrimSpace(check.Evidence) != "" {
			return check.Evidence
		}
	}
	return "approval evidence pending"
}

func cloneGovernanceSummary(source model.GovernanceSummary) model.GovernanceSummary {
	source.Planes = append([]model.GovernancePlane(nil), source.Planes...)
	for i := range source.Planes {
		source.Planes[i].Permissions = append([]string(nil), source.Planes[i].Permissions...)
		source.Planes[i].Controls = append([]string(nil), source.Planes[i].Controls...)
	}
	source.Boundaries = append([]model.DutyBoundary(nil), source.Boundaries...)
	source.PendingApprovals = append([]model.ApprovalItem(nil), source.PendingApprovals...)
	source.PermissionRequests = append([]model.PermissionRequest{}, source.PermissionRequests...)
	source.AccessReviews = append([]model.AccessReview{}, source.AccessReviews...)
	for i := range source.AccessReviews {
		source.AccessReviews[i].Findings = append([]model.AccessReviewFinding(nil), source.AccessReviews[i].Findings...)
	}
	return source
}

func cloneProtectionOverview(source model.ProtectionOverview) model.ProtectionOverview {
	source.Summary = append([]model.Metric(nil), source.Summary...)
	source.Runtime.APIWAF = cloneAPIWAFRuntime(source.Runtime.APIWAF)
	source.Runtime.Counters = append([]model.ProtectionRuntimeCounter(nil), source.Runtime.Counters...)
	source.Runtime.RecentEvents = append([]model.AuditEntry(nil), source.Runtime.RecentEvents...)
	source.Topology.Flow = append([]model.ProtectionFlowStep(nil), source.Topology.Flow...)
	source.Topology.Telemetry = append([]model.ProtectionTelemetryLink(nil), source.Topology.Telemetry...)
	source.Onboarding = append([]model.ProtectionOnboardingPlan(nil), source.Onboarding...)
	for i := range source.Onboarding {
		source.Onboarding[i].Checks = append([]model.ProtectionOnboardingCheck(nil), source.Onboarding[i].Checks...)
	}
	source.JSHardening.Commands = append([]model.JSHardeningCommand(nil), source.JSHardening.Commands...)
	source.JSHardening.Checks = append([]model.JSHardeningCheck(nil), source.JSHardening.Checks...)
	source.Systems = append([]model.BusinessSystemProtection(nil), source.Systems...)
	for i := range source.Systems {
		source.Systems[i].EntryPoints = append([]model.ProtectionEntryPoint(nil), source.Systems[i].EntryPoints...)
		source.Systems[i].Bindings = append([]model.ProtectionBinding(nil), source.Systems[i].Bindings...)
	}
	source.Capabilities = append([]model.ProtectionCapability(nil), source.Capabilities...)
	for i := range source.Capabilities {
		source.Capabilities[i].Metrics = append([]model.ProtectionMetricRef(nil), source.Capabilities[i].Metrics...)
		source.Capabilities[i].Controls = append([]model.ProtectionControl(nil), source.Capabilities[i].Controls...)
		source.Capabilities[i].Evidence = append([]model.ProtectionEvidence(nil), source.Capabilities[i].Evidence...)
		source.Capabilities[i].Templates = append([]model.ProtectionTemplate(nil), source.Capabilities[i].Templates...)
	}
	return source
}

func cloneAPIWAFRuntime(source model.APIWAFRuntime) model.APIWAFRuntime {
	source.SkipPaths = append([]string(nil), source.SkipPaths...)
	return source
}

func cloneReleasePlans(source []model.ReleasePlan) []model.ReleasePlan {
	releases := append([]model.ReleasePlan(nil), source...)
	for i := range releases {
		releases[i].Checks = append([]model.ReleaseCheck(nil), releases[i].Checks...)
	}
	return releases
}

func filterAuditEntries(entries []model.AuditEntry, query model.AuditQuery) []model.AuditEntry {
	from, hasFrom := parseAuditTime(query.From)
	to, hasTo := parseAuditTime(query.To)
	filtered := make([]model.AuditEntry, 0, len(entries))
	for _, entry := range entries {
		if !containsFold(entry.Actor, query.Actor) ||
			!containsFold(entry.Action, query.Action) ||
			!containsFold(entry.Target, query.Target) ||
			!containsFold(entry.Result, query.Result) ||
			!containsFold(entry.Severity, query.Severity) ||
			!containsFold(entry.Plane, query.Plane) ||
			!containsFold(entry.SourceIP, query.SourceIP) {
			continue
		}
		if hasFrom || hasTo {
			at, ok := parseAuditTime(entry.At)
			if !ok {
				continue
			}
			if hasFrom && at.Before(from) {
				continue
			}
			if hasTo && at.After(to) {
				continue
			}
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func containsFold(value, needle string) bool {
	needle = strings.TrimSpace(needle)
	if needle == "" {
		return true
	}
	return strings.Contains(strings.ToLower(value), strings.ToLower(needle))
}

func parseAuditTime(value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339,
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
		"2006-01-02",
	} {
		parsed, err := time.ParseInLocation(layout, value, time.Local)
		if err == nil {
			return parsed, true
		}
	}
	return time.Time{}, false
}

func clonePrometheusOverview(source model.PrometheusOverview) model.PrometheusOverview {
	source.Metrics = append([]model.PrometheusMetric(nil), source.Metrics...)
	for i := range source.Metrics {
		source.Metrics[i].Series = append([]model.SeriesPoint(nil), source.Metrics[i].Series...)
	}
	return source
}

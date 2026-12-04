// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"
	"unicode"

	"dbnginx-web/backend/internal/model"
)

const (
	PlatformAdminID       = "u-admin"
	sessionTTL            = 8 * time.Hour
	sessionIdleTTL        = 30 * time.Minute
	captchaTTL            = 5 * time.Minute
	maxLoginFailures      = 5
	loginLockDuration     = 15 * time.Minute
	demoPasswordChangedAt = "2026-04-01T00:00:00+08:00"
	mfaIssuer             = "Security Product Console"
	mfaSetupTTL           = 10 * time.Minute
	totpPeriod            = 30 * time.Second
	totpAllowedSkew       = 1
)

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrInvalidCaptcha     = errors.New("invalid captcha")
	ErrMFARequired        = errors.New("mfa verification required")
	ErrInvalidMFA         = errors.New("invalid mfa code")
	ErrMFAAlreadyEnabled  = errors.New("mfa already enabled")
	ErrAccountLocked      = errors.New("account is temporarily locked")
	ErrUnauthenticated    = errors.New("authentication required")
	ErrForbidden          = errors.New("permission denied")
	ErrInvalidUserPayload = errors.New("invalid user payload")
	ErrUsernameTaken      = errors.New("username already exists")
	ErrRoleNotFound       = errors.New("role not found")
	ErrWeakPassword       = errors.New("password does not satisfy policy")
	ErrPasswordReused     = errors.New("password was used recently")
)

type account struct {
	User         model.User
	PasswordHash string
	MFASecret    string
}

// sessionRecord is a login session, kept in Store.sessions under the
// SHA-256 of its token (sessionKey) and, with a metadata database, in the
// auth_sessions table, so sessions outlive a restart of the server.
type sessionRecord struct {
	UserID    string
	ExpiresAt time.Time
	LastSeen  time.Time
	CreatedAt time.Time
	// storedSeen is LastSeen as last written to the repository; activity is
	// written at most every sessionTouchInterval.
	storedSeen time.Time
}

type captchaRecord struct {
	ID        string
	Answer    string
	ExpiresAt time.Time
}

type loginAttemptRecord struct {
	Failures    int
	LockedUntil time.Time
}

type mfaSetupRecord struct {
	UserID    string
	Secret    string
	CreatedAt time.Time
	ExpiresAt time.Time
}

func demoAccounts(roles map[string]model.Role) map[string]account {
	return map[string]account{
		"admin": {
			User: model.User{
				ID:                 PlatformAdminID,
				Username:           "admin",
				DisplayName:        "平台管理员",
				Email:              "admin@security-product.local",
				Status:             "active",
				MustChangePassword: true,
				PasswordChangedAt:  demoPasswordChangedAt,
				Roles:              []model.RoleRef{{ID: "platform-admin", Name: "平台管理员"}},
				Permissions:        permissionsForRoles(roles, "platform-admin"),
			},
			PasswordHash: hashPassword("admin", "admin123"),
		},
		"sysadmin": {
			User: model.User{
				ID:                 "u-sysadmin",
				Username:           "sysadmin",
				DisplayName:        "系统管理员",
				Email:              "sysadmin@security-product.local",
				Status:             "active",
				MustChangePassword: true,
				PasswordChangedAt:  demoPasswordChangedAt,
				Roles:              []model.RoleRef{{ID: "system-admin", Name: "系统管理员"}},
				Permissions:        permissionsForRoles(roles, "system-admin"),
			},
			PasswordHash: hashPassword("sysadmin", "sysadmin123"),
		},
		"secadmin": {
			User: model.User{
				ID:                 "u-secadmin",
				Username:           "secadmin",
				DisplayName:        "安全操作员",
				Email:              "secadmin@security-product.local",
				Status:             "active",
				MustChangePassword: true,
				PasswordChangedAt:  demoPasswordChangedAt,
				Roles:              []model.RoleRef{{ID: "security-admin", Name: "安全操作员"}},
				Permissions:        permissionsForRoles(roles, "security-admin"),
			},
			PasswordHash: hashPassword("secadmin", "secadmin123"),
		},
		"operator": {
			User: model.User{
				ID:                 "u-operator",
				Username:           "operator",
				DisplayName:        "运维操作员",
				Email:              "operator@security-product.local",
				Status:             "active",
				MustChangePassword: true,
				PasswordChangedAt:  demoPasswordChangedAt,
				Roles:              []model.RoleRef{{ID: "ops-operator", Name: "运维操作员"}},
				Permissions:        permissionsForRoles(roles, "ops-operator"),
			},
			PasswordHash: hashPassword("operator", "operator123"),
		},
		"auditor": {
			User: model.User{
				ID:                 "u-auditor",
				Username:           "auditor",
				DisplayName:        "安全审计员",
				Email:              "auditor@security-product.local",
				Status:             "active",
				MustChangePassword: true,
				PasswordChangedAt:  demoPasswordChangedAt,
				Roles:              []model.RoleRef{{ID: "audit-admin", Name: "安全审计员"}},
				Permissions:        permissionsForRoles(roles, "audit-admin"),
			},
			PasswordHash: hashPassword("auditor", "auditor123"),
		},
	}
}

// configureInitialAdmin runs only when the repository is inserting a missing account.
func configureInitialAdmin(account *model.UserAccount, seeds []model.UserAccount, username, password string) error {
	if account.User.ID != PlatformAdminID {
		return nil
	}
	username = strings.ToLower(strings.TrimSpace(username))
	if username == "" {
		username = account.User.Username
	}
	if username == account.User.Username && (password == "" || hashPassword(username, password) == account.PasswordHash) {
		return nil
	}
	if username != normalizeUsername(username) || len(username) > 96 {
		return errors.New("INITIAL_ADMIN_USERNAME 仅支持最多 96 个英文字母、数字、点、下划线和连字符")
	}
	for _, seed := range seeds {
		if seed.User.ID != PlatformAdminID && strings.EqualFold(seed.User.Username, username) {
			return errors.New("INITIAL_ADMIN_USERNAME 与内置账号重名")
		}
	}
	if err := validatePasswordAgainstPolicy(password, username, demoPasswordPolicy()); err != nil {
		return fmt.Errorf("INITIAL_ADMIN_PASSWORD 至少 8 位，需含大小写字母和数字，并避开弱密码和用户名: %w", err)
	}
	account.User.Username = username
	account.User.PasswordChangedAt = time.Now().Format(time.RFC3339)
	account.PasswordHash = hashPassword(username, password)
	return nil
}

func (s *Store) IsPlatformAdminUsername(username string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.users[strings.ToLower(strings.TrimSpace(username))].User.ID == PlatformAdminID
}

func accountRecords(accounts map[string]account) []model.UserAccount {
	records := make([]model.UserAccount, 0, len(accounts))
	for _, account := range accounts {
		records = append(records, model.UserAccount{
			User:         account.User,
			PasswordHash: account.PasswordHash,
			MFASecret:    account.MFASecret,
		})
	}
	return records
}

func passwordHistoryFromAccounts(accounts []model.UserAccount, changedBy, reason string) map[string][]model.PasswordHistory {
	history := make(map[string][]model.PasswordHistory, len(accounts))
	for _, account := range accounts {
		changedAt := account.User.PasswordChangedAt
		if strings.TrimSpace(changedAt) == "" {
			changedAt = demoPasswordChangedAt
		}
		history[account.User.ID] = []model.PasswordHistory{
			{
				UserID:       account.User.ID,
				PasswordHash: account.PasswordHash,
				ChangedAt:    changedAt,
				ChangedBy:    changedBy,
				Reason:       reason,
			},
		}
	}
	return history
}

func passwordHistoryRecords(history map[string][]model.PasswordHistory) []model.PasswordHistory {
	records := make([]model.PasswordHistory, 0)
	for _, items := range history {
		records = append(records, items...)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].ChangedAt == records[j].ChangedAt {
			return records[i].UserID < records[j].UserID
		}
		return records[i].ChangedAt > records[j].ChangedAt
	})
	return records
}

func passwordHistoryFromRecords(records []model.PasswordHistory) map[string][]model.PasswordHistory {
	history := map[string][]model.PasswordHistory{}
	for _, record := range records {
		history[record.UserID] = append(history[record.UserID], record)
	}
	for userID := range history {
		sortPasswordHistory(history[userID])
	}
	return history
}

func accountsFromRecords(records []model.UserAccount, roles map[string]model.Role) map[string]account {
	accounts := make(map[string]account, len(records))
	for _, record := range records {
		user := record.User
		user.Permissions = permissionsForRoleRefs(roles, user.Roles)
		accounts[strings.ToLower(strings.TrimSpace(user.Username))] = account{
			User:         user,
			PasswordHash: record.PasswordHash,
			MFASecret:    record.MFASecret,
		}
	}
	return accounts
}

func (s *Store) ensurePasswordHistoryLocked() {
	if s.passwordHistory == nil {
		s.passwordHistory = map[string][]model.PasswordHistory{}
	}
	for _, account := range s.users {
		if len(s.passwordHistory[account.User.ID]) > 0 {
			continue
		}
		changedAt := account.User.PasswordChangedAt
		if strings.TrimSpace(changedAt) == "" {
			changedAt = demoPasswordChangedAt
		}
		s.passwordHistory[account.User.ID] = []model.PasswordHistory{
			{
				UserID:       account.User.ID,
				PasswordHash: account.PasswordHash,
				ChangedAt:    changedAt,
				ChangedBy:    "seed",
				Reason:       "recovered-current",
			},
		}
	}
}

func demoRoles() map[string]model.Role {
	return map[string]model.Role{
		"platform-admin": {
			ID:          "platform-admin",
			Name:        "平台管理员",
			Description: "本地引导账号，拥有管理台全部页面和高风险操作权限。",
			Permissions: []string{"*"},
		},
		"system-admin": {
			ID:          "system-admin",
			Name:        "系统管理员",
			Description: "负责账号、认证源、存储与系统配置，不直接发布安全策略或查看敏感审计明细。",
			Permissions: []string{
				"page:overview", "page:metrics", "page:control", "page:users", "page:settings",
				"data:metrics.read",
				"plane:system.manage", "action:refresh", "action:user.manage", "action:storage.configure", "action:config.validate",
			},
		},
		"security-admin": {
			ID:          "security-admin",
			Name:        "安全操作员",
			Description: "负责配置草稿、发布计划、发布门禁和控制面基线，不管理账号或审计留存。",
			Permissions: []string{
				"page:overview", "page:metrics", "page:control",
				"data:metrics.read",
				"plane:security.manage", "action:refresh", "action:admin-api.invoke",
				"action:config.validate", "action:config.publish", "action:config.rollback", "action:sync.manage", "data:config.raw.read",
			},
		},
		"audit-admin": {
			ID:          "audit-admin",
			Name:        "安全审计员",
			Description: "独立查看审计与导出证据，不允许变更实例、用户或策略。",
			Permissions: []string{
				"page:overview", "page:metrics", "page:audit",
				"data:metrics.read", "data:audit.read",
				"plane:audit.read", "action:refresh", "action:audit.export", "action:audit.retention.configure", "action:audit.backup.configure", "action:approval.approve",
			},
		},
		"ops-operator": {
			ID:          "ops-operator",
			Name:        "运维操作员",
			Description: opsOperatorDescription,
			Permissions: []string{
				"page:overview", "page:metrics", "page:control", "page:audit",
				"data:metrics.read", "data:audit.read",
				"action:refresh", "action:admin-api.invoke", "action:config.validate",
			},
		},
		"security-auditor": {
			ID:          "security-auditor",
			Name:        "审计观察员",
			Description: "只读查看总览、指标和审计，不允许变更实例或策略。",
			Permissions: []string{
				"page:overview", "page:metrics", "page:audit",
				"data:metrics.read", "data:audit.read", "action:refresh",
			},
		},
	}
}

func copyRoles(roles map[string]model.Role) map[string]model.Role {
	copied := make(map[string]model.Role, len(roles))
	for id, role := range roles {
		role.Permissions = append([]string(nil), role.Permissions...)
		copied[id] = role
	}
	return copied
}

func demoProviders() []model.AuthProvider {
	return []model.AuthProvider{
		{ID: "local", Name: "本地账号", Type: "password", Status: "enabled", Description: "用于开发和离线部署的内置账号认证。"},
		{ID: "ldap", Name: "LDAP / AD", Type: "ldap", Status: "planned", Description: "预留企业目录对接入口，可映射到角色和权限。"},
		{ID: "oidc", Name: "OIDC / SSO", Type: "oidc", Status: "planned", Description: "预留统一登录入口，可对接企业 IAM。"},
		{ID: "external-guard", Name: "外部认证网关", Type: "admin-api", Status: "planned", Description: "预留认证网关联动能力，供产品分支按需接入。"},
	}
}

func demoPages() []model.PermissionItem {
	return []model.PermissionItem{
		{ID: "overview", Name: "总览", Description: "运行态总览和核心指标", Permission: "page:overview", Layer: "page", Plane: "管理面", Risk: "low"},
		{ID: "metrics", Name: "监控指标", Description: "Prometheus 指标和管理 API 风险分级", Permission: "page:metrics", Layer: "page", Plane: "管理面", Risk: "low"},
		{ID: "control", Name: "控制面", Description: "配置草稿、版本、发布计划和回滚证据", Permission: "page:control", Layer: "page", Plane: "控制面", Risk: "high"},
		{ID: "audit", Name: "审计日志", Description: "审计事件和风险记录", Permission: "page:audit", Layer: "page", Plane: "审计面", Risk: "medium"},
		{ID: "settings", Name: "系统设置", Description: "系统级配置", Permission: "page:settings", Layer: "page", Plane: "管理面", Risk: "high"},
		{ID: "users", Name: "用户与权限", Description: "账号、角色和权限矩阵", Permission: "page:users", Layer: "page", Plane: "管理面", Risk: "high"},
	}
}

func demoActions() []model.PermissionItem {
	return []model.PermissionItem{
		{ID: "refresh", Name: "刷新数据", Description: "重新拉取管理台数据", Permission: "action:refresh", Layer: "action", Plane: "管理面", Risk: "low"},
		{ID: "admin-api-invoke", Name: "调用管理 API", Description: "调用管理 API 诊断或变更接口", Permission: "action:admin-api.invoke", Layer: "action", Plane: "管理面", Risk: "medium"},
		{ID: "config-validate", Name: "校验配置", Description: "校验配置草稿、依赖和发布前检查项", Permission: "action:config.validate", Layer: "action", Plane: "控制面", Risk: "medium"},
		{ID: "config-publish", Name: "发布配置", Description: "将已审批配置版本发布到目标控制面", Permission: "action:config.publish", Layer: "action", Plane: "控制面", Risk: "high", ApprovalRequired: true},
		{ID: "config-rollback", Name: "回滚配置", Description: "按版本回滚配置和控制面绑定", Permission: "action:config.rollback", Layer: "action", Plane: "控制面", Risk: "high", ApprovalRequired: true},
		{ID: "sync-manage", Name: "管理数据同步", Description: "创建、启停与校验 TiCDC 同步任务", Permission: "action:sync.manage", Layer: "action", Plane: "控制面", Risk: "high"},
		{ID: "user-manage", Name: "管理用户", Description: "维护账号、角色与认证源", Permission: "action:user.manage", Layer: "action", Plane: "管理面", Risk: "high"},
		{ID: "audit-export", Name: "导出审计", Description: "导出审计证据和安全事件", Permission: "action:audit.export", Layer: "action", Plane: "审计面", Risk: "medium"},
		{ID: "audit-retention-configure", Name: "配置审计留存", Description: "调整审计留存周期、容量阈值和归档目标", Permission: "action:audit.retention.configure", Layer: "action", Plane: "审计面", Risk: "high", ApprovalRequired: true},
		{ID: "audit-backup-configure", Name: "配置审计备份", Description: "调整审计备份周期、目标、RPO、加密和恢复演练要求", Permission: "action:audit.backup.configure", Layer: "action", Plane: "审计面", Risk: "high", ApprovalRequired: true},
		{ID: "approval-approve", Name: "审批变更", Description: "审批高风险发布、权限和基线变更申请", Permission: "action:approval.approve", Layer: "action", Plane: "审计面", Risk: "high"},
		{ID: "storage-configure", Name: "配置存储", Description: "配置 MySQL、PostgreSQL 或 SQLite 元数据库", Permission: "action:storage.configure", Layer: "action", Plane: "管理面", Risk: "high"},
		{ID: "metrics-read", Name: "查看指标", Description: "读取 Prometheus 和指标聚合数据", Permission: "data:metrics.read", Layer: "data", Plane: "管理面", Risk: "low"},
		{ID: "audit-read", Name: "查看审计", Description: "读取审计日志和风险事件", Permission: "data:audit.read", Layer: "data", Plane: "审计面", Risk: "medium"},
		{ID: "config-raw-read", Name: "查看配置原文", Description: "读取配置原文和差异内容", Permission: "data:config.raw.read", Layer: "data", Plane: "控制面", Risk: "high"},
	}
}

func demoPermissionCatalog() []model.PermissionItem {
	catalog := append([]model.PermissionItem(nil), demoPages()...)
	catalog = append(catalog, demoActions()...)
	catalog = append(catalog,
		model.PermissionItem{ID: "config-baseline-read", Name: "读取基线配置", Description: "查看母版配置、发布门禁和回滚规则", Permission: "config:baseline.read", Layer: "config", Plane: "控制面", Risk: "medium"},
		model.PermissionItem{ID: "config-baseline-write", Name: "编辑基线配置", Description: "调整母版配置、发布门禁和回滚规则", Permission: "config:baseline.write", Layer: "config", Plane: "控制面", Risk: "high", ApprovalRequired: true},
		model.PermissionItem{ID: "config-release-publish", Name: "发布配置版本", Description: "将配置版本发布到目标控制面", Permission: "config:release.publish", Layer: "config", Plane: "控制面", Risk: "high", ApprovalRequired: true},
		model.PermissionItem{ID: "config-auth-manage", Name: "管理认证配置", Description: "维护账号、认证源、密码策略和会话策略", Permission: "config:auth.manage", Layer: "config", Plane: "管理面", Risk: "high"},
		model.PermissionItem{ID: "scope-control-plane", Name: "控制面范围", Description: "限定可见和可操作的配置草稿、版本和发布计划", Permission: "scope:control.plane", Layer: "scope", Plane: "控制面", Risk: "medium"},
		model.PermissionItem{ID: "scope-audit-domain", Name: "审计域范围", Description: "限定可查询、导出的审计事件范围", Permission: "scope:audit.domain", Layer: "scope", Plane: "审计面", Risk: "medium"},
	)
	return catalog
}

func demoPasswordPolicy() model.PasswordPolicy {
	return model.PasswordPolicy{
		MinLength:     8,
		RequireUpper:  true,
		RequireLower:  true,
		RequireNumber: true,
		RequireSymbol: false,
		RejectWeak:    true,
		History:       5,
		ExpiresDays:   90,
	}
}

func demoSessionPolicy() model.SessionPolicy {
	return model.SessionPolicy{
		TTLMinutes:         int(sessionTTL / time.Minute),
		IdleTimeoutMinutes: int(sessionIdleTTL / time.Minute),
		MaxFailures:        maxLoginFailures,
		LockMinutes:        int(loginLockDuration / time.Minute),
		CaptchaTTLMinutes:  int(captchaTTL / time.Minute),
		CaptchaEnabled:     true,
		MFAEnabled:         true,
		MFAIssuer:          mfaIssuer,
		MFADriftSteps:      totpAllowedSkew,
	}
}

func demoAuditPolicy() model.AuditPolicy {
	return model.AuditPolicy{
		RetentionDays:      183,
		QueryKeys:          []string{"at", "actor", "target", "action", "result", "source_ip"},
		ManagedEventTypes:  []string{"auth.login.success", "auth.login.failure", "auth.mfa.required", "auth.mfa.failure", "auth.mfa.setup", "auth.mfa.enable", "auth.mfa.disable", "user.status.change", "config.validate", "config.publish", "config.rollback", "approval.create", "approval.approve", "approval.reject", "audit.backup.change"},
		SecurityEventTypes: []string{"api.request.blocked", "auth.bruteforce.detected", "audit.integrity.warn"},
	}
}

func (s *Store) NewCaptcha() (model.CaptchaChallenge, error) {
	s.mu.Lock()
	if s.captchaOffLocked() {
		s.mu.Unlock()
		return model.CaptchaChallenge{
			ID:        "captcha-disabled",
			ExpiresAt: time.Now().Add(sessionTTL).Format(time.RFC3339),
			Enabled:   false,
		}, nil
	}
	s.mu.Unlock()

	code, err := randomCode(4)
	if err != nil {
		return model.CaptchaChallenge{}, err
	}
	id, err := newToken()
	if err != nil {
		return model.CaptchaChallenge{}, err
	}
	expiresAt := time.Now().Add(captchaTTL)
	svg := fmt.Sprintf(`<svg xmlns="http://www.w3.org/2000/svg" width="128" height="40" viewBox="0 0 128 40">
<path d="M8 30 C32 8, 58 36, 84 14 S116 28, 124 10" fill="none" stroke="#6d8791" stroke-opacity=".65" stroke-width="2"/>
<line x1="10" y1="8" x2="118" y2="32" stroke="#22c7d8" stroke-opacity=".2"/>
<text x="64" y="27" text-anchor="middle" font-family="Menlo, Consolas, monospace" font-size="22" font-weight="700" letter-spacing="4" fill="#eef7fb" stroke="#164f5a" stroke-width="1" paint-order="stroke fill">%s</text>
</svg>`, code)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.captchas[id] = captchaRecord{ID: id, Answer: code, ExpiresAt: expiresAt}

	return model.CaptchaChallenge{
		ID:        id,
		Image:     "data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString([]byte(svg)),
		ExpiresAt: expiresAt.Format(time.RFC3339),
		Enabled:   true,
	}, nil
}

func (s *Store) Login(username, password, captchaID, captchaAnswer string, totpCodes ...string) (model.LoginResponse, error) {
	return s.login(username, password, captchaID, captchaAnswer, false, totpCodes...)
}

// LoginSyncAdmin keeps the single-admin sync console free of legacy MFA prompts.
func (s *Store) LoginSyncAdmin(username, password, captchaID, captchaAnswer string) (model.LoginResponse, error) {
	return s.login(username, password, captchaID, captchaAnswer, true)
}

func (s *Store) login(username, password, captchaID, captchaAnswer string, skipMFA bool, totpCodes ...string) (model.LoginResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	key := strings.ToLower(strings.TrimSpace(username))
	totpCode := ""
	if len(totpCodes) > 0 {
		totpCode = strings.TrimSpace(totpCodes[0])
	}
	if !s.captchaOffLocked() && !s.validateCaptchaLocked(captchaID, captchaAnswer) {
		s.recordAndPersistAuditLocked(newAuthAuditEntry(now, strings.TrimSpace(username), "auth.login.failure", strings.TrimSpace(username), "invalid-captcha", "medium"))
		return model.LoginResponse{}, ErrInvalidCaptcha
	}

	account, ok := s.users[key]
	if lockedUntil, locked := s.loginAttemptLockLocked(key, now); locked {
		s.recordAndPersistAuditLocked(newAuthAuditEntry(now, strings.TrimSpace(username), "auth.login.locked", strings.TrimSpace(username), lockedUntil.Format(time.RFC3339), "high"))
		return model.LoginResponse{}, ErrAccountLocked
	}
	if !ok {
		s.registerUnknownLoginFailureLocked(key, now)
		s.recordAndPersistAuditLocked(newAuthAuditEntry(now, strings.TrimSpace(username), "auth.login.failure", strings.TrimSpace(username), "invalid-credentials", "medium"))
		return model.LoginResponse{}, ErrInvalidCredentials
	}
	if account.User.Status != "active" {
		s.recordAndPersistAuditLocked(newAuthAuditEntry(now, account.User.Username, "auth.login.failure", account.User.Username, "account-disabled", "medium"))
		return model.LoginResponse{}, ErrInvalidCredentials
	}
	if lockedUntil, locked := accountLockedUntil(account.User, now); locked {
		s.recordAndPersistAuditLocked(newAuthAuditEntry(now, account.User.Username, "auth.login.locked", account.User.Username, lockedUntil.Format(time.RFC3339), "high"))
		return model.LoginResponse{}, ErrAccountLocked
	}
	if subtle.ConstantTimeCompare([]byte(account.PasswordHash), []byte(hashPassword(account.User.Username, password))) != 1 {
		account.User.FailedLogins++
		severity := "medium"
		result := "invalid-credentials"
		if account.User.FailedLogins >= maxLoginFailures {
			account.User.LockedUntil = now.Add(loginLockDuration).Format(time.RFC3339)
			result = "locked"
			severity = "high"
		}
		s.users[key] = account
		entry := newAuthAuditEntry(now, account.User.Username, "auth.login.failure", account.User.Username, result, severity)
		if result == "locked" {
			entry.Action = "auth.login.locked"
		}
		entry = s.recordAuditLocked(entry)
		s.persistUserAuthStateLocked(account.User, entry)
		return model.LoginResponse{}, ErrInvalidCredentials
	}
	if account.User.MFAEnabled && !skipMFA {
		if totpCode == "" {
			s.recordAndPersistAuditLocked(newAuthAuditEntry(now, account.User.Username, "auth.mfa.required", account.User.Username, "required", "medium"))
			return model.LoginResponse{}, ErrMFARequired
		}
		if !verifyTOTPCode(account.MFASecret, totpCode, now) {
			account.User.FailedLogins++
			severity := "medium"
			result := "invalid-mfa"
			if account.User.FailedLogins >= maxLoginFailures {
				account.User.LockedUntil = now.Add(loginLockDuration).Format(time.RFC3339)
				result = "locked"
				severity = "high"
			}
			s.users[key] = account
			entry := newAuthAuditEntry(now, account.User.Username, "auth.mfa.failure", account.User.Username, result, severity)
			if result == "locked" {
				entry.Action = "auth.login.locked"
			}
			entry = s.recordAuditLocked(entry)
			s.persistUserAuthStateLocked(account.User, entry)
			if result == "locked" {
				return model.LoginResponse{}, ErrAccountLocked
			}
			return model.LoginResponse{}, ErrInvalidMFA
		}
	}

	policy := demoPasswordPolicy()
	if !account.User.MustChangePassword && passwordExpired(account.User, policy, now) {
		account.User.MustChangePassword = true
		expiredEntry := newAuthAuditEntry(now, account.User.Username, "auth.password.expired", account.User.Username, fmt.Sprintf("expired>%dd", policy.ExpiresDays), "medium")
		expiredEntry = s.recordAuditLocked(expiredEntry)
		s.persistUserAuthStateLocked(account.User, expiredEntry)
	}

	token, err := newToken()
	if err != nil {
		return model.LoginResponse{}, err
	}

	account.User.FailedLogins = 0
	account.User.LockedUntil = ""
	account.User.LastLoginAt = now.Format(time.RFC3339)
	s.users[key] = account

	expiresAt := now.Add(sessionTTL)
	s.saveSessionLocked(sessionKey(token), sessionRecord{UserID: account.User.ID, ExpiresAt: expiresAt, LastSeen: now, CreatedAt: now})
	entry := newAuthAuditEntry(now, account.User.Username, "auth.login.success", account.User.Username, "success", "info")
	entry = s.recordAuditLocked(entry)
	s.persistUserAuthStateLocked(account.User, entry)

	return model.LoginResponse{
		Token:     token,
		ExpiresAt: expiresAt.Format(time.RFC3339),
		User:      account.User,
		Providers: append([]model.AuthProvider(nil), s.authProviders...),
	}, nil
}

func (s *Store) validateCaptchaLocked(id, answer string) bool {
	record, ok := s.captchas[id]
	if ok {
		delete(s.captchas, id)
	}
	if !ok || time.Now().After(record.ExpiresAt) {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(answer), record.Answer)
}

func (s *Store) Authenticate(token string) (model.User, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sessionID := sessionKey(token)
	session, ok := s.sessions[sessionID]
	if !ok || token == "" {
		return model.User{}, time.Time{}, ErrUnauthenticated
	}
	now := time.Now()
	if now.After(session.ExpiresAt) {
		s.recordAndPersistAuditLocked(s.newSessionAuditEntryLocked(session.UserID, now, "auth.session.timeout", "expired", "info"))
		s.dropSessionLocked(sessionID)
		return model.User{}, time.Time{}, ErrUnauthenticated
	}
	if session.LastSeen.IsZero() {
		session.LastSeen = now
	}
	if now.Sub(session.LastSeen) > sessionIdleTTL {
		s.recordAndPersistAuditLocked(s.newSessionAuditEntryLocked(session.UserID, now, "auth.session.timeout", "idle-timeout", "info"))
		s.dropSessionLocked(sessionID)
		return model.User{}, time.Time{}, ErrUnauthenticated
	}
	for key, account := range s.users {
		if account.User.ID == session.UserID {
			if account.User.Status != "active" {
				s.dropSessionLocked(sessionID)
				return model.User{}, time.Time{}, ErrUnauthenticated
			}
			policy := demoPasswordPolicy()
			if !account.User.MustChangePassword && passwordExpired(account.User, policy, now) {
				account.User.MustChangePassword = true
				s.users[key] = account
				expiredEntry := newAuthAuditEntry(now, account.User.Username, "auth.password.expired", account.User.Username, fmt.Sprintf("expired>%dd", policy.ExpiresDays), "medium")
				expiredEntry = s.recordAuditLocked(expiredEntry)
				s.persistUserAuthStateLocked(account.User, expiredEntry)
			}
			session.LastSeen = now
			s.touchSessionLocked(sessionID, &session, false)
			s.sessions[sessionID] = session
			return account.User, session.ExpiresAt, nil
		}
	}
	s.dropSessionLocked(sessionID)
	return model.User{}, time.Time{}, ErrUnauthenticated
}

func (s *Store) Logout(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropSessionLocked(sessionKey(token))
}

func (s *Store) LogoutWithAudit(token, actor string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropSessionLocked(sessionKey(token))
	now := time.Now()
	s.recordAndPersistAuditLocked(newAuthAuditEntry(now, actor, "auth.logout", actor, "success", "info"))
}

func (s *Store) AuthProviders() []model.AuthProvider {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.AuthProvider(nil), s.authProviders...)
}

func (s *Store) SetCaptchaDisabled(disabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.captchaDisabled = disabled
	if disabled {
		s.captchas = map[string]captchaRecord{}
	}
}

// captchaOffLocked reports whether the login asks for no captcha: the
// server was started without it, or the console turned it off.
func (s *Store) captchaOffLocked() bool {
	return s.captchaDisabled || !s.loginSettings.CaptchaEnabled
}

// LoginSettings returns the login settings the console changes.
func (s *Store) LoginSettings() model.LoginSettings {
	s.mu.RLock()
	defer s.mu.RUnlock()
	settings := s.loginSettings
	settings.CaptchaForcedOff = s.captchaDisabled
	return settings
}

// UpdateLoginSettings turns the login captcha on or off, with an audit
// entry; -disable-captcha keeps it off whatever the setting.
func (s *Store) UpdateLoginSettings(request model.LoginSettingsUpdateRequest, actor string) (model.LoginSettings, error) {
	s.mu.RLock()
	settings := s.loginSettings
	repository := s.repository
	s.mu.RUnlock()

	now := time.Now()
	settings.CaptchaEnabled = request.CaptchaEnabled
	settings.UpdatedAt = now.Format("2006-01-02 15:04:05")
	settings.UpdatedBy = actor
	result := "enabled"
	if !settings.CaptchaEnabled {
		result = "disabled"
	}
	entry := model.AuditEntry{
		ID:       fmt.Sprintf("au-%d", now.UnixNano()),
		At:       settings.UpdatedAt,
		Actor:    actor,
		Action:   "auth.captcha.change",
		Target:   "login_settings",
		Result:   result,
		Severity: "high",
		Plane:    "管理面",
		SourceIP: "127.0.0.1",
	}
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateLoginSettingsWithAudit(context.Background(), settings, entry); err != nil {
			return model.LoginSettings{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.loginSettings = settings
	if !settings.CaptchaEnabled {
		s.captchas = map[string]captchaRecord{}
	}
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	settings.CaptchaForcedOff = s.captchaDisabled
	return settings, nil
}

func (s *Store) AuthPolicy() model.AuthPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()

	sessionPolicy := demoSessionPolicy()
	sessionPolicy.CaptchaEnabled = !s.captchaOffLocked()
	return model.AuthPolicy{
		Providers:         append([]model.AuthProvider(nil), s.authProviders...),
		Roles:             rolesFromMap(s.roles),
		Pages:             append([]model.PermissionItem(nil), s.pages...),
		Actions:           append([]model.PermissionItem(nil), s.actions...),
		PermissionCatalog: append([]model.PermissionItem(nil), s.permissions...),
		PasswordPolicy:    demoPasswordPolicy(),
		SessionPolicy:     sessionPolicy,
		AuditPolicy:       demoAuditPolicy(),
	}
}

func (s *Store) Users() []model.User {
	s.mu.RLock()
	defer s.mu.RUnlock()

	users := make([]model.User, 0, len(s.users))
	for _, account := range s.users {
		user := account.User
		user.Roles = append([]model.RoleRef(nil), user.Roles...)
		user.Permissions = append([]string(nil), user.Permissions...)
		users = append(users, user)
	}
	sort.Slice(users, func(i, j int) bool {
		return users[i].Username < users[j].Username
	})
	return users
}

func (s *Store) CreateUser(request model.UserCreateRequest, actor string) (model.User, error) {
	now := time.Now()
	username := normalizeUsername(request.Username)
	displayName := strings.TrimSpace(request.DisplayName)
	email := strings.TrimSpace(request.Email)
	password := request.Password
	if username == "" || displayName == "" || email == "" || len(request.RoleIDs) == 0 {
		return model.User{}, ErrInvalidUserPayload
	}
	if !strings.Contains(email, "@") {
		return model.User{}, ErrInvalidUserPayload
	}
	if err := validatePasswordAgainstPolicy(password, username, demoPasswordPolicy()); err != nil {
		return model.User{}, err
	}

	s.mu.RLock()
	if _, ok := s.users[username]; ok {
		s.mu.RUnlock()
		return model.User{}, ErrUsernameTaken
	}
	roles, err := s.roleRefsForIDsLocked(request.RoleIDs)
	if err != nil {
		s.mu.RUnlock()
		return model.User{}, err
	}
	permissions := permissionsForRoleRefs(s.roles, roles)
	repository := s.repository
	s.mu.RUnlock()

	user := model.User{
		ID:                 newUserID(username),
		Username:           username,
		DisplayName:        displayName,
		Email:              email,
		Status:             "active",
		MustChangePassword: true,
		PasswordChangedAt:  now.Format(time.RFC3339),
		Roles:              roles,
		Permissions:        permissions,
	}
	account := account{
		User:         user,
		PasswordHash: hashPassword(username, password),
	}
	historyItem := newPasswordHistoryItem(model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, actor, "user.create")
	entry := userAuditEntry(now, actor, "user.create", user.Username, "success", "medium")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.CreateUserWithAudit(context.Background(), model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, entry); err != nil {
			if isDuplicateStorageError(err) {
				return model.User{}, ErrUsernameTaken
			}
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.users[username]; ok {
		return model.User{}, ErrUsernameTaken
	}
	s.users[username] = account
	if s.passwordHistory == nil {
		s.passwordHistory = map[string][]model.PasswordHistory{}
	}
	s.passwordHistory[account.User.ID] = appendPasswordHistory(s.passwordHistory[account.User.ID], historyItem, demoPasswordPolicy())
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) UpdateUser(id string, request model.UserUpdateRequest, actor string) (model.User, error) {
	displayName := strings.TrimSpace(request.DisplayName)
	email := strings.TrimSpace(request.Email)
	if displayName == "" || email == "" || !strings.Contains(email, "@") || len(request.RoleIDs) == 0 {
		return model.User{}, ErrInvalidUserPayload
	}

	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(id)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	roles, err := s.roleRefsForIDsLocked(request.RoleIDs)
	if err != nil {
		s.mu.RUnlock()
		return model.User{}, err
	}
	account.User.DisplayName = displayName
	account.User.Email = email
	account.User.Roles = roles
	account.User.Permissions = permissionsForRoleRefs(s.roles, roles)
	repository := s.repository
	s.mu.RUnlock()

	entry := userAuditEntry(time.Now(), actor, "user.update", account.User.Username, "success", "medium")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserWithAudit(context.Background(), account.User, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	s.refreshEffectivePermissionsLocked(time.Now())
	account = s.users[key]
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) ChangePassword(userID, currentPassword, newPassword, actor string) (model.User, error) {
	now := time.Now()
	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(userID)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	if subtle.ConstantTimeCompare([]byte(account.PasswordHash), []byte(hashPassword(account.User.Username, currentPassword))) != 1 {
		s.mu.RUnlock()
		return model.User{}, ErrInvalidCredentials
	}
	if err := validatePasswordAgainstPolicy(newPassword, account.User.Username, demoPasswordPolicy()); err != nil {
		s.mu.RUnlock()
		return model.User{}, err
	}
	newHash := hashPassword(account.User.Username, newPassword)
	if passwordHistoryViolation(newHash, s.passwordHistory[account.User.ID], demoPasswordPolicy()) {
		s.mu.RUnlock()
		return model.User{}, ErrPasswordReused
	}
	account.PasswordHash = newHash
	account.User.MustChangePassword = false
	account.User.PasswordChangedAt = now.Format(time.RFC3339)
	account.User.FailedLogins = 0
	account.User.LockedUntil = ""
	historyItem := newPasswordHistoryItem(model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, actor, "auth.password.change")
	repository := s.repository
	s.mu.RUnlock()

	entry := userAuditEntry(now, actor, "auth.password.change", account.User.Username, "success", "medium")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserPasswordWithAudit(context.Background(), model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	if s.passwordHistory == nil {
		s.passwordHistory = map[string][]model.PasswordHistory{}
	}
	s.passwordHistory[account.User.ID] = appendPasswordHistory(s.passwordHistory[account.User.ID], historyItem, demoPasswordPolicy())
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) SetupMFA(userID, actor string) (model.MFASetupResponse, error) {
	secret, err := newTOTPSecret()
	if err != nil {
		return model.MFASetupResponse{}, err
	}
	now := time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()

	_, account, ok := s.accountByIDLocked(userID)
	if !ok {
		return model.MFASetupResponse{}, errors.New("user not found")
	}
	if account.User.MFAEnabled {
		return model.MFASetupResponse{}, ErrMFAAlreadyEnabled
	}
	expiresAt := now.Add(mfaSetupTTL)
	if s.mfaSetups == nil {
		s.mfaSetups = map[string]mfaSetupRecord{}
	}
	s.mfaSetups[userID] = mfaSetupRecord{
		UserID:    userID,
		Secret:    secret,
		CreatedAt: now,
		ExpiresAt: expiresAt,
	}
	s.recordAndPersistAuditLocked(userAuditEntry(now, actor, "auth.mfa.setup", account.User.Username, "pending", "medium"))

	return model.MFASetupResponse{
		Secret:     secret,
		OTPAuthURL: otpAuthURL(mfaIssuer, account.User.Username, secret),
		Issuer:     mfaIssuer,
		Account:    account.User.Username,
		ExpiresAt:  expiresAt.Format(time.RFC3339),
	}, nil
}

func (s *Store) EnableMFA(userID, code, actor string) (model.User, error) {
	now := time.Now()
	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(userID)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	setup, ok := s.mfaSetups[userID]
	if !ok || now.After(setup.ExpiresAt) {
		s.mu.RUnlock()
		return model.User{}, ErrMFARequired
	}
	if !verifyTOTPCode(setup.Secret, code, now) {
		repository := s.repository
		s.mu.RUnlock()
		entry := userAuditEntry(now, actor, "auth.mfa.failure", account.User.Username, "invalid-code", "medium")
		entry = s.sealAuditEntrySnapshot(entry)
		if repository != nil {
			_ = repository.SaveAuditEntry(context.Background(), entry)
		}
		s.mu.Lock()
		s.audit = append([]model.AuditEntry{entry}, s.audit...)
		s.mu.Unlock()
		return model.User{}, ErrInvalidMFA
	}
	account.User.MFAEnabled = true
	account.User.MFAEnrolledAt = now.Format(time.RFC3339)
	account.MFASecret = setup.Secret
	repository := s.repository
	s.mu.RUnlock()

	entry := userAuditEntry(now, actor, "auth.mfa.enable", account.User.Username, "success", "high")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserMFAWithAudit(context.Background(), model.UserAccount{User: account.User, PasswordHash: account.PasswordHash, MFASecret: account.MFASecret}, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	delete(s.mfaSetups, userID)
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) DisableMFA(userID, code, actor string) (model.User, error) {
	now := time.Now()
	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(userID)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	if account.User.MFAEnabled && !verifyTOTPCode(account.MFASecret, code, now) {
		repository := s.repository
		s.mu.RUnlock()
		entry := userAuditEntry(now, actor, "auth.mfa.failure", account.User.Username, "invalid-disable-code", "medium")
		entry = s.sealAuditEntrySnapshot(entry)
		if repository != nil {
			_ = repository.SaveAuditEntry(context.Background(), entry)
		}
		s.mu.Lock()
		s.audit = append([]model.AuditEntry{entry}, s.audit...)
		s.mu.Unlock()
		return model.User{}, ErrInvalidMFA
	}
	account.User.MFAEnabled = false
	account.User.MFAEnrolledAt = ""
	account.MFASecret = ""
	repository := s.repository
	s.mu.RUnlock()

	entry := userAuditEntry(now, actor, "auth.mfa.disable", account.User.Username, "success", "high")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserMFAWithAudit(context.Background(), model.UserAccount{User: account.User, PasswordHash: account.PasswordHash, MFASecret: account.MFASecret}, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	delete(s.mfaSetups, userID)
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) ResetUserPassword(id string, request model.PasswordResetRequest, actor string) (model.User, error) {
	now := time.Now()
	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(id)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	if err := validatePasswordAgainstPolicy(request.Password, account.User.Username, demoPasswordPolicy()); err != nil {
		s.mu.RUnlock()
		return model.User{}, err
	}
	newHash := hashPassword(account.User.Username, request.Password)
	if passwordHistoryViolation(newHash, s.passwordHistory[account.User.ID], demoPasswordPolicy()) {
		s.mu.RUnlock()
		return model.User{}, ErrPasswordReused
	}
	account.PasswordHash = newHash
	account.User.MustChangePassword = true
	account.User.PasswordChangedAt = now.Format(time.RFC3339)
	account.User.FailedLogins = 0
	account.User.LockedUntil = ""
	historyItem := newPasswordHistoryItem(model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, actor, "user.password.reset")
	repository := s.repository
	s.mu.RUnlock()

	entry := userAuditEntry(now, actor, "user.password.reset", account.User.Username, "success", "high")
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserPasswordWithAudit(context.Background(), model.UserAccount{User: account.User, PasswordHash: account.PasswordHash}, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	if s.passwordHistory == nil {
		s.passwordHistory = map[string][]model.PasswordHistory{}
	}
	s.passwordHistory[account.User.ID] = appendPasswordHistory(s.passwordHistory[account.User.ID], historyItem, demoPasswordPolicy())
	s.invalidateUserSessionsLocked(account.User.ID)
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) LockUser(id, actor string) (model.User, error) {
	return s.setUserLock(id, actor, true)
}

func (s *Store) UnlockUser(id, actor string) (model.User, error) {
	return s.setUserLock(id, actor, false)
}

func (s *Store) setUserLock(id, actor string, locked bool) (model.User, error) {
	s.mu.RLock()
	key, account, ok := s.accountByIDLocked(id)
	if !ok {
		s.mu.RUnlock()
		return model.User{}, errors.New("user not found")
	}
	if locked && strings.EqualFold(account.User.Username, actor) {
		s.mu.RUnlock()
		return model.User{}, ErrCannotDisableCurrentUser
	}
	if locked {
		account.User.LockedUntil = time.Now().Add(100 * 365 * 24 * time.Hour).Format(time.RFC3339)
		account.User.FailedLogins = maxLoginFailures
	} else {
		account.User.LockedUntil = ""
		account.User.FailedLogins = 0
	}
	repository := s.repository
	s.mu.RUnlock()

	result := "locked"
	action := "user.lock"
	severity := "high"
	if !locked {
		result = "unlocked"
		action = "user.unlock"
		severity = "medium"
	}
	entry := userAuditEntry(time.Now(), actor, action, account.User.Username, result, severity)
	entry = s.sealAuditEntrySnapshot(entry)
	if repository != nil {
		if err := repository.UpdateUserAuthStateWithAudit(context.Background(), account.User, entry); err != nil {
			return model.User{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[key] = account
	if locked {
		s.invalidateUserSessionsLocked(account.User.ID)
	}
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return account.User, nil
}

func (s *Store) roleRefsForIDsLocked(ids []string) ([]model.RoleRef, error) {
	seen := map[string]bool{}
	refs := make([]model.RoleRef, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		role, ok := s.roles[id]
		if !ok {
			return nil, ErrRoleNotFound
		}
		seen[id] = true
		refs = append(refs, model.RoleRef{ID: role.ID, Name: role.Name})
	}
	if len(refs) == 0 {
		return nil, ErrInvalidUserPayload
	}
	return refs, nil
}

func (s *Store) accountByIDLocked(id string) (string, account, bool) {
	for username, account := range s.users {
		if account.User.ID == id {
			return username, account, true
		}
	}
	return "", account{}, false
}

func (s *Store) invalidateUserSessionsLocked(userID string) {
	for key, session := range s.sessions {
		if session.UserID == userID {
			delete(s.sessions, key)
		}
	}
	if s.repository != nil {
		_ = s.repository.DeleteUserSessions(context.Background(), userID)
	}
}

func normalizeUsername(username string) string {
	username = strings.ToLower(strings.TrimSpace(username))
	var builder strings.Builder
	for _, ch := range username {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' {
			builder.WriteRune(ch)
		}
	}
	return builder.String()
}

func newUserID(username string) string {
	sum := sha256.Sum256([]byte(normalizeUsername(username)))
	return "u-" + strings.ReplaceAll(normalizeUsername(username), ".", "-") + "-" + hex.EncodeToString(sum[:])[:8]
}

func validatePasswordAgainstPolicy(password, username string, policy model.PasswordPolicy) error {
	if len([]rune(password)) < policy.MinLength {
		return ErrWeakPassword
	}
	var hasUpper, hasLower, hasNumber, hasSymbol bool
	for _, ch := range password {
		switch {
		case unicode.IsUpper(ch):
			hasUpper = true
		case unicode.IsLower(ch):
			hasLower = true
		case unicode.IsNumber(ch):
			hasNumber = true
		case unicode.IsPunct(ch) || unicode.IsSymbol(ch):
			hasSymbol = true
		}
	}
	if policy.RequireUpper && !hasUpper {
		return ErrWeakPassword
	}
	if policy.RequireLower && !hasLower {
		return ErrWeakPassword
	}
	if policy.RequireNumber && !hasNumber {
		return ErrWeakPassword
	}
	if policy.RequireSymbol && !hasSymbol {
		return ErrWeakPassword
	}
	if policy.RejectWeak && isWeakPassword(password, username) {
		return ErrWeakPassword
	}
	return nil
}

func passwordHistoryViolation(passwordHash string, history []model.PasswordHistory, policy model.PasswordPolicy) bool {
	if policy.History <= 0 {
		return false
	}
	history = append([]model.PasswordHistory(nil), history...)
	sortPasswordHistory(history)
	limit := policy.History
	if len(history) < limit {
		limit = len(history)
	}
	for i := 0; i < limit; i++ {
		if subtle.ConstantTimeCompare([]byte(history[i].PasswordHash), []byte(passwordHash)) == 1 {
			return true
		}
	}
	return false
}

func appendPasswordHistory(history []model.PasswordHistory, item model.PasswordHistory, policy model.PasswordPolicy) []model.PasswordHistory {
	next := append(append([]model.PasswordHistory(nil), history...), item)
	sortPasswordHistory(next)
	if policy.History > 0 && len(next) > policy.History {
		next = next[:policy.History]
	}
	return next
}

func newPasswordHistoryItem(account model.UserAccount, actor, reason string) model.PasswordHistory {
	return model.PasswordHistory{
		UserID:       account.User.ID,
		PasswordHash: account.PasswordHash,
		ChangedAt:    account.User.PasswordChangedAt,
		ChangedBy:    actor,
		Reason:       reason,
	}
}

func sortPasswordHistory(history []model.PasswordHistory) {
	sort.SliceStable(history, func(i, j int) bool {
		if history[i].ChangedAt == history[j].ChangedAt {
			return history[i].PasswordHash < history[j].PasswordHash
		}
		return history[i].ChangedAt > history[j].ChangedAt
	})
}

func passwordExpired(user model.User, policy model.PasswordPolicy, now time.Time) bool {
	if policy.ExpiresDays <= 0 {
		return false
	}
	if strings.TrimSpace(user.PasswordChangedAt) == "" {
		return true
	}
	changedAt, err := time.Parse(time.RFC3339, user.PasswordChangedAt)
	if err != nil {
		return true
	}
	return now.Sub(changedAt) > time.Duration(policy.ExpiresDays)*24*time.Hour
}

type passwordLifecycleStats struct {
	MustChange     int
	Expired        int
	HistoryUsers   int
	HistoryEntries int
	MFAEnabled     int
}

func passwordLifecycleStatsLocked(users map[string]account, history map[string][]model.PasswordHistory, policy model.PasswordPolicy, now time.Time) passwordLifecycleStats {
	stats := passwordLifecycleStats{}
	for _, account := range users {
		if account.User.MustChangePassword {
			stats.MustChange++
		}
		if passwordExpired(account.User, policy, now) {
			stats.Expired++
		}
		if account.User.MFAEnabled {
			stats.MFAEnabled++
		}
	}
	for _, items := range history {
		if len(items) == 0 {
			continue
		}
		stats.HistoryUsers++
		stats.HistoryEntries += len(items)
	}
	return stats
}

func isWeakPassword(password, username string) bool {
	normalized := strings.ToLower(strings.TrimSpace(password))
	weak := map[string]bool{
		"password": true, "password1": true, "admin123": true, "administrator": true,
		"123456": true, "12345678": true, "qwerty123": true, "security123": true,
	}
	if weak[normalized] {
		return true
	}
	username = strings.ToLower(strings.TrimSpace(username))
	return username != "" && strings.Contains(normalized, username)
}

func isDuplicateStorageError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "unique") || strings.Contains(message, "duplicate")
}

func userAuditEntry(now time.Time, actor, action, target, result, severity string) model.AuditEntry {
	return model.AuditEntry{
		ID:       fmt.Sprintf("au-%d", now.UnixNano()),
		At:       now.Format("2006-01-02 15:04:05"),
		Actor:    actor,
		Action:   action,
		Target:   target,
		Result:   result,
		Severity: severity,
		Plane:    "管理面",
		SourceIP: "127.0.0.1",
	}
}

func (s *Store) loginAttemptLockLocked(key string, now time.Time) (time.Time, bool) {
	attempt, ok := s.loginAttempts[key]
	if !ok || attempt.LockedUntil.IsZero() {
		return time.Time{}, false
	}
	if now.After(attempt.LockedUntil) {
		delete(s.loginAttempts, key)
		return time.Time{}, false
	}
	return attempt.LockedUntil, true
}

func (s *Store) registerUnknownLoginFailureLocked(key string, now time.Time) {
	if key == "" {
		key = "anonymous"
	}
	attempt := s.loginAttempts[key]
	attempt.Failures++
	if attempt.Failures >= maxLoginFailures {
		attempt.LockedUntil = now.Add(loginLockDuration)
	}
	s.loginAttempts[key] = attempt
}

func accountLockedUntil(user model.User, now time.Time) (time.Time, bool) {
	if user.LockedUntil == "" {
		return time.Time{}, false
	}
	lockedUntil, err := time.Parse(time.RFC3339, user.LockedUntil)
	if err != nil {
		return time.Time{}, false
	}
	return lockedUntil, now.Before(lockedUntil)
}

func newAuthAuditEntry(now time.Time, actor, action, target, result, severity string) model.AuditEntry {
	actor = strings.TrimSpace(actor)
	if actor == "" {
		actor = "anonymous"
	}
	target = strings.TrimSpace(target)
	if target == "" {
		target = actor
	}
	return model.AuditEntry{
		ID:       fmt.Sprintf("au-%d", now.UnixNano()),
		At:       now.Format("2006-01-02 15:04:05"),
		Actor:    actor,
		Action:   action,
		Target:   target,
		Result:   result,
		Severity: severity,
		Plane:    "管理面",
		SourceIP: "127.0.0.1",
	}
}

func (s *Store) newSessionAuditEntryLocked(userID string, now time.Time, action, result, severity string) model.AuditEntry {
	actor := userID
	for _, account := range s.users {
		if account.User.ID == userID {
			actor = account.User.Username
			break
		}
	}
	return newAuthAuditEntry(now, actor, action, actor, result, severity)
}

func (s *Store) recordAuditLocked(entry model.AuditEntry) model.AuditEntry {
	entry = s.sealAuditEntryLocked(entry)
	s.audit = append([]model.AuditEntry{entry}, s.audit...)
	return entry
}

func (s *Store) recordAndPersistAuditLocked(entry model.AuditEntry) {
	entry = s.recordAuditLocked(entry)
	s.persistAuditLocked(entry)
}

func (s *Store) persistAuditLocked(entry model.AuditEntry) {
	if s.repository == nil {
		return
	}
	_ = s.repository.SaveAuditEntry(context.Background(), entry)
}

func (s *Store) persistUserAuthStateLocked(user model.User, entry model.AuditEntry) {
	if s.repository == nil {
		return
	}
	_ = s.repository.UpdateUserAuthStateWithAudit(context.Background(), user, entry)
}

func (s *Store) Roles() []model.Role {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return rolesFromMap(s.roles)
}

func rolesFromMap(source map[string]model.Role) []model.Role {
	roles := make([]model.Role, 0, len(source))
	for _, role := range source {
		role.Permissions = append([]string(nil), role.Permissions...)
		roles = append(roles, role)
	}
	sort.Slice(roles, func(i, j int) bool {
		return roles[i].ID < roles[j].ID
	})
	return roles
}

func UserHasPermission(user model.User, permission string) bool {
	if permission == "" {
		return true
	}
	for _, item := range user.Permissions {
		if item == "*" || item == permission {
			return true
		}
	}
	return false
}

func permissionsForRoles(roles map[string]model.Role, ids ...string) []string {
	seen := map[string]bool{}
	permissions := []string{}
	for _, id := range ids {
		role, ok := roles[id]
		if !ok {
			continue
		}
		for _, permission := range role.Permissions {
			if !seen[permission] {
				seen[permission] = true
				permissions = append(permissions, permission)
			}
		}
	}
	return permissions
}

func permissionsForRoleRefs(roles map[string]model.Role, refs []model.RoleRef) []string {
	ids := make([]string, 0, len(refs))
	for _, ref := range refs {
		ids = append(ids, ref.ID)
	}
	return permissionsForRoles(roles, ids...)
}

func hashPassword(username, password string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(username) + ":" + password + ":security-product-demo"))
	return hex.EncodeToString(sum[:])
}

func newToken() (string, error) {
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(bytes), nil
}

func randomCode(length int) (string, error) {
	const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	var builder strings.Builder
	for i := 0; i < length; i++ {
		index, err := rand.Int(rand.Reader, big.NewInt(int64(len(chars))))
		if err != nil {
			return "", err
		}
		builder.WriteByte(chars[index.Int64()])
	}
	return builder.String(), nil
}

// RenewActiveSession is used only by the standalone sync administrator UI.
// Authentication must succeed first; expired and idle sessions stay expired.
func (s *Store) RenewActiveSession(token string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	sessionID := sessionKey(token)
	session, ok := s.sessions[sessionID]
	now := time.Now()
	if !ok || now.After(session.ExpiresAt) || now.Sub(session.LastSeen) > sessionIdleTTL {
		return time.Time{}
	}
	if session.ExpiresAt.Sub(now) < sessionTTL/2 {
		session.ExpiresAt = now.Add(sessionTTL)
		s.touchSessionLocked(sessionID, &session, true)
		s.sessions[sessionID] = session
	}
	return session.ExpiresAt
}

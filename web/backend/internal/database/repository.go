// Copyright 2026 TenSafe, Inc.

package database

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"dbnginx-web/backend/internal/model"
)

type Repository struct {
	db      *sql.DB
	dialect string
}

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func NewRepository(db *sql.DB, driver string) *Repository {
	return &Repository{db: db, dialect: displayDriver(driver)}
}

func (r *Repository) Migrate(ctx context.Context) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS roles (
			id VARCHAR(96) PRIMARY KEY,
			name VARCHAR(128) NOT NULL,
			description TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS role_permissions (
			role_id VARCHAR(96) NOT NULL,
			permission VARCHAR(160) NOT NULL,
			PRIMARY KEY (role_id, permission)
		)`,
		`CREATE TABLE IF NOT EXISTS users (
			id VARCHAR(96) PRIMARY KEY,
			username VARCHAR(96) NOT NULL UNIQUE,
			display_name VARCHAR(128) NOT NULL,
			email VARCHAR(180) NOT NULL,
			status VARCHAR(32) NOT NULL,
			password_hash VARCHAR(128) NOT NULL,
			password_changed_at VARCHAR(32) NOT NULL DEFAULT '',
			mfa_enabled VARCHAR(8) NOT NULL DEFAULT 'false',
			mfa_secret VARCHAR(128) NOT NULL DEFAULT '',
			mfa_enrolled_at VARCHAR(32) NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS user_roles (
			user_id VARCHAR(96) NOT NULL,
			role_id VARCHAR(96) NOT NULL,
			role_name VARCHAR(128) NOT NULL,
			PRIMARY KEY (user_id, role_id)
		)`,
		`CREATE TABLE IF NOT EXISTS password_history (
			user_id VARCHAR(96) NOT NULL,
			password_hash VARCHAR(128) NOT NULL,
			changed_at VARCHAR(32) NOT NULL,
			changed_by VARCHAR(128) NOT NULL,
			reason VARCHAR(64) NOT NULL,
			PRIMARY KEY (user_id, password_hash, changed_at)
		)`,
		`CREATE TABLE IF NOT EXISTS policy_rules (
			id VARCHAR(96) PRIMARY KEY,
			policy_id VARCHAR(96) NOT NULL,
			name VARCHAR(160) NOT NULL,
			category VARCHAR(96) NOT NULL,
			match_expr TEXT NOT NULL,
			rule_action TEXT NOT NULL,
			effect VARCHAR(48) NOT NULL,
			priority INTEGER NOT NULL,
			status VARCHAR(32) NOT NULL,
			owner VARCHAR(96) NOT NULL,
			risk VARCHAR(32) NOT NULL,
			updated_at VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS audit_entries (
			id VARCHAR(96) PRIMARY KEY,
			at VARCHAR(32) NOT NULL,
			actor VARCHAR(128) NOT NULL,
			action_name VARCHAR(128) NOT NULL,
			target VARCHAR(180) NOT NULL,
			result VARCHAR(96) NOT NULL,
			severity VARCHAR(32) NOT NULL,
			plane VARCHAR(64) NOT NULL,
			source_ip VARCHAR(96) NOT NULL,
			previous_hash VARCHAR(128) NOT NULL DEFAULT '',
			entry_hash VARCHAR(128) NOT NULL DEFAULT ''
		)`,
		`CREATE TABLE IF NOT EXISTS change_approvals (
			id VARCHAR(96) PRIMARY KEY,
			rule_id VARCHAR(96) NOT NULL,
			change_text VARCHAR(220) NOT NULL,
			requester VARCHAR(128) NOT NULL,
			required_role VARCHAR(96) NOT NULL,
			desired_status VARCHAR(32) NOT NULL,
			status VARCHAR(32) NOT NULL,
			age VARCHAR(32) NOT NULL,
			created_at VARCHAR(32) NOT NULL,
			resolved_at VARCHAR(32) NOT NULL,
			reviewer VARCHAR(128) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS permission_requests (
			id VARCHAR(96) PRIMARY KEY,
			requester VARCHAR(128) NOT NULL,
			target_user VARCHAR(128) NOT NULL,
			permission_text VARCHAR(180) NOT NULL,
			scope_text TEXT NOT NULL,
			reason TEXT NOT NULL,
			risk VARCHAR(32) NOT NULL,
			status VARCHAR(32) NOT NULL,
			requested_at VARCHAR(32) NOT NULL,
			expires_at VARCHAR(32) NOT NULL,
			reviewer VARCHAR(128) NOT NULL,
			resolved_at VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS access_reviews (
			id VARCHAR(96) PRIMARY KEY,
			name VARCHAR(180) NOT NULL,
			scope_text TEXT NOT NULL,
			owner_role VARCHAR(96) NOT NULL,
			status VARCHAR(32) NOT NULL,
			due_at VARCHAR(32) NOT NULL,
			completed_at VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS access_review_findings (
			review_id VARCHAR(96) NOT NULL,
			id VARCHAR(96) NOT NULL,
			user_name VARCHAR(128) NOT NULL,
			permission_text VARCHAR(180) NOT NULL,
			risk VARCHAR(32) NOT NULL,
			decision_text VARCHAR(64) NOT NULL,
			evidence TEXT NOT NULL,
			PRIMARY KEY (review_id, id)
		)`,
		`CREATE TABLE IF NOT EXISTS control_plane_state (
			id VARCHAR(32) PRIMARY KEY,
			last_published_version VARCHAR(96) NOT NULL,
			last_published_at VARCHAR(32) NOT NULL,
			validation_status VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS config_versions (
			id VARCHAR(96) PRIMARY KEY,
			version VARCHAR(96) NOT NULL,
			draft_id VARCHAR(96) NOT NULL,
			git_ref VARCHAR(160) NOT NULL,
			checksum VARCHAR(128) NOT NULL,
			author VARCHAR(128) NOT NULL,
			created_at VARCHAR(32) NOT NULL,
			status VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS release_plans (
			id VARCHAR(96) PRIMARY KEY,
			name VARCHAR(180) NOT NULL,
			version_id VARCHAR(96) NOT NULL,
			target_name VARCHAR(128) NOT NULL,
			stage VARCHAR(64) NOT NULL,
			status VARCHAR(32) NOT NULL,
			requester VARCHAR(128) NOT NULL,
			approver VARCHAR(128) NOT NULL,
			created_at VARCHAR(32) NOT NULL,
			window_text VARCHAR(96) NOT NULL,
			rollback_version VARCHAR(96) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS release_checks (
			release_id VARCHAR(96) NOT NULL,
			check_name VARCHAR(128) NOT NULL,
			status VARCHAR(32) NOT NULL,
			evidence TEXT NOT NULL,
			check_order INTEGER NOT NULL,
			PRIMARY KEY (release_id, check_name)
		)`,
		`CREATE TABLE IF NOT EXISTS audit_retention (
			id VARCHAR(32) PRIMARY KEY,
			retention_days INTEGER NOT NULL,
			hot_days INTEGER NOT NULL,
			archive_target TEXT NOT NULL,
			last_archive_at VARCHAR(32) NOT NULL,
			capacity_threshold INTEGER NOT NULL,
			integrity_mode VARCHAR(64) NOT NULL,
			status VARCHAR(32) NOT NULL,
			query_keys TEXT NOT NULL,
			export_formats TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS audit_backup_policy (
			id VARCHAR(32) PRIMARY KEY,
			enabled VARCHAR(8) NOT NULL,
			schedule_text VARCHAR(96) NOT NULL,
			target TEXT NOT NULL,
			last_backup_at VARCHAR(32) NOT NULL,
			last_restore_test_at VARCHAR(32) NOT NULL,
			rpo_hours INTEGER NOT NULL,
			encryption VARCHAR(96) NOT NULL,
			integrity_mode VARCHAR(96) NOT NULL,
			status VARCHAR(32) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS login_settings (
			id VARCHAR(32) PRIMARY KEY,
			captcha_enabled VARCHAR(8) NOT NULL,
			updated_at VARCHAR(32) NOT NULL,
			updated_by VARCHAR(96) NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS auth_sessions (
			token_hash VARCHAR(64) PRIMARY KEY,
			user_id VARCHAR(96) NOT NULL,
			expires_at VARCHAR(32) NOT NULL,
			last_seen VARCHAR(32) NOT NULL,
			created_at VARCHAR(32) NOT NULL
		)`,
	}
	for _, statement := range statements {
		if _, err := r.db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	if err := r.ensureUserAuthColumns(ctx); err != nil {
		return err
	}
	if err := r.migrateConfigDrafts(ctx); err != nil {
		return err
	}
	return r.ensureAuditIntegrityColumns(ctx)
}

func (r *Repository) ensureUserAuthColumns(ctx context.Context) error {
	columns := []string{
		"ADD COLUMN must_change_password VARCHAR(8) NOT NULL DEFAULT 'false'",
		"ADD COLUMN password_changed_at VARCHAR(32) NOT NULL DEFAULT ''",
		"ADD COLUMN mfa_enabled VARCHAR(8) NOT NULL DEFAULT 'false'",
		"ADD COLUMN mfa_secret VARCHAR(128) NOT NULL DEFAULT ''",
		"ADD COLUMN mfa_enrolled_at VARCHAR(32) NOT NULL DEFAULT ''",
		"ADD COLUMN last_login_at VARCHAR(32) NOT NULL DEFAULT ''",
		"ADD COLUMN locked_until VARCHAR(32) NOT NULL DEFAULT ''",
		"ADD COLUMN failed_logins INTEGER NOT NULL DEFAULT 0",
	}
	for _, column := range columns {
		if _, err := r.db.ExecContext(ctx, "ALTER TABLE users "+column); err != nil && !isDuplicateColumnError(err) {
			return err
		}
	}
	return nil
}

func (r *Repository) ensureAuditIntegrityColumns(ctx context.Context) error {
	columns := []string{
		"ADD COLUMN previous_hash VARCHAR(128) NOT NULL DEFAULT ''",
		"ADD COLUMN entry_hash VARCHAR(128) NOT NULL DEFAULT ''",
	}
	for _, column := range columns {
		if _, err := r.db.ExecContext(ctx, "ALTER TABLE audit_entries "+column); err != nil && !isDuplicateColumnError(err) {
			return err
		}
	}
	return nil
}

func isDuplicateColumnError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "duplicate column") ||
		strings.Contains(message, "already exists") ||
		strings.Contains(message, "duplicate") ||
		strings.Contains(message, "42701")
}

func (r *Repository) SeedRoles(ctx context.Context, roles map[string]model.Role) error {
	for _, role := range roles {
		exists, err := r.exists(ctx, "roles", role.ID)
		if err != nil {
			return err
		}
		if !exists {
			if err := r.insertRole(ctx, r.db, role); err != nil {
				return err
			}
		}
		for _, permission := range role.Permissions {
			exists, err := r.rolePermissionExists(ctx, role.ID, permission)
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			if err := r.insertRolePermission(ctx, r.db, role.ID, permission); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Repository) SeedUserAccounts(ctx context.Context, accounts []model.UserAccount, prepareNew func(*model.UserAccount) error) error {
	for _, account := range accounts {
		exists, err := r.exists(ctx, "users", account.User.ID)
		if err != nil {
			return err
		}
		if !exists {
			if err := prepareNew(&account); err != nil {
				return err
			}
			if err := r.insertUserAccount(ctx, r.db, account); err != nil {
				return err
			}
		}
		for _, role := range account.User.Roles {
			exists, err := r.userRoleExists(ctx, account.User.ID, role.ID)
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			if err := r.insertUserRole(ctx, r.db, account.User.ID, role); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Repository) SeedPasswordHistory(ctx context.Context, history []model.PasswordHistory) error {
	for _, item := range history {
		exists, err := r.passwordHistoryExists(ctx, item.UserID, item.PasswordHash, item.ChangedAt)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if err := r.insertPasswordHistory(ctx, r.db, item); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) SeedPolicyRules(ctx context.Context, rules []model.PolicyRule) error {
	for _, rule := range rules {
		exists, err := r.exists(ctx, "policy_rules", rule.ID)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if err := r.insertPolicyRule(ctx, r.db, rule); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) SeedAuditEntries(ctx context.Context, entries []model.AuditEntry) error {
	for _, entry := range entries {
		exists, err := r.exists(ctx, "audit_entries", entry.ID)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if err := r.insertAuditEntry(ctx, r.db, entry); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) SaveAuditEntry(ctx context.Context, entry model.AuditEntry) error {
	return r.insertAuditEntry(ctx, r.db, entry)
}

func (r *Repository) UpdateAuditIntegrity(ctx context.Context, entries []model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`UPDATE audit_entries SET previous_hash = %s, entry_hash = %s WHERE id = %s`, r.placeholder(1), r.placeholder(2), r.placeholder(3))
	for _, entry := range entries {
		if _, err := tx.ExecContext(ctx, query, entry.PreviousHash, entry.Hash, entry.ID); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (r *Repository) SeedApprovals(ctx context.Context, approvals []model.ApprovalItem) error {
	for _, approval := range approvals {
		exists, err := r.exists(ctx, "change_approvals", approval.ID)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if err := r.insertApproval(ctx, r.db, approval); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) SeedControlPlane(ctx context.Context, control model.ControlPlaneOverview) error {
	exists, err := r.exists(ctx, "control_plane_state", "default")
	if err != nil {
		return err
	}
	if !exists {
		if err := r.insertControlPlaneState(ctx, r.db, control); err != nil {
			return err
		}
	}
	if err := r.seedConfigDrafts(ctx, control.Drafts); err != nil {
		return err
	}
	for _, version := range control.Versions {
		exists, err := r.exists(ctx, "config_versions", version.ID)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		if err := r.insertConfigVersion(ctx, r.db, version); err != nil {
			return err
		}
	}
	for _, release := range control.Releases {
		exists, err := r.exists(ctx, "release_plans", release.ID)
		if err != nil {
			return err
		}
		if !exists {
			if err := r.insertReleasePlan(ctx, r.db, release); err != nil {
				return err
			}
		}
		for index, check := range release.Checks {
			exists, err := r.releaseCheckExists(ctx, release.ID, check.Name)
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			if err := r.insertReleaseCheck(ctx, r.db, release.ID, check, index); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Repository) SeedAuditRetention(ctx context.Context, retention model.AuditRetention) error {
	exists, err := r.exists(ctx, "audit_retention", "default")
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return r.insertAuditRetention(ctx, r.db, retention)
}

func (r *Repository) SeedAuditBackupPolicy(ctx context.Context, backup model.AuditBackupPolicy) error {
	exists, err := r.exists(ctx, "audit_backup_policy", "default")
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return r.insertAuditBackupPolicy(ctx, r.db, backup)
}

// SeedLoginSettings stores the default login settings once.
func (r *Repository) SeedLoginSettings(ctx context.Context, settings model.LoginSettings) error {
	exists, err := r.exists(ctx, "login_settings", "default")
	if err != nil || exists {
		return err
	}
	query := fmt.Sprintf(`INSERT INTO login_settings (id, captcha_enabled, updated_at, updated_by) VALUES (%s)`, r.placeholders(4))
	_, err = r.db.ExecContext(ctx, query, "default", boolString(settings.CaptchaEnabled), settings.UpdatedAt, settings.UpdatedBy)
	return err
}

func (r *Repository) LoginSettings(ctx context.Context) (model.LoginSettings, error) {
	query := fmt.Sprintf(`SELECT captcha_enabled, updated_at, updated_by FROM login_settings WHERE id = %s`, r.placeholder(1))
	var settings model.LoginSettings
	var enabled string
	if err := r.db.QueryRowContext(ctx, query, "default").Scan(&enabled, &settings.UpdatedAt, &settings.UpdatedBy); err != nil {
		return model.LoginSettings{}, err
	}
	settings.CaptchaEnabled = parseBoolish(enabled)
	return settings, nil
}

// UpdateLoginSettingsWithAudit stores the login settings with the audit
// entry of their change in one transaction.
func (r *Repository) UpdateLoginSettingsWithAudit(ctx context.Context, settings model.LoginSettings, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`UPDATE login_settings SET captcha_enabled = %s, updated_at = %s, updated_by = %s WHERE id = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3), r.placeholder(4))
	if _, err := tx.ExecContext(ctx, query, boolString(settings.CaptchaEnabled), settings.UpdatedAt, settings.UpdatedBy, "default"); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) Roles(ctx context.Context) (map[string]model.Role, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, name, description FROM roles ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}

	var roleItems []model.Role
	for rows.Next() {
		var role model.Role
		if err := rows.Scan(&role.ID, &role.Name, &role.Description); err != nil {
			_ = rows.Close()
			return nil, err
		}
		roleItems = append(roleItems, role)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	roles := map[string]model.Role{}
	for _, role := range roleItems {
		permissions, err := r.rolePermissions(ctx, role.ID)
		if err != nil {
			return nil, err
		}
		role.Permissions = permissions
		roles[role.ID] = role
	}
	return roles, nil
}

func (r *Repository) UserAccounts(ctx context.Context) ([]model.UserAccount, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, username, display_name, email, status, password_hash, must_change_password, password_changed_at, mfa_enabled, mfa_secret, mfa_enrolled_at, last_login_at, locked_until, failed_logins FROM users ORDER BY username ASC`)
	if err != nil {
		return nil, err
	}

	var accounts []model.UserAccount
	for rows.Next() {
		var account model.UserAccount
		var mustChangePassword string
		var mfaEnabled string
		if err := rows.Scan(&account.User.ID, &account.User.Username, &account.User.DisplayName, &account.User.Email, &account.User.Status, &account.PasswordHash, &mustChangePassword, &account.User.PasswordChangedAt, &mfaEnabled, &account.MFASecret, &account.User.MFAEnrolledAt, &account.User.LastLoginAt, &account.User.LockedUntil, &account.User.FailedLogins); err != nil {
			_ = rows.Close()
			return nil, err
		}
		account.User.MustChangePassword = parseBoolish(mustChangePassword)
		account.User.MFAEnabled = parseBoolish(mfaEnabled)
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	for i := range accounts {
		roles, err := r.userRoles(ctx, accounts[i].User.ID)
		if err != nil {
			return nil, err
		}
		accounts[i].User.Roles = roles
	}
	return accounts, nil
}

func (r *Repository) PasswordHistory(ctx context.Context) ([]model.PasswordHistory, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT user_id, password_hash, changed_at, changed_by, reason FROM password_history ORDER BY changed_at DESC, user_id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var history []model.PasswordHistory
	for rows.Next() {
		var item model.PasswordHistory
		if err := rows.Scan(&item.UserID, &item.PasswordHash, &item.ChangedAt, &item.ChangedBy, &item.Reason); err != nil {
			return nil, err
		}
		history = append(history, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return history, nil
}

func (r *Repository) PolicyRules(ctx context.Context) ([]model.PolicyRule, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, policy_id, name, category, match_expr, rule_action, effect, priority, status, owner, risk, updated_at FROM policy_rules ORDER BY priority ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var rules []model.PolicyRule
	for rows.Next() {
		var rule model.PolicyRule
		if err := rows.Scan(&rule.ID, &rule.PolicyID, &rule.Name, &rule.Category, &rule.Match, &rule.Action, &rule.Effect, &rule.Priority, &rule.Status, &rule.Owner, &rule.Risk, &rule.UpdatedAt); err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, rows.Err()
}

func (r *Repository) Approvals(ctx context.Context) ([]model.ApprovalItem, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, rule_id, change_text, requester, required_role, desired_status, status, age, created_at, resolved_at, reviewer FROM change_approvals ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var approvals []model.ApprovalItem
	for rows.Next() {
		var approval model.ApprovalItem
		if err := rows.Scan(&approval.ID, &approval.RuleID, &approval.Change, &approval.Requester, &approval.RequiredRole, &approval.DesiredStatus, &approval.Status, &approval.Age, &approval.CreatedAt, &approval.ResolvedAt, &approval.Reviewer); err != nil {
			return nil, err
		}
		approvals = append(approvals, approval)
	}
	return approvals, rows.Err()
}

func (r *Repository) AuditEntries(ctx context.Context) ([]model.AuditEntry, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, at, actor, action_name, target, result, severity, plane, source_ip, previous_hash, entry_hash FROM audit_entries ORDER BY at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []model.AuditEntry
	for rows.Next() {
		var entry model.AuditEntry
		if err := rows.Scan(&entry.ID, &entry.At, &entry.Actor, &entry.Action, &entry.Target, &entry.Result, &entry.Severity, &entry.Plane, &entry.SourceIP, &entry.PreviousHash, &entry.Hash); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

func (r *Repository) ControlPlaneState(ctx context.Context) (model.ControlPlaneOverview, error) {
	query := fmt.Sprintf(`SELECT last_published_version, last_published_at, validation_status FROM control_plane_state WHERE id = %s`, r.placeholder(1))
	var control model.ControlPlaneOverview
	if err := r.db.QueryRowContext(ctx, query, "default").Scan(&control.LastPublishedVersion, &control.LastPublishedAt, &control.ValidationStatus); err != nil {
		return model.ControlPlaneOverview{}, err
	}
	return control, nil
}

func (r *Repository) ConfigVersions(ctx context.Context) ([]model.ConfigVersion, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, version, draft_id, git_ref, checksum, author, created_at, status FROM config_versions ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var versions []model.ConfigVersion
	for rows.Next() {
		var version model.ConfigVersion
		if err := rows.Scan(&version.ID, &version.Version, &version.DraftID, &version.GitRef, &version.Checksum, &version.Author, &version.CreatedAt, &version.Status); err != nil {
			return nil, err
		}
		versions = append(versions, version)
	}
	return versions, rows.Err()
}

func (r *Repository) ReleasePlans(ctx context.Context) ([]model.ReleasePlan, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id, name, version_id, target_name, stage, status, requester, approver, created_at, window_text, rollback_version FROM release_plans ORDER BY created_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var releases []model.ReleasePlan
	for rows.Next() {
		var release model.ReleasePlan
		if err := rows.Scan(&release.ID, &release.Name, &release.VersionID, &release.Target, &release.Stage, &release.Status, &release.Requester, &release.Approver, &release.CreatedAt, &release.Window, &release.RollbackVersion); err != nil {
			return nil, err
		}
		releases = append(releases, release)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range releases {
		checks, err := r.releaseChecks(ctx, releases[i].ID)
		if err != nil {
			return nil, err
		}
		releases[i].Checks = checks
	}
	return releases, nil
}

func (r *Repository) AuditRetention(ctx context.Context) (model.AuditRetention, error) {
	query := fmt.Sprintf(`SELECT retention_days, hot_days, archive_target, last_archive_at, capacity_threshold, integrity_mode, status, query_keys, export_formats FROM audit_retention WHERE id = %s`, r.placeholder(1))
	var retention model.AuditRetention
	var queryKeys string
	var exportFormats string
	if err := r.db.QueryRowContext(ctx, query, "default").Scan(&retention.RetentionDays, &retention.HotDays, &retention.ArchiveTarget, &retention.LastArchiveAt, &retention.CapacityThreshold, &retention.IntegrityMode, &retention.Status, &queryKeys, &exportFormats); err != nil {
		return model.AuditRetention{}, err
	}
	retention.QueryKeys = splitList(queryKeys)
	retention.ExportFormats = splitList(exportFormats)
	return retention, nil
}

func (r *Repository) AuditBackupPolicy(ctx context.Context) (model.AuditBackupPolicy, error) {
	query := fmt.Sprintf(`SELECT enabled, schedule_text, target, last_backup_at, last_restore_test_at, rpo_hours, encryption, integrity_mode, status FROM audit_backup_policy WHERE id = %s`, r.placeholder(1))
	var backup model.AuditBackupPolicy
	var enabled string
	if err := r.db.QueryRowContext(ctx, query, "default").Scan(&enabled, &backup.Schedule, &backup.Target, &backup.LastBackupAt, &backup.LastRestoreTestAt, &backup.RPOHours, &backup.Encryption, &backup.IntegrityMode, &backup.Status); err != nil {
		return model.AuditBackupPolicy{}, err
	}
	backup.Enabled = parseBoolish(enabled)
	return backup, nil
}

func (r *Repository) CreateAuditEntry(ctx context.Context, entry model.AuditEntry) error {
	return r.insertAuditEntry(ctx, r.db, entry)
}

func (r *Repository) UpdateUserStatusWithAudit(ctx context.Context, user model.User, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.updateUserStatus(ctx, tx, user.ID, user.Status); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) CreateUserWithAudit(ctx context.Context, account model.UserAccount, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.insertUserAccount(ctx, tx, account); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertPasswordHistory(ctx, tx, passwordHistoryEntry(account, entry.Actor, entry.Action)); err != nil {
		_ = tx.Rollback()
		return err
	}
	for _, role := range account.User.Roles {
		if err := r.insertUserRole(ctx, tx, account.User.ID, role); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) UpdateUserWithAudit(ctx context.Context, user model.User, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.updateUserProfile(ctx, tx, user); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.replaceUserRoles(ctx, tx, user.ID, user.Roles); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) UpdateUserPasswordWithAudit(ctx context.Context, account model.UserAccount, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.updateUserPassword(ctx, tx, account); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertPasswordHistory(ctx, tx, passwordHistoryEntry(account, entry.Actor, entry.Action)); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) UpdateUserMFAWithAudit(ctx context.Context, account model.UserAccount, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.updateUserMFA(ctx, tx, account); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) UpdateUserAuthStateWithAudit(ctx context.Context, user model.User, entry model.AuditEntry) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := r.updateUserAuthState(ctx, tx, user); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := r.insertAuditEntry(ctx, tx, entry); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (r *Repository) exists(ctx context.Context, table, id string) (bool, error) {
	query := fmt.Sprintf("SELECT COUNT(1) FROM %s WHERE id = %s", table, r.placeholder(1))
	var count int
	if err := r.db.QueryRowContext(ctx, query, id).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *Repository) rolePermissionExists(ctx context.Context, roleID, permission string) (bool, error) {
	query := fmt.Sprintf("SELECT COUNT(1) FROM role_permissions WHERE role_id = %s AND permission = %s", r.placeholder(1), r.placeholder(2))
	var count int
	if err := r.db.QueryRowContext(ctx, query, roleID, permission).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *Repository) userRoleExists(ctx context.Context, userID, roleID string) (bool, error) {
	query := fmt.Sprintf("SELECT COUNT(1) FROM user_roles WHERE user_id = %s AND role_id = %s", r.placeholder(1), r.placeholder(2))
	var count int
	if err := r.db.QueryRowContext(ctx, query, userID, roleID).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *Repository) passwordHistoryExists(ctx context.Context, userID, passwordHash, changedAt string) (bool, error) {
	query := fmt.Sprintf("SELECT COUNT(1) FROM password_history WHERE user_id = %s AND password_hash = %s AND changed_at = %s", r.placeholder(1), r.placeholder(2), r.placeholder(3))
	var count int
	if err := r.db.QueryRowContext(ctx, query, userID, passwordHash, changedAt).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *Repository) releaseCheckExists(ctx context.Context, releaseID, name string) (bool, error) {
	query := fmt.Sprintf("SELECT COUNT(1) FROM release_checks WHERE release_id = %s AND check_name = %s", r.placeholder(1), r.placeholder(2))
	var count int
	if err := r.db.QueryRowContext(ctx, query, releaseID, name).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

func (r *Repository) insertPolicyRule(ctx context.Context, exec sqlExecutor, rule model.PolicyRule) error {
	query := fmt.Sprintf(`INSERT INTO policy_rules
		(id, policy_id, name, category, match_expr, rule_action, effect, priority, status, owner, risk, updated_at)
		VALUES (%s)`, r.placeholders(12))
	_, err := exec.ExecContext(ctx, query, rule.ID, rule.PolicyID, rule.Name, rule.Category, rule.Match, rule.Action, rule.Effect, rule.Priority, rule.Status, rule.Owner, rule.Risk, rule.UpdatedAt)
	return err
}

func (r *Repository) insertControlPlaneState(ctx context.Context, exec sqlExecutor, control model.ControlPlaneOverview) error {
	query := fmt.Sprintf(`INSERT INTO control_plane_state
		(id, last_published_version, last_published_at, validation_status)
		VALUES (%s)`, r.placeholders(4))
	_, err := exec.ExecContext(ctx, query, "default", control.LastPublishedVersion, control.LastPublishedAt, control.ValidationStatus)
	return err
}

func (r *Repository) insertConfigVersion(ctx context.Context, exec sqlExecutor, version model.ConfigVersion) error {
	query := fmt.Sprintf(`INSERT INTO config_versions
		(id, version, draft_id, git_ref, checksum, author, created_at, status)
		VALUES (%s)`, r.placeholders(8))
	_, err := exec.ExecContext(ctx, query, version.ID, version.Version, version.DraftID, version.GitRef, version.Checksum, version.Author, version.CreatedAt, version.Status)
	return err
}

func (r *Repository) insertReleasePlan(ctx context.Context, exec sqlExecutor, release model.ReleasePlan) error {
	query := fmt.Sprintf(`INSERT INTO release_plans
		(id, name, version_id, target_name, stage, status, requester, approver, created_at, window_text, rollback_version)
		VALUES (%s)`, r.placeholders(11))
	_, err := exec.ExecContext(ctx, query, release.ID, release.Name, release.VersionID, release.Target, release.Stage, release.Status, release.Requester, release.Approver, release.CreatedAt, release.Window, release.RollbackVersion)
	return err
}

func (r *Repository) insertReleaseCheck(ctx context.Context, exec sqlExecutor, releaseID string, check model.ReleaseCheck, index int) error {
	query := fmt.Sprintf(`INSERT INTO release_checks
		(release_id, check_name, status, evidence, check_order)
		VALUES (%s)`, r.placeholders(5))
	_, err := exec.ExecContext(ctx, query, releaseID, check.Name, check.Status, check.Evidence, index)
	return err
}

func (r *Repository) insertAuditRetention(ctx context.Context, exec sqlExecutor, retention model.AuditRetention) error {
	query := fmt.Sprintf(`INSERT INTO audit_retention
		(id, retention_days, hot_days, archive_target, last_archive_at, capacity_threshold, integrity_mode, status, query_keys, export_formats)
		VALUES (%s)`, r.placeholders(10))
	_, err := exec.ExecContext(ctx, query, "default", retention.RetentionDays, retention.HotDays, retention.ArchiveTarget, retention.LastArchiveAt, retention.CapacityThreshold, retention.IntegrityMode, retention.Status, joinList(retention.QueryKeys), joinList(retention.ExportFormats))
	return err
}

func (r *Repository) insertAuditBackupPolicy(ctx context.Context, exec sqlExecutor, backup model.AuditBackupPolicy) error {
	query := fmt.Sprintf(`INSERT INTO audit_backup_policy
		(id, enabled, schedule_text, target, last_backup_at, last_restore_test_at, rpo_hours, encryption, integrity_mode, status)
		VALUES (%s)`, r.placeholders(10))
	_, err := exec.ExecContext(ctx, query, "default", boolString(backup.Enabled), backup.Schedule, backup.Target, backup.LastBackupAt, backup.LastRestoreTestAt, backup.RPOHours, backup.Encryption, backup.IntegrityMode, backup.Status)
	return err
}

func (r *Repository) insertRole(ctx context.Context, exec sqlExecutor, role model.Role) error {
	query := fmt.Sprintf(`INSERT INTO roles
		(id, name, description)
		VALUES (%s)`, r.placeholders(3))
	_, err := exec.ExecContext(ctx, query, role.ID, role.Name, role.Description)
	return err
}

func (r *Repository) insertRolePermission(ctx context.Context, exec sqlExecutor, roleID, permission string) error {
	query := fmt.Sprintf(`INSERT INTO role_permissions
		(role_id, permission)
		VALUES (%s)`, r.placeholders(2))
	_, err := exec.ExecContext(ctx, query, roleID, permission)
	return err
}

func (r *Repository) insertUserAccount(ctx context.Context, exec sqlExecutor, account model.UserAccount) error {
	query := fmt.Sprintf(`INSERT INTO users
		(id, username, display_name, email, status, password_hash, must_change_password, password_changed_at, mfa_enabled, mfa_secret, mfa_enrolled_at, last_login_at, locked_until, failed_logins)
		VALUES (%s)`, r.placeholders(14))
	_, err := exec.ExecContext(ctx, query, account.User.ID, account.User.Username, account.User.DisplayName, account.User.Email, account.User.Status, account.PasswordHash, boolish(account.User.MustChangePassword), account.User.PasswordChangedAt, boolish(account.User.MFAEnabled), account.MFASecret, account.User.MFAEnrolledAt, account.User.LastLoginAt, account.User.LockedUntil, account.User.FailedLogins)
	return err
}

func (r *Repository) insertUserRole(ctx context.Context, exec sqlExecutor, userID string, role model.RoleRef) error {
	query := fmt.Sprintf(`INSERT INTO user_roles
		(user_id, role_id, role_name)
		VALUES (%s)`, r.placeholders(3))
	_, err := exec.ExecContext(ctx, query, userID, role.ID, role.Name)
	return err
}

func (r *Repository) insertPasswordHistory(ctx context.Context, exec sqlExecutor, history model.PasswordHistory) error {
	query := fmt.Sprintf(`INSERT INTO password_history
		(user_id, password_hash, changed_at, changed_by, reason)
		VALUES (%s)`, r.placeholders(5))
	_, err := exec.ExecContext(ctx, query, history.UserID, history.PasswordHash, history.ChangedAt, history.ChangedBy, history.Reason)
	return err
}

func passwordHistoryEntry(account model.UserAccount, actor, reason string) model.PasswordHistory {
	changedAt := account.User.PasswordChangedAt
	if strings.TrimSpace(changedAt) == "" {
		changedAt = time.Now().Format(time.RFC3339)
	}
	return model.PasswordHistory{
		UserID:       account.User.ID,
		PasswordHash: account.PasswordHash,
		ChangedAt:    changedAt,
		ChangedBy:    actor,
		Reason:       reason,
	}
}

func (r *Repository) insertApproval(ctx context.Context, exec sqlExecutor, approval model.ApprovalItem) error {
	query := fmt.Sprintf(`INSERT INTO change_approvals
		(id, rule_id, change_text, requester, required_role, desired_status, status, age, created_at, resolved_at, reviewer)
		VALUES (%s)`, r.placeholders(11))
	_, err := exec.ExecContext(ctx, query, approval.ID, approval.RuleID, approval.Change, approval.Requester, approval.RequiredRole, approval.DesiredStatus, approval.Status, approval.Age, approval.CreatedAt, approval.ResolvedAt, approval.Reviewer)
	return err
}

func (r *Repository) updateUserStatus(ctx context.Context, exec sqlExecutor, id, status string) error {
	query := fmt.Sprintf(`UPDATE users SET status = %s WHERE id = %s`, r.placeholder(1), r.placeholder(2))
	result, err := exec.ExecContext(ctx, query, status, id)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) updateUserProfile(ctx context.Context, exec sqlExecutor, user model.User) error {
	query := fmt.Sprintf(`UPDATE users SET
		display_name = %s,
		email = %s,
		must_change_password = %s,
		password_changed_at = %s,
		locked_until = %s,
		failed_logins = %s
		WHERE id = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3), r.placeholder(4), r.placeholder(5), r.placeholder(6), r.placeholder(7))
	result, err := exec.ExecContext(ctx, query, user.DisplayName, user.Email, boolish(user.MustChangePassword), user.PasswordChangedAt, user.LockedUntil, user.FailedLogins, user.ID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) updateUserPassword(ctx context.Context, exec sqlExecutor, account model.UserAccount) error {
	query := fmt.Sprintf(`UPDATE users SET
		password_hash = %s,
		must_change_password = %s,
		password_changed_at = %s,
		locked_until = %s,
		failed_logins = %s
		WHERE id = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3), r.placeholder(4), r.placeholder(5), r.placeholder(6))
	result, err := exec.ExecContext(ctx, query, account.PasswordHash, boolish(account.User.MustChangePassword), account.User.PasswordChangedAt, account.User.LockedUntil, account.User.FailedLogins, account.User.ID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) updateUserMFA(ctx context.Context, exec sqlExecutor, account model.UserAccount) error {
	query := fmt.Sprintf(`UPDATE users SET
		mfa_enabled = %s,
		mfa_secret = %s,
		mfa_enrolled_at = %s
		WHERE id = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3), r.placeholder(4))
	result, err := exec.ExecContext(ctx, query, boolish(account.User.MFAEnabled), account.MFASecret, account.User.MFAEnrolledAt, account.User.ID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) replaceUserRoles(ctx context.Context, exec sqlExecutor, userID string, roles []model.RoleRef) error {
	query := fmt.Sprintf(`DELETE FROM user_roles WHERE user_id = %s`, r.placeholder(1))
	if _, err := exec.ExecContext(ctx, query, userID); err != nil {
		return err
	}
	for _, role := range roles {
		if err := r.insertUserRole(ctx, exec, userID, role); err != nil {
			return err
		}
	}
	return nil
}

func (r *Repository) updateUserAuthState(ctx context.Context, exec sqlExecutor, user model.User) error {
	query := fmt.Sprintf(`UPDATE users SET
		must_change_password = %s,
		password_changed_at = %s,
		last_login_at = %s,
		locked_until = %s,
		failed_logins = %s
		WHERE id = %s`,
		r.placeholder(1), r.placeholder(2), r.placeholder(3), r.placeholder(4), r.placeholder(5), r.placeholder(6))
	result, err := exec.ExecContext(ctx, query, boolish(user.MustChangePassword), user.PasswordChangedAt, user.LastLoginAt, user.LockedUntil, user.FailedLogins, user.ID)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err == nil && affected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) rolePermissions(ctx context.Context, roleID string) ([]string, error) {
	query := fmt.Sprintf(`SELECT permission FROM role_permissions WHERE role_id = %s ORDER BY permission ASC`, r.placeholder(1))
	rows, err := r.db.QueryContext(ctx, query, roleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var permissions []string
	for rows.Next() {
		var permission string
		if err := rows.Scan(&permission); err != nil {
			return nil, err
		}
		permissions = append(permissions, permission)
	}
	return permissions, rows.Err()
}

func (r *Repository) userRoles(ctx context.Context, userID string) ([]model.RoleRef, error) {
	query := fmt.Sprintf(`SELECT role_id, role_name FROM user_roles WHERE user_id = %s ORDER BY role_id ASC`, r.placeholder(1))
	rows, err := r.db.QueryContext(ctx, query, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var roles []model.RoleRef
	for rows.Next() {
		var role model.RoleRef
		if err := rows.Scan(&role.ID, &role.Name); err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	return roles, rows.Err()
}

func (r *Repository) releaseChecks(ctx context.Context, releaseID string) ([]model.ReleaseCheck, error) {
	query := fmt.Sprintf(`SELECT check_name, status, evidence FROM release_checks WHERE release_id = %s ORDER BY check_order ASC, check_name ASC`, r.placeholder(1))
	rows, err := r.db.QueryContext(ctx, query, releaseID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var checks []model.ReleaseCheck
	for rows.Next() {
		var check model.ReleaseCheck
		if err := rows.Scan(&check.Name, &check.Status, &check.Evidence); err != nil {
			return nil, err
		}
		checks = append(checks, check)
	}
	return checks, rows.Err()
}

func (r *Repository) insertAuditEntry(ctx context.Context, exec sqlExecutor, entry model.AuditEntry) error {
	query := fmt.Sprintf(`INSERT INTO audit_entries
		(id, at, actor, action_name, target, result, severity, plane, source_ip, previous_hash, entry_hash)
		VALUES (%s)`, r.placeholders(11))
	_, err := exec.ExecContext(ctx, query, entry.ID, entry.At, entry.Actor, entry.Action, entry.Target, entry.Result, entry.Severity, entry.Plane, entry.SourceIP, entry.PreviousHash, entry.Hash)
	return err
}

func boolish(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func parseBoolish(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "t", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}

func boolString(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func joinList(items []string) string {
	return strings.Join(items, "\n")
}

func splitList(value string) []string {
	parts := strings.Split(value, "\n")
	items := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			items = append(items, part)
		}
	}
	return items
}

func (r *Repository) placeholders(count int) string {
	items := make([]byte, 0, count*4)
	for i := 1; i <= count; i++ {
		if i > 1 {
			items = append(items, ',', ' ')
		}
		items = append(items, r.placeholder(i)...)
	}
	return string(items)
}

func (r *Repository) placeholder(index int) string {
	if r.dialect == "pgsql" {
		return fmt.Sprintf("$%d", index)
	}
	return "?"
}

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
	"dbnginx-web/backend/internal/ticdc"
)

type Server struct {
	store       *service.Store
	mux         *http.ServeMux
	ticdc       *ticdc.Controller
	ticdcError  error
	singleAdmin bool
	licenseMu   sync.Mutex
}

type authContext struct {
	Token     string
	User      model.User
	ExpiresAt time.Time
}

type authContextKey struct{}

func NewServer(store *service.Store, uiDir string) http.Handler {
	return NewServerWithContext(context.Background(), store, uiDir)
}

// NewServerWithContext binds background schedulers to the process lifecycle.
// Cancelling ctx stops reconciliation before the HTTP server is shut down.
func NewServerWithContext(ctx context.Context, store *service.Store, uiDir string) http.Handler {
	handler, _ := NewServerWithLifecycle(ctx, store, uiDir)
	return handler
}

// NewServerWithLifecycle also returns a channel that closes after background
// schedulers have stopped their owned child processes.
func NewServerWithLifecycle(ctx context.Context, store *service.Store, uiDir string) (http.Handler, <-chan struct{}) {
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	guardConfig := apiGuardConfig{WAF: apiWAFConfigFromEnv().withDefaults()}
	store.UseAPIWAFRuntime(guardConfig.WAF.runtime())
	binary := strings.TrimSpace(os.Getenv("DBNGINX_WEB_TICDC_BINARY"))
	singleAdminSetting := os.Getenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN")
	s := &Server{
		store:       store,
		mux:         http.NewServeMux(),
		singleAdmin: singleAdminSetting == "1" || (singleAdminSetting == "" && binary != ""),
	}
	if binary != "" {
		dataDir := strings.TrimSpace(os.Getenv("DBNGINX_WEB_TICDC_DATA_DIR"))
		if dataDir == "" {
			dataDir = "./ticdc-data"
		}
		s.ticdc, s.ticdcError = ticdc.NewController(binary, dataDir, os.Getenv("DBNGINX_WEB_TICDC_PROMETHEUS_URL"))
		if s.ticdc != nil {
			s.ticdc.SetStartGuard(func() error { return store.CheckLicense(s.licensedPipelineCount()) })
			s.ticdc.SetWorkflowStartGuard(func(additional int) error { return store.CheckLicense(s.licensedPipelineCount() + additional) })
			go func() {
				defer close(done)
				defer s.ticdc.Close()
				s.ticdc.Schedule(ctx)
			}()
		}
	}
	if s.ticdc == nil {
		close(done)
	}
	s.routes(uiDir)
	return newProtectedHandlerWithConfig(store, guardConfig, s.mux), done
}

func (s *Server) routes(uiDir string) {
	s.handle(http.MethodGet, "/api/health", s.health)
	s.handle(http.MethodGet, "/api/ready", s.ready)
	s.handle(http.MethodGet, "/metrics", s.metrics)
	s.handle(http.MethodGet, "/api/auth/providers", s.authProviders)
	s.handle(http.MethodGet, "/api/auth/captcha", s.captcha)
	s.handle(http.MethodPost, "/api/auth/login", s.login)
	s.handle(http.MethodGet, "/api/auth/me", s.authorize("", s.me))
	s.handle(http.MethodPost, "/api/auth/logout", s.authorize("", s.logout))
	s.handle(http.MethodPost, "/api/auth/change-password", s.authorize("", s.changePassword))
	s.handle(http.MethodPost, "/api/auth/mfa/setup", s.authorize("", s.setupMFA))
	s.handle(http.MethodPost, "/api/auth/mfa/enable", s.authorize("", s.enableMFA))
	s.handle(http.MethodPost, "/api/auth/mfa/disable", s.authorize("", s.disableMFA))
	s.handle(http.MethodGet, "/api/auth/policy", s.authorize("", s.authPolicy))
	s.handle(http.MethodGet, "/api/auth/permissions", s.authorize("", s.authPolicy))
	s.handle(http.MethodGet, "/api/permissions/catalog", s.authorize("page:users", s.permissionCatalog))
	s.handle(http.MethodGet, "/api/storage", s.authorize("page:users", s.storage))
	s.handle(http.MethodGet, "/api/license", s.authorize("page:control", s.licenseStatus))
	if ticdc.CommunityEdition {
		s.mux.HandleFunc("/api/license/import", func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusNotFound, errors.New("not found"))
		})
	} else {
		s.handle(http.MethodPost, "/api/license/import", s.authorize("action:sync.manage", s.licenseImport))
	}
	s.handle(http.MethodGet, "/api/users", s.authorize("page:users", s.users))
	s.handle(http.MethodPost, "/api/users/", s.authorize("action:user.manage", s.manageUser))
	s.handle(http.MethodGet, "/api/roles", s.authorize("page:users", s.roles))
	s.handle(http.MethodGet, "/api/governance", s.authorize("page:overview", s.governance))
	s.accessGovernanceRoutes()
	s.handle(http.MethodGet, "/api/control-plane", s.authorize("page:control", s.controlPlane))
	s.handle(http.MethodGet, "/api/config/drafts", s.authorize("page:control", s.configDrafts))
	s.configDraftRoutes()
	s.handle(http.MethodGet, "/api/config/versions", s.authorize("page:control", s.configVersions))
	s.handle(http.MethodGet, "/api/releases", s.authorize("page:control", s.releasePlans))
	s.releaseRoutes()
	s.handle(http.MethodGet, "/api/overview", s.authorize("page:overview", s.overview))
	s.handle(http.MethodGet, "/api/protection", s.authorizeAny([]string{"page:settings", "page:metrics", "page:overview"}, s.protection))
	s.handle(http.MethodGet, "/api/metrics/prometheus", s.authorize("data:metrics.read", s.prometheus))
	s.handle(http.MethodGet, "/api/metrics/prometheus/query", s.authorize("data:metrics.read", s.prometheusQuery))
	s.handle(http.MethodGet, "/api/admin-endpoints", s.authorize("page:metrics", s.adminEndpoints))
	s.handle(http.MethodGet, "/api/compliance/baseline", s.authorize("page:settings", s.complianceBaseline))
	s.handle(http.MethodPost, "/api/approvals/", s.authorize("action:approval.approve", s.approveChange))
	s.handle(http.MethodGet, "/api/audit", s.authorize("data:audit.read", s.audit))
	s.handle(http.MethodGet, "/api/audit/integrity", s.authorize("data:audit.read", s.auditIntegrity))
	s.auditRetentionRoutes()
	s.auditBackupRoutes()
	s.loginSettingsRoutes()
	s.handle(http.MethodGet, "/api/audit/export", s.authorize("action:audit.export", s.auditExport))
	s.handle(http.MethodGet, "/api/audit/evidence-package", s.authorize("action:audit.export", s.auditEvidencePackage))
	s.ticdcRoutes()

	if stat, err := os.Stat(uiDir); err == nil && stat.IsDir() {
		s.mux.Handle("/", spaFileServer(uiDir))
	}
}

func (s *Server) handle(method, path string, next http.HandlerFunc) {
	s.mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			w.Header().Set("Allow", method)
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		next(w, r)
	})
}

func (s *Server) configDraftRoutes() {
	s.mux.HandleFunc("/api/config/drafts/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.authorize("page:control", s.configDraftReadActions)(w, r)
		case http.MethodPost:
			s.authorize("action:config.validate", s.configDraftActions)(w, r)
		default:
			w.Header().Set("Allow", "GET, POST")
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
	})
}

func (s *Server) releaseRoutes() {
	s.mux.HandleFunc("/api/releases/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		s.authorize("page:control", s.releaseEvidence)(w, r)
	})
}

func (s *Server) auditRetentionRoutes() {
	s.mux.HandleFunc("/api/audit/retention", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.authorizeAny([]string{"data:audit.read", "page:settings"}, s.auditRetention)(w, r)
		case http.MethodPost:
			s.authorize("action:audit.retention.configure", s.updateAuditRetention)(w, r)
		default:
			w.Header().Set("Allow", "GET, POST")
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
	})
}

// loginSettingsRoutes read and change the login settings, such as whether
// the login asks for a captcha.
func (s *Server) loginSettingsRoutes() {
	s.mux.HandleFunc("/api/auth/login-settings", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.authorize("page:settings", s.loginSettings)(w, r)
		case http.MethodPut:
			s.authorize("page:settings", s.updateLoginSettings)(w, r)
		default:
			w.Header().Set("Allow", "GET, PUT")
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
	})
}

func (s *Server) loginSettings(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.LoginSettings())
}

func (s *Server) updateLoginSettings(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r)
	var request model.LoginSettingsUpdateRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid login settings payload"))
		return
	}
	settings, err := s.store.UpdateLoginSettings(request, auth.User.Username)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, settings)
}

func (s *Server) auditBackupRoutes() {
	s.mux.HandleFunc("/api/audit/backup", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.authorizeAny([]string{"data:audit.read", "page:settings"}, s.auditBackup)(w, r)
		case http.MethodPost:
			s.authorize("action:audit.backup.configure", s.updateAuditBackup)(w, r)
		default:
			w.Header().Set("Allow", "GET, POST")
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
	})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	health := s.store.Health()
	health.Version, health.BuildTime = BuildVersion, BuildTime
	writeJSON(w, http.StatusOK, health)
}

func (s *Server) ready(w http.ResponseWriter, _ *http.Request) {
	response := struct {
		Status string `json:"status"`
		TiCDC  string `json:"ticdc"`
		Reason string `json:"reason,omitempty"`
	}{Status: "ready", TiCDC: "disabled"}

	if strings.TrimSpace(os.Getenv("DBNGINX_WEB_TICDC_BINARY")) == "" {
		writeJSON(w, http.StatusOK, response)
		return
	}
	if s.ticdcError != nil || s.ticdc == nil {
		response.Status = "not_ready"
		response.TiCDC = "error"
		if s.ticdcError != nil {
			response.Reason = s.ticdcError.Error()
		} else {
			response.Reason = "TiCDC controller is unavailable"
		}
		writeJSON(w, http.StatusServiceUnavailable, response)
		return
	}
	response.TiCDC = "ready"
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(s.store.PrometheusMetrics()))
	if s.ticdc != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		_, _ = w.Write([]byte(s.ticdc.PrometheusMetrics(ctx)))
	}
}

func (s *Server) authProviders(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuthProviders())
}

func (s *Server) captcha(w http.ResponseWriter, _ *http.Request) {
	challenge, err := s.store.NewCaptcha()
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, challenge)
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var request model.LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid login payload"))
		return
	}
	if s.singleAdmin && !s.store.IsPlatformAdminUsername(request.Username) {
		writeError(w, http.StatusUnauthorized, service.ErrInvalidCredentials)
		return
	}

	var response model.LoginResponse
	var err error
	if s.singleAdmin {
		response, err = s.store.LoginSyncAdmin(request.Username, request.Password, request.CaptchaID, request.CaptchaAnswer)
	} else {
		response, err = s.store.Login(request.Username, request.Password, request.CaptchaID, request.CaptchaAnswer, request.TOTPCode)
	}
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, service.ErrInvalidCredentials) || errors.Is(err, service.ErrInvalidCaptcha) || errors.Is(err, service.ErrMFARequired) || errors.Is(err, service.ErrInvalidMFA) {
			status = http.StatusUnauthorized
		}
		if errors.Is(err, service.ErrAccountLocked) {
			status = http.StatusLocked
		}
		writeError(w, status, err)
		return
	}

	expiresAt, _ := time.Parse(time.RFC3339, response.ExpiresAt)
	http.SetCookie(w, &http.Cookie{
		Name:     "security_product_session",
		Value:    response.Token,
		Path:     "/",
		Expires:  expiresAt,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r)
	writeJSON(w, http.StatusOK, model.LoginResponse{
		Token:     auth.Token,
		ExpiresAt: auth.ExpiresAt.Format(time.RFC3339),
		User:      auth.User,
		Providers: s.store.AuthProviders(),
	})
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r)
	s.store.LogoutWithAudit(auth.Token, auth.User.Username)
	http.SetCookie(w, &http.Cookie{
		Name:     "security_product_session",
		Value:    "",
		Path:     "/",
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) changePassword(w http.ResponseWriter, r *http.Request) {
	var request model.ChangePasswordRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid password payload"))
		return
	}
	auth := authFromContext(r)
	user, err := s.store.ChangePassword(auth.User.ID, request.CurrentPassword, request.NewPassword, auth.User.Username)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, user)
}

func (s *Server) setupMFA(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r)
	response, err := s.store.SetupMFA(auth.User.ID, auth.User.Username)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) enableMFA(w http.ResponseWriter, r *http.Request) {
	var request model.MFAEnableRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid mfa payload"))
		return
	}
	auth := authFromContext(r)
	user, err := s.store.EnableMFA(auth.User.ID, request.Code, auth.User.Username)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, user)
}

func (s *Server) disableMFA(w http.ResponseWriter, r *http.Request) {
	var request model.MFADisableRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid mfa payload"))
		return
	}
	auth := authFromContext(r)
	user, err := s.store.DisableMFA(auth.User.ID, request.Code, auth.User.Username)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, user)
}

func (s *Server) authPolicy(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuthPolicy())
}

func (s *Server) permissionCatalog(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuthPolicy().PermissionCatalog)
}

func (s *Server) storage(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Storage())
}

func (s *Server) licensedPipelineCount() int {
	if s.ticdc == nil {
		return 0
	}
	count := len(s.ticdc.List())
	if !ticdc.CommunityEdition {
		count += s.ticdc.WorkflowRelayCount()
	}
	return count
}

func (s *Server) licenseStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.LicenseStatus(s.licensedPipelineCount()))
}

func (s *Server) licenseImport(w http.ResponseWriter, r *http.Request) {
	var request model.LicenseImportRequest
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxRequestBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || strings.TrimSpace(request.Content) == "" {
		writeError(w, http.StatusBadRequest, service.ErrLicenseInvalid)
		return
	}
	var extra interface{}
	if err := decoder.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, service.ErrLicenseInvalid)
		return
	}
	auth := authFromContext(r)
	s.licenseMu.Lock()
	defer s.licenseMu.Unlock()
	status, err := s.store.ImportLicense([]byte(request.Content), auth.User.Username, requestSourceIP(r), s.licensedPipelineCount())
	if err != nil {
		writeLicenseError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) users(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Users())
}

func (s *Server) manageUser(w http.ResponseWriter, r *http.Request) {
	auth := authFromContext(r)
	if r.URL.Path == "/api/users/create" {
		var request model.UserCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			writeError(w, http.StatusBadRequest, errors.New("invalid user payload"))
			return
		}
		user, err := s.store.CreateUser(request, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, user)
		return
	}

	if id, ok := pathID(r.URL.Path, "/api/users/", "/update"); ok {
		var request model.UserUpdateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			writeError(w, http.StatusBadRequest, errors.New("invalid user payload"))
			return
		}
		user, err := s.store.UpdateUser(id, request, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, user)
		return
	}
	if id, ok := pathID(r.URL.Path, "/api/users/", "/reset-password"); ok {
		var request model.PasswordResetRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			writeError(w, http.StatusBadRequest, errors.New("invalid password payload"))
			return
		}
		user, err := s.store.ResetUserPassword(id, request, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, user)
		return
	}
	if id, ok := pathID(r.URL.Path, "/api/users/", "/lock"); ok {
		user, err := s.store.LockUser(id, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, user)
		return
	}
	if id, ok := pathID(r.URL.Path, "/api/users/", "/unlock"); ok {
		user, err := s.store.UnlockUser(id, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, user)
		return
	}
	if id, ok := pathID(r.URL.Path, "/api/users/", "/toggle-status"); ok {
		user, err := s.store.ToggleUserStatus(id, auth.User.Username)
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, user)
		return
	}
	writeError(w, http.StatusNotFound, errors.New("not found"))
}

func (s *Server) roles(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Roles())
}

func (s *Server) governance(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Governance())
}

func (s *Server) controlPlane(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, publicControlPlane(s.store.ControlPlane()))
}

func (s *Server) configVersions(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.ConfigVersions())
}

func (s *Server) releasePlans(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.ReleasePlans())
}

func (s *Server) overview(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Overview())
}

func (s *Server) protection(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Protection())
}

func (s *Server) prometheus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.store.PrometheusContext(r.Context()))
}

func (s *Server) prometheusQuery(w http.ResponseWriter, r *http.Request) {
	result, err := s.store.QueryPrometheus(r.Context(), r.URL.Query().Get("query"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) adminEndpoints(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AdminEndpoints())
}

func (s *Server) complianceBaseline(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.ComplianceBaseline())
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuditFiltered(auditQueryFromRequest(r)))
}

func (s *Server) auditIntegrity(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuditIntegrity())
}

func (s *Server) auditRetention(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuditRetention())
}

func (s *Server) auditBackup(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.store.AuditBackupPolicy())
}

func (s *Server) auditExport(w http.ResponseWriter, r *http.Request) {
	format := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format")))
	export, err := s.store.ExportAuditFiltered(format, auditQueryFromRequest(r))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	w.Header().Set("Content-Type", export.ContentType)
	w.Header().Set("Content-Disposition", `attachment; filename="`+export.Filename+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(export.Data)
}

func auditQueryFromRequest(r *http.Request) model.AuditQuery {
	query := r.URL.Query()
	return model.AuditQuery{
		Actor:    query.Get("actor"),
		Action:   query.Get("action"),
		Target:   query.Get("target"),
		Result:   query.Get("result"),
		Severity: query.Get("severity"),
		Plane:    query.Get("plane"),
		SourceIP: query.Get("sourceIp"),
		From:     query.Get("from"),
		To:       query.Get("to"),
	}
}

func (s *Server) authorize(permission string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := tokenFromRequest(r)
		user, expiresAt, err := s.store.Authenticate(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, service.ErrUnauthenticated)
			return
		}
		if s.singleAdmin && user.ID != service.PlatformAdminID {
			writeError(w, http.StatusForbidden, service.ErrForbidden)
			return
		}
		if !service.UserHasPermission(user, permission) {
			writeError(w, http.StatusForbidden, service.ErrForbidden)
			return
		}
		if s.singleAdmin {
			expiresAt = s.store.RenewActiveSession(token)
		}
		auth := authContext{Token: token, User: user, ExpiresAt: expiresAt}
		next(w, r.WithContext(context.WithValue(r.Context(), authContextKey{}, auth)))
	}
}

func (s *Server) authorizeAny(permissions []string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := tokenFromRequest(r)
		user, expiresAt, err := s.store.Authenticate(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, service.ErrUnauthenticated)
			return
		}
		if s.singleAdmin && user.ID != service.PlatformAdminID {
			writeError(w, http.StatusForbidden, service.ErrForbidden)
			return
		}
		allowed := len(permissions) == 0
		for _, permission := range permissions {
			if service.UserHasPermission(user, permission) {
				allowed = true
				break
			}
		}
		if !allowed {
			writeError(w, http.StatusForbidden, service.ErrForbidden)
			return
		}
		if s.singleAdmin {
			expiresAt = s.store.RenewActiveSession(token)
		}
		auth := authContext{Token: token, User: user, ExpiresAt: expiresAt}
		next(w, r.WithContext(context.WithValue(r.Context(), authContextKey{}, auth)))
	}
}

func tokenFromRequest(r *http.Request) string {
	header := r.Header.Get("Authorization")
	if token, ok := strings.CutPrefix(header, "Bearer "); ok {
		return strings.TrimSpace(token)
	}
	if cookie, err := r.Cookie("security_product_session"); err == nil {
		return cookie.Value
	}
	return ""
}

func pathID(path, prefix, suffix string) (string, bool) {
	if !strings.HasPrefix(path, prefix) || !strings.HasSuffix(path, suffix) {
		return "", false
	}
	id := strings.TrimSuffix(strings.TrimPrefix(path, prefix), suffix)
	if id == "" || strings.Contains(id, "/") {
		return "", false
	}
	return id, true
}

func authFromContext(r *http.Request) authContext {
	auth, _ := r.Context().Value(authContextKey{}).(authContext)
	return auth
}

type responseSecrets interface{ PublicSecrets() []string }

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "response serialization failed", http.StatusInternalServerError)
		return
	}
	var decoded any
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	if decoder.Decode(&decoded) != nil {
		http.Error(w, "response serialization failed", http.StatusInternalServerError)
		return
	}
	var secrets []string
	if source, ok := w.(responseSecrets); ok {
		secrets = source.PublicSecrets()
	}
	identifiers := publicJSONIdentityPaths(payload)
	var sanitize func(any, string, string) any
	sanitize = func(value any, parent, path string) any {
		switch v := value.(type) {
		case string:
			if identifier, ok := identifiers[path]; ok && identifier == v {
				// Preserve public identity; explicit URL/DSN credentials are
				// still removed even from an incorrectly populated identifier.
				return ticdc.RedactPublicText(v)
			}
			return ticdc.RedactPublicText(v, secrets...)
		case []any:
			for i := range v {
				v[i] = sanitize(v[i], parent, jsonChildPath(path, strconv.Itoa(i)))
			}
			return v
		case map[string]any:
			for key, item := range v {
				if strings.EqualFold(key, "password") && parent != "columns" && parent != "column_types" {
					if text, ok := item.(string); ok && text != "" {
						v[key] = "[redacted]"
						continue
					}
				}
				v[key] = sanitize(item, key, jsonChildPath(path, key))
			}
			return v
		default:
			return value
		}
	}
	data, err = json.Marshal(sanitize(decoded, "", ""))
	if err != nil {
		http.Error(w, "response serialization failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(append(data, '\n'))
}

func communityFeatureUnavailable(w http.ResponseWriter) {
	writeError(w, http.StatusNotImplemented, errors.New("当前 TiBridge CE 构建未启用该功能"))
}

func writeError(w http.ResponseWriter, status int, err error) {
	if err == nil {
		err = errors.New(http.StatusText(status))
	}
	writeJSON(w, status, model.APIError{Error: ticdc.RedactPublicText(err.Error())})
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, service.ErrInvalidCredentials):
		writeError(w, http.StatusUnauthorized, err)
	case errors.Is(err, service.ErrMFARequired), errors.Is(err, service.ErrInvalidMFA):
		writeError(w, http.StatusUnauthorized, err)
	case errors.Is(err, service.ErrInvalidUserPayload), errors.Is(err, service.ErrWeakPassword), errors.Is(err, service.ErrPasswordReused), errors.Is(err, service.ErrRoleNotFound), errors.Is(err, service.ErrCannotDisableCurrentUser), errors.Is(err, service.ErrMFAAlreadyEnabled):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, service.ErrUsernameTaken):
		writeError(w, http.StatusConflict, err)
	case strings.Contains(strings.ToLower(err.Error()), "not found"):
		writeError(w, http.StatusNotFound, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

func writeLicenseError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, service.ErrLicenseInvalid):
		writeError(w, http.StatusBadRequest, err)
	case errors.Is(err, service.ErrLicenseKeyMissing):
		writeError(w, http.StatusServiceUnavailable, err)
	case errors.Is(err, service.ErrLicenseExpired), errors.Is(err, service.ErrLicenseQuotaExceeded):
		writeError(w, http.StatusForbidden, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

func publicControlPlane(control model.ControlPlaneOverview) model.ControlPlaneOverview {
	for i := range control.Drafts {
		control.Drafts[i] = publicConfigDraft(control.Drafts[i])
	}
	return control
}

func publicConfigDraft(draft model.ConfigDraft) model.ConfigDraft {
	draft.RawText = ""
	return draft
}

func spaFileServer(dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := filepath.Join(dir, filepath.Clean(r.URL.Path))
		if stat, err := os.Stat(path); err == nil && !stat.IsDir() {
			fs.ServeHTTP(w, r)
			return
		}
		http.ServeFile(w, r, filepath.Join(dir, "index.html"))
	})
}

// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"dbnginx-web/backend/internal/ticdc"
)

func (s *Server) ticdcRoutes() {
	s.mux.HandleFunc("/api/ticdc/", s.ticdcRequest)
	s.mux.HandleFunc("/api/ticdc", s.ticdcRequest)
}

func (s *Server) ticdcRequest(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/ticdc")
	permission := "page:control"
	if (r.Method == http.MethodPost && path != "/oracle/pdbs") || r.Method == http.MethodPut || r.Method == http.MethodDelete || (r.Method == http.MethodGet && (strings.HasSuffix(path, "/catalog") || strings.HasSuffix(path, "/compare-columns") || strings.HasSuffix(path, "/logs-download"))) {
		permission = "action:sync.manage"
	}
	if strings.HasPrefix(path, "/quality/") || strings.HasPrefix(path, "/notifications") {
		permission = "action:sync.manage"
	}
	s.authorize(permission, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(path, "/chaos") && !isPlatformAdmin(r) {
			writeError(w, http.StatusForbidden, errors.New("稳定性实验仅限平台管理员"))
			return
		}
		if ticdc.CommunityEdition {
			switch {
			case strings.HasPrefix(path, "/workflow"):
				s.handleWorkflows(w, r, path)
				return
			case strings.HasPrefix(path, "/notifications"):
				s.handleNotifications(w, r, path)
				return
			case strings.HasPrefix(path, "/chaos"):
				s.handleTiCDCChaos(w, r, path)
				return
			}
		}
		if s.ticdc == nil {
			message := "TiCDC binary is not configured"
			if s.ticdcError != nil {
				message = s.ticdcError.Error()
			}
			writeError(w, http.StatusServiceUnavailable, errors.New(message))
			return
		}
		if licenseControlledTiCDCMutation(r.Method, path) {
			if err := s.store.CheckLicense(s.licensedPipelineCount()); err != nil {
				writeLicenseError(w, err)
				return
			}
		}
		var secrets []string
		parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
		if len(parts) >= 2 && parts[0] == "tasks" && ticdc.ValidTaskID(parts[1]) {
			secrets = s.ticdc.PublicSecrets(parts[1])
		}
		s.handleTiCDC(&ticdcPublicWriter{ResponseWriter: w, secrets: secrets}, r, path)
	})(w, r)
}

func licenseControlledTiCDCMutation(method, path string) bool {
	if method != http.MethodPost {
		return false
	}
	if strings.HasPrefix(path, "/quality/") {
		return path == "/quality/tasks"
	}
	for _, safePath := range []string{"/catalog", "/target-names/resolve", "/preflight", "/oracle/pdbs", "/workflows/oceanbase-handoff", "/chaos/preflight", "/metrics/config", "/tasks/baselines", "/notifications/channels", "/notifications/test"} {
		if path == safePath {
			return false
		}
	}
	if strings.HasPrefix(path, "/data-sources/") && strings.HasSuffix(path, "/test") {
		return false
	}
	for _, suffix := range []string{"/pause", "/stop", "/compare", "/recover", "/target-names-preview"} {
		if strings.HasSuffix(path, suffix) {
			return false
		}
	}
	return true
}

func (s *Server) handleTiCDC(w http.ResponseWriter, r *http.Request, path string) {
	if strings.HasPrefix(path, "/notifications") {
		s.handleNotifications(w, r, path)
		return
	}
	if path == "/workflows" || strings.HasPrefix(path, "/workflows/") || path == "/workflow-runs" || strings.HasPrefix(path, "/workflow-runs/") {
		s.handleWorkflows(w, r, path)
		return
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if !ticdc.CommunityEdition && len(parts) >= 2 && parts[0] == "tasks" && ticdc.ValidTaskID(parts[1]) && r.Method != http.MethodGet {
		// Cloning takes the license lock before workflow admission, just like
		// workflow start. Keep one lock order across both endpoints.
		if len(parts) == 3 && (parts[2] == "clone" || parts[2] == "clone-test") {
			s.licenseMu.Lock()
			defer s.licenseMu.Unlock()
		}
		release, err := s.ticdc.LockWorkflowTaskMutation(r.Context(), parts[1])
		if err != nil {
			writeError(w, http.StatusConflict, err)
			return
		}
		defer release()
	}
	if strings.HasPrefix(path, "/quality/") {
		s.handleQuality(w, r, path)
		return
	}
	if strings.HasPrefix(path, "/chaos") {
		s.handleTiCDCChaos(w, r, path)
		return
	}
	if path == "/data-sources" || strings.HasPrefix(path, "/data-sources/") {
		s.handleTiCDCDataSources(w, r, path)
		return
	}
	switch path {
	case "/target-names/resolve":
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(3 * time.Minute))
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var task ticdc.Task
		if !decodeTiCDC(w, r, &task) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		report, err := s.ticdc.ResolveTargetNames(ctx, task)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
	case "/incremental/resolve":
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(3 * time.Minute))
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var task ticdc.Task
		if !decodeTiCDC(w, r, &task) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		start, err := s.ticdc.ResolveIncremental(ctx, task)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, start)
	case "/tasks/from-baseline":
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var request ticdc.BaselineCreateRequest
		if !decodeTiCDC(w, r, &request) {
			return
		}
		s.licenseMu.Lock()
		defer s.licenseMu.Unlock()
		count := s.licensedPipelineCount()
		if _, exists := s.ticdc.Get(request.Task.ID); !exists {
			count++
		}
		if err := s.store.CheckLicense(count); err != nil {
			writeLicenseError(w, err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
		defer cancel()
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(3 * time.Minute))
		created, err := s.ticdc.CreateBaselineTask(ctx, request)
		if err != nil {
			writeError(w, http.StatusConflict, err)
			return
		}
		s.auditTiCDC(r, "task.create-from-baseline", created.ID, "accepted")
		writeJSON(w, http.StatusCreated, created)
		return
	case "/tasks/baselines":
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var task ticdc.Task
		if !decodeTiCDC(w, r, &task) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		candidates, err := s.ticdc.BaselineCandidates(ctx, task)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, candidates)
		return
	case "/tasks/page", "/tasks/options", "/tasks/summary":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		if path == "/tasks/options" {
			writeJSON(w, http.StatusOK, s.ticdc.TaskOptions())
			return
		}
		if path == "/tasks/summary" {
			writeJSON(w, http.StatusOK, s.ticdc.TaskSummary())
			return
		}
		query := r.URL.Query()
		page, _ := strconv.Atoi(query.Get("page"))
		size, _ := strconv.Atoi(query.Get("page_size"))
		result := s.ticdc.TaskPage(ticdc.TaskListQuery{Page: page, PageSize: size, Search: query.Get("search"), State: query.Get("state"), Kind: query.Get("kind"), DataSource: query.Get("data_source")})
		if !ticdc.CommunityEdition && query.Get("workflow_owners") == "1" {
			owners, err := s.ticdc.WorkflowTaskOwners(r.Context(), result.Items)
			if err != nil {
				writeError(w, http.StatusInternalServerError, err)
				return
			}
			writeJSON(w, http.StatusOK, struct {
				ticdc.TaskListPage
				WorkflowOwners map[string]ticdc.WorkflowTaskOwner `json:"workflow_owners"`
			}{result, owners})
			return
		}
		writeJSON(w, http.StatusOK, result)
		return
	case "/runtime":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		s.ticdcRuntimeInfo(w, r)
	case "/tasks":
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, s.ticdc.List())
		case http.MethodPost:
			var task ticdc.Task
			if !decodeTiCDC(w, r, &task) {
				return
			}
			s.licenseMu.Lock()
			defer s.licenseMu.Unlock()
			pipelines := s.licensedPipelineCount() + 1
			if err := s.store.CheckLicense(pipelines); err != nil {
				writeLicenseError(w, err)
				return
			}
			if task.Incremental != nil {
				_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(3 * time.Minute))
			}
			created, err := s.ticdc.Create(task)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			s.auditTiCDC(r, "task.create", created.ID, "accepted")
			writeJSON(w, http.StatusCreated, created)
		default:
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
	case "/catalog", "/preflight", "/oracle/pdbs":
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var input struct {
			Engine               string         `json:"engine"`
			CaptureMode          string         `json:"capture_mode,omitempty"`
			TiDBCDCAddress       string         `json:"tidb_cdc_address,omitempty"`
			TiDBPDAddress        string         `json:"tidb_pd_address,omitempty"`
			TiDBTimeZone         string         `json:"tidb_time_zone,omitempty"`
			Source               ticdc.Endpoint `json:"source"`
			SourceDataSourceID   string         `json:"source_data_source_id"`
			SourceOverrideFields []string       `json:"source_override_fields"`
		}
		if !decodeTiCDC(w, r, &input) {
			return
		}
		if input.SourceDataSourceID != "" {
			resolved, err := s.ticdc.ResolveDataSourceEndpoint(input.SourceDataSourceID, input.Engine, input.Source, input.SourceOverrideFields)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			input.Source = resolved
		}
		timeout := 20 * time.Second
		if path == "/catalog" {
			timeout = ticdc.CatalogTimeout
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if path == "/oracle/pdbs" {
			pdbs, err := s.ticdc.OraclePDBs(ctx, input.Source)
			if err != nil {
				writeError(w, http.StatusBadGateway, err)
				return
			}
			writeJSON(w, http.StatusOK, pdbs)
		} else if path == "/catalog" {
			objects, err := s.ticdc.CaptureCatalog(ctx, input.Engine, input.Source, input.CaptureMode)
			if err != nil {
				writeError(w, http.StatusBadGateway, err)
				return
			}
			writeJSON(w, http.StatusOK, objects)
		} else {
			if input.Engine == "tidb" && input.CaptureMode != ticdc.CaptureModeSnapshot {
				writeJSON(w, http.StatusOK, s.ticdc.TiDBSourcePreflight(ctx, input.Source, input.TiDBCDCAddress, input.TiDBPDAddress, input.TiDBTimeZone))
			} else {
				writeJSON(w, http.StatusOK, s.ticdc.PreflightCapture(ctx, input.Engine, input.CaptureMode, input.Source))
			}
		}
	case "/metrics/config":
		if r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, s.ticdc.MetricsSettings(r.Context()))
			return
		}
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var input struct {
			URL string `json:"url"`
		}
		if !decodeTiCDC(w, r, &input) {
			return
		}
		result := s.ticdc.ApplyMetricsURL(r.Context(), input.URL)
		auditResult := "accepted"
		if result.Recovered {
			auditResult = "recovered"
		}
		s.auditTiCDC(r, "metrics.configure", "prometheus", auditResult)
		writeJSON(w, http.StatusOK, result)
	case "/metrics/targets":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		writeJSON(w, http.StatusOK, s.ticdc.MetricsTargets(r.Context()))
	case "/metrics/hosts":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		writeJSON(w, http.StatusOK, s.ticdc.MetricsHosts(ctx))
	case "/metrics/tasks":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		writeJSON(w, http.StatusOK, s.ticdc.LocalTaskTelemetry(ctx))
	case "/metrics/summary":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		writeJSON(w, http.StatusOK, s.ticdc.StatisticsSummary())
	case "/capabilities":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		writeJSON(w, http.StatusOK, s.ticdc.OracleCapabilities(r.Context()))
	case "/datafile/exports", "/datafile/browse", "/datafile/inspect", "/datafile/kit":
		s.handleTiCDCDatafile(w, r, path)
	default:
		s.handleTiCDCTask(w, r, path)
	}
}

func (s *Server) handleTiCDCDataSources(w http.ResponseWriter, r *http.Request, path string) {
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	if path == "/data-sources" {
		switch r.Method {
		case http.MethodGet:
			items, err := s.ticdc.ListDataSources(ctx)
			if err != nil {
				writeError(w, http.StatusInternalServerError, err)
				return
			}
			writeJSON(w, http.StatusOK, items)
		case http.MethodPost:
			var input ticdc.DataSource
			if !decodeTiCDC(w, r, &input) {
				return
			}
			created, err := s.ticdc.CreateDataSource(ctx, input)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			s.auditTiCDC(r, "data_source.create", created.ID, "accepted")
			writeJSON(w, http.StatusCreated, created)
		default:
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		}
		return
	}
	parts := strings.Split(strings.TrimPrefix(path, "/data-sources/"), "/")
	if len(parts) < 1 || len(parts) > 2 || parts[0] == "" {
		writeError(w, http.StatusNotFound, errors.New("data source not found"))
		return
	}
	id := parts[0]
	if len(parts) == 2 {
		if parts[1] != "test" || r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		if err := s.ticdc.TestDataSource(ctx, id); err != nil {
			s.auditTiCDC(r, "data_source.test", id, "failed")
			writeError(w, http.StatusBadRequest, err)
			return
		}
		s.auditTiCDC(r, "data_source.test", id, "accepted")
		writeJSON(w, http.StatusOK, map[string]string{"status": "connected"})
		return
	}
	switch r.Method {
	case http.MethodPut:
		var input ticdc.DataSource
		if !decodeTiCDC(w, r, &input) {
			return
		}
		updated, err := s.ticdc.UpdateDataSource(ctx, id, input)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, os.ErrNotExist) {
				status = http.StatusNotFound
			}
			writeError(w, status, err)
			return
		}
		s.auditTiCDC(r, "data_source.update", id, "accepted")
		writeJSON(w, http.StatusOK, updated)
	case http.MethodDelete:
		if err := s.ticdc.DeleteDataSource(ctx, id); err != nil {
			status := http.StatusConflict
			if errors.Is(err, os.ErrNotExist) {
				status = http.StatusNotFound
			}
			writeError(w, status, err)
			return
		}
		s.auditTiCDC(r, "data_source.delete", id, "accepted")
		w.WriteHeader(http.StatusNoContent)
	default:
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
	}
}

func isPlatformAdmin(r *http.Request) bool {
	for _, role := range authFromContext(r).User.Roles {
		if role.ID == "platform-admin" {
			return true
		}
	}
	return false
}

func (s *Server) handleTiCDCTask(w http.ResponseWriter, r *http.Request, path string) {
	parts := strings.Split(strings.TrimPrefix(path, "/tasks/"), "/")
	if !strings.HasPrefix(path, "/tasks/") || len(parts) < 1 || len(parts) > 2 || !ticdc.ValidTaskID(parts[0]) {
		writeError(w, http.StatusNotFound, errors.New("task not found"))
		return
	}
	id := parts[0]
	task, ok := s.ticdc.Get(id)
	if !ok {
		writeError(w, http.StatusNotFound, os.ErrNotExist)
		return
	}
	if len(parts) == 1 && r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, task)
		return
	}
	if len(parts) == 1 && r.Method == http.MethodDelete {
		if err := s.ticdc.Delete(id); err != nil {
			writeError(w, http.StatusConflict, err)
			return
		}
		s.auditTiCDC(r, "task.delete", id, "accepted")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if len(parts) != 2 {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	action := parts[1]
	// Preflight (also run by start/resume) can take two minutes for many views.
	// Keep the operation bounded, but leave time to return its result after the
	// server's ordinary 60-second write deadline would otherwise close the socket.
	if budget := taskResponseBudget(r.Method, action); budget > 0 {
		if r.Method == http.MethodPost && (action == "start" || action == "resume" || action == "resync" || action == "add-table" || action == "retry-table") {
			if task, ok := s.ticdc.Get(id); ok {
				budget = ticdc.TaskStartBudget(task)
			}
		}
		if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(budget + 15*time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
	}
	if r.Method == http.MethodPost {
		if action == "intelligent-sync" {
			var config ticdc.IntelligentSyncConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			if err := s.ticdc.UpdateIntelligentSync(id, config); err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.intelligent.sync.configure", id, "accepted")
			writeJSON(w, http.StatusOK, map[string]string{"status": "saved"})
			return
		}
		if action == "scn-sync" {
			ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
			defer cancel()
			if err := s.ticdc.TriggerSCNSync(ctx, id); err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.scn.sync", id, "accepted")
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
			return
		}
		if action == "runtime-policy" {
			var config ticdc.RuntimePolicyFile
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateRuntimePolicy(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.runtime.policy.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "capture-job" {
			var config ticdc.MSSQLCaptureJobConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
			defer cancel()
			job, err := s.ticdc.UpdateMSSQLCaptureJob(ctx, id, config)
			if err != nil {
				s.auditTiCDC(r, "task.capture_job.configure", id, "failed")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.capture_job.configure", id, "accepted")
			writeJSON(w, http.StatusOK, job)
			return
		}
		if action == "retry-object" {
			var request ticdc.ObjectRetryRequest
			if !decodeTiCDC(w, r, &request) {
				return
			}
			if err := s.ticdc.RetryObject(id, request); err != nil {
				s.auditTiCDC(r, "task.object.retry", id, "rejected")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.object.retry", id, "accepted: "+request.Source)
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
			return
		}
		if action == "add-table" || action == "retry-table" || action == "discard-table" {
			var err error
			if action == "add-table" {
				var request struct {
					Object ticdc.Object `json:"object"`
				}
				if !decodeTiCDC(w, r, &request) {
					return
				}
				err = s.ticdc.AddTable(id, request.Object)
			} else {
				var request struct {
					Source string `json:"source"`
				}
				if !decodeTiCDC(w, r, &request) {
					return
				}
				err = s.ticdc.ManageAddedTable(id, request.Source, action == "discard-table")
			}
			if err != nil {
				s.auditTiCDC(r, "task."+action, id, "rejected")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task."+action, id, "accepted")
			updated, _ := s.ticdc.Get(id)
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "objects" {
			var config ticdc.TaskObjectsConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			defer cancel()
			updated, err := s.ticdc.UpdateObjects(ctx, id, config)
			if err != nil {
				s.auditTiCDC(r, "task.objects.configure", id, "rejected")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.objects.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "clone-test" {
			var config ticdc.TestCloneConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			if err := s.store.CheckLicense(s.licensedPipelineCount() + 1); err != nil {
				writeLicenseError(w, err)
				return
			}
			created, err := s.ticdc.CloneTestTask(id, config)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			s.auditTiCDC(r, "task.clone.test", created.ID, "accepted")
			writeJSON(w, http.StatusCreated, created)
			return
		}
		if action == "clone" {
			var config ticdc.CloneTaskConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			pipelines := s.licensedPipelineCount() + 1
			if err := s.store.CheckLicense(pipelines); err != nil {
				writeLicenseError(w, err)
				return
			}
			created, err := s.ticdc.CloneTask(id, config)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			s.auditTiCDC(r, "task.clone", created.ID, "accepted")
			writeJSON(w, http.StatusCreated, created)
			return
		}
		if action == "compare-schedule" {
			var config ticdc.CompareScheduleConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateCompareSchedule(id, config)
			if err != nil {
				writeError(w, http.StatusBadRequest, err)
				return
			}
			s.auditTiCDC(r, "task.compare.schedule.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "recovery" {
			var config ticdc.RecoveryConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateRecovery(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.recovery.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "tidb-time-zone" {
			var config ticdc.TiDBTimeZoneConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateTiDBTimeZone(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.tidb.timezone.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "mysql-failover" {
			var config ticdc.MySQLFailoverConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateMySQLFailover(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.mysql.failover.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "performance" {
			var config ticdc.PerformanceConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdatePerformance(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.performance.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "watermark-handoff" {
			var config ticdc.WatermarkHandoffConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateWatermarkHandoff(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.watermark.handoff.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "datafile" {
			s.configureTaskDatafile(w, r, id)
			return
		}
		if action == "snapshot-speed" {
			var config ticdc.SnapshotSpeedConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateSnapshotSpeed(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.snapshot.speed.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "target-tables" {
			var config ticdc.TargetTableConfig
			if !decodeTiCDC(w, r, &config) {
				return
			}
			updated, err := s.ticdc.UpdateTargetTables(id, config)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.target.tables.configure", id, "accepted")
			writeJSON(w, http.StatusOK, updated)
			return
		}
		if action == "prepare-target-tables" {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			defer cancel()
			if err := s.ticdc.PrepareTargetTables(ctx, id); err != nil {
				s.auditTiCDC(r, "task.target.tables.prepare", id, "failed")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.target.tables.prepare", id, "accepted")
			writeJSON(w, http.StatusOK, map[string]string{"status": "prepared"})
			return
		}
		if action == "repair-target-structure" {
			if err := s.ticdc.RepairTargetStructure(id); err != nil {
				s.auditTiCDC(r, "task.target.structure.repair", id, "failed")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.target.structure.repair", id, "accepted")
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
			return
		}
		if action == "target-names-preview" || action == "target-names-save" {
			var edit ticdc.TargetNameEdit
			if !decodeTiCDC(w, r, &edit) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			defer cancel()
			save := action == "target-names-save"
			result, err := s.ticdc.EditTargetNames(ctx, id, edit, save)
			if err != nil {
				if save {
					s.auditTiCDC(r, "task.target.names.configure", id, "rejected")
				}
				writeError(w, http.StatusConflict, err)
				return
			}
			if save {
				s.auditTiCDC(r, "task.target.names.configure", id, "accepted")
				task, ok := s.ticdc.Get(id)
				if !ok {
					writeError(w, http.StatusNotFound, errors.New("任务不存在"))
					return
				}
				writeJSON(w, http.StatusOK, task)
				return
			}
			writeJSON(w, http.StatusOK, result)
			return
		}
		if action == "incremental-preview" || action == "incremental-start" {
			var point ticdc.IncrementalStart
			if !decodeTiCDC(w, r, &point) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			defer cancel()
			save := action == "incremental-start"
			result, err := s.ticdc.EditIncrementalStart(ctx, id, point, save)
			if err != nil {
				if save {
					s.auditTiCDC(r, "task.incremental.start.configure", id, "rejected")
				}
				writeError(w, http.StatusConflict, err)
				return
			}
			if save {
				s.auditTiCDC(r, "task.incremental.start.configure", id, "accepted")
			}
			writeJSON(w, http.StatusOK, result)
			return
		}
		if action == "reverse-endpoints" {
			ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
			defer cancel()
			addresses, err := s.ticdc.DiscoverReverseEndpoints(ctx, id)
			if err != nil {
				writeError(w, http.StatusConflict, err)
				return
			}
			writeJSON(w, http.StatusOK, addresses)
			return
		}
		if action == "rollback-check" {
			var request ticdc.RollbackRequest
			if !decodeTiCDC(w, r, &request) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
			defer cancel()
			report, err := s.ticdc.RollbackCheck(ctx, id, request)
			if err != nil {
				s.auditTiCDC(r, "task.rollback-check", id, "failed")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.rollback-check", id, "accepted")
			writeJSON(w, http.StatusOK, report)
			return
		}
		if action == "resync-plan" {
			plan, err := s.ticdc.PrepareResync(id)
			if err != nil {
				s.auditTiCDC(r, "task.resync.prepare", id, "rejected")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.resync.prepare", id, "accepted")
			writeJSON(w, http.StatusOK, plan)
			return
		}
		if action == "resync" {
			var request ticdc.ResyncRequest
			if !decodeTiCDC(w, r, &request) {
				return
			}
			if err := s.ticdc.Resync(id, request); err != nil {
				s.auditTiCDC(r, "task.resync", id, "failed")
				writeError(w, http.StatusConflict, err)
				return
			}
			s.auditTiCDC(r, "task.resync", id, "accepted")
			writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
			return
		}
		var err error
		switch action {
		case "start":
			err = s.ticdc.Start(id)
		case "resume":
			err = s.ticdc.Resume(id)
		case "pause":
			err = s.ticdc.Pause(id)
		case "stop":
			err = s.ticdc.Stop(id)
		case "verify-stop":
			result, verifyErr := s.ticdc.VerifyStop(id)
			if verifyErr != nil {
				s.auditTiCDC(r, "task.verify-stop", id, "failed")
				writeError(w, http.StatusConflict, verifyErr)
				return
			}
			s.auditTiCDC(r, "task.verify-stop", id, result.CheckpointStatus)
			writeJSON(w, http.StatusOK, result)
			return
		case "compare":
			if r.ContentLength == 0 {
				err = s.ticdc.Compare(id)
				break
			}
			var request ticdc.CompareRequest
			if !decodeTiCDC(w, r, &request) {
				return
			}
			if request.Objects == nil {
				writeError(w, http.StatusBadRequest, errors.New("请选择至少一个源表或源视图"))
				return
			}
			err = s.ticdc.CompareSelected(id, *request.Objects)
		case "repair":
			err = s.ticdc.Repair(id)
		default:
			writeError(w, http.StatusNotFound, errors.New("unknown action"))
			return
		}
		if err != nil {
			writeError(w, http.StatusConflict, err)
			return
		}
		s.auditTiCDC(r, "task."+action, id, "accepted")
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
		return
	}
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}
	switch action {
	case "debug-logs":
		report, err := s.ticdc.DebugLogs(id)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
		return
	case "intelligent-sync":
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		report, err := s.ticdc.IntelligentSync(ctx, id)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
		return
	case "runtime-policy":
		report, err := s.ticdc.RuntimePolicy(id)
		if err != nil {
			writeError(w, http.StatusNotFound, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
		return
	case "compare-columns":
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		columns, err := s.ticdc.CompareColumns(ctx, id, r.URL.Query().Get("source"))
		if err != nil {
			writeError(w, http.StatusBadGateway, err)
			return
		}
		writeJSON(w, http.StatusOK, columns)
	case "catalog":
		ctx, cancel := context.WithTimeout(r.Context(), ticdc.CatalogTimeout)
		defer cancel()
		objects, err := s.ticdc.TaskCatalog(ctx, id)
		if err != nil {
			writeError(w, http.StatusBadGateway, err)
			return
		}
		writeJSON(w, http.StatusOK, objects)
	case "logs":
		text, err := s.ticdc.Logs(id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"text": text})
	case "logs-download":
		// The bundle holds the task configuration, so it needs manage rights
		// (ticdcRequest) and is audited.
		options, err := logBundleOptions(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		s.auditTiCDC(r, "task.logs.download", id, "accepted")
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="ticdc-task-%s-logs-%s.zip"`, id, time.Now().Format("20060102-150405")))
		w.WriteHeader(http.StatusOK)
		// Headers are sent: a failure can only cut the archive short.
		_ = s.ticdc.WriteLogBundle(r.Context(), id, w, options)
	case "diagnostics":
		analysis, err := s.ticdc.Diagnose(r.Context(), id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, analysis)
	case "progress":
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		progress, err := s.ticdc.Progress(ctx, id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, progress)
	case "captures":
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		report, err := s.ticdc.MSSQLCaptures(ctx, id)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
	case "sessions":
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		report, err := s.ticdc.OracleSessions(ctx, id)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
	case "slow-sql":
		query := r.URL.Query()
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		if sqlID := query.Get("sql_id"); sqlID != "" {
			// The full text of one statement, read on demand.
			if !oracleSQLID.MatchString(sqlID) {
				writeError(w, http.StatusBadRequest, errors.New("invalid sql_id"))
				return
			}
			text, err := s.ticdc.OracleSQLText(ctx, id, sqlID)
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, err)
				return
			}
			writeJSON(w, http.StatusOK, text)
			return
		}
		minSeconds, limit, err := slowSQLOptions(query)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		report, err := s.ticdc.OracleSlowSQL(ctx, id, minSeconds, limit)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
		writeJSON(w, http.StatusOK, report)
	case "capture-job":
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		job, err := s.ticdc.MSSQLCaptureJob(ctx, id)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	case "diff":
		diff, err := s.ticdc.Diff(id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, diff)
	case "diff-file":
		text, err := s.ticdc.DiffFile(id, r.URL.Query().Get("name"))
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"text": text})
	case "datafile", "datafile-kit":
		s.readTaskDatafile(w, id, action)
	case "preflight":
		result, err := s.ticdc.TaskPreflight(r.Context(), id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	case "row-errors":
		result, err := s.ticdc.TaskRowErrors(id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	case "metrics":
		writeJSON(w, http.StatusOK, s.ticdc.Metrics(r.Context(), id))
	case "statistics":
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		statistics, err := s.ticdc.DisplayStatistics(ctx, id, r.URL.Query().Get("refresh") == "exact")
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, statistics)
	case "history":
		selectedRange := r.URL.Query().Get("range")
		if selectedRange == "" {
			selectedRange = "24h"
		}
		history, err := s.ticdc.MetricHistory(id, selectedRange)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, history)
	default:
		writeError(w, http.StatusNotFound, errors.New("unknown resource"))
	}
}

func taskResponseBudget(method, action string) time.Duration {
	if method == http.MethodGet && action == "logs-download" {
		return 30 * time.Minute
	}
	if method == http.MethodPost {
		switch action {
		case "start", "resume", "resync", "incremental-preview", "incremental-start", "target-names-preview", "target-names-save", "rollback-check", "add-table", "retry-table", "objects", "prepare-target-tables", "repair-target-structure":
			return 2 * time.Minute
		}
	}
	return 0
}

func decodeTiCDC(w http.ResponseWriter, r *http.Request, value interface{}) bool {
	decoder := json.NewDecoder(io.LimitReader(r.Body, maxRequestBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return false
	}
	var extra interface{}
	if err := decoder.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, errors.New("only one JSON value is allowed"))
		return false
	}
	return true
}

func (s *Server) auditTiCDC(r *http.Request, action, target, result string) {
	auth := authFromContext(r)
	s.store.RecordSecurityEvent(auth.User.Username, "ticdc."+action, target, result, "high", requestSourceIP(r))
}

type ticdcPublicWriter struct {
	http.ResponseWriter
	secrets []string
}

func (w *ticdcPublicWriter) PublicSecrets() []string { return w.secrets }

func (w *ticdcPublicWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// logBundleOptions reads max_mb (newest logs first) and since_hours.
func logBundleOptions(r *http.Request) (ticdc.LogBundleOptions, error) {
	var options ticdc.LogBundleOptions
	if value := r.URL.Query().Get("max_mb"); value != "" {
		mb, err := strconv.ParseInt(value, 10, 64)
		if err != nil || mb <= 0 || mb > 1<<20 {
			return options, errors.New("max_mb 必须是正整数")
		}
		options.MaxBytes = mb << 20
	}
	if value := r.URL.Query().Get("since_hours"); value != "" {
		hours, err := strconv.ParseFloat(value, 64)
		if err != nil || hours <= 0 || hours > 24*366 {
			return options, errors.New("since_hours 必须是正数")
		}
		options.Since = time.Now().Add(-time.Duration(hours * float64(time.Hour)))
	}
	return options, nil
}

// oracleSQLID matches an Oracle SQL_ID: 13 base-32 characters.
var oracleSQLID = regexp.MustCompile(`^[0-9a-z]{13}$`)

// slowSQLOptions reads min_seconds (per execution) and limit.
func slowSQLOptions(query url.Values) (float64, int, error) {
	minSeconds, limit := ticdc.DefaultOracleSlowSQLMinSeconds, ticdc.DefaultOracleSlowSQLLimit
	if value := query.Get("min_seconds"); value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || !(parsed >= 0 && parsed <= 86400) { // also refuses NaN
			return 0, 0, errors.New("min_seconds 必须是 0 到 86400 之间的秒数")
		}
		minSeconds = parsed
	}
	if value := query.Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 || parsed > ticdc.MaxOracleSlowSQLLimit {
			return 0, 0, fmt.Errorf("limit 必须是 1 到 %d 之间的整数", ticdc.MaxOracleSlowSQLLimit)
		}
		limit = parsed
	}
	return minSeconds, limit, nil
}

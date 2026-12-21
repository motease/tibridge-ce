// Copyright 2026 TenSafe, Inc.

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dbnginx-web/backend/internal/model"
	"dbnginx-web/backend/internal/service"
	"dbnginx-web/backend/internal/ticdc"
)

type customIdentityJSON struct {
	ID string `json:"id" public:"identifier"`
}

func (v *customIdentityJSON) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"id": v.ID})
}

func TestPublicJSONPreservesOnlyDeclaredIdentities(t *testing.T) {
	secret := "tenant"
	object := ticdc.Object{Source: "tenant.orders", Kind: "view", TargetSchema: "archive", TargetTable: "tenant_orders"}
	task := ticdc.Task{ID: "task_tenant", Objects: []ticdc.Object{object}, Error: "failed with " + secret,
		Source: ticdc.Endpoint{Password: secret}, Target: ticdc.Endpoint{Password: secret}}
	rows := int64(9007199254740993)
	stats := ticdc.TaskStatistics{TaskID: task.ID, FullSyncedRows: &rows, Objects: []ticdc.ObjectStatistics{{
		Source: object.Source, Kind: object.Kind, Target: "archive.tenant_orders", Error: "failed with " + secret,
	}}}
	payload := map[string]any{
		"detail": &task, "page/~items": []ticdc.Task{task}, "statistics": stats,
		"ticdc":          ticdc.TaskTelemetry{TaskID: task.ID, CheckpointError: secret},
		"diagnostic":     map[string]any{"id": secret, "task_id": secret, "source": secret, "target": secret},
		"custom":         &customIdentityJSON{ID: secret},
		"custom_array":   []customIdentityJSON{{ID: secret}},
		"bad_identifier": ticdc.Task{ID: "user:" + secret + "@tcp(host)/db"},
	}
	w := httptest.NewRecorder()
	writeJSON(&ticdcPublicWriter{ResponseWriter: w, secrets: []string{secret, "view"}}, http.StatusOK, payload)
	var got struct {
		Detail      ticdc.Task           `json:"detail"`
		Page        []ticdc.Task         `json:"page/~items"`
		Statistics  ticdc.TaskStatistics `json:"statistics"`
		Telemetry   ticdc.TaskTelemetry  `json:"ticdc"`
		Diagnostic  map[string]string    `json:"diagnostic"`
		Custom      map[string]string    `json:"custom"`
		CustomArray []map[string]string  `json:"custom_array"`
		Bad         ticdc.Task           `json:"bad_identifier"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Detail.ID != task.ID || len(got.Page) != 1 || got.Page[0].ID != task.ID || got.Statistics.TaskID != task.ID || got.Telemetry.TaskID != task.ID {
		t.Fatalf("protocol identity changed: %s", w.Body.String())
	}
	if len(got.Detail.Objects) != 1 || got.Detail.Objects[0].Source != object.Source || got.Detail.Objects[0].Kind != object.Kind || got.Detail.Objects[0].TargetTable != object.TargetTable || got.Statistics.Objects[0].Target != "archive.tenant_orders" {
		t.Fatalf("object identity changed: %s", w.Body.String())
	}
	if got.Detail.Source.Password != "[redacted]" || got.Detail.Target.Password != "[redacted]" || got.Detail.Error != "failed with [redacted]" || got.Statistics.Objects[0].Error != "failed with [redacted]" || got.Telemetry.CheckpointError != "[redacted]" {
		t.Fatalf("credential field/text not redacted: %s", w.Body.String())
	}
	for key, value := range got.Diagnostic {
		if value != "[redacted]" {
			t.Fatalf("arbitrary diagnostic field %s bypassed redaction", key)
		}
	}
	if got.Custom["id"] != "[redacted]" || got.CustomArray[0]["id"] != "[redacted]" || strings.Contains(got.Bad.ID, secret) {
		t.Fatal("custom JSON or embedded DSN bypassed credential redaction")
	}
	if got.Statistics.FullSyncedRows == nil || *got.Statistics.FullSyncedRows != rows {
		t.Fatal("integer precision lost")
	}
	if task.Source.Password != secret || task.ID != "task_tenant" {
		t.Fatal("serialization modified the original task")
	}
}

func TestExistingTaskIdentityRoundTripWithCredentialCollision(t *testing.T) {
	type fixture struct{ kind, secret string }
	fixtures := []fixture{{"table", "tenant"}, {"table", "table"}}
	for _, fixture := range fixtures {
		kind, secret := fixture.kind, fixture.secret
		t.Run(kind+"/"+secret, func(t *testing.T) {
			t.Setenv("DBNGINX_WEB_SYNC_SINGLE_ADMIN", "0")
			dir := t.TempDir()
			binary := filepath.Join(dir, "cdc")
			if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf 'sync sync-cmp'\n"), 0700); err != nil {
				t.Fatal(err)
			}
			dataDir := filepath.Join(dir, "data")
			t.Setenv("DBNGINX_WEB_TICDC_BINARY", binary)
			t.Setenv("DBNGINX_WEB_TICDC_DATA_DIR", dataDir)
			store := service.NewStore(model.StorageInfo{Driver: "memory", Status: "memory"})
			store.SetCaptchaDisabled(true)
			login, err := store.Login("secadmin", "secadmin123", "", "")
			if err != nil {
				t.Fatal(err)
			}
			id := "sync_" + secret + "_orders"
			obj := ticdc.Object{Source: "db." + secret + "_orders", Kind: kind, TargetSchema: secret + "_dst", TargetTable: "orders", Key: []string{"id"}}
			const targetCredential = "encoded%40@credential"
			task := ticdc.Task{ID: id, Name: "existing task", Engine: "mysql", Objects: []ticdc.Object{obj},
				Source: ticdc.Endpoint{Address: "127.0.0.1:1", User: "test", Password: secret},
				// Keep identity and redaction independent of MySQL checkpoint initialization.
				TargetEngine: "postgres",
				Target:       ticdc.Endpoint{Address: "127.0.0.1:1", Database: "dest", User: "test", Password: targetCredential}}
			for _, phase := range []string{"created", "reloaded"} {
				t.Run(phase, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					handler, done := NewServerWithLifecycle(ctx, store, "")
					defer func() { cancel(); <-done }()
					request := func(method, path string, body []byte, status int, output any) {
						t.Helper()
						r := httptest.NewRequest(method, "/api/ticdc"+path, strings.NewReader(string(body)))
						r.Header.Set("Authorization", "Bearer "+login.Token)
						r.Header.Set("Content-Type", "application/json")
						w := httptest.NewRecorder()
						handler.ServeHTTP(w, r)
						if w.Code != status {
							t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
						}
						if output != nil {
							if err := json.Unmarshal(w.Body.Bytes(), output); err != nil {
								t.Fatal(err)
							}
						}
					}
					if phase == "created" {
						body, _ := json.Marshal(task)
						request(http.MethodPost, "/tasks", body, http.StatusCreated, nil)
						log := "[INFO] [" + kind + " applier started] [resumePosition=scn:1]\n[INFO] [external source applier progress] [writtenRows=149256] [totalSnapshotRowsWritten=149256] [totalChangeRowsWritten=0] [checkpointPosition=scn:100]\n"
						if err := os.WriteFile(filepath.Join(dataDir, id, kind+".log"), []byte(log), 0600); err != nil {
							t.Fatal(err)
						}
					}
					var options []ticdc.Task
					request(http.MethodGet, "/tasks/options", nil, http.StatusOK, &options)
					if len(options) != 1 || options[0].ID != id {
						t.Fatalf("invalid options: %+v", options)
					}
					var detail ticdc.Task
					request(http.MethodGet, "/tasks/"+url.PathEscape(options[0].ID), nil, http.StatusOK, &detail)
					if detail.ID != id || len(detail.Objects) != 1 || detail.Objects[0].Source != obj.Source || detail.Objects[0].Kind != obj.Kind || detail.Objects[0].TargetSchema != obj.TargetSchema {
						t.Fatalf("detail identity changed: %+v", detail)
					}
					if detail.Source.Password == secret || detail.Target.Password == targetCredential {
						t.Fatal("task detail exposed an endpoint credential")
					}
					var metrics struct {
						TiCDC ticdc.TaskTelemetry `json:"ticdc"`
					}
					request(http.MethodGet, "/tasks/"+url.PathEscape(detail.ID)+"/metrics", nil, http.StatusOK, &metrics)
					if metrics.TiCDC.TaskID != id {
						t.Fatalf("metrics task changed: %s", metrics.TiCDC.TaskID)
					}
					var stats ticdc.TaskStatistics
					request(http.MethodGet, "/tasks/"+url.PathEscape(detail.ID)+"/statistics", nil, http.StatusOK, &stats)
					if stats.TaskID != id || len(stats.Objects) != 1 || stats.Objects[0].Source != detail.Objects[0].Source || stats.Objects[0].Kind != obj.Kind || stats.Objects[0].Target != obj.TargetSchema+"."+obj.TargetTable {
						t.Fatalf("statistics no longer match detail: %+v", stats)
					}
					if stats.FullSyncedRows == nil || *stats.FullSyncedRows != 149256 || stats.IncrementalSyncedRows == nil || *stats.IncrementalSyncedRows != 0 {
						t.Fatalf("existing log counters not displayed: %+v", stats)
					}
				})
			}
		})
	}
}

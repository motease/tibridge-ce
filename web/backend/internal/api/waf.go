// Copyright 2026 TenSafe, Inc.

package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"dbnginx-web/backend/internal/model"
)

const (
	apiWAFModeOff   = "off"
	apiWAFModeLog   = "log"
	apiWAFModeBlock = "block"

	defaultAPIWAFTimeout      = 75 * time.Millisecond
	defaultAPIWAFMaxBodyBytes = 64 << 10
)

type apiWAFConfig struct {
	Mode         string
	ServiceURL   string
	Timeout      time.Duration
	FailOpen     bool
	MaxBodyBytes int64
	SkipPaths    []string
	client       *http.Client
}

type wafInspectRequest struct {
	Method     string         `json:"method"`
	Path       string         `json:"path"`
	Headers    map[string]any `json:"headers"`
	BodyBase64 string         `json:"bodyBase64,omitempty"`
	ClientIP   string         `json:"clientIp"`
	Source     string         `json:"source"`
	Host       string         `json:"host"`
	Scheme     string         `json:"scheme"`
}

type wafInspectResponse struct {
	OK         bool    `json:"ok"`
	Blocked    bool    `json:"blocked"`
	StatusCode int     `json:"statusCode"`
	RuleID     string  `json:"ruleId,omitempty"`
	Message    string  `json:"message,omitempty"`
	Engine     string  `json:"engine"`
	DurationMS float64 `json:"durationMs"`
	Error      string  `json:"error,omitempty"`
}

func apiWAFConfigFromEnv() apiWAFConfig {
	config := apiWAFConfig{
		Mode:         normalizeAPIWAFMode(os.Getenv("DBNGINX_WEB_WAF_MODE")),
		ServiceURL:   strings.TrimSpace(os.Getenv("DBNGINX_WEB_WAF_SERVICE_URL")),
		Timeout:      envDuration("DBNGINX_WEB_WAF_TIMEOUT", defaultAPIWAFTimeout),
		FailOpen:     envBoolDefault("DBNGINX_WEB_WAF_FAIL_OPEN", true),
		MaxBodyBytes: int64(envInt("DBNGINX_WEB_WAF_MAX_BODY_BYTES", defaultAPIWAFMaxBodyBytes)),
		SkipPaths:    splitCSV(os.Getenv("DBNGINX_WEB_WAF_SKIP_PATHS")),
	}
	if timeoutMS := envInt("DBNGINX_WEB_WAF_TIMEOUT_MS", 0); timeoutMS > 0 {
		config.Timeout = time.Duration(timeoutMS) * time.Millisecond
	}
	return config.withDefaults()
}

func (c apiWAFConfig) withDefaults() apiWAFConfig {
	c.Mode = normalizeAPIWAFMode(c.Mode)
	if c.ServiceURL == "" {
		c.Mode = apiWAFModeOff
	}
	if c.Timeout <= 0 {
		c.Timeout = defaultAPIWAFTimeout
	}
	if c.MaxBodyBytes < 0 {
		c.MaxBodyBytes = 0
	}
	if c.client == nil {
		c.client = &http.Client{Timeout: c.Timeout}
	}
	return c
}

func (c apiWAFConfig) enabled() bool {
	return c.Mode != apiWAFModeOff && c.ServiceURL != ""
}

func (c apiWAFConfig) runtime() model.APIWAFRuntime {
	status := "disabled"
	deployment := "内建 API Guard"
	evidence := "DBNGINX_WEB_WAF_MODE=off"
	if c.enabled() {
		status = "enabled"
		deployment = "外部 WAF sidecar /inspect"
		evidence = c.ServiceURL
	}
	return model.APIWAFRuntime{
		Status:       status,
		Mode:         c.Mode,
		Engine:       "coraza-crs-compatible",
		ServiceURL:   c.ServiceURL,
		TimeoutMS:    int(c.Timeout / time.Millisecond),
		FailOpen:     c.FailOpen,
		MaxBodyBytes: int(c.MaxBodyBytes),
		SkipPaths:    append([]string(nil), c.SkipPaths...),
		Deployment:   deployment,
		Evidence:     evidence,
	}
}

func (c apiWAFConfig) inspect(ctx context.Context, payload wafInspectRequest) (wafInspectResponse, error) {
	if !c.enabled() {
		return wafInspectResponse{}, nil
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return wafInspectResponse{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.ServiceURL, bytes.NewReader(body))
	if err != nil {
		return wafInspectResponse{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	response, err := c.client.Do(request)
	if err != nil {
		return wafInspectResponse{}, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return wafInspectResponse{}, fmt.Errorf("waf sidecar status %d", response.StatusCode)
	}
	var result wafInspectResponse
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return wafInspectResponse{}, err
	}
	if result.Error != "" && !result.Blocked {
		return result, errors.New(result.Error)
	}
	return result, nil
}

func wafInspectPayload(r *http.Request, sourceIP string, body []byte) wafInspectRequest {
	return wafInspectRequest{
		Method:     r.Method,
		Path:       r.URL.RequestURI(),
		Headers:    wafHeaderMap(r.Header),
		BodyBase64: base64.StdEncoding.EncodeToString(body),
		ClientIP:   sourceIP,
		Source:     "dbnginx-web",
		Host:       r.Host,
		Scheme:     requestScheme(r),
	}
}

func wafHeaderMap(headers http.Header) map[string]any {
	out := make(map[string]any, len(headers))
	for key, values := range headers {
		if wafSensitiveHeader(key) {
			continue
		}
		switch len(values) {
		case 0:
			out[key] = ""
		case 1:
			out[key] = values[0]
		default:
			out[key] = append([]string(nil), values...)
		}
	}
	return out
}

func wafSensitiveHeader(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "authorization", "cookie", "proxy-authorization":
		return true
	default:
		return false
	}
}

func requestScheme(r *http.Request) string {
	if scheme := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); scheme != "" {
		return scheme
	}
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func wafResult(result wafInspectResponse) string {
	engine := strings.TrimSpace(result.Engine)
	if engine == "" {
		engine = "waf"
	}
	ruleID := strings.TrimSpace(result.RuleID)
	if ruleID == "" {
		ruleID = "blocked"
	}
	return engine + ":" + ruleID
}

func wafErrorResult(err error, failOpen bool) string {
	mode := "fail-closed"
	if failOpen {
		mode = "fail-open"
	}
	message := strings.TrimSpace(err.Error())
	if message == "" {
		message = "unknown"
	}
	if len(message) > 96 {
		message = message[:96]
	}
	return mode + ":" + message
}

func normalizeAPIWAFMode(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case apiWAFModeLog:
		return apiWAFModeLog
	case apiWAFModeBlock:
		return apiWAFModeBlock
	default:
		return apiWAFModeOff
	}
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envInt(name string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBoolDefault(name string, fallback bool) bool {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	switch value {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}

// Copyright 2026 TenSafe, Inc.

package api

import (
	"bytes"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	maxRequestBodyBytes = 2 << 20
	apiGuardSampleBytes = 64 << 10
)

var requestThreatPatterns = []struct {
	name    string
	pattern *regexp.Regexp
}{
	{name: "sql-injection", pattern: regexp.MustCompile(`(?i)(?:union\s+select|sleep\s*\(|benchmark\s*\(|'\s*or\s*'?\d+'?\s*=\s*'?\d+|"\s*or\s*"?\d+"?\s*=\s*"?\d+|;\s*(?:drop|truncate|alter)\s+(?:table|database|schema))`)},
	{name: "xss", pattern: regexp.MustCompile(`(?i)(?:<\s*/?\s*script\b|javascript\s*:|onerror\s*=|onload\s*=)`)},
	{name: "path-traversal", pattern: regexp.MustCompile(`(?i)(?:\.\./|\.\.\\|%2e%2e%2f|%2e%2e\\|%252e%252e)`)},
}

type readCloser struct {
	io.Reader
	io.Closer
}

type apiGuardConfig struct {
	WAF apiWAFConfig
}

type apiRateLimiter struct {
	mu      sync.Mutex
	clients map[string]rateWindow
}

type rateWindow struct {
	Count     int
	ExpiresAt time.Time
}

func newAPIRateLimiter() *apiRateLimiter {
	return &apiRateLimiter{clients: map[string]rateWindow{}}
}

func (l *apiRateLimiter) allow(key string, limit int, window time.Duration, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for candidate, state := range l.clients {
		if now.After(state.ExpiresAt) {
			delete(l.clients, candidate)
		}
	}

	state := l.clients[key]
	if now.After(state.ExpiresAt) {
		state = rateWindow{ExpiresAt: now.Add(window)}
	}
	state.Count++
	l.clients[key] = state
	return state.Count <= limit
}

func newProtectedHandlerWithConfig(store securityEventRecorder, config apiGuardConfig, next http.Handler) http.Handler {
	limiter := newAPIRateLimiter()
	config.WAF = config.WAF.withDefaults()
	handler := withAPIGuard(store, limiter, config, next)
	handler = withCORS(handler)
	handler = withSecurityHeaders(handler)
	return withLogging(handler)
}

type securityEventRecorder interface {
	RecordAPIRequest(path string)
	RecordAPIWAFInspection()
	RecordSecurityEvent(actor, action, target, result, severity, sourceIP string)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if origin != "" && !originAllowed(origin, r.Host) {
			writeError(w, http.StatusForbidden, errors.New("origin not allowed"))
			return
		}
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("X-Frame-Options", "DENY")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
		header.Set("Cross-Origin-Opener-Policy", "same-origin")
		header.Set("Cross-Origin-Resource-Policy", "same-origin")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			header.Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

func withAPIGuard(store securityEventRecorder, limiter *apiRateLimiter, config apiGuardConfig, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions || !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}

		sourceIP := requestSourceIP(r)
		recordAPIRequest(store, r.URL.Path)
		limit := 240
		if strings.HasPrefix(r.URL.Path, "/api/auth/") {
			limit = 40
		}
		if !limiter.allow(sourceIP+"|"+r.URL.Path, limit, time.Minute, time.Now()) {
			recordAPIGuardEvent(store, "api.rate_limit", r.URL.Path, "rate-limited", "medium", sourceIP)
			writeError(w, http.StatusTooManyRequests, errors.New("api rate limit exceeded"))
			return
		}

		if threat, ok := detectRequestThreat(r.URL.EscapedPath() + "?" + r.URL.RawQuery); ok {
			recordAPIGuardEvent(store, "api.request.blocked", r.URL.Path, threat, "high", sourceIP)
			writeError(w, http.StatusForbidden, errors.New("request blocked by api guard"))
			return
		}

		if r.Body != nil && r.Body != http.NoBody {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
			if shouldInspectBody(r) {
				body, err := io.ReadAll(io.LimitReader(r.Body, apiGuardSampleBytes))
				if err != nil {
					writeError(w, http.StatusRequestEntityTooLarge, errors.New("request body too large"))
					return
				}
				if threat, ok := detectRequestThreat(string(body)); ok {
					recordAPIGuardEvent(store, "api.request.blocked", r.URL.Path, threat, "high", sourceIP)
					writeError(w, http.StatusForbidden, errors.New("request blocked by api guard"))
					return
				}
				r.Body = readCloser{Reader: io.MultiReader(bytes.NewReader(body), r.Body), Closer: r.Body}
			}
		}

		if config.WAF.enabled() && !apiWAFPathSkipped(r.URL.Path, config.WAF.SkipPaths) {
			body, err := readWAFBodySample(r, config.WAF.MaxBodyBytes)
			if err != nil {
				writeError(w, http.StatusRequestEntityTooLarge, errors.New("request body too large"))
				return
			}
			recordAPIWAFInspection(store)
			result, err := config.WAF.inspect(r.Context(), wafInspectPayload(r, sourceIP, body))
			if err != nil {
				recordAPIGuardEvent(store, "api.waf.error", r.URL.Path, wafErrorResult(err, config.WAF.FailOpen), "medium", sourceIP)
				if !config.WAF.FailOpen {
					writeError(w, http.StatusServiceUnavailable, errors.New("api waf sidecar unavailable"))
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			if result.Blocked {
				action := "api.waf.matched"
				if config.WAF.Mode == apiWAFModeBlock {
					action = "api.waf.blocked"
				}
				recordAPIGuardEvent(store, action, r.URL.Path, wafResult(result), "high", sourceIP)
				if config.WAF.Mode == apiWAFModeBlock {
					status := result.StatusCode
					if status < 400 || status > 599 {
						status = http.StatusForbidden
					}
					writeError(w, status, errors.New("request blocked by api waf"))
					return
				}
			}
		}

		next.ServeHTTP(w, r)
	})
}

func withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("%s %s %s", r.Method, r.URL.Path, time.Since(start).Round(time.Millisecond))
	})
}

func originAllowed(origin, host string) bool {
	allowed := strings.Split(os.Getenv("DBNGINX_WEB_CORS_ORIGINS"), ",")
	for _, item := range allowed {
		if strings.TrimSpace(item) == origin {
			return true
		}
	}

	parsed, err := url.Parse(origin)
	if err != nil || parsed.Host == "" {
		return false
	}
	originHost, _, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		originHost = parsed.Host
	}
	requestHost, _, err := net.SplitHostPort(host)
	if err != nil {
		requestHost = host
	}
	if strings.EqualFold(originHost, requestHost) {
		return true
	}
	return isLoopbackHost(originHost) && isLoopbackHost(requestHost)
}

func isLoopbackHost(host string) bool {
	host = strings.Trim(host, "[]")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func shouldInspectBody(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	path := r.URL.Path
	return strings.HasPrefix(path, "/api/auth/") ||
		strings.HasPrefix(path, "/api/users/") ||
		strings.HasPrefix(path, "/api/audit/retention") ||
		strings.HasPrefix(path, "/api/audit/backup") ||
		strings.HasPrefix(path, "/api/metrics/prometheus/query")
}

func readWAFBodySample(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody || limit == 0 || !wafBodyMethod(r.Method) || !wafBodyContentType(r.Header.Get("Content-Type")) {
		return nil, nil
	}
	if limit < 0 {
		limit = defaultAPIWAFMaxBodyBytes
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit))
	if err != nil {
		return nil, err
	}
	r.Body = readCloser{Reader: io.MultiReader(bytes.NewReader(body), r.Body), Closer: r.Body}
	return body, nil
}

func wafBodyMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		return true
	default:
		return false
	}
}

func wafBodyContentType(contentType string) bool {
	contentType = strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	switch contentType {
	case "", "application/json", "application/x-www-form-urlencoded", "multipart/form-data", "text/plain":
		return true
	default:
		return strings.HasSuffix(contentType, "+json")
	}
}

func apiWAFPathSkipped(path string, skipPaths []string) bool {
	for _, skip := range skipPaths {
		skip = strings.TrimSpace(skip)
		if skip == "" {
			continue
		}
		if path == skip || strings.HasSuffix(skip, "/*") && strings.HasPrefix(path, strings.TrimSuffix(skip, "*")) {
			return true
		}
		if strings.HasSuffix(skip, "/") && strings.HasPrefix(path, skip) {
			return true
		}
	}
	return false
}

func detectRequestThreat(value string) (string, bool) {
	for _, threat := range requestThreatPatterns {
		if threat.pattern.MatchString(value) {
			return threat.name, true
		}
	}
	return "", false
}

func requestSourceIP(r *http.Request) string {
	if forwarded := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); forwarded != "" {
		if before, _, ok := strings.Cut(forwarded, ","); ok {
			return strings.TrimSpace(before)
		}
		return forwarded
	}
	if realIP := strings.TrimSpace(r.Header.Get("X-Real-IP")); realIP != "" {
		return realIP
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func recordAPIGuardEvent(store securityEventRecorder, action, target, result, severity, sourceIP string) {
	if store == nil {
		return
	}
	store.RecordSecurityEvent("api-guard", action, target, result, severity, sourceIP)
}

func recordAPIRequest(store securityEventRecorder, path string) {
	if store == nil {
		return
	}
	store.RecordAPIRequest(path)
}

func recordAPIWAFInspection(store securityEventRecorder) {
	if store == nil {
		return
	}
	store.RecordAPIWAFInspection()
}

// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"io"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
)

var publicPercentEncoding = regexp.MustCompile(`%[0-9A-F]{2}`)
var publicURLPassword = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://[^\s/:@]+:)[^\s/]*@`)
var publicDSNPassword = regexp.MustCompile(`([^\s/:@]+:)[^\s]*@(tcp|unix)\(`)
var publicCLIPassword = regexp.MustCompile(`(?i)(--[a-z0-9-]*password\s+)("[^"]*"|'[^']*'|[^\s]+)`)
var publicPasswordAssignment = regexp.MustCompile(`(?i)(password\s*=\s*)("[^"]*"|'[^']*'|[^\s;&\]]+)`)

// RedactPublicText covers raw credentials and URL/DSN representations. It is
// shared by error, log, export and API paths; callers add known task secrets.
func RedactPublicText(value string, secrets ...string) string {
	if value == "" {
		return value
	}
	variants := map[string]bool{}
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		for _, candidate := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret)} {
			variants[candidate] = true
			// Some drivers emit lowercase percent encodings.
			variants[publicPercentEncoding.ReplaceAllStringFunc(candidate, strings.ToLower)] = true
			variants[url.QueryEscape(candidate)] = true
		}
	}
	ordered := make([]string, 0, len(variants))
	for variant := range variants {
		ordered = append(ordered, variant)
	}
	sort.Slice(ordered, func(i, j int) bool { return len(ordered[i]) > len(ordered[j]) })
	for _, variant := range ordered {
		value = strings.ReplaceAll(value, variant, "[redacted]")
	}
	value = publicURLPassword.ReplaceAllString(value, "${1}[redacted]@")
	value = publicDSNPassword.ReplaceAllString(value, "${1}[redacted]@${2}(")
	value = publicCLIPassword.ReplaceAllString(value, "${1}[redacted]")
	return publicPasswordAssignment.ReplaceAllString(value, "${1}[redacted]")
}

func taskSecrets(s *store, id string) []string {
	var out []string
	names := []string{"source.pwd", "target.pwd"}
	for _, name := range names {
		if data, err := os.ReadFile(s.path(id, name)); err == nil {
			out = append(out, string(data))
		}
	}
	return out
}

// Sanitize before writing native output to disk, including credentials split
// between stdout writes. A failed or legacy executable cannot create a raw
// credential-bearing log for a later download.
type redactingLog struct {
	mu      sync.Mutex
	file    *os.File
	mirror  io.Writer
	secrets []string
	pending string
	closed  bool
}

func (w *redactingLog) writeClean(text string) error {
	data := RedactPublicText(text, w.secrets...)
	if _, err := io.WriteString(w.file, data); err != nil {
		return err
	}
	if w.mirror != nil {
		_, err := io.WriteString(w.mirror, data)
		return err
	}
	return nil
}

func (w *redactingLog) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, os.ErrClosed
	}
	w.pending += string(p)
	if at := strings.LastIndexByte(w.pending, '\n'); at >= 0 {
		if err := w.writeClean(w.pending[:at+1]); err != nil {
			return 0, err
		}
		w.pending = w.pending[at+1:]
	}
	// Native progress records are bounded; a pathological no-newline output
	// is omitted instead of retaining arbitrary megabytes or leaking fragments.
	if len(w.pending) > 1<<20 {
		w.pending = "[oversized log record omitted]"
	}
	return len(p), nil
}
func (w *redactingLog) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.writeClean(w.pending)
	closeErr := w.file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func (c *Controller) PublicSecrets(id string) []string { return taskSecrets(c.store, id) }

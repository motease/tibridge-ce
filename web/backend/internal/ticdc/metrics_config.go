// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type MetricsConfig struct {
	URL    string `json:"url"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type MetricsConfigChange struct {
	Status      string `json:"status"`
	Change      string `json:"change"`
	URL         string `json:"url"`
	PreviousURL string `json:"previous_url"`
	Recovered   bool   `json:"recovered"`
	Error       string `json:"error,omitempty"`
}

func validatePrometheusURL(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("Prometheus URL 必须是无路径、查询和凭据的 http(s) 地址")
	}
	if port := u.Port(); port != "" {
		if _, err := net.LookupPort("tcp", port); err != nil {
			return "", errors.New("Prometheus 端口无效")
		}
	}
	if ip := net.ParseIP(u.Hostname()); ip != nil {
		if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
			return "", errors.New("Prometheus 地址不能是链路本地、多播或未指定地址")
		}
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func prometheusTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addresses, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		for _, resolved := range addresses {
			ip := resolved.IP
			if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
				continue
			}
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		return nil, errors.New("Prometheus 地址解析为受限网络地址")
	}
	return transport
}

func (c *Controller) metricsURL() string {
	c.metricsMu.RLock()
	defer c.metricsMu.RUnlock()
	return c.prometheus
}

func (c *Controller) ConfigureMetricsURL(raw string) error {
	result := c.ApplyMetricsURL(context.Background(), raw)
	if result.Change != "applied" {
		return errors.New(result.Error)
	}
	return nil
}

func (c *Controller) ApplyMetricsURL(ctx context.Context, raw string) MetricsConfigChange {
	c.metricsConfigMu.Lock()
	defer c.metricsConfigMu.Unlock()
	previous := c.metricsURL()
	recovered := func(err error) MetricsConfigChange {
		status := "healthy"
		if previous == "" {
			status = "disabled"
		}
		return MetricsConfigChange{Status: status, Change: "recovered", URL: previous, PreviousURL: previous, Recovered: true, Error: err.Error()}
	}
	value, err := validatePrometheusURL(raw)
	if err != nil {
		return recovered(err)
	}
	if value != "" {
		checkCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		err = c.checkPrometheusReady(checkCtx, value)
		cancel()
		if err != nil {
			return recovered(fmt.Errorf("候选 Prometheus 未就绪: %w", err))
		}
	}
	path := filepath.Join(c.store.dir, "metrics.json")
	data, err := json.Marshal(map[string]string{"url": value})
	if err != nil {
		return recovered(err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return recovered(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return recovered(err)
	}
	c.metricsMu.Lock()
	c.prometheus = value
	c.metricsMu.Unlock()
	status := "healthy"
	if value == "" {
		status = "disabled"
	}
	return MetricsConfigChange{Status: status, Change: "applied", URL: value, PreviousURL: previous}
}

func (c *Controller) checkPrometheusReady(ctx context.Context, raw string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw+"/-/ready", nil)
	if err != nil {
		return err
	}
	response, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", response.StatusCode)
	}
	return nil
}

func (c *Controller) MetricsSettings(ctx context.Context) MetricsConfig {
	raw := c.metricsURL()
	if raw == "" {
		return MetricsConfig{Status: "disabled"}
	}
	result := MetricsConfig{URL: raw, Status: "unavailable"}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw+"/-/ready", nil)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	response, err := c.client.Do(req)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		result.Error = fmt.Sprintf("HTTP %d", response.StatusCode)
		return result
	}
	result.Status = "healthy"
	return result
}

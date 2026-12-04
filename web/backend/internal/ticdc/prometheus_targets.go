// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

type PrometheusTarget struct {
	Job                       string  `json:"job"`
	Instance                  string  `json:"instance"`
	Health                    string  `json:"health"`
	LastError                 string  `json:"last_error,omitempty"`
	LastScrape                string  `json:"last_scrape,omitempty"`
	LastScrapeDurationSeconds float64 `json:"last_scrape_duration_seconds,omitempty"`
}

type PrometheusTargets struct {
	Status  string             `json:"status"`
	Up      int                `json:"up"`
	Down    int                `json:"down"`
	Targets []PrometheusTarget `json:"targets"`
	Error   string             `json:"error,omitempty"`
}

type HostMetric struct {
	Job      string `json:"job"`
	Instance string `json:"instance"`
	Health   string `json:"health"`
	CPU      string `json:"cpu"`
	Memory   string `json:"memory"`
	IO       string `json:"io"`
	Error    string `json:"error,omitempty"`
	Warning  string `json:"warning,omitempty"`
	Method   string `json:"method"`
}

type HostMetrics struct {
	Status string       `json:"status"`
	Hosts  []HostMetric `json:"hosts"`
	Error  string       `json:"error,omitempty"`
}

func (c *Controller) MetricsTargets(ctx context.Context) PrometheusTargets {
	out := PrometheusTargets{Status: "disabled", Targets: []PrometheusTarget{}}
	base := c.metricsURL()
	if base == "" {
		return out
	}
	out.Status = "unavailable"
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/targets?state=active", nil)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	response, err := c.client.Do(req)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		out.Error = fmt.Sprintf("Prometheus HTTP %d", response.StatusCode)
		return out
	}
	var body struct {
		Status string `json:"status"`
		Data   struct {
			ActiveTargets []struct {
				Labels                    map[string]string `json:"labels"`
				Health                    string            `json:"health"`
				LastError                 string            `json:"lastError"`
				LastScrape                string            `json:"lastScrape"`
				LastScrapeDurationSeconds float64           `json:"lastScrapeDuration"`
			} `json:"activeTargets"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&body); err != nil || body.Status != "success" {
		out.Error = "Prometheus 抓取目标响应无效"
		return out
	}
	if len(body.Data.ActiveTargets) == 0 {
		out.Status = "empty"
		return out
	}
	out.Status = "healthy"
	for i, target := range body.Data.ActiveTargets {
		if i == 100 {
			break
		}
		item := PrometheusTarget{
			Job: target.Labels["job"], Instance: target.Labels["instance"],
			Health: target.Health, LastError: target.LastError,
			LastScrape: target.LastScrape, LastScrapeDurationSeconds: target.LastScrapeDurationSeconds,
		}
		if len(item.LastError) > 500 {
			item.LastError = item.LastError[:500]
		}
		if item.Health == "up" {
			out.Up++
		} else {
			out.Down++
			out.Status = "degraded"
		}
		out.Targets = append(out.Targets, item)
	}
	sort.Slice(out.Targets, func(i, j int) bool {
		if out.Targets[i].Job == out.Targets[j].Job {
			return out.Targets[i].Instance < out.Targets[j].Instance
		}
		return out.Targets[i].Job < out.Targets[j].Job
	})
	return out
}

// MetricsHosts combines Oracle metrics read directly from dynamic performance
// views with node_exporter hosts discovered by Prometheus. It never accepts an
// instance from the request, so callers cannot query arbitrary targets through
// the backend.
func (c *Controller) MetricsHosts(ctx context.Context) HostMetrics {
	targets := c.MetricsTargets(ctx)
	out := HostMetrics{Status: targets.Status, Hosts: []HostMetric{}, Error: targets.Error}
	for _, target := range targets.Targets {
		if !isNodeExporterTarget(target) {
			continue
		}
		item := HostMetric{
			Job: target.Job, Instance: target.Instance, Health: target.Health,
			CPU: "—", Memory: "—", IO: "—", Error: target.LastError, Method: "prometheus",
		}
		if target.Health == "up" {
			values := c.hostMetrics(ctx, Endpoint{Instance: target.Instance})
			item.CPU, item.Memory, item.IO = values["cpu"], values["memory"], values["io"]
		}
		out.Hosts = append(out.Hosts, item)
	}
	seenOracle := map[string]bool{}
	if c.oracleMetrics.Address != "" {
		out.Hosts = append(out.Hosts, oracleSQLHostMetric(ctx, c.oracleMetrics))
		seenOracle[c.oracleMetrics.Address] = true
	}
	var tasks []Task
	if c.store != nil {
		tasks = c.store.list()
	}
	for _, task := range tasks {
		if task.Engine != "oracle" || seenOracle[task.Source.Address] {
			continue
		}
		password, err := os.ReadFile(c.store.path(task.ID, "source.pwd"))
		if err != nil {
			continue
		}
		source := task.Source
		source.Password = string(password)
		out.Hosts = append(out.Hosts, oracleSQLHostMetric(ctx, source))
		seenOracle[source.Address] = true
	}
	if len(out.Hosts) == 0 {
		if targets.Status == "healthy" {
			out.Status = "empty"
		}
		return out
	}
	out.Status = "healthy"
	for _, host := range out.Hosts {
		if host.Health != "up" {
			out.Status = "degraded"
			break
		}
	}
	return out
}

func isNodeExporterTarget(target PrometheusTarget) bool {
	job := strings.ToLower(target.Job)
	return strings.HasSuffix(target.Instance, ":9100") || strings.Contains(job, "node") || strings.Contains(job, "host")
}

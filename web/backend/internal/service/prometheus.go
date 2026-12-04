// Copyright 2026 TenSafe, Inc.

package service

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"dbnginx-web/backend/internal/model"
)

type PrometheusConfig struct {
	URL     string
	JobName string
	Timeout time.Duration
}

type prometheusReader struct {
	baseURL string
	client  *http.Client
}

type prometheusQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

func PrometheusFromEnv(urlFlag, jobNameFlag string) PrometheusConfig {
	cfg := PrometheusConfig{
		URL:     strings.TrimSpace(urlFlag),
		JobName: strings.TrimSpace(jobNameFlag),
		Timeout: 2 * time.Second,
	}
	if cfg.URL == "" {
		cfg.URL = strings.TrimSpace(os.Getenv("DBNGINX_WEB_PROMETHEUS_URL"))
	}
	if cfg.JobName == "" {
		cfg.JobName = strings.TrimSpace(os.Getenv("DBNGINX_WEB_PROMETHEUS_JOB"))
	}
	return cfg
}

func newPrometheusReader(cfg PrometheusConfig) (*prometheusReader, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if baseURL == "" {
		return nil, nil
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, errors.New("invalid prometheus url")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &prometheusReader{
		baseURL: baseURL,
		client:  &http.Client{Timeout: timeout},
	}, nil
}

func (r *prometheusReader) read(ctx context.Context, overview model.PrometheusOverview) model.PrometheusOverview {
	overview.Source = r.baseURL
	overview.ScrapeEndpoint = r.baseURL + "/api/v1/query"
	overview.LastScrape = "failed"
	overview.Status = "read-error"

	success := 0
	for i := range overview.Metrics {
		value, err := r.query(ctx, overview.Metrics[i].Query)
		if err != nil {
			continue
		}
		success++
		overview.Metrics[i].Value = formatPrometheusValue(value)
		if len(overview.Metrics[i].Series) > 0 {
			overview.Metrics[i].Series[len(overview.Metrics[i].Series)-1].Value = int(math.Round(value))
		}
	}

	switch {
	case success == len(overview.Metrics):
		overview.Status = "scraping"
		overview.LastScrape = "just now"
	case success > 0:
		overview.Status = "partial"
		overview.LastScrape = "partial"
	}
	return overview
}

func (r *prometheusReader) query(ctx context.Context, expression string) (float64, error) {
	samples, err := r.querySamples(ctx, expression)
	if err != nil {
		return 0, err
	}
	if len(samples) == 0 {
		return 0, errors.New("prometheus query returned no data")
	}
	return strconv.ParseFloat(samples[0].Value, 64)
}

func (r *prometheusReader) querySamples(ctx context.Context, expression string) ([]model.PrometheusQuerySample, error) {
	endpoint := r.baseURL + "/api/v1/query"
	requestURL, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	values := requestURL.Query()
	values.Set("query", expression)
	requestURL.RawQuery = values.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, errors.New("prometheus query failed")
	}

	var payload prometheusQueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" {
		return nil, errors.New("prometheus query failed")
	}

	samples := make([]model.PrometheusQuerySample, 0, len(payload.Data.Result))
	for _, result := range payload.Data.Result {
		timestamp, rawValue, ok := prometheusValue(result.Value)
		if !ok {
			continue
		}
		samples = append(samples, model.PrometheusQuerySample{
			Metric:    result.Metric,
			Value:     rawValue,
			Timestamp: timestamp,
		})
	}
	return samples, nil
}

func prometheusValue(value []any) (string, string, bool) {
	if len(value) < 2 {
		return "", "", false
	}
	timestamp := ""
	switch item := value[0].(type) {
	case float64:
		timestamp = strconv.FormatFloat(item, 'f', 3, 64)
	case string:
		timestamp = item
	default:
		timestamp = ""
	}
	rawValue, ok := value[1].(string)
	return timestamp, rawValue, ok
}

func formatPrometheusValue(value float64) string {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "0"
	}
	rounded := math.Round(value)
	if math.Abs(value-rounded) < 0.01 {
		return formatInteger(int64(rounded))
	}
	return strconv.FormatFloat(value, 'f', 2, 64)
}

func formatInteger(value int64) string {
	text := strconv.FormatInt(value, 10)
	if len(text) <= 3 {
		return text
	}
	var builder strings.Builder
	prefix := len(text) % 3
	if prefix == 0 {
		prefix = 3
	}
	builder.WriteString(text[:prefix])
	for i := prefix; i < len(text); i += 3 {
		builder.WriteByte(',')
		builder.WriteString(text[i : i+3])
	}
	return builder.String()
}

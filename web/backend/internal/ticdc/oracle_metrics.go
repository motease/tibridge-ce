// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"
)

func loadOracleMetricsEndpointFromEnv() (Endpoint, error) {
	address := strings.TrimSpace(os.Getenv("DBNGINX_WEB_ORACLE_METRICS_ADDRESS"))
	if address == "" {
		return Endpoint{}, nil
	}
	password := os.Getenv("DBNGINX_WEB_ORACLE_METRICS_PASSWORD")
	if path := strings.TrimSpace(os.Getenv("DBNGINX_WEB_ORACLE_METRICS_PASSWORD_FILE")); path != "" {
		info, err := os.Stat(path)
		if err != nil {
			return Endpoint{}, fmt.Errorf("检查 Oracle 指标密码文件失败: %w", err)
		}
		if info.Mode().Perm()&0077 != 0 {
			return Endpoint{}, errors.New("Oracle 指标密码文件权限过宽，必须仅允许文件所有者读写（0600）")
		}
		secret, err := os.ReadFile(path)
		if err != nil {
			return Endpoint{}, fmt.Errorf("读取 Oracle 指标密码文件失败: %w", err)
		}
		password = strings.TrimSpace(string(secret))
	}
	endpoint := Endpoint{
		Address:  address,
		Service:  strings.TrimSpace(os.Getenv("DBNGINX_WEB_ORACLE_METRICS_SERVICE")),
		User:     strings.TrimSpace(os.Getenv("DBNGINX_WEB_ORACLE_METRICS_USER")),
		Password: password,
	}
	if err := validateEndpoint(endpoint, "oracle", true); err != nil {
		return Endpoint{}, fmt.Errorf("Oracle 指标连接配置无效: %w", err)
	}
	return endpoint, nil
}

func oracleSQLHostMetric(ctx context.Context, source Endpoint) HostMetric {
	item := HostMetric{
		Job: "oracle-db", Instance: source.Address, Health: "down", Method: "oracle_sql",
		CPU: "—", Memory: "—", IO: "—",
	}
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, err := openDB(queryCtx, "oracle", source)
	if err != nil {
		item.Error = redactDBError(err, source.Password).Error()
		return item
	}
	defer db.Close()
	rows, err := db.QueryContext(queryCtx, `SELECT METRIC_NAME, VALUE
FROM V$SYSMETRIC
WHERE GROUP_ID = 2 AND METRIC_NAME IN (
  'Host CPU Utilization (%)',
  'Physical Read Total Bytes Per Sec',
  'Physical Write Total Bytes Per Sec'
)`)
	metrics := map[string]sql.NullFloat64{}
	var warnings []string
	if err != nil {
		warnings = append(warnings, redactDBError(fmt.Errorf("读取 V$SYSMETRIC 失败: %w", err), source.Password).Error())
	} else {
		for rows.Next() {
			var name string
			var value sql.NullFloat64
			if err := rows.Scan(&name, &value); err != nil {
				warnings = append(warnings, redactDBError(err, source.Password).Error())
				break
			}
			metrics[name] = value
		}
		if err := rows.Err(); err != nil {
			warnings = append(warnings, redactDBError(err, source.Password).Error())
		}
		if err := rows.Close(); err != nil {
			warnings = append(warnings, redactDBError(err, source.Password).Error())
		}
	}
	var totalMemory, freeMemory sql.NullFloat64
	if err := db.QueryRowContext(queryCtx, `SELECT
  MAX(CASE WHEN STAT_NAME='PHYSICAL_MEMORY_BYTES' THEN VALUE END),
  MAX(CASE WHEN STAT_NAME='FREE_MEMORY_BYTES' THEN VALUE END)
FROM V$OSSTAT
WHERE STAT_NAME IN ('PHYSICAL_MEMORY_BYTES','FREE_MEMORY_BYTES')`).Scan(&totalMemory, &freeMemory); err != nil {
		warnings = append(warnings, redactDBError(fmt.Errorf("读取 V$OSSTAT 失败: %w", err), source.Password).Error())
	}
	return formatOracleHostMetric(item, metrics, totalMemory, freeMemory, warnings)
}

// Missing optional OS statistics on older Oracle versions must not discard
// available CPU and I/O readings. In particular, NULL free memory is not zero.
func formatOracleHostMetric(item HostMetric, metrics map[string]sql.NullFloat64, totalMemory, freeMemory sql.NullFloat64, warnings []string) HostMetric {
	valid := func(value sql.NullFloat64) bool {
		return value.Valid && !math.IsNaN(value.Float64) && !math.IsInf(value.Float64, 0)
	}
	cpu := metrics["Host CPU Utilization (%)"]
	readBytes := metrics["Physical Read Total Bytes Per Sec"]
	writeBytes := metrics["Physical Write Total Bytes Per Sec"]
	if valid(cpu) && cpu.Float64 >= 0 && cpu.Float64 <= 100 {
		item.CPU = fmt.Sprintf("%.1f%%", cpu.Float64)
	} else {
		warnings = append(warnings, "主机 CPU 指标不可用")
	}
	if valid(totalMemory) && valid(freeMemory) && totalMemory.Float64 > 0 && freeMemory.Float64 >= 0 && freeMemory.Float64 <= totalMemory.Float64 {
		item.Memory = fmt.Sprintf("%.1f%%", 100*(totalMemory.Float64-freeMemory.Float64)/totalMemory.Float64)
	} else {
		warnings = append(warnings, "主机内存指标不可用：V$OSSTAT 未提供有效的总内存和空闲内存值")
	}
	if valid(readBytes) && valid(writeBytes) && readBytes.Float64 >= 0 && writeBytes.Float64 >= 0 && !math.IsInf(readBytes.Float64+writeBytes.Float64, 0) {
		item.IO = fmt.Sprintf("%.1f MiB/s", (readBytes.Float64+writeBytes.Float64)/1048576)
	} else {
		warnings = append(warnings, "数据库 I/O 指标不可用")
	}
	if item.CPU == "—" && item.Memory == "—" && item.IO == "—" {
		item.Error = strings.Join(warnings, "；")
	} else {
		item.Health = "up"
		item.Warning = strings.Join(warnings, "；")
	}
	return item
}

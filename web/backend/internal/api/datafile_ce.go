//go:build tibridge_ce

// Copyright 2026 TenSafe, Inc.

package api

import (
	"errors"
	"net/http"
)

var errDatafileUnavailable = errors.New("当前 TiBridge CE 构建未启用 Oracle 物理数据文件功能")

func (*Server) handleTiCDCDatafile(w http.ResponseWriter, _ *http.Request, _ string) {
	writeError(w, http.StatusNotImplemented, errDatafileUnavailable)
}

func (*Server) configureTaskDatafile(w http.ResponseWriter, _ *http.Request, _ string) {
	writeError(w, http.StatusNotImplemented, errDatafileUnavailable)
}

func (*Server) readTaskDatafile(w http.ResponseWriter, _, _ string) {
	writeError(w, http.StatusNotImplemented, errDatafileUnavailable)
}

// Copyright 2026 TenSafe, Inc.

package api

import (
	"net/http"
	"runtime/debug"
)

// BuildVersion can be injected by release builds using -ldflags -X.
var BuildVersion = "development"
var BuildTime = "unknown"

func (s *Server) ticdcRuntimeInfo(w http.ResponseWriter, r *http.Request) {
	info := s.ticdc.RuntimeInfo(r.Context())
	out := map[string]any{"web_version": BuildVersion, "ticdc_version": info.TiCDCVersion, "ticdc_revision": info.TiCDCRevision, "ticdc_error": info.TiCDCError, "timezone": info.Timezone, "utc_offset": info.UTCOffset, "server_time": info.ServerTime}

	out["source_version"], out["source_revision"], out["source_error"] = info.SourceVersion, info.SourceRevision, info.SourceError
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range build.Settings {
			switch setting.Key {
			case "vcs.revision":
				out["web_revision"] = setting.Value
			case "vcs.modified":
				out["web_modified"] = setting.Value == "true"
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

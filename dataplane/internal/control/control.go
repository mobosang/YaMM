package control

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"os"

	"sbtg2cloud/dataplane/internal/cd2compat"
	"sbtg2cloud/dataplane/internal/router"
	"sbtg2cloud/dataplane/internal/strmio"
	"sbtg2cloud/dataplane/internal/traffic"
)

// Server exposes loopback-only control endpoints for the Python control plane.
type Server struct {
	CD2        *cd2compat.Service
	Router     *router.Service
	Traffic    *traffic.Sampler
	Downloader *strmio.Downloader
	Watchers   *strmio.WatcherManager
}

// Handler returns the control plane HTTP mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	token := os.Getenv("SBTG_STRM_IO_TOKEN")
	filesEnabled := strmio.SupportsFileBatches && token != "" && s.Downloader != nil
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "strm_files": filesEnabled})
	})
	mux.HandleFunc("POST /control/startup/index", func(w http.ResponseWriter, r *http.Request) {
		if token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(r.Header.Get("X-STRM-Token"))) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var input struct {
			Head []byte `json:"head"`
			Size int64  `json:"size"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 360<<10)).Decode(&input); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, map[string]int64{"offset": router.StartupIndex(input.Head, input.Size)})
	})
	mux.HandleFunc("POST /control/strm/files", func(w http.ResponseWriter, r *http.Request) {
		if !filesEnabled || subtle.ConstantTimeCompare([]byte(token), []byte(r.Header.Get("X-STRM-Token"))) != 1 {
			writeJSON(w, http.StatusForbidden, map[string]string{"detail": "STRM 文件操作未授权"})
			return
		}
		var batch strmio.FileBatch
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<20)).Decode(&batch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "STRM 文件参数无效"})
			return
		}
		result, err := s.Downloader.Files(r.Context(), batch)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, result)
	})
	mux.HandleFunc("GET /control/status", func(w http.ResponseWriter, r *http.Request) {
		resp := map[string]any{
			"engine":      "go",
			"cd2_compat":  s.CD2.Status(),
			"play_router": s.Router.Status(),
		}
		if s.Traffic != nil {
			resp["traffic"] = s.Traffic.Status()
		}
		writeJSON(w, http.StatusOK, resp)
	})
	mux.HandleFunc("POST /control/cd2-compat", func(w http.ResponseWriter, r *http.Request) {
		var cfg cd2compat.Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "配置格式无效"})
			return
		}
		if err := s.CD2.UpdateConfig(cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.CD2.Status())
	})
	mux.HandleFunc("POST /control/play-router", func(w http.ResponseWriter, r *http.Request) {
		var cfg router.Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "配置格式无效"})
			return
		}
		if err := s.Router.UpdateConfig(cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.Router.Status())
	})
	mux.HandleFunc("GET /control/play-router/trace", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, map[string]any{"events": s.Router.Trace()})
	})
	mux.HandleFunc("POST /control/play-router/clear-cache", func(w http.ResponseWriter, r *http.Request) {
		cleared := s.Router.ClearCache()
		writeJSON(w, http.StatusOK, map[string]int{"cleared": cleared})
	})
	mux.HandleFunc("POST /control/traffic", func(w http.ResponseWriter, r *http.Request) {
		if s.Traffic == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "流量采样模块未启用"})
			return
		}
		var cfg traffic.Config
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "流量配置格式无效"})
			return
		}
		if err := s.Traffic.UpdateConfig(cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.Traffic.Status())
	})
	mux.HandleFunc("POST /control/strm/download-to-file", func(w http.ResponseWriter, r *http.Request) {
		if token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(r.Header.Get("X-STRM-Token"))) != 1 {
			writeJSON(w, http.StatusForbidden, map[string]string{"detail": "流式下载未授权"})
			return
		}
		if s.Downloader == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "流式下载模块未启用"})
			return
		}
		var req strmio.DownloadRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "下载参数格式无效"})
			return
		}
		res, err := s.Downloader.DownloadToFile(r.Context(), req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /control/strm/watchers", func(w http.ResponseWriter, r *http.Request) {
		if s.Watchers == nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "推送监听模块未启用"})
			return
		}
		var payload struct {
			Watchers []strmio.WatcherSpec `json:"watchers"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "监听配置格式无效"})
			return
		}
		s.Watchers.SyncWatchers(payload.Watchers)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("GET /control/strm/events", func(w http.ResponseWriter, r *http.Request) {
		if s.Watchers == nil {
			writeJSON(w, http.StatusOK, map[string]any{"events": map[string]any{}, "connections": map[string]any{}})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": map[string]any{}, "connections": s.Watchers.Connections()})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

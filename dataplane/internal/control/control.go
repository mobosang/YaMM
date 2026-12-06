package control

import (
	"encoding/json"
	"net/http"

	"sbtg2cloud/dataplane/internal/cd2compat"
	"sbtg2cloud/dataplane/internal/router"
)

// Server exposes loopback-only control endpoints for the Python control plane.
type Server struct {
	CD2    *cd2compat.Service
	Router *router.Service
}

// Handler returns the control plane HTTP mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("GET /control/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"engine":      "go",
			"cd2_compat":  s.CD2.Status(),
			"play_router": s.Router.Status(),
		})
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
	mux.HandleFunc("POST /control/play-router/clear-cache", func(w http.ResponseWriter, r *http.Request) {
		cleared := s.Router.ClearCache()
		writeJSON(w, http.StatusOK, map[string]int{"cleared": cleared})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

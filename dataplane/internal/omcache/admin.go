package omcache

import (
	"embed"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

//go:embed web/index.html web/admin.css web/admin.js web/favicon.svg
var console embed.FS

// Only the login shell and public static assets are served without a credential.
func serveConsole(w http.ResponseWriter, r *http.Request) bool {
	var file, mime string
	switch r.URL.Path {
	case "/":
		file, mime = "index.html", "text/html"
	case "/admin.js":
		file, mime = "admin.js", "text/javascript"
	case "/admin.css":
		file, mime = "admin.css", "text/css"
	case "/favicon.svg":
		file, mime = "favicon.svg", "image/svg+xml"
	default:
		return false
	}
	w.Header().Set("Content-Type", mime+"; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
	w.Header().Set("Referrer-Policy", "no-referrer")
	body, _ := console.ReadFile("web/" + file)
	_, _ = w.Write(body)
	return true
}

func (s *Store) adminMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/om-cache/clients", s.listClients)
	mux.HandleFunc("POST /api/om-cache/clients", s.saveClient)
	mux.HandleFunc("PATCH /api/om-cache/clients/{id}", s.saveClient)
	mux.HandleFunc("POST /api/om-cache/clients/{id}/reset", s.saveClient)
	mux.HandleFunc("DELETE /api/om-cache/clients/{id}", s.revokeClient)
	mux.HandleFunc("GET /api/om-cache/admin/status", s.adminStatus)
	mux.HandleFunc("GET /api/om-cache/admin/logs", s.adminLogs)
	mux.HandleFunc("PUT /api/om-cache/admin/settings", s.updateSettings)
	mux.HandleFunc("GET /api/om-cache/admin/entries", s.entries)
	mux.HandleFunc("GET /api/om-cache/admin/entries/{sha1}", s.entry)
	return mux
}

func (s *Store) adminStatus(w http.ResponseWriter, r *http.Request) {
	var entries, clients, queries int64
	now := s.now()
	err := s.db.QueryRowContext(r.Context(), `SELECT (SELECT count(*) FROM om_entries),count(*),
         COALESCE(sum(CASE WHEN day=? THEN used ELSE 0 END),0) FROM om_client_limits`, dayStart(now)).Scan(&entries, &clients, &queries)
	if err != nil {
		failure(w, err)
		return
	}
	m := s.meter
	m.mu.Lock()
	m.starts.prune(now)
	active := 0
	for _, a := range m.users {
		if now.Sub(a.last) < time.Minute {
			active++
		}
	}
	result := map[string]any{"entries": entries, "clients": clients, "queries_today": queries,
		"active": active, "qps": len(m.starts), "totals": m.totals, "settings": m.settings, "reset_at": dayStart(now) + 86400}
	m.mu.Unlock()
	send(w, 200, result)
}

func (s *Store) adminLogs(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	m := s.meter
	m.mu.Lock()
	recent := m.logs
	if limit > 0 && limit < len(recent) {
		recent = recent[len(recent)-limit:]
	}
	rows := append([]requestLog{}, recent...)
	m.mu.Unlock()
	slices.Reverse(rows)
	send(w, 200, map[string]any{"logs": rows})
}

func (s *Store) updateSettings(w http.ResponseWriter, r *http.Request) {
	cfg := serverSettings{-1, -1}
	if !decodeForm(w, r, &cfg) {
		return
	}
	if cfg.GlobalQPS < 0 || cfg.GlobalQPS > 100000 || cfg.LogCapacity < 0 || cfg.LogCapacity > 2000 {
		failure(w, errInvalid)
		return
	}
	m := s.meter
	m.mu.Lock()
	_, err := s.db.ExecContext(r.Context(), "UPDATE om_settings SET global_qps=?,log_capacity=? WHERE id=1", cfg.GlobalQPS, cfg.LogCapacity)
	if err == nil {
		m.settings = cfg
		if n := len(m.logs) - cfg.LogCapacity; n > 0 {
			m.logs = append([]requestLog{}, m.logs[n:]...)
		}
	}
	m.mu.Unlock()
	if err != nil {
		failure(w, err)
		return
	}
	send(w, 200, cfg)
}

func (s *Store) entries(w http.ResponseWriter, r *http.Request) {
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	if page > 10_000_000 || len(q) > 300 {
		failure(w, errInvalid)
		return
	}
	const size = 25
	where := ` FROM om_entries WHERE ?1='' OR instr(search_name,?1)>0 OR sha1=?1 OR CAST(tmdb_id AS TEXT)=?1`
	var total int
	ctx := r.Context()
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*)"+where, q).Scan(&total); err != nil {
		failure(w, err)
		return
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sha1,media_name,size,tmdb_id,assets,json_extract(identity,'$[0]')`+where+
		" ORDER BY created DESC,sha1 LIMIT ? OFFSET ?", q, size, (page-1)*size)
	if err != nil {
		failure(w, err)
		return
	}
	defer rows.Close()
	result := []map[string]any{}
	for rows.Next() {
		var hash, title, assets, kind string
		var bytes, id int64
		if err := rows.Scan(&hash, &title, &bytes, &id, &assets, &kind); err != nil {
			failure(w, err)
			return
		}
		var files map[string]string
		if err := json.Unmarshal([]byte(assets), &files); err != nil {
			failure(w, err)
			return
		}
		result = append(result, map[string]any{"sha1": hash, "name": title, "size": bytes, "tmdb_id": id, "assets": len(files), "kind": kind})
	}
	if err := rows.Err(); err != nil {
		failure(w, err)
		return
	}
	send(w, 200, map[string]any{"entries": result, "page": page, "total": total, "page_size": size})
}

func (s *Store) entry(w http.ResponseWriter, r *http.Request) {
	fp := Fingerprint{SHA1: r.PathValue("sha1")}
	if !hashPattern.MatchString(fp.SHA1) {
		failure(w, errInvalid)
		return
	}
	if err := s.db.QueryRowContext(r.Context(), "SELECT hash_type,size FROM om_entries WHERE sha1=?", fp.SHA1).Scan(&fp.HashType, &fp.Size); err != nil {
		w.WriteHeader(404)
		return
	}
	resource, err := s.Lookup(r.Context(), fp)
	if err != nil {
		failure(w, err)
		return
	}
	send(w, 200, resource)
}

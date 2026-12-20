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
	var entries, fingerprints, ffCache, clients, queries int64
	now := s.now()
	err := s.db.QueryRowContext(r.Context(), `SELECT
		(SELECT count(*) FROM om_entries),
		(SELECT count(*) FROM om_fingerprints),
		(SELECT count(*) FROM om_ff_cache),
		count(*),
		COALESCE(sum(CASE WHEN day=? THEN used ELSE 0 END),0)
		FROM om_client_limits`, dayStart(now)).Scan(&entries, &fingerprints, &ffCache, &clients, &queries)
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
	result := map[string]any{"entries": entries, "fingerprints": fingerprints, "ff_cache": ffCache,
		"clients": clients, "queries_today": queries,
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
	source := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("source")))
	if source == "" {
		source = "all"
	}
	switch source {
	case "all", "om", "alias", "ff":
	default:
		failure(w, errInvalid)
		return
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	if page > 10_000_000 || len(q) > 300 {
		failure(w, errInvalid)
		return
	}
	const size = 25
	ctx := r.Context()

	var countSQL, listSQL string
	switch source {
	case "om":
		where := ` FROM om_entries e WHERE ?1='' OR instr(e.search_name,?1)>0 OR e.sha1=?1 OR CAST(e.tmdb_id AS TEXT)=?1
			OR EXISTS (SELECT 1 FROM om_fingerprints f WHERE f.canonical_sha1=e.sha1 AND f.digest=?1)`
		countSQL = "SELECT COUNT(*)" + where
		listSQL = `SELECT e.sha1,e.media_name,e.size,e.tmdb_id,e.assets,json_extract(e.identity,'$[0]'),e.hash_type,'om',e.created,e.sha1` +
			where + ` ORDER BY e.created DESC,e.sha1 LIMIT ?2 OFFSET ?3`
	case "alias":
		where := ` FROM om_fingerprints f JOIN om_entries e ON e.sha1=f.canonical_sha1
			WHERE ?1='' OR f.digest=?1 OR f.canonical_sha1=?1 OR instr(e.search_name,?1)>0 OR CAST(e.tmdb_id AS TEXT)=?1`
		countSQL = "SELECT COUNT(*)" + where
		listSQL = `SELECT f.digest,e.media_name,f.size,e.tmdb_id,e.assets,json_extract(e.identity,'$[0]'),f.hash_type,'alias',f.created,f.canonical_sha1` +
			where + ` ORDER BY f.created DESC,f.digest LIMIT ?2 OFFSET ?3`
	case "ff":
		where := ` FROM om_ff_cache c WHERE ?1='' OR c.sha1=?1 OR instr(lower(c.source_name),?1)>0`
		countSQL = "SELECT COUNT(*)" + where
		listSQL = `SELECT c.sha1,CASE WHEN c.source_name!='' THEN c.source_name ELSE c.sha1 END,c.size,0,'{}','ff',c.hash_type,'ff',c.updated,c.sha1` +
			where + ` ORDER BY c.updated DESC,c.sha1 LIMIT ?2 OFFSET ?3`
	default: // "all": OM entries (including alias SHA-1 match) + 115 FF cache
		omWhere := ` WHERE ?1='' OR instr(e.search_name,?1)>0 OR e.sha1=?1 OR CAST(e.tmdb_id AS TEXT)=?1
			OR EXISTS (SELECT 1 FROM om_fingerprints f WHERE f.canonical_sha1=e.sha1 AND f.digest=?1)`
		ffWhere := ` WHERE ?1='' OR c.sha1=?1 OR instr(lower(c.source_name),?1)>0`
		countSQL = `SELECT (SELECT COUNT(*) FROM om_entries e` + omWhere + `) + (SELECT COUNT(*) FROM om_ff_cache c` + ffWhere + `)`
		listSQL = `SELECT sha1,name,size,tmdb_id,assets,kind,hash_type,source,ts,canonical_sha1 FROM (
			SELECT e.sha1 AS sha1, e.media_name AS name, e.size AS size, e.tmdb_id AS tmdb_id, e.assets AS assets,
				json_extract(e.identity,'$[0]') AS kind, e.hash_type AS hash_type,
				CASE WHEN ?1!='' AND EXISTS (SELECT 1 FROM om_fingerprints f WHERE f.canonical_sha1=e.sha1 AND f.digest=?1) THEN 'alias' ELSE 'om' END AS source,
				e.created AS ts, e.sha1 AS canonical_sha1
			FROM om_entries e` + omWhere + `
			UNION ALL
			SELECT c.sha1 AS sha1, CASE WHEN c.source_name!='' THEN c.source_name ELSE c.sha1 END AS name,
				c.size AS size, 0 AS tmdb_id, '{}' AS assets, 'ff' AS kind, c.hash_type AS hash_type, 'ff' AS source, c.updated AS ts, c.sha1 AS canonical_sha1
			FROM om_ff_cache c` + ffWhere + `
		) ORDER BY ts DESC, sha1 LIMIT ?2 OFFSET ?3`
	}

	var total int
	if err := s.db.QueryRowContext(ctx, countSQL, q).Scan(&total); err != nil {
		failure(w, err)
		return
	}
	rows, err := s.db.QueryContext(ctx, listSQL, q, size, (page-1)*size)
	if err != nil {
		failure(w, err)
		return
	}
	defer rows.Close()
	result := []map[string]any{}
	for rows.Next() {
		var hash, title, assets, kind, src, canonicalSHA string
		var bytes, id int64
		var hashType int
		var ts float64
		if err := rows.Scan(&hash, &title, &bytes, &id, &assets, &kind, &hashType, &src, &ts, &canonicalSHA); err != nil {
			failure(w, err)
			return
		}
		assetCount := 0
		if src == "ff" {
			assetCount = 1
		} else {
			var files map[string]string
			if err := json.Unmarshal([]byte(assets), &files); err != nil {
				failure(w, err)
				return
			}
			assetCount = len(files)
		}
		result = append(result, map[string]any{
			"sha1": hash, "canonical_sha1": canonicalSHA, "name": title, "size": bytes, "tmdb_id": id,
			"assets": assetCount, "kind": kind, "hash_type": hashType, "source": src,
		})
	}
	if err := rows.Err(); err != nil {
		failure(w, err)
		return
	}
	send(w, 200, map[string]any{"entries": result, "page": page, "total": total, "page_size": size, "source": source})
}

func (s *Store) entry(w http.ResponseWriter, r *http.Request) {
	sha := strings.ToLower(strings.TrimSpace(r.PathValue("sha1")))
	if !hashPattern.MatchString(sha) && !digestPattern.MatchString(sha) {
		failure(w, errInvalid)
		return
	}
	ctx := r.Context()
	fp := Fingerprint{SHA1: sha}
	canonical := sha
	if err := s.db.QueryRowContext(ctx, "SELECT hash_type,size FROM om_entries WHERE sha1=?", sha).Scan(&fp.HashType, &fp.Size); err != nil {
		// Try om_fingerprints alias (supports both 40-char SHA-1 and 64-char head_tail_hash)
		if err2 := s.db.QueryRowContext(ctx, `SELECT e.hash_type,e.size,e.sha1
			FROM om_fingerprints f JOIN om_entries e ON e.sha1=f.canonical_sha1 AND e.size=f.size
			WHERE f.digest=? LIMIT 1`, sha).Scan(&fp.HashType, &fp.Size, &canonical); err2 == nil {
			fp.SHA1 = canonical
		} else if hashPattern.MatchString(sha) {
			// Fall back to om_ff_cache
			var ht int
			var sz int64
			var probeRaw, srcName, srcExt string
			if err3 := s.db.QueryRowContext(ctx,
				"SELECT hash_type,size,probe_json,source_name,source_ext FROM om_ff_cache WHERE sha1=?", sha).Scan(&ht, &sz, &probeRaw, &srcName, &srcExt); err3 != nil {
				w.WriteHeader(404)
				return
			}
			var probe any
			_ = json.Unmarshal([]byte(probeRaw), &probe)
			send(w, 200, map[string]any{
				"source": "ff", "sha1": sha, "hash_type": ht, "size": sz,
				"name": srcName, "ext": srcExt, "probe": probe,
			})
			return
		} else {
			w.WriteHeader(404)
			return
		}
	}
	resource, err := s.Lookup(ctx, fp)
	if err != nil {
		failure(w, err)
		return
	}
	if resource == nil {
		w.WriteHeader(404)
		return
	}
	// Collect any cross-cloud aliases linked to this canonical SHA-1
	aliases := []map[string]any{}
	if arows, aerr := s.db.QueryContext(ctx,
		"SELECT hash_type,digest,verified_by FROM om_fingerprints WHERE canonical_sha1=?", canonical); aerr == nil {
		defer arows.Close()
		for arows.Next() {
			var ht int
			var dig, vby string
			if arows.Scan(&ht, &dig, &vby) == nil {
				aliases = append(aliases, map[string]any{"hash_type": ht, "sha1": dig, "verified_by": vby})
			}
		}
	}
	out := map[string]any{
		"source":           "om",
		"fingerprint":      resource.Fingerprint,
		"identity":         resource.Identity,
		"archive_metadata": resource.Metadata,
		"assets":           resource.Assets,
		"aliases":          aliases,
	}
	if miDigest := resource.Assets["mediainfo"]; miDigest != "" {
		if rawMI, rerr := s.readAsset(miDigest); rerr == nil && len(rawMI) > 0 {
			var miParsed any
			if json.Unmarshal(rawMI, &miParsed) == nil {
				out["mediainfo"] = miParsed
			}
			if ff, ferr := MediaInfoToFF(rawMI); ferr == nil {
				out["probe"] = ff
			}
		}
	}
	send(w, 200, out)
}

package omcache

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

func send(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func failure(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, errInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, errConflict):
		status = http.StatusConflict
	case errors.Is(err, os.ErrNotExist):
		status = http.StatusNotFound
	}
	send(w, status, map[string]string{"detail": http.StatusText(status)})
}

func queryFingerprint(r *http.Request) (Fingerprint, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q) != 3 || len(q["hash_type"]) != 1 || len(q["size"]) != 1 || len(q["sha1"]) != 1 {
		return Fingerprint{}, errInvalid
	}
	typ, _ := strconv.Atoi(q.Get("hash_type"))
	size, err := strconv.ParseInt(q.Get("size"), 10, 64)
	fp := Fingerprint{typ, strings.ToLower(q.Get("sha1")), size}
	if err != nil || !fp.valid() {
		return Fingerprint{}, errInvalid
	}
	return fp, nil
}

func (s *Store) lookup(w http.ResponseWriter, r *http.Request) {
	fp, err := queryFingerprint(r)
	if err != nil {
		failure(w, err)
		return
	}
	found, err := s.Lookup(r.Context(), fp)
	if err != nil {
		failure(w, err)
		return
	}
	client := principal(r.Context())
	if r.Method == http.MethodGet {
		if found != nil {
			for _, digest := range found.Assets {
				s.allow(client.keyID, downloadOp, digest, grant{})
			}
		} else if client.Writable {
			s.allow(client.keyID, publishOp, fp.SHA1, grant{fp: fp})
		}
	}
	if rw, ok := w.(*observedResponse); ok {
		rw.event.Outcome = "miss"
		if found != nil {
			rw.event.Outcome = "hit"
		}
	}
	reply := map[string]any{"resource": found}
	if err := s.offerMedia(r, fp, found, reply); err != nil {
		failure(w, err)
		return
	}
	if err := s.offerHint(r, fp, found, reply); err != nil {
		failure(w, err)
		return
	}
	if found == nil && !client.Writable {
		reply["writable"] = false
	}
	send(w, 200, reply)
}

func (s *Store) asset(w http.ResponseWriter, r *http.Request) {
	digest := r.PathValue("digest")
	if !digestPattern.MatchString(digest) {
		failure(w, errInvalid)
		return
	}
	if r.Method == http.MethodPut {
		allowed, ok := s.permitted(r.Context(), uploadOp, digest)
		if !ok {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if r.ContentLength > MaxAsset {
			failure(w, errInvalid)
			return
		}
		if err := s.putAsset(digest, r.Body, allowed); err != nil {
			failure(w, err)
			return
		}
		if rw, ok := w.(*observedResponse); ok {
			if r.ContentLength > 0 {
				rw.event.Bytes = r.ContentLength
			} else if path, err := s.blobPath(digest, false); err == nil {
				if stat, err := os.Stat(path); err == nil {
					rw.event.Bytes = stat.Size()
				}
			}
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if _, ok := s.permitted(r.Context(), downloadOp, digest); !ok {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	data, err := s.readAsset(digest)
	if err != nil {
		failure(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("ETag", "\""+digest+"\"")
	_, _ = w.Write(data)
}

func (s *Store) update(w http.ResponseWriter, r *http.Request) {
	var record Resource
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil || !decodeManifest(raw, &record) || record.Fingerprint.SHA1 != r.PathValue("sha1") {
		failure(w, errInvalid)
		return
	}
	allowed, ok := s.permitted(r.Context(), publishOp, record.Fingerprint.SHA1)
	if !ok || allowed.fp != record.Fingerprint {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	client := principal(r.Context()).ID
	missing, err := s.publish(r.Context(), record, client)
	if err != nil {
		failure(w, err)
		return
	}
	if len(missing) > 0 {
		for role, digest := range record.Assets {
			for _, need := range missing {
				if digest == need {
					s.allow(principal(r.Context()).keyID, uploadOp, digest, grant{fp: record.Fingerprint, role: role, identity: record.Identity})
				}
			}
		}
		send(w, http.StatusPreconditionRequired, map[string]any{"missing": missing})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) Handler(apiKey, adminKey string) http.Handler {
	// Keep lookups available while bounding memory for large assets and manifests.
	transfers := make(chan struct{}, 8)
	mux := http.NewServeMux()
	manage := s.writable && adminKey != "" && adminKey != apiKey
	admin := s.adminMux()
	register := func(route, op string, handler http.HandlerFunc) {
		serve := handler
		if op != lookupOp {
			serve = func(w http.ResponseWriter, r *http.Request) {
				select {
				case transfers <- struct{}{}:
					defer func() { <-transfers }()
				case <-r.Context().Done():
					w.WriteHeader(http.StatusRequestTimeout)
					return
				}
				handler(w, r)
			}
		}
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			if !manage {
				serve(w, r)
				return
			}
			c := principal(r.Context())
			s.observe(w, r, c, op, serve)
		})
	}
	register("GET /api/om-cache/lookup", lookupOp, s.lookup)
	register("GET /api/om-cache/media", downloadOp, s.media)
	register("PUT /api/om-cache/media", uploadOp, s.media)
	register("PUT /api/om-cache/identity", uploadOp, s.putHint)
	register("GET /api/om-cache/compat/ff", lookupOp, s.lookupFFCompat)
	register("GET /api/om-cache/assets/{digest}", downloadOp, s.asset)
	register("PUT /api/om-cache/assets/{digest}", uploadOp, s.asset)
	register("PUT /api/om-cache/resources/{sha1}", publishOp, s.update)
	register("POST /api/om-cache/fingerprints/link", publishOp, s.linkFingerprintHTTP)
	register("POST /api/om-cache/compat/ff/match", publishOp, s.matchFFBatchHTTP)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
			if err := s.db.PingContext(r.Context()); err != nil {
				failure(w, err)
				return
			}
			send(w, 200, map[string]any{"ok": true, "version": 1})
			return
		}
		if manage && r.Method == http.MethodGet && serveConsole(w, r) {
			return
		}
		if len(r.Header.Values("Authorization")) > 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		auth := []byte(r.Header.Get("Authorization"))
		if strings.HasPrefix(r.URL.Path, "/api/om-cache/clients") || strings.HasPrefix(r.URL.Path, "/api/om-cache/admin/") {
			if !manage || subtle.ConstantTimeCompare(auth, []byte("Bearer "+adminKey)) != 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			admin.ServeHTTP(w, r)
			return
		}
		var c clientInfo
		if apiKey != "" && subtle.ConstantTimeCompare(auth, []byte("Bearer "+apiKey)) == 1 {
			c = clientInfo{ID: "system", clientSettings: clientSettings{Name: "服务端预设密钥", Writable: s.writable, Downloads: 8, Uploads: 8}}
		} else if manage {
			var err error
			c, err = s.clientAccess(r.Context(), string(auth))
			if err != nil {
				failure(w, err)
				return
			}
		}
		if c.ID == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/om-cache/access" {
			send(w, 200, map[string]any{"role": "read", "writable": c.Writable, "version": 1, "clients": manage})
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead && !c.Writable {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		c.keyID = keyHash(string(auth))
		r = r.WithContext(context.WithValue(r.Context(), principalKey{}, c))
		mux.ServeHTTP(w, r)
	})
}

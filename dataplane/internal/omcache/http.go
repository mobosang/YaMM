package omcache

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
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
	q := r.URL.Query()
	typ, _ := strconv.Atoi(q.Get("hash_type"))
	size, _ := strconv.ParseInt(q.Get("size"), 10, 64)
	fp := Fingerprint{typ, strings.ToLower(q.Get("sha1")), size}
	if !fp.valid() {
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
	if rw, ok := w.(*observedResponse); ok {
		rw.event.Outcome = "miss"
		if found != nil {
			rw.event.Outcome = "hit"
		}
	}
	send(w, 200, map[string]any{"resource": found})
}

func (s *Store) asset(w http.ResponseWriter, r *http.Request) {
	digest := r.PathValue("digest")
	if r.Method == http.MethodPut {
		if r.ContentLength > MaxAsset {
			failure(w, errInvalid)
			return
		}
		if err := s.putAsset(digest, r.Body); err != nil {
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
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&record) != nil || decoder.Decode(new(any)) != io.EOF || record.Fingerprint.SHA1 != r.PathValue("sha1") {
		failure(w, errInvalid)
		return
	}
	missing, err := s.publish(r.Context(), record)
	if err != nil {
		failure(w, err)
		return
	}
	if len(missing) > 0 {
		send(w, http.StatusPreconditionRequired, map[string]any{"missing": missing})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Store) Handler(readKey, writeKey, adminKey string) http.Handler {
	// Keep lookups available while bounding memory for large assets and manifests.
	transfers := make(chan struct{}, 8)
	mux := http.NewServeMux()
	manage := s.writable && adminKey != "" && adminKey != readKey && adminKey != writeKey
	admin := s.adminMux()
	type identityKey struct{}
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
			c := r.Context().Value(identityKey{}).(clientInfo)
			s.observe(w, r, c, op, serve)
		})
	}
	register("GET /api/om-cache/lookup", lookupOp, s.lookup)
	register("GET /api/om-cache/assets/{digest}", downloadOp, s.asset)
	register("PUT /api/om-cache/assets/{digest}", uploadOp, s.asset)
	register("PUT /api/om-cache/resources/{sha1}", publishOp, s.update)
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
		auth := []byte(r.Header.Get("Authorization"))
		if strings.HasPrefix(r.URL.Path, "/api/om-cache/clients") || strings.HasPrefix(r.URL.Path, "/api/om-cache/admin/") {
			if !manage || subtle.ConstantTimeCompare(auth, []byte("Bearer "+adminKey)) != 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			admin.ServeHTTP(w, r)
			return
		}
		canWrite := s.writable && writeKey != "" && writeKey != readKey && subtle.ConstantTimeCompare(auth, []byte("Bearer "+writeKey)) == 1
		canRead := readKey != "" && subtle.ConstantTimeCompare(auth, []byte("Bearer "+readKey)) == 1
		c := clientInfo{ID: "system", clientSettings: clientSettings{Name: "服务端预设密钥", Downloads: 8, Uploads: 8}}
		if manage && !canRead && !canWrite {
			var role string
			var err error
			c, role, err = s.clientAccess(r.Context(), string(auth))
			if err != nil {
				failure(w, err)
				return
			}
			canRead, canWrite = role == "read", role == "write"
		}
		if !canRead && !canWrite {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/om-cache/access" {
			role := "read"
			if canWrite {
				role = "write"
			}
			send(w, 200, map[string]any{"role": role, "version": 1, "clients": manage})
			return
		}
		read := r.Method == http.MethodGet || r.Method == http.MethodHead
		if (read && !canRead) || (!read && !canWrite) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if manage {
			r = r.WithContext(context.WithValue(r.Context(), identityKey{}, c))
		}
		mux.ServeHTTP(w, r)
	})
}

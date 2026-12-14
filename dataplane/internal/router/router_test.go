package router

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func jsonResp(status int, v any) *http.Response {
	b, _ := json.Marshal(v)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func TestPlaybackInfoRoutesBySelectedVersionAndPreservesBody(t *testing.T) {
	s := NewService(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/emby/Items" {
			return jsonResp(200, map[string]any{"Items": []any{map[string]any{
				"Path": "/gy/a.strm", "MediaSources": []any{
					map[string]string{"Id": "a", "Path": "/gy/a.strm"},
					map[string]string{"Id": "b", "Path": "/115/b.strm"},
				},
			}}}), nil
		}
		var b []byte
		if r.Body != nil {
			b, _ = io.ReadAll(r.Body)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(r.URL.Host + " " + string(b)))}, nil
	}))
	if err := s.UpdateConfig(Config{DefaultUpstream: "http://other", DirectUpstream: "http://nova",
		DirectPrefixes: []string{"/gy"}}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path, body, want string }{
		{"POST", "/emby/Items/1/PlaybackInfo", `{"MediaSourceId":"b"}`, "other"},
		{"POST", "/items/1/playbackinfo", `{"MediaSourceId":"a","foo":5}`, "nova"},
		{"POST", "/items/1/playbackinfo?MediaSourceId=b", `{"MediaSourceId":"a"}`, "other"},
		{"GET", "/Items/1/PlaybackInfo", "", "nova"},
		{"POST", "/emby/Items/1/Other", "unchanged", "other"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != 200 || w.Body.String() != tc.want+" "+tc.body {
			t.Fatalf("route or body changed: %s %d %s", tc.path, w.Code, w.Body.String())
		}
	}
}

func TestMultiVersionLiveNovaEmbyContract(t *testing.T) {
	gyPrefixes := []string{"/sbtg2cloud-strm/"}
	versionPaths := map[string]string{
		"src-gy":  "/sbtg2cloud-strm/电影/Spider-1080p.strm",
		"src-115": "/strm-115/电影/Spider-2160p.strm",
	}

	for _, primaryPath := range []string{versionPaths["src-gy"], versionPaths["src-115"]} {
		for _, reverseOrder := range []bool{false, true} {
			sources := []map[string]any{
				{"Id": "src-gy", "ItemId": "332027", "Path": "/Videos/332027/original?MediaSourceId=src-gy"},
				{"Id": "src-115", "ItemId": "332027", "Path": "/Videos/332027/original?MediaSourceId=src-115"},
			}
			if reverseOrder {
				sources[0], sources[1] = sources[1], sources[0]
			}
			var mu sync.Mutex
			var lookups []string
			var streamHits []string

			tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/emby/Items" {
					ids := req.URL.Query().Get("Ids")
					mu.Lock()
					lookups = append(lookups, ids)
					mu.Unlock()
					if ids == "332027" {
						return jsonResp(200, map[string]any{
							"Items": []map[string]any{{
								"Id":           "332027",
								"Path":         primaryPath,
								"MediaSources": sources,
							}},
						}), nil
					}
					if p, ok := versionPaths[ids]; ok {
						return jsonResp(200, map[string]any{
							"Items": []map[string]any{{
								"Id":           "332027",
								"Path":         p,
								"MediaSources": []map[string]any{{"Id": ids, "ItemId": "332027", "Path": "/Videos/332027/original?MediaSourceId=" + ids}},
							}},
						}), nil
					}
					return jsonResp(200, map[string]any{"Items": []any{}}), nil
				}
				mu.Lock()
				streamHits = append(streamHits, req.URL.Host+":"+req.URL.Query().Get("MediaSourceId"))
				mu.Unlock()
				loc := "https://cdn.115cdn.net/demo.mkv"
				if req.URL.Host == "nova-gy:8098" {
					loc = "https://cdn.guangyacdn.com/demo.mkv"
				}
				return &http.Response{
					StatusCode: 302,
					Header:     http.Header{"Location": []string{loc}},
					Body:       io.NopCloser(strings.NewReader("")),
				}, nil
			})

			svc := NewService(tr)
			if err := svc.UpdateConfig(Config{
				Enabled:         false,
				DefaultUpstream: "http://rt-115:29990",
				DirectUpstream:  "http://nova-gy:8098",
				NovaAPIKey:      "tok",
				DirectPrefixes:  gyPrefixes,
			}); err != nil {
				t.Fatalf("UpdateConfig: %v", err)
			}
			h := svc.Handler()

			for round := 0; round < 2; round++ {
				recA := httptest.NewRecorder()
				h.ServeHTTP(recA, httptest.NewRequest("GET", "/emby/Videos/332027/original?MediaSourceId=src-gy", nil))
				if recA.Code != 302 || !strings.Contains(recA.Header().Get("Location"), "guangyacdn.com") {
					t.Fatalf("round %d src-gy got %d %s", round, recA.Code, recA.Header().Get("Location"))
				}
				recB := httptest.NewRecorder()
				h.ServeHTTP(recB, httptest.NewRequest("GET", "/emby/Videos/332027/original?MediaSourceId=src-115", nil))
				if recB.Code != 302 || !strings.Contains(recB.Header().Get("Location"), "115cdn.net") {
					t.Fatalf("round %d src-115 got %d %s", round, recB.Code, recB.Header().Get("Location"))
				}
			}
			// Warm round must hit cache (only 4 cold lookups: 332027+src-gy, 332027+src-115)
			if len(lookups) != 4 {
				t.Fatalf("expected 4 cold lookups, got %d (%v)", len(lookups), lookups)
			}
		}
	}
}

func TestDefaultPrimaryAndStrictResponseIdentityAndInflightSwitch(t *testing.T) {
	// 1. Omitting MediaSourceId uses primary Item.Path and does not collide with explicit 115
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/emby/Items" {
			return jsonResp(200, map[string]any{
				"Items": []map[string]any{{
					"Id":   "100",
					"Path": "/sbtg2cloud-strm/a.strm",
					"MediaSources": []map[string]any{
						{"Id": "ms-gy", "Path": "/sbtg2cloud-strm/a.strm"},
						{"Id": "ms-115", "Path": "/strm-115/a.strm"},
					},
				}},
			}), nil
		}
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"X-Upstream": []string{req.URL.Host}},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})
	svc := NewService(tr)
	_ = svc.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/sbtg2cloud-strm/"},
	})
	h := svc.Handler()

	r1 := httptest.NewRecorder()
	h.ServeHTTP(r1, httptest.NewRequest("GET", "/emby/Videos/100/original", nil))
	if r1.Header().Get("X-Upstream") != "nova:8098" {
		t.Fatalf("default primary expected nova:8098, got %s", r1.Header().Get("X-Upstream"))
	}
	r2 := httptest.NewRecorder()
	h.ServeHTTP(r2, httptest.NewRequest("GET", "/emby/Videos/100/original?MediaSourceId=ms-115", nil))
	if r2.Header().Get("X-Upstream") != "rt:29990" {
		t.Fatalf("explicit 115 expected rt:29990, got %s", r2.Header().Get("X-Upstream"))
	}

	// 2. Unrelated HTTP 200 item without matching MediaSources[].Id must NOT be trusted or cached
	trBad := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/emby/Items" {
			if req.URL.Query().Get("Ids") == "200" {
				return jsonResp(200, map[string]any{
					"Items": []map[string]any{{
						"Id":   "200",
						"Path": "/sbtg2cloud-strm/a.strm",
						"MediaSources": []map[string]any{
							{"Id": "s1", "ItemId": "200", "Path": "/Videos/200/original?MediaSourceId=s1"},
							{"Id": "s2", "ItemId": "200", "Path": "/Videos/200/original?MediaSourceId=s2"},
						},
					}},
				}), nil
			}
			return jsonResp(200, map[string]any{
				"Items": []map[string]any{{
					"Id":           "999",
					"Path":         "/sbtg2cloud-strm/unrelated",
					"MediaSources": []map[string]any{{"Id": "other", "Path": "/sbtg2cloud-strm/unrelated/x.strm"}},
				}},
			}), nil
		}
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"X-Upstream": []string{req.URL.Host}},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})
	svcBad := NewService(trBad)
	_ = svcBad.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/sbtg2cloud-strm/"},
	})
	rBad := httptest.NewRecorder()
	svcBad.Handler().ServeHTTP(rBad, httptest.NewRequest("GET", "/emby/Videos/200/original?MediaSourceId=s2", nil))
	if rBad.Header().Get("X-Upstream") != "rt:29990" {
		t.Fatalf("unrelated response should route to default rt:29990, got %s", rBad.Header().Get("X-Upstream"))
	}
	if svcBad.Status().CacheSize != 0 {
		t.Fatalf("unknown multi-version result must not be cached, got size=%d", svcBad.Status().CacheSize)
	}
}

func TestPreservesForwardedHeadersAndAvoidsRebindOnSameRequestedHost(t *testing.T) {
	var gotFwd, gotXFF, gotXFH, gotXFP, gotRange string
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotFwd = req.Header.Get("Forwarded")
		gotXFF = req.Header.Get("X-Forwarded-For")
		gotXFH = req.Header.Get("X-Forwarded-Host")
		gotXFP = req.Header.Get("X-Forwarded-Proto")
		gotRange = req.Header.Get("Range")
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})
	svc := NewService(tr)
	_ = svc.UpdateConfig(Config{
		Enabled:         false,
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
	})

	req := httptest.NewRequest("GET", "/emby/System/Info", nil)
	req.RemoteAddr = "10.0.0.5:12345"
	req.Header.Set("Forwarded", "for=203.0.113.10;proto=https;host=media.example.com")
	req.Header.Set("X-Forwarded-For", "203.0.113.10")
	req.Header.Set("X-Forwarded-Host", "media.example.com")
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("Range", "bytes=0-1023")
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, req)

	if gotFwd != "for=203.0.113.10;proto=https;host=media.example.com" ||
		!strings.Contains(gotXFF, "203.0.113.10") ||
		!strings.Contains(gotXFF, "10.0.0.5") ||
		gotXFH != "media.example.com" ||
		gotXFP != "https" ||
		gotRange != "bytes=0-1023" {
		t.Fatalf("forwarded/range headers lost: Forwarded=%q XFF=%q XFH=%q XFP=%q Range=%q", gotFwd, gotXFF, gotXFH, gotXFP, gotRange)
	}

	// Re-applying identical requested host/port must keep the exact same *http.Server instance without rebinding
	if err := svc.UpdateConfig(Config{
		Enabled:         true,
		ListenHost:      "127.0.0.1",
		ListenPort:      0,
		DefaultUpstream: "http://rt:29990",
	}); err != nil {
		t.Fatalf("start listener: %v", err)
	}
	defer func() { _ = svc.UpdateConfig(Config{Enabled: false}) }()
	firstSrv := svc.server
	firstPort := svc.reqPort
	if err := svc.UpdateConfig(Config{
		Enabled:         true,
		ListenHost:      "127.0.0.1",
		ListenPort:      firstPort,
		DefaultUpstream: "http://rt:29990",
		DirectPrefixes:  []string{"/new/"},
	}); err != nil {
		t.Fatalf("reload config: %v", err)
	}
	if svc.server != firstSrv {
		t.Fatalf("expected server instance to be preserved without rebind on same requested host/port")
	}
}

func TestRouterConfigVersionRejectsStaleAndSameVersionDifferentPrefixes(t *testing.T) {
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/emby/Items" {
			return jsonResp(200, map[string]any{
				"Items": []map[string]any{{
					"Id":   "500",
					"Path": "/strm-115/movie.strm",
					"MediaSources": []map[string]any{
						{"Id": "ms-gy", "Path": "/strm-gy-new/movie.strm"},
						{"Id": "ms-115", "Path": "/strm-115/movie.strm"},
					},
				}},
			}), nil
		}
		loc := "https://cdn-115.example/movie.mkv"
		if req.URL.Host == "nova:8098" {
			loc = "https://cdn.guangyacdn.com/movie.mkv"
		}
		return &http.Response{
			StatusCode: 302,
			Header:     http.Header{"Location": []string{loc}},
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	})
	svc := NewService(tr)
	_ = svc.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/strm-gy-new/"},
		ConfigVersion:   2,
	})
	// Late stale version 1 and same version 2 with old prefix must both be rejected.
	_ = svc.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/strm-gy-old/"},
		ConfigVersion:   1,
	})
	_ = svc.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/strm-gy-old/"},
		ConfigVersion:   2,
	})
	// Legacy version 0 must also be rejected once appliedVer > 0.
	_ = svc.UpdateConfig(Config{
		DefaultUpstream: "http://rt:29990",
		DirectUpstream:  "http://nova:8098",
		DirectPrefixes:  []string{"/strm-gy-old/"},
		ConfigVersion:   0,
	})

	if st := svc.Status(); len(st.DirectPrefixes) != 1 || st.DirectPrefixes[0] != "/strm-gy-new/" {
		t.Fatalf("stale prefix overwrote router config: %+v", st.DirectPrefixes)
	}
	recGy := httptest.NewRecorder()
	svc.Handler().ServeHTTP(recGy, httptest.NewRequest("GET", "/emby/Videos/500/original?MediaSourceId=ms-gy", nil))
	if recGy.Code != 302 || !strings.Contains(recGy.Header().Get("Location"), "guangyacdn.com") {
		t.Fatalf("expected Guangya direct 302, got %d %s", recGy.Code, recGy.Header().Get("Location"))
	}
	rec115 := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec115, httptest.NewRequest("GET", "/emby/Videos/500/original?MediaSourceId=ms-115", nil))
	if rec115.Code != 302 || !strings.Contains(rec115.Header().Get("Location"), "cdn-115.example") {
		t.Fatalf("expected 115 proxy 302, got %d %s", rec115.Code, rec115.Header().Get("Location"))
	}
}

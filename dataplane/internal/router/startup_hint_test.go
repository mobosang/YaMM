package router

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestMultiVersionHintsAreScopedAndNeverRouteThePlayer(t *testing.T) {
	heads := make(chan string, 8)
	real := "/gy/first.strm"
	local := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "127.0.0.1:14567" {
			return jsonResp(204, nil), nil
		}
		if r.URL.Host != "nova" {
			return jsonResp(409, nil), nil
		}
		if r.URL.Path == "/emby/Items" {
			id := r.URL.Query().Get("Ids")
			sources := []mediaSourceDTO{{ID: "first", Path: "/Videos/123/original"}, {ID: "second", Path: "/gy/second.strm"}, {ID: "other", Path: "/115/movie"}}
			path := "/gy/second.strm"
			if id == "first" {
				if r.Header.Get("X-Emby-Token") == "admin" {
					t.Error("speculation used admin credential")
				}
				sources = sources[:1]
				path = real
			}
			return jsonResp(200, itemsResponseDTO{Items: []itemDTO{{ID: "123", Path: path, MediaSources: sources}}}), nil
		}
		if r.Method == "HEAD" {
			heads <- r.Header.Get("X-Emby-Token") + ":" + r.URL.Query().Get("MediaSourceId")
			return jsonResp(403, nil), nil
		}
		if r.URL.Path == "/emby/Videos/123/original" {
			return redirect(), nil
		}
		return jsonResp(200, nil), nil
	})
	s := NewService(local)
	if err := s.UpdateConfig(Config{DirectUpstream: "http://nova", DefaultUpstream: "http://115", DirectPrefixes: []string{"/gy"}, NovaAPIKey: "admin"}); err != nil {
		t.Fatal(err)
	}
	c := newStartupCache(14567, local)
	s.snap.startup = c
	defer c.close()
	do := func(path, token string) int {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("X-Emby-Token", token)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		return w.Code
	}
	detail := func(user, want string) {
		c.mu.Lock()
		c.lastWarm = time.Time{}
		clear(c.recent)
		c.mu.Unlock()
		do("/emby/Users/abc/Items/123", user)
		select {
		case got := <-heads:
			if got != want {
				t.Fatalf("%s wanted %s", got, want)
			}
		case <-time.After(250 * time.Millisecond):
			if want != "" {
				t.Fatalf("no hint for %s", want)
			}
		}
	}
	detail("user", "user:first")
	if do("/emby/Videos/123/original?MediaSourceId=second", "user") != 302 {
		t.Fatal("overrode user selection")
	}
	detail("user", "user:second")
	detail("guest", "guest:first")
	if do("/emby/Videos/123/original?MediaSourceId=other", "guest") != 409 {
		t.Fatal("redirected non-GY selection")
	}
	real = "/115/first"
	detail("new", "")
}

func TestDetailBurstCancelled(t *testing.T) {
	c := allowReads(t, nil, 0)
	s := NewService(nil)
	snap := snapshot{startup: c, directBase: "http://nova"}
	entry := cacheEntry{direct: true, sourceID: "ver"}
	for _, id := range []string{"123", "124", "125"} {
		s.detailWarm(snap, entry, id, "user", nil)
	}
	time.Sleep(2 * detailDelay)
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.recent) > 0 {
		t.Fatal("prefetched unrelated list")
	}
}

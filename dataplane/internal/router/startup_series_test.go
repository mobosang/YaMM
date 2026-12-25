package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const hillsEpisodes = `{"TotalRecordCount":2,"Items":[
{"Id":"101","SeriesId":"99","Type":"Episode","ParentIndexNumber":1,"IndexNumber":1,"UserData":{"Played":false},"MediaSources":[{"Id":"a","Path":"/gy/a.strm"}]},
{"Id":"102","SeriesId":"99","Type":"Episode","ParentIndexNumber":1,"IndexNumber":2,"UserData":{"Played":false,"PlaybackPositionTicks":100},"MediaSources":[{"Id":"b","Path":"/gy/b.strm"}]}]}`

func TestSeriesWarmDoesNotOfferProbe(t *testing.T) {
	c := allowReads(t, syntheticMP4(800000, 760000), 800000)
	c.probeToken = "fixture"
	release := make(chan struct{})
	defer close(release)
	c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodHead {
			return redirect(), nil
		}
		if r.URL.Path == "/internal/startup/probe" {
			<-release
		}
		return jsonResp(204, nil), nil
	})
	trace := newPlayTrace().request(httptest.NewRequest("GET", "/emby/Items/99", nil), "detail", "99", "", time.Now())
	warm := trace.child("warm_head", "HEAD", "direct", time.Now())
	warm.Hint = seriesHint
	c.warm("http://nova", "1", "v1", "viewer", [32]byte{1}, warm)
	if warm.Result != "link_ready" || len(c.probeSlots) != 0 {
		t.Fatalf("series warm result %q, active probes %d", warm.Result, len(c.probeSlots))
	}
}

func TestHillsSeriesDetailUsesClientAndOnlyResumeEpisode(t *testing.T) {
	heads := make(chan string, 2)
	local := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/emby/Items":
			return jsonResp(200, itemsResponseDTO{Items: []itemDTO{{ID: "99", Type: "Series", Path: "/gy/show"}}}), nil
		case "/emby/Users/user/Items/99":
			return jsonResp(200, nil), nil
		case "/emby/Shows/99/Episodes":
			if r.Header.Get("X-Emby-Token") != "viewer" || r.URL.Query().Get("UserId") != "user" {
				t.Error("wrong user")
			}
			return jsonResp(200, json.RawMessage(hillsEpisodes)), nil
		case "/internal/startup/idle":
			return jsonResp(204, nil), nil
		default:
			heads <- r.Method + " " + r.URL.RequestURI() + " " + r.Header.Get("X-Emby-Token")
			return jsonResp(403, nil), nil
		}
	})
	s := NewService(local)
	if err := s.UpdateConfig(Config{DirectUpstream: "http://nova", DefaultUpstream: "http://115", DirectPrefixes: []string{"/gy"}, NovaAPIKey: "admin"}); err != nil {
		t.Fatal(err)
	}
	s.snap.startup = newStartupCache(14567, local)
	defer s.snap.startup.close()
	req := httptest.NewRequest("GET", "/emby/Users/user/Items/99", nil)
	req.Header.Set("User-Agent", "Hills/1.10.1")
	req.Header.Set("X-Emby-Token", "viewer")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	select {
	case got := <-heads:
		if got != "HEAD /emby/Videos/102/original?MediaSourceId=b viewer" {
			t.Fatal(got)
		}
	case <-time.After(time.Second):
		t.Fatal("no series hint")
	}
}

func TestSeriesPredictionFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		edit       func(a, b *seriesEpisode)
	}{
		{"resume", "b", func(a, b *seriesEpisode) {}},
		{"multiple resumes", "", func(a, b *seriesEpisode) { a.UserData.PlaybackPositionTicks = 1 }},
		{"first unseen", "a", func(a, b *seriesEpisode) { b.UserData.PlaybackPositionTicks = 0 }},
		{"played first", "b", func(a, b *seriesEpisode) { *a.UserData.Played = true; b.UserData.PlaybackPositionTicks = 0 }},
		{"wrong path", "", func(a, b *seriesEpisode) { b.MediaSources[0].Path = "/115/b" }},
		{"multiple versions", "", func(a, b *seriesEpisode) { b.MediaSources = append(b.MediaSources, b.MediaSources[0]) }},
		{"wrong series", "", func(a, b *seriesEpisode) { b.SeriesID = "88" }},
		{"missing user", "", func(a, b *seriesEpisode) { b.UserData = nil }},
		{"special", "", func(a, b *seriesEpisode) { a.ParentIndexNumber = 0 }},
		{"reversed", "", func(a, b *seriesEpisode) { a.IndexNumber = 3 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var list struct{ Items []seriesEpisode }
			if err := json.Unmarshal([]byte(hillsEpisodes), &list); err != nil {
				t.Fatal(err)
			}
			tc.edit(&list.Items[0], &list.Items[1])
			if _, got := seriesTarget(list.Items, "99", []string{"/gy/"}); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

func TestHillsSeriesUser(t *testing.T) {
	for _, tc := range []struct{ path, want string }{
		{"/Items/99?userId=abc", "abc"}, {"/Items/99?USERID=abc", "abc"},
		{"/Users/u1/Items/99?userId=u2", ""}, {"/Users/u1/Items/99?UserId=u1", "u1"},
		{"/Items/99?UserId=u1&UserId=u2", ""}, {"/Items/99?UserId=u1&userid=u1", ""},
		{"/Items/99?userid=", ""}, {"/Items/99?userid=u1&UserId=%zz", ""},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("X-Emby-Authorization", `MediaBrowser Client="Hills", Version="1"`)
		if got := hillsSeriesUser(req, cacheEntry{direct: true, series: true}); got != tc.want {
			t.Errorf("%s got %q", tc.path, got)
		}
	}
}

func TestSeriesLookupDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, body, reason string
		status             int
	}{
		{"partial", strings.Replace(hillsEpisodes, "Count\":2", "Count\":3", 1), "", 200},
		{"size", strings.Repeat("x", 2<<20+1), "series_oversize", 200},
		{"invalid", "{", "series_invalid", 200}, {"failed", "", "upstream_error", 503},
		{"timeout", "", "series_timeout", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := allowReads(t, nil, 0)
			c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if tc.status == 0 {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				time.Sleep(2 * time.Millisecond)
				return &http.Response{StatusCode: tc.status, ContentLength: -1, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})
			ctx, cancel := context.WithTimeout(c.ctx, time.Second)
			if tc.status == 0 {
				cancel()
				ctx, cancel = context.WithTimeout(c.ctx, time.Millisecond*5)
			}
			defer cancel()
			span := &traceSpan{}
			item, src := c.lookupEpisode(ctx, "http://nova", []string{"/gy/"}, "99", "u", "token", span)
			if item != "" || src != "" || span.Status != tc.status || span.UpstreamMS < 1 || span.Result != tc.reason {
				t.Fatalf("%+v", span.PlayEvent)
			}
		})
	}
}

func TestSeriesSwitchCancelsOnlyObsoleteLookup(t *testing.T) {
	c := allowReads(t, nil, 0)
	started := make(chan string, 4)
	canceled := make(chan bool, 4)
	c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		started <- r.URL.Path
		<-r.Context().Done()
		canceled <- r.Context().Err() == context.Canceled
		return nil, r.Context().Err()
	})
	for _, id := range []string{"99", "100"} {
		c.seriesWarm("http://nova", nil, id, "user", "token", nil)
		select {
		case path := <-started:
			if path != "/emby/Shows/"+id+"/Episodes" {
				t.Fatal(path)
			}
		case <-time.After(time.Second):
			t.Fatal("new series skipped")
		}
	}
	c.cancelDetail("token")
	for i := 0; i < 2; i++ {
		select {
		case ok := <-canceled:
			if !ok {
				t.Fatal("lookup timed out instead of canceling")
			}
		case <-time.After(time.Second):
			t.Fatal("not canceled")
		}
	}
	c.beginDetail("token", "101")
	span := &traceSpan{}
	c.seriesWarm("http://nova", nil, "102", "user", "token", span)
	if span.Result != "warm_skipped" {
		t.Fatal("burst not suppressed")
	}
}

func TestHillsTailAndConditionalRequests(t *testing.T) {
	c := allowReads(t, nil, 0)
	scope := sha256.Sum256([]byte("viewer\x001\x00v"))
	key := fileKey(scope, testLocation)
	head := &mediaBlock{total: 800000, index: 799992, etag: `"v1"`, expires: time.Now().Add(time.Minute)}
	tail := &mediaBlock{total: head.total, etag: head.etag, data: []byte("12345678"), expires: head.expires}
	c.storeLocked(blockKey{key, 0}, head)
	c.storeLocked(blockKey{key, head.index}, tail)
	for _, tc := range []struct{ span, condition, want string }{
		{"bytes=-4", "", "suffix_hit"}, {"Bytes=-12", "", "range_suffix"}, {"bytes=-4", "If-Range", "range_if_range"},
		{"bytes=-4", "If-None-Match", "range_conditional"}, {"bytes=0-1,3-5", "", "range_multiple"},
		{"bytes=-0", "", "range_invalid"}, {"", "", "range_absent"},
	} {
		req := httptest.NewRequest("GET", "/emby/Videos/1/original", nil)
		req.Header.Set("X-Emby-Token", "viewer")
		if tc.span != "" {
			req.Header.Set("Range", tc.span)
		}
		if tc.condition != "" {
			req.Header.Set(tc.condition, "private-validator")
		}
		trace := newPlayTrace().request(req, "stream", "1", "v", time.Now())
		resp := redirect()
		c.handle(req, resp, "http://nova", "1", "v", false, trace)
		if trace.Result != tc.want {
			t.Fatalf("%s got %s want %s", tc.span, trace.Result, tc.want)
		}
		raw, _ := json.Marshal(trace.PlayEvent)
		if bytes.Contains(raw, []byte("private-validator")) {
			t.Fatal("leaked validator")
		}
		if tc.want == "suffix_hit" {
			data, _ := io.ReadAll(resp.Body)
			if string(data) != "5678" || resp.StatusCode != 206 || resp.Header.Get("Content-Range") != "bytes 799996-799999/800000" {
				t.Fatal("invalid tail")
			}
		} else if resp.StatusCode != 302 {
			t.Fatal("lost redirect")
		}
		resp.Body.Close()
	}
	head.p2 = true
	if c.serveSuffix(redirect(), key, 4, nil) {
		t.Fatal("used P2 tail")
	}
	head.p2 = false
	tail.data = tail.data[:7]
	if c.serveSuffix(redirect(), key, 4, nil) {
		t.Fatal("used incomplete tail")
	}
	tail.data = tail.data[:8]
	tail.etag = `"v2"`
	if c.serveSuffix(redirect(), key, 4, nil) || c.status().Reads != 0 {
		t.Fatal("mixed versions or extra read")
	}
}

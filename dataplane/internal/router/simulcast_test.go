package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestViewerIdentityRejectsAmbiguousCredentials(t *testing.T) {
	for _, tc := range []struct{ query, auth, want string }{
		{"?api_key=a&Token=a", `MediaBrowser Client="test", Token="a"`, "a"},
		{"?api_key=a&api_key=b", "", ""},
		{"?X-Emby-Token=b", "", ""},
		{"?api_key=a", `MediaBrowser Token="b"`, ""},
		{"?api_key=a", `MediaBrowser OtherToken="b"`, "a"},
	} {
		r := httptest.NewRequest("GET", "/"+tc.query, nil)
		r.Header.Set("X-Emby-Token", "a")
		r.Header.Set("Authorization", tc.auth)
		if got := ExtractClientToken(r); got != tc.want {
			t.Errorf("unexpected credential for %q", tc.query)
		}
	}
}

func TestScopeNavigationByViewer(t *testing.T) {
	c := newStartupCache(12345, nil)
	defer c.close()
	a, _ := c.beginDetail("a", "42")
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	a.seriesCancel = cancel
	b, burst := c.beginDetail("b", "43")
	if burst || !c.currentDetailLocked(a) || !c.currentDetailLocked(b) {
		t.Fatal("viewer B invalidated viewer A")
	}
	c.cancelDetail("b")
	if ctx.Err() != nil || !c.currentDetailLocked(a) || c.currentDetailLocked(b) {
		t.Fatal("viewer B canceled A's episode prediction")
	}
	c.cancelDetail("a")
	if ctx.Err() == nil {
		t.Fatal("A's playback did not cancel its own prediction")
	}
}

func TestReportMustBelongToSameViewer(t *testing.T) {
	e := PlayEvent{Kind: "stream", At: 1, Item: "42", Client: "a", Variant: "x", Session: "1", Status: 302}
	report := PlayEvent{Kind: "progress", At: 2, Item: "42", Session: "1", Variant: "x"}
	for _, viewer := range []string{"", "b", "a"} {
		report.Client = viewer
		if e.inReportScope(&report) != (viewer == "a") {
			t.Fatal("session alone cannot claim a viewer's stream")
		}
	}
}

func TestViewerSpecificCatalogCache(t *testing.T) {
	calls := 0
	s := NewService(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		prefix := "/gy/"
		if r.Header.Get("X-Emby-Token") == "b" {
			prefix = "/other/"
		}
		return jsonResp(200, itemsResponseDTO{Items: []itemDTO{{ID: "42", Path: prefix + "file.strm"}}}), nil
	}))
	if err := s.UpdateConfig(Config{DirectUpstream: "http://nova", DefaultUpstream: "http://rt", DirectPrefixes: []string{"/gy"}}); err != nil {
		t.Fatal(err)
	}
	for _, user := range []string{"a", "b", "a"} {
		req := httptest.NewRequest("GET", "/emby/Videos/42/original", nil)
		req.Header.Set("X-Emby-Token", user)
		entry := s.resolveStreamUpstream(req.Context(), s.currentSnapshot(), "42", "", req)
		if entry.direct != (user == "a") {
			t.Fatal("classification reused a different viewer's catalog")
		}
	}
	if calls != 2 {
		t.Fatalf("lookups=%d", calls)
	}
}

func TestCopyHandoffRequiresAuthorizedGuangyaRedirect(t *testing.T) {
	const replica = "https://other.guangyacdn.com/replica"
	calls := 0
	location := "https://other.invalid/replica"
	c := newStartupCache(14567, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "POST" || r.URL.String() != "http://127.0.0.1:14567/internal/startup/simulcast" ||
			r.Header.Get("X-YaMM-Probe") != "local-secret" || r.Header.Get("X-YaMM-Signature") != fmt.Sprintf("%x", sha256.Sum256([]byte(testLocation))) ||
			r.Header.Get("X-YaMM-Event") != "stream" || strings.Contains(fmt.Sprint(r.Header), "viewer-secret") {
			t.Error("unsafe loopback handoff")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(location))}, nil
	}))
	defer c.close()
	c.probeToken = "local-secret"
	r := httptest.NewRequest("GET", "/emby/Videos/42/original?api_key=viewer-secret", nil)
	s := newPlayTrace().request(r, "stream", "42", "v", time.Now())
	resp := redirect()
	resp.StatusCode = 403
	c.selectCopy(r, resp, s)
	resp.StatusCode = 302
	r.Method = "HEAD"
	c.selectCopy(r, resp, s)
	r.Method = "GET"
	resp.Header.Set("Set-Cookie", "private")
	c.selectCopy(r, resp, s)
	resp.Header.Del("Set-Cookie")
	c.selectCopy(r, resp, nil)
	if calls != 0 {
		t.Fatal("ineligible request allocated a copy")
	}
	c.selectCopy(r, resp, s)
	if cdnLocation(resp) != testLocation || s.Simulcast != "original" {
		t.Fatal("unsafe location accepted")
	}
	location = replica
	c.selectCopy(r, resp, s)
	if calls != 2 || cdnLocation(resp) != replica || s.Simulcast != "replica" || resp.Body != http.NoBody || !strings.Contains(resp.Header.Get("Cache-Control"), "no-store") {
		t.Fatal("copy did not replace redirect and remove original body")
	}
}

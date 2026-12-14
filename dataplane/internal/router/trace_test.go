package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTraceSeparatesReportsAndPreservesProxyBodies(t *testing.T) {
	var expected string
	s := NewService(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "fallback" {
			t.Fatal("unexpected route")
		}
		if r.Body != nil {
			raw, err := io.ReadAll(r.Body)
			if err != nil || string(raw) != expected {
				t.Fatal("report body changed")
			}
		}
		if strings.Contains(r.URL.Path, "Videos") {
			return redirect(), nil
		}
		return jsonResp(200, nil), nil
	}))
	if err := s.UpdateConfig(Config{DefaultUpstream: "http://fallback"}); err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	do := func(method, path, body string) {
		expected = body
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("X-Emby-Token", "private-token")
		req.Header.Set("Range", "bytes=123-")
		req.ContentLength = -1
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if strings.Contains(path, "Videos") && (w.Code != 302 || w.Header().Get("Location") != testLocation) {
			t.Fatal("redirect changed")
		}
	}
	do("POST", "/emby/Items/42/PlaybackInfo", "{}")
	do("GET", "/Videos/42/original?PlaySessionId=session-secret&MediaSourceId=source-secret", "")
	const body = `{"ItemId":"42","MediaSourceId":"source-secret","PlaySessionId":"session-secret","PositionTicks":1000,"other":"hide-me"}`
	do("POST", "/emby/Sessions/Playing", body)
	do("POST", "/Sessions/Playing/Progress", body)
	do("POST", "/Sessions/Playing/Progress", body)
	do("POST", "/Sessions/Playing/Stopped", body)
	do("POST", "/Sessions/Playing", strings.Repeat("x", 33000))
	do("POST", "/Sessions/Playing", `{"ItemId":"client-secret"}`)
	entries := s.Trace()
	if len(entries) != 5 || entries[2].Kind != "playing" || entries[2].InfoToPlayMS == nil || entries[2].GetToPlayMS == nil ||
		entries[3].Status != 302 || entries[3].Route != "default" || entries[3].Range != "123-" ||
		entries[1].Kind != "progress" || entries[0].Kind != "stopped" {
		t.Fatalf("events %+v", entries)
	}
	data, _ := json.Marshal(entries)
	for _, key := range []string{"private-token", "secret", "hide-me", "guangyacdn", "sig=", "http://", "X-Emby"} {
		if strings.Contains(string(data), key) {
			t.Errorf("leaked %s", key)
		}
	}
	s.ClearCache()
	if len(s.Trace()) != 0 {
		t.Fatal("trace survived clear")
	}
}

func TestTraceReservesArrivalIDBeforePathLookup(t *testing.T) {
	var tr *playTrace
	var duringLookup uint64
	s := NewService(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/emby/Items" {
			duringLookup = tr.sequence.Load()
			return jsonResp(200, map[string]any{"Items": []any{}}), nil
		}
		return redirect(), nil
	}))
	if err := s.UpdateConfig(Config{DefaultUpstream: "http://other", DirectUpstream: "http://nova",
		DirectPrefixes: []string{"/gy"}}); err != nil {
		t.Fatal(err)
	}
	tr = s.currentSnapshot().trace
	r := httptest.NewRequest("GET", "/Videos/42/original?MediaSourceId=A", nil)
	s.Handler().ServeHTTP(httptest.NewRecorder(), r)
	events := s.Trace()
	if len(events) != 1 || duringLookup == 0 || events[0].ID != duringLookup {
		t.Fatalf("lookup saw sequence %d, events %+v", duringLookup, events)
	}
}

func TestTraceMatchesFirstPlayerGetWithoutDetailOrAdjacentSessions(t *testing.T) {
	tr := newPlayTrace()
	add := func(i int, kind string, at int64) {
		tr.ring[i] = PlayEvent{Kind: kind, Item: "1", At: at, Client: "player", Session: "this", Variant: "ver", Status: 200, Method: "GET"}
	}
	add(0, "detail", 70000)
	add(1, "stream", 71000)
	add(2, "stopped", 72000)
	add(3, "playback_info", 80000)
	add(4, "warm_head", 80400)
	add(5, "stream", 82000)
	add(6, "stream", 81000)
	add(7, "stream", 80001)
	tr.ring[7].Client = "other"
	add(8, "stream", 80002)
	tr.ring[8].Session = "other"
	add(9, "stream", 80003)
	tr.ring[9].Variant = "other"
	add(10, "stream", 80004)
	tr.ring[10].Method = "HEAD"
	add(11, "stream", 80005)
	tr.ring[11].Status = 403
	report := PlayEvent{Kind: "playing", Item: "1", At: 83000, Client: "player", Session: "this", Variant: "ver"}
	tr.matchReport(&report)
	if report.GetToPlayMS == nil || *report.GetToPlayMS != 2000 || report.InfoToPlayMS == nil || *report.InfoToPlayMS != 3000 {
		t.Fatal("incorrect match")
	}
	for _, r := range []PlayEvent{{Item: "1", At: 83000}, {Item: "1", At: 150000, Client: "player"}, {Item: "2", At: 83000, Client: "player"}} {
		tr.matchReport(&r)
		if r.GetToPlayMS != nil || r.InfoToPlayMS != nil {
			t.Fatal("unsafe match")
		}
	}
}

func TestReplayDoesNotInheritStoppedStream(t *testing.T) {
	// A player may omit PlaySessionId on GET while including it on reports.
	// A dash means there was no GET at all in the second session.
	for _, tc := range []struct {
		name, oldSession, newSession string
		newInfo, skipOldProgress     bool
	}{
		{"tagged old GET", "A", "-", false, false},
		{"untagged old GET", "", "-", false, false},
		{"new info without GET", "", "-", true, false},
		{"tagged new GET", "", "B", false, false},
		{"new info with tagged GET", "", "B", true, false},
		{"both GETs untagged", "", "", false, false},
		{"new info with untagged GET", "", "", true, false},
		{"both GETs tagged", "A", "B", false, false},
		{"no progress before stopping", "", "-", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newPlayTrace()
			old, fresh := &probeRef{file: [32]byte{1}}, &probeRef{file: [32]byte{2}}
			report := func(suffix, session string, at int64) (*traceSpan, *probeRef) {
				body := fmt.Sprintf("{\"ItemId\":\"42\",\"MediaSourceId\":\"v\",\"PlaySessionId\":\"%s\",\"PositionTicks\":1234567}", session)
				req := httptest.NewRequest("POST", "/emby/Sessions/Playing"+suffix, strings.NewReader(body))
				req.Header.Set("X-Emby-Token", "same-client")
				span := tr.request(req, "", "", "", time.UnixMilli(at))
				span.Status = http.StatusNoContent
				ref := span.finish()
				return span, ref
			}
			get := func(kind, session string, at int64, ref *probeRef) {
				req := httptest.NewRequest("GET", "/emby/Videos/42/stream.mkv?PlaySessionId="+session, nil)
				req.Header.Set("X-Emby-Token", "same-client")
				span := tr.request(req, kind, "42", "v", time.UnixMilli(at))
				span.Status, span.probe = http.StatusOK, ref
				span.finish()
			}
			get("stream", tc.oldSession, 100, old)
			report("", "A", 200)
			if !tc.skipOldProgress {
				if _, ref := report("/Progress", "A", 1000); ref != old {
					t.Fatal("session A did not match its own stream")
				}
			}
			report("/Stopped", "A", 2000)
			if tc.newInfo {
				get("playback_info", "B", 3000, nil)
			}
			if tc.newSession != "-" {
				get("stream", tc.newSession, 3000, fresh)
			}
			play, _ := report("", "B", 3200)
			_, ref := report("/Progress", "B", 4100)
			if tc.newSession == "-" {
				if play.GetToPlayMS != nil || ref != nil {
					t.Fatal("session B inherited timing or a probe from session A")
				}
			} else if play.GetToPlayMS == nil || *play.GetToPlayMS != 200 || ref != fresh {
				t.Fatal("expected only session B's GET and a 200 ms interval")
			}
		})
	}
}

func TestStopOnlyFencesAmbiguousStreams(t *testing.T) {
	for _, tc := range []struct {
		name, getSession, stopClient, stopVariant string
	}{
		{"overlapping named sessions", "B", "u", "v"},
		{"other client", "", "other", "v"},
		{"other variant", "", "u", "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newPlayTrace()
			ref := &probeRef{}
			tr.ring[0] = PlayEvent{Kind: "stream", Method: "GET", Item: "42", Client: "u", Variant: "v", Session: tc.getSession, At: 10, Status: 206}
			tr.probes[0] = ref
			tr.ring[1] = PlayEvent{Kind: "stopped", Item: "42", Client: tc.stopClient, Variant: tc.stopVariant, Session: "A", At: 20, Status: 204}
			tr.next = 2
			play := traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{Kind: "playing", Item: "42", Client: "u", Variant: "v", Session: "B", At: 30, Status: 204}}
			play.finish()
			progress := traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{Kind: "progress", Item: "42", Client: "u", Variant: "v", Session: "B", At: 40, Status: 204}}
			if play.GetToPlayMS == nil || *play.GetToPlayMS != 20 || progress.finish() != ref {
				t.Fatal("unrelated stop invalidated a live stream")
			}
		})
	}
}

func BenchmarkTraceReportFullRing(b *testing.B) {
	for _, kind := range []string{"playing", "progress"} {
		b.Run(kind, func(b *testing.B) {
			tr := newPlayTrace()
			for i := range tr.ring {
				tr.ring[i] = PlayEvent{Kind: "stream", Item: "40", Client: "u", Method: "GET", Status: 206, At: 10}
			}
			tr.ring[0].Item = "42"
			tr.probes[0] = &probeRef{}
			if kind == "progress" {
				tr.ring[1] = PlayEvent{Kind: "playing", Item: "42", Client: "u", Status: 204, At: 20}
			}
			span := traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{Kind: kind, Item: "42", Client: "u", At: 30, Status: 204}}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tr.next = traceCapacity - 1
				tr.ring[tr.next] = tr.ring[2]
				span.finish()
			}
		})
	}
}

func TestTraceBoundedConcurrentAndExpires(t *testing.T) {
	s := NewService(nil)
	tr := newPlayTrace()
	s.snap.trace = tr
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 200; n++ {
				req := httptest.NewRequest("GET", "/videos/42/original?api_key=a", nil)
				req.Header.Set("Range", "bytes=0-555,secret")
				span := tr.request(req, "stream", "42", "", time.Now())
				span.finish()
				if n%100 == 0 {
					_ = s.Trace()
				}
			}
		}()
	}
	wg.Wait()
	if len(s.Trace()) != traceCapacity {
		t.Fatal("unbounded")
	}
	tr.ring[0].At = time.Now().Add(-traceTTL - time.Second).UnixMilli()
	events := s.Trace()
	if len(events) != traceCapacity-1 || events[0].Range != "other" {
		t.Fatal("expired or unsafe range")
	}
}

func TestTraceCDNTimingsAndColdRedirect(t *testing.T) {
	const total, idx = 800000, 760000
	c := allowReads(t, syntheticMP4(total, idx), total)
	s := NewService(nil)
	s.snap.trace = newPlayTrace()
	tr := s.snap.trace
	req := httptest.NewRequest("GET", "/videos/42/original?api_key=user", nil)
	parent := tr.request(req, "stream", "42", "source", time.Now())
	ctx := parent.context(context.Background())
	key := [32]byte{}
	if c.serveRange(ctx, redirect(), key, testLocation, 0, -1) || parent.Result != "cold" || c.status().Reads != 0 {
		t.Fatal("probe on cold redirect")
	}
	c.loading[blockKey{key, 0}] = newBlockLoad()
	if c.serveRange(ctx, redirect(), key, testLocation, 0, -1) || parent.Result != "loading" {
		t.Fatal("pending warmup not distinguished")
	}
	delete(c.loading, blockKey{key, 0})
	c.block(ctx, key, testLocation, 0, startupHead, "warm")
	resp := redirect()
	if !c.serveRange(ctx, resp, key, testLocation, 0, -1) || parent.Result != "head_hit" {
		t.Fatal("not served")
	}
	if n, err := io.Copy(io.Discard, resp.Body); err != nil || n != total {
		t.Fatal("truncated stream")
	}
	resp.Body.Close()
	entries := s.Trace()
	if len(entries) != 2 || entries[0].Kind != "cdn_continue" || entries[1].Kind != "cdn_head" || c.status().Reads != 2 {
		t.Fatalf("%+v", entries)
	}
	if entries[0].Bytes == nil || *entries[0].Bytes != total-startupHead || entries[0].TransferMS == nil ||
		entries[1].Bytes == nil || *entries[1].Bytes != startupHead {
		t.Fatal("missing real range counts")
	}
	for _, e := range entries {
		if e.FirstByteMS == nil || *e.FirstByteMS < e.UpstreamMS || e.Parent != parent.ID || e.Status != 206 || e.Route != "cdn" {
			t.Errorf("read %+v", e)
		}
	}
	c.local = roundTripFunc(func(*http.Request) (*http.Response, error) { return jsonResp(429, nil), nil })
	if b := c.fetchBlock(ctx, testLocation, idx, total-idx, "warm", "", nil); b != nil || c.status().Reads != 2 {
		t.Fatal("read without permit")
	}
	if e := s.Trace()[0]; e.FirstByteMS != nil || e.Result != "gate_denied" || e.Range != fmt.Sprintf("%d-%d", idx, total-1) {
		t.Fatal("incorrect admission trace")
	}
}

package cd2compat

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func encodeVarint(v uint64) []byte {
	var buf [10]byte
	n := binary.PutUvarint(buf[:], v)
	return buf[:n]
}

func encodeStringField(fieldNum uint64, s string) []byte {
	out := encodeVarint((fieldNum << 3) | 2)
	out = append(out, encodeVarint(uint64(len(s)))...)
	out = append(out, []byte(s)...)
	return out
}

func encodeBoolField(fieldNum uint64, b bool) []byte {
	v := uint64(0)
	if b {
		v = 1
	}
	out := encodeVarint((fieldNum << 3) | 0)
	out = append(out, encodeVarint(v)...)
	return out
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestManagedLinkScopedForwarding(t *testing.T) {
	var admissions []string
	s := NewService(nil, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "127.0.0.1:27111" && r.URL.Path != rpcPrefix+"GetDownloadUrlPath" {
			if r.Header.Get("Authorization") != "" {
				t.Fatal("admission should not receive credentials")
			}
			admissions = append(admissions, r.URL.Path)
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		}
		if r.Header.Get("Authorization") != "Bearer scoped" {
			t.Fatal("caller token lost")
		}
		return &http.Response{StatusCode: 200, ContentLength: int64(len(r.URL.Host)), Header: http.Header{"Content-Type": {"application/grpc-web+proto"}},
			Body: io.NopCloser(bytes.NewBufferString(r.URL.Host))}, nil
	}))
	err := s.UpdateConfig(Config{UpstreamCD2URL: "http://cd2:19798", SourceRoots: []string{"/gy"},
		ManagedLinkPort: 27111, ConfigVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path, host string }{
		{"GetDownloadUrlPath", "/gy/show.mkv", "127.0.0.1:27111"},
		{"GetDownloadUrlPath", "/gy2/show.mkv", "cd2:19798"},
		{"GetSubFiles", "/gy/show.mkv", "cd2:19798"},
		{"FindFileByPath", "/gy/show.mkv", "cd2:19798"},
	} {
		frame := packDataFrame(append(encodeStringField(1, tc.path), encodeBoolField(4, true)...), nil)
		req := httptest.NewRequest("POST", rpcPrefix+tc.method, bytes.NewReader(frame))
		req.Header.Set("Authorization", "Bearer scoped")
		req.Header.Set("Content-Type", "application/grpc-web+proto")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != 200 || w.Body.String() != tc.host {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, w.Code, w.Body.String())
		}
		if tc.host == "127.0.0.1:27111" {
			if w.Header().Get("Connection") == "close" || w.Header().Get("Content-Length") != fmt.Sprint(len(tc.host)) {
				t.Fatalf("bounded link should allow reuse: %v", w.Header())
			}
		} else if w.Header().Get("Connection") != "close" {
			t.Fatalf("pass-through framing changed: %v", w.Header())
		}
	}
	if fmt.Sprint(admissions) != "[/internal/cd2-slot/GetDownloadUrlPath /internal/cd2-slot/GetSubFiles /internal/cd2-slot/FindFileByPath]" {
		t.Fatalf("missing or double admission: %v", admissions)
	}
}

func TestManagedPassthroughFailsClosedWithoutSendSlot(t *testing.T) {
	s := NewService(nil, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "127.0.0.1:27111" {
			t.Fatal("upstream contacted without admission")
		}
		return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
	}))
	if err := s.UpdateConfig(Config{UpstreamCD2URL: "http://cd2:19798", ManagedLinkPort: 27111}); err != nil {
		t.Fatal(err)
	}
	frame := packDataFrame(encodeStringField(2, "/gy/movie.mkv"), nil)
	req := httptest.NewRequest("POST", rpcPrefix+"FindFileByPath", bytes.NewReader(frame))
	req.Header.Set("Authorization", "Bearer demo")
	req.Header.Set("Content-Type", "application/grpc-web+proto")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", w.Code)
	}
}

func TestManagedReplyWithErrorOrUnknownSizeClosesConnection(t *testing.T) {
	for _, tc := range []struct {
		status int
		size   int64
	}{{403, 1}, {200, -1}, {200, 0}, {200, MaxMessageBytes + 1}} {
		s := NewService(nil, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.status, ContentLength: tc.size, Body: http.NoBody}, nil
		}))
		if err := s.UpdateConfig(Config{SourceRoots: []string{"/gy"}, ManagedLinkPort: 27111}); err != nil {
			t.Fatal(err)
		}
		frame := packDataFrame(append(encodeStringField(1, "/gy/test.mkv"), encodeBoolField(4, true)...), nil)
		req := httptest.NewRequest("POST", rpcPrefix+"GetDownloadUrlPath", bytes.NewReader(frame))
		req.Header.Set("Authorization", "Bearer scoped")
		req.Header.Set("Content-Type", "application/grpc-web+proto")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != tc.status || w.Header().Get("Connection") != "close" {
			t.Fatalf("status %d, size %d: %d %v", tc.status, tc.size, w.Code, w.Header())
		}
	}
}

func TestManagedNativeLinksWithoutUpstream(t *testing.T) {
	s := NewService(nil, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "127.0.0.1:27111" {
			t.Fatalf("unexpected upstream %s", r.URL.Host)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: http.NoBody}, nil
	}))
	if err := s.UpdateConfig(Config{SourceRoots: []string{"/gy"}, ManagedLinkPort: 27111}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GetDownloadUrlPath", "/gy/show.mkv", 200},
		{"GetDownloadUrlPath", "/other/show.mkv", 503},
		{"GetSubFiles", "/gy", 503},
	} {
		frame := packDataFrame(append(encodeStringField(1, tc.path), encodeBoolField(4, true)...), nil)
		req := httptest.NewRequest("POST", rpcPrefix+tc.method, bytes.NewReader(frame))
		req.Header.Set("Authorization", "Bearer scoped")
		req.Header.Set("Content-Type", "application/grpc-web+proto")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s %s: got %d", tc.method, tc.path, w.Code)
		}
	}
}

func TestWireArchivePathAndAdvisoryAgentStripping(t *testing.T) {
	reqMsg := append(encodeStringField(1, "/光鸭云盘/Media/Movie.mkv"), encodeBoolField(4, true)...)
	reqFrame := packDataFrame(reqMsg, nil)
	if got := ArchivePath(reqFrame, []string{"/光鸭云盘/Media/"}); got != "/光鸭云盘/Media/Movie.mkv" {
		t.Fatalf("unexpected ArchivePath: %q", got)
	}
	if got := ArchivePath(reqFrame, []string{"/其他/"}); got != "" {
		t.Fatalf("expected non-matching root to return empty, got %q", got)
	}

	replyMsg := append(
		encodeStringField(3, "https://edge1.guangyacdn.com/movie?sig=abc"),
		encodeStringField(4, "AdvisoryUA/1.0")...,
	)
	trailerText := []byte("grpc-status: 0\r\n")
	trailer := make([]byte, FrameHeaderSize+len(trailerText))
	trailer[0] = 0x80
	binary.BigEndian.PutUint32(trailer[1:5], uint32(len(trailerText)))
	copy(trailer[FrameHeaderSize:], trailerText)

	adapted, host := WithoutAdvisoryAgent(packDataFrame(replyMsg, trailer))
	if host != "edge1.guangyacdn.com" {
		t.Fatalf("expected guangyacdn host, got %q", host)
	}
	if bytes.Contains(adapted, []byte("AdvisoryUA/1.0")) {
		t.Fatalf("expected advisory userAgent to be stripped")
	}
	if !bytes.Contains(adapted, []byte("https://edge1.guangyacdn.com/movie?sig=abc")) {
		t.Fatalf("expected directUrl to be preserved")
	}
}

func TestConcurrentPlaybackReusesSingleUpstreamCallAndSharesSQLiteCache(t *testing.T) {
	dir := t.TempDir()
	cache, err := OpenLinkCache(filepath.Join(dir, "links.sqlite3"))
	if err != nil {
		t.Fatalf("OpenLinkCache: %v", err)
	}
	defer func() { _ = cache.Close() }()

	var upstreamHits atomic.Int32
	replyMsg := append(
		encodeStringField(3, "https://node.guangyacdn.com/video.mkv?sig=1"),
		encodeStringField(4, "Browser/1")...,
	)
	replyFrame := packDataFrame(replyMsg, nil)

	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		upstreamHits.Add(1)
		return &http.Response{
			StatusCode: 200,
			Header: http.Header{
				"Content-Type": []string{"application/grpc-web+proto"},
				"Grpc-Status":  []string{"0"},
			},
			Body: io.NopCloser(bytes.NewReader(replyFrame)),
		}, nil
	})

	svc := NewService(cache, tr)
	if err := svc.UpdateConfig(Config{
		Enabled:        false,
		UpstreamCD2URL: "http://cd2.local:19798",
		SourceRoots:    []string{"/光鸭云盘/Media"},
	}); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}
	h := svc.Handler()

	reqMsg := append(encodeStringField(1, "/光鸭云盘/Media/Test.mkv"), encodeBoolField(4, true)...)
	reqFrame := packDataFrame(reqMsg, nil)

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest("POST", rpcPrefix+"GetDownloadUrlPath", bytes.NewReader(reqFrame))
			req.Header.Set("Content-Type", "application/grpc-web+proto")
			req.Header.Set("Authorization", "Bearer tok123")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != 200 {
				t.Errorf("expected 200, got %d", rec.Code)
			}
			if bytes.Contains(rec.Body.Bytes(), []byte("Browser/1")) {
				t.Errorf("expected UA stripped in cached/live response")
			}
		}()
	}
	wg.Wait()

	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("expected exactly 1 upstream CD2 call for 6 concurrent requests, got %d", hits)
	}

	// Sample probe 307 redirect
	probeReq := httptest.NewRequest("GET", "/media/asset?sig=1", nil)
	probeReq.Header.Set("Range", "bytes=0-0")
	probeRec := httptest.NewRecorder()
	h.ServeHTTP(probeRec, probeReq)
	if probeRec.Code != 307 || probeRec.Header().Get("Location") != "http://cd2.local:19798/media/asset?sig=1" {
		t.Fatalf("unexpected probe response: %d %s", probeRec.Code, probeRec.Header().Get("Location"))
	}
}

func TestLongStreamingGetSubFilesSurvivesPastSingleIdleWindow(t *testing.T) {
	pr, pw := io.Pipe()
	go func() {
		defer func() { _ = pw.Close() }()
		for i := 0; i < 3; i++ {
			time.Sleep(55 * time.Millisecond)
			_, _ = pw.Write([]byte("chunk"))
		}
		_, _ = pw.Write([]byte("END"))
	}()

	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Header: http.Header{
				"Content-Type": []string{"application/grpc-web+proto"},
				"Grpc-Status":  []string{"0"},
			},
			Body: pr,
		}, nil
	})
	svc := NewService(nil, tr)
	// Total stream time ~165ms > idleTimeout (120ms), but each chunk arrives within 55ms < 120ms.
	svc.idleTimeout = 120 * time.Millisecond
	if err := svc.UpdateConfig(Config{
		Enabled:        false,
		UpstreamCD2URL: "http://cd2.local:19798",
	}); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}
	req := httptest.NewRequest("POST", rpcPrefix+"GetSubFiles", bytes.NewReader([]byte{0, 0, 0, 0, 0}))
	req.Header.Set("Content-Type", "application/grpc-web+proto")
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != "chunkchunkchunkEND" {
		t.Fatalf("expected full stream, got code=%d body=%q", rec.Code, rec.Body.String())
	}
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pickFreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestOverlappingPortSwitchesKeepOnlyFinalPortAndCleanOnDisable(t *testing.T) {
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		pr, pw := io.Pipe()
		go func() {
			defer func() { _ = pw.Close() }()
			select {
			case <-inFlightStarted:
			default:
				close(inFlightStarted)
			}
			<-releaseInFlight
			_, _ = pw.Write([]byte("done"))
		}()
		return &http.Response{
			StatusCode: 200,
			Header: http.Header{
				"Content-Type": []string{"application/grpc-web+proto"},
				"Grpc-Status":  []string{"0"},
			},
			Body: pr,
		}, nil
	})

	svc := NewService(nil, tr)
	defer func() { _ = svc.UpdateConfig(Config{Enabled: false}) }()

	portA := pickFreePort(t)
	portB := pickFreePort(t)
	portC := pickFreePort(t)

	if err := svc.UpdateConfig(Config{Enabled: true, ListenHost: "127.0.0.1", ListenPort: portA, UpstreamCD2URL: "http://cd2.local:19798"}); err != nil {
		t.Fatalf("bind A: %v", err)
	}

	// Start an active GetSubFiles stream on port A so shutting down A blocks until releaseInFlight is closed.
	reqDone := make(chan struct{})
	var reqStatus atomic.Int32
	go func() {
		defer close(reqDone)
		req, _ := http.NewRequest("POST", fmt.Sprintf("http://127.0.0.1:%d%sGetSubFiles", portA, rpcPrefix), bytes.NewReader([]byte{0, 0, 0, 0, 0}))
		req.Header.Set("Content-Type", "application/grpc-web+proto")
		req.Header.Set("Authorization", "Bearer test-overlap-token")
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err == nil && resp != nil {
			reqStatus.Store(int32(resp.StatusCode))
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
	}()
	select {
	case <-inFlightStarted:
	case <-reqDone:
		t.Fatalf("GetSubFiles request ended before reaching upstream (status=%d)", reqStatus.Load())
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for GetSubFiles request to reach upstream")
	}

	// Switch A -> B (blocks in A.Shutdown), then while waiting switch to C.
	bDone := make(chan error, 1)
	go func() {
		bDone <- svc.UpdateConfig(Config{Enabled: true, ListenHost: "127.0.0.1", ListenPort: portB, UpstreamCD2URL: "http://cd2.local:19798"})
	}()
	time.Sleep(50 * time.Millisecond)

	if err := svc.UpdateConfig(Config{Enabled: true, ListenHost: "127.0.0.1", ListenPort: portC, UpstreamCD2URL: "http://cd2.local:19798"}); err != nil {
		t.Fatalf("bind C: %v", err)
	}
	if st := svc.Status(); !st.Running || st.BoundPort != portC {
		t.Fatalf("expected C (%d) to be bound immediately, got %+v", portC, st)
	}

	// Release A's stream so B's Shutdown completes; B must NOT overwrite C or bind port B.
	close(releaseInFlight)
	<-reqDone
	if err := <-bDone; err != nil {
		t.Fatalf("B switch error: %v", err)
	}

	if st := svc.Status(); !st.Running || st.BoundPort != portC {
		t.Fatalf("expected only C (%d) active after B finishes, got %+v", portC, st)
	}
	client := &http.Client{Timeout: 500 * time.Millisecond}
	if resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", portB)); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("port B (%d) must not be listening", portB)
	}
	respC, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", portC))
	if err != nil || respC.StatusCode != 200 {
		t.Fatalf("port C (%d) should be healthy, err=%v", portC, err)
	}
	_ = respC.Body.Close()

	// Disable CD2 compat -> all ports must stop listening.
	if err := svc.UpdateConfig(Config{Enabled: false}); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", portC)); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("port C (%d) still listening after disable", portC)
	}
}

func TestStaleConfigVersionDoesNotOverwriteNewerPort(t *testing.T) {
	svc := NewService(nil, nil)
	defer func() { _ = svc.UpdateConfig(Config{Enabled: false, ConfigVersion: 10}) }()

	portB := pickFreePort(t)
	portC := pickFreePort(t)

	// Newer config C (version 2) arrives first.
	if err := svc.UpdateConfig(Config{
		Enabled: true, ListenHost: "127.0.0.1", ListenPort: portC,
		UpstreamCD2URL: "http://cd2.local:19798", SourceRoots: []string{"/new/"}, ConfigVersion: 2,
	}); err != nil {
		t.Fatalf("bind C: %v", err)
	}
	// Stale config B (version 1) arrives late -> must be ignored without touching C.
	if err := svc.UpdateConfig(Config{
		Enabled: true, ListenHost: "127.0.0.1", ListenPort: portB,
		UpstreamCD2URL: "http://cd2.local:19798", SourceRoots: []string{"/old/"}, ConfigVersion: 1,
	}); err != nil {
		t.Fatalf("stale B returned error: %v", err)
	}
	// Same version (2) with different SourceRoots -> must also be ignored.
	if err := svc.UpdateConfig(Config{
		Enabled: true, ListenHost: "127.0.0.1", ListenPort: portC,
		UpstreamCD2URL: "http://cd2.local:19798", SourceRoots: []string{"/old/"}, ConfigVersion: 2,
	}); err != nil {
		t.Fatalf("same-ver different roots returned error: %v", err)
	}
	st := svc.Status()
	if !st.Running || st.BoundPort != portC || len(st.SourceRoots) != 1 || st.SourceRoots[0] != "/new/" {
		t.Fatalf("expected C (%d, /new/) to remain active, got %+v", portC, st)
	}

	// Disable with version 3, then replay a legacy version 0 enable -> must NOT reopen listener.
	if err := svc.UpdateConfig(Config{Enabled: false, ConfigVersion: 3}); err != nil {
		t.Fatalf("disable v3: %v", err)
	}
	if err := svc.UpdateConfig(Config{
		Enabled: true, ListenHost: "127.0.0.1", ListenPort: portB,
		UpstreamCD2URL: "http://cd2.local:19798", ConfigVersion: 0,
	}); err != nil {
		t.Fatalf("stale v0 enable returned error: %v", err)
	}
	if st2 := svc.Status(); st2.Running {
		t.Fatalf("stale version 0 enable reopened disabled listener: %+v", st2)
	}
}

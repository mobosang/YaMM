package cd2compat

import (
	"bytes"
	"encoding/binary"
	"io"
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

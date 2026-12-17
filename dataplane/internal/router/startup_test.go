package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testLocation = "https://test.guangyacdn.com/stream?sig=hidden"

func syntheticMP4(total, idx int64) []byte {
	head := make([]byte, startupHead)
	binary.BigEndian.PutUint32(head, 16)
	copy(head[4:], "ftyp")
	binary.BigEndian.PutUint32(head[16:], 1)
	copy(head[20:], "mdat")
	binary.BigEndian.PutUint64(head[24:], uint64(idx-16))
	return head
}

func syntheticCDN(t *testing.T, head []byte, total int64) http.RoundTripper {
	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		start, end, ok := singleRange(http.Header{"Range": r.Header.Values("Range")})
		if start == startupHead && r.Header.Get("If-Match") != "\"v1\"" {
			t.Error("continuation lost strong validator")
		}
		if !ok || r.URL.String() != testLocation || start > end || end >= total || r.Method != "GET" ||
			r.Header.Get("Authorization")+r.Header.Get("Cookie")+r.Header.Get("X-Emby-Token") != "" {
			t.Error("unexpected CDN request or leaked private headers")
			return jsonResp(400, nil), nil
		}
		n := end - start + 1
		if n > startupIndex {
			t.Error("unexpected large read")
			return jsonResp(400, nil), nil
		}
		data := make([]byte, n)
		for i := range data {
			pos := start + int64(i)
			if pos < int64(len(head)) {
				data[i] = head[pos]
			} else {
				data[i] = byte(pos % 251)
			}
		}
		return &http.Response{StatusCode: 206, Header: http.Header{
			"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", start, end, total)},
			"Content-Type":  {"video/mp4"}, "Etag": {`"v1"`},
		}, ContentLength: n, Body: io.NopCloser(bytes.NewReader(data))}, nil
	})
}

func redirect() *http.Response {
	resp := jsonResp(302, nil)
	resp.Header.Set("Location", testLocation)
	return resp
}

func TestStartupWarmAndAuthenticatedPlayback(t *testing.T) {
	var heads, auth, lookups, permits atomic.Int32
	local := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "127.0.0.1:14567" {
			if r.Method != "POST" || r.Header.Get("X-Emby-Token") != "" {
				t.Error("invalid gate request")
			}
			if r.URL.Path != "/internal/startup/idle" && r.URL.Path != "/internal/startup/block" {
				permits.Add(1)
			}
			return jsonResp(204, nil), nil
		}
		if r.URL.Host != "nova" {
			t.Errorf("unwanted hop %s", r.URL.Host)
		}
		if r.URL.Path == "/emby/Items" {
			lookups.Add(1)
			if r.Header.Get("X-Emby-Token") != "lookup-secret" {
				t.Error("missing lookup key")
			}
			return jsonResp(200, itemsResponseDTO{Items: []itemDTO{{ID: "123", Path: "/gy/a.strm",
				MediaSources: []mediaSourceDTO{{ID: "ver", Path: "/Videos/123/original"}}}}}), nil
		}
		if r.Header.Get("X-Emby-Token") != "user" {
			return jsonResp(403, nil), nil
		}
		if r.Method == "HEAD" {
			heads.Add(1)
			if r.URL.Path != "/emby/Videos/123/original" || r.URL.Query().Get("MediaSourceId") != "ver" || r.Header.Get("Range") != "bytes=0-" {
				t.Error("incorrect warm target")
			}
			return redirect(), nil
		}
		if strings.Contains(r.URL.Path, "Videos") {
			auth.Add(1)
			return redirect(), nil
		}
		return jsonResp(200, nil), nil
	})
	s := NewService(local)
	if err := s.UpdateConfig(Config{DirectUpstream: "http://nova", DefaultUpstream: "http://115", DirectPrefixes: []string{"/gy"}, NovaAPIKey: "lookup-secret"}); err != nil {
		t.Fatal(err)
	}
	c := newStartupCache(14567, local)
	defer c.close()
	const total, idx = 603799825, 602622102
	c.cdn = syntheticCDN(t, syntheticMP4(total, idx), total)
	s.snap.startup = c
	h := s.Handler()
	do := func(path, token, span string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("X-Emby-Token", token)
		if span != "" {
			req.Header.Set("Range", span)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	const path = "/emby/Videos/123/original?MediaSourceId=ver"
	if do("/emby/Users/abc/Items/123", "denied", "").Code != 403 || heads.Load() != 0 {
		t.Fatal("warmed denied item")
	}
	do("/emby/Users/abc/Items/123", "user", "")
	do("/emby/Items/123/PlaybackInfo?MediaSourceId=ver", "user", "")
	deadline := time.Now().Add(2 * time.Second)
	for c.status().Bytes != startupHead+total-idx && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if heads.Load() != 1 || lookups.Load() != 1 || permits.Load() != 2 || c.status().Links != 1 {
		t.Fatalf("requests HEAD=%d lookup=%d admits=%d stats=%+v", heads.Load(), lookups.Load(), permits.Load(), c.status())
	}
	if w := do(path, "user", "bytes=0-262143"); w.Code != 206 || w.Header().Get("Location") != "" || !bytes.Equal(w.Body.Bytes(), syntheticMP4(total, idx)) {
		t.Fatal("warm head not reused")
	}
	if w := do(path, "user", "bytes=602622102-"); w.Code != 206 || w.Body.Len() != total-idx || w.Body.Bytes()[0] != byte(idx%251) {
		t.Fatal("wrong index")
	}
	if w := do(path, "denied", "bytes=0-262143"); w.Code != 403 {
		t.Fatal("cache bypassed auth")
	}
	if w := do(path, "user", "bytes=262144-"); w.Code != 302 || w.Header().Get("Location") != testLocation {
		t.Fatal("normal range must stay direct")
	}
	if c.status().Hits != 2 || auth.Load() != 3 || permits.Load() != 2 {
		t.Fatal("expected 3 authorizations and 2 local hits")
	}
	events := s.Trace()
	var headsSeen, cacheHits, bypass int
	for _, e := range events {
		switch e.Kind {
		case "warm_head":
			if e.Result != "link_ready" || e.Parent == 0 || e.Route != "direct" {
				t.Fatalf("unlinked warmup %+v", e)
			}
			headsSeen++
		case "stream":
			if e.UpstreamStatus == 302 && e.Status == 206 {
				cacheHits++
			} else if e.Status == 302 && e.FirstByteMS == nil {
				bypass++
			}
		}
	}
	if headsSeen != 1 || cacheHits != 2 || bypass != 1 {
		t.Fatalf("trace misclassified requests %+v", events)
	}
	s.ClearCache()
	if c.ctx.Err() == nil || s.Status().Startup.Bytes != 0 {
		t.Fatal("cache survived clear")
	}
}

func allowReads(t *testing.T, head []byte, total int64) *startupCache {
	c := newStartupCache(14567, roundTripFunc(func(r *http.Request) (*http.Response, error) { return jsonResp(204, nil), nil }))
	t.Cleanup(c.close)
	c.cdn = syntheticCDN(t, head, total)
	return c
}

func TestStartupOpenRangeContinuationAndCancelledSeek(t *testing.T) {
	const total, idx = 800000, 760000
	head := syntheticMP4(total, idx)
	c := allowReads(t, head, total)
	var key [32]byte
	c.block(context.Background(), key, testLocation, 0, startupHead, "warm")
	resp := redirect()
	if !c.serveRange(context.Background(), resp, key, testLocation, 0, -1) || resp.ContentLength != total {
		t.Fatal("open range not preserved")
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || len(data) != total || !bytes.Equal(data[:startupHead], head) || data[startupHead] != byte(startupHead%251) || data[total-1] != byte((total-1)%251) {
		t.Fatalf("truncated %d %v", len(data), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resp = redirect()
	if !c.serveRange(ctx, resp, key, testLocation, 0, -1) {
		t.Fatal("no cached head")
	}
	if _, err := io.CopyN(io.Discard, resp.Body, startupHead); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := resp.Body.Read(make([]byte, 1)); err == nil {
		t.Fatal("missing cancellation")
	}
	resp.Body.Close()
	if c.status().Reads != 2 {
		t.Fatal("unexpected continuation after seek")
	}
}

func TestStartupLargeMP4SubtitleLocalityAndCoalescing(t *testing.T) {
	const total, idx = 8908023360, 8898297809
	c := allowReads(t, syntheticMP4(total, idx), total)
	ctx := context.Background()
	key := sha256.Sum256([]byte("scoped"))
	c.block(ctx, key, testLocation, 0, startupHead, "warm")
	if c.serveRange(ctx, redirect(), key, testLocation, idx, -1) {
		t.Fatal("large index must pass through")
	}
	var wg sync.WaitGroup
	for _, pos := range []int64{8890763496, 8890763095, 8890763500, 8890768741, 8890768733} {
		wg.Add(1)
		go func(start int64) {
			defer wg.Done()
			resp := redirect()
			if !c.serveRange(ctx, resp, key, testLocation, start, -1) {
				t.Error("missing subtitle block")
				return
			}
			defer resp.Body.Close()
			b := make([]byte, 100)
			if _, err := io.ReadFull(resp.Body, b); err != nil || b[0] != byte(start%251) || b[99] != byte((start+99)%251) || resp.ContentLength != total-start {
				t.Error("misaligned subtitle block")
			}
		}(pos)
	}
	wg.Wait()
	if st := c.status(); st.Reads != 2 || st.Hits != 4 || st.Bytes != startupHead+startupBlock {
		t.Fatalf("wanted 1 shared block: %+v", st)
	}
}

func TestStartupFailClosed(t *testing.T) {
	for _, raw := range []string{"http://a.guangyacdn.com/v", "https://guangyacdn.com.bad/v", "https://a.guangyacdn.com:444/v", "https://user@a.guangyacdn.com/v", "/local"} {
		r := redirect()
		r.Header.Set("Location", raw)
		if cdnLocation(r) != "" {
			t.Error("unsafe redirect")
		}
	}
	for _, span := range []string{"bytes=0-1,2-5", "bytes=-4", "invalid", "bytes=4-3", "bytes=99999999999999999999-"} {
		if _, _, ok := singleRange(http.Header{"Range": {span}}); ok {
			t.Error("unsupported range")
		}
	}
	if _, _, ok := singleRange(http.Header{"Range": {"bytes=0-"}, "If-Range": {"e"}}); ok {
		t.Error("conditional should bypass")
	}
	c := allowReads(t, syntheticMP4(500000, 400000), 500000)
	do := func() {
		c.block(context.Background(), [32]byte{}, testLocation, 0, startupHead, "warm")
		resp := redirect()
		if c.serveRange(context.Background(), resp, [32]byte{}, testLocation, 0, -1) || resp.StatusCode != 302 || resp.Header.Get("Location") != testLocation || c.status().Bytes != 0 {
			t.Fatal("expected unchanged redirect")
		}
	}
	for _, code := range []int{200, 302, 206, 416} {
		c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			resp := jsonResp(code, nil)
			resp.Header.Set("Content-Range", "bytes 1-262144/500000")
			return resp, nil
		})
		do()
	}
	c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) { return jsonResp(503, nil), nil })
	c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		t.Error("request without admission")
		return nil, context.Canceled
	})
	do()
	if fileKey([32]byte{1}, testLocation) == fileKey([32]byte{2}, testLocation) || fileKey([32]byte{}, testLocation) == fileKey([32]byte{}, testLocation+"2") {
		t.Fatal("identity collision")
	}
}

func TestColdStartDoesNotWaitForWarmup(t *testing.T) {
	c := allowReads(t, syntheticMP4(500000, 400000), 500000)
	key := [32]byte{}
	for _, pending := range []bool{false, true} {
		if pending {
			c.loading[blockKey{key, 0}] = newBlockLoad()
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp := redirect()
		ok := c.serveRange(ctx, resp, key, testLocation, 0, -1)
		if ok || ctx.Err() != nil || c.status().Reads != 0 || resp.StatusCode != 302 {
			t.Error("cold start blocked or duplicated I/O")
		}
		cancel()
	}
}

func TestStartupIndexes(t *testing.T) {
	// Segment (unknown size), SeekHead, Seek, SeekID(Cues), SeekPosition.
	head := []byte{0x1a, 0x45, 0xdf, 0xa3, 0x80, 0x18, 0x53, 0x80, 0x67, 0xff, 0x11, 0x4d, 0x9b, 0x74, 0x90, 0x4d, 0xbb, 0x8d, 0x53, 0xab, 0x84, 0x1c, 0x53, 0xbb, 0x6b, 0x53, 0xac, 0x83, 0x06, 0x1a, 0x80}
	if got := tailIndex(head, 500000); got != 400010 {
		t.Fatalf("cues at %d", got)
	}
	for i := 0; i < len(head)-1; i++ {
		if got := tailIndex(head[:i], 500000); got != 0 {
			t.Fatalf("truncated MKV at %d", i)
		}
	}
	for _, v := range []int64{0, 16, 260000, 510000} {
		if idx := tailIndex(syntheticMP4(500000, v), 500000); idx != 0 {
			t.Errorf("invalid mdat %d", v)
		}
	}
}

func TestStartupSkipsListsUnknownVersionsAndOtherSources(t *testing.T) {
	prefixes := []string{"/gy/"}
	gy := mediaSourceDTO{ID: "gy", Path: "/gy/item", Container: "isobmff", Size: 8908023360}
	other := mediaSourceDTO{ID: "other", Path: "/115/video.mkv"}
	item := itemDTO{ID: "1", Path: "/gy/item", Type: "Episode", MediaSources: []mediaSourceDTO{gy, other}}
	if item.startupSource("", prefixes) != "" || item.startupSource("bad", prefixes) != "" || item.startupSource("gy", prefixes) != "gy" {
		t.Fatal("ambiguous version selected")
	}
	item.MediaSources = []mediaSourceDTO{other}
	if item.startupSource("", prefixes) != "" {
		t.Fatal("used item prefix for different version")
	}
	item.MediaSources = []mediaSourceDTO{gy}
	item.Type = "Series"
	if item.startupSource("", prefixes) != "" {
		t.Fatal("warmed a series root")
	}
	item.Type = "Movie"
	item.MediaSources[0].Container = "mp3"
	if item.startupSource("", prefixes) != "" {
		t.Fatal("warmed non-video")
	}
}

func TestStartupCapAndExpiry(t *testing.T) {
	c := allowReads(t, nil, 0)
	now := time.Now()
	data := make([]byte, startupIndex)
	for i := 0; i < 24; i++ {
		c.storeLocked(blockKey{start: int64(i)}, &mediaBlock{data: data, expires: now.Add(time.Minute + time.Duration(i))})
	}
	if c.size != startupCapacity || len(c.entries) != 16 || c.entries[blockKey{start: 7}] != nil {
		t.Fatal("unbounded cache or wrong eviction")
	}
	c.entries[blockKey{start: 8}].expires = now
	if c.status().Bytes != startupCapacity-startupIndex {
		t.Fatal("expired entries still counted")
	}
}

func TestStartupLoopbackAdmissionUsesEmptyPost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Length") != "0" || r.Method != "POST" || r.URL.Path != "/internal/startup/stream" {
			t.Error("invalid framing")
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	port, _ := strconv.Atoi(strings.Split(srv.URL, ":")[2])
	c := newStartupCache(port, http.DefaultTransport)
	defer c.close()
	if !c.admit(context.Background(), "stream") {
		t.Fatal("admission failed")
	}
}

func singleRange(h http.Header) (int64, int64, bool) {
	span := parseStartupRange(h)
	return span.start, span.end, span.reason == "" && span.suffix == 0
}

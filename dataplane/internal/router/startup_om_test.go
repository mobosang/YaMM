package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestOneMediaLocalAndPartialRangeReuse(t *testing.T) {
	const total, idx = 800000, 760000
	head := syntheticMP4(total, idx)
	for _, have := range []int64{startupHead, 16384} {
		c := allowReads(t, head, total)
		key := [32]byte{1}
		cdn := c.cdn
		c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/internal/startup/block" {
				return jsonResp(204, nil), nil
			}
			if r.Header.Get("X-YaMM-Signature") != fmt.Sprintf("%x", sha256.Sum256([]byte(testLocation))) || r.Header.Get("X-Emby-Token") != "" || r.Header.Get("X-YaMM-Range") != "0-262143" {
				t.Fatal("not scoped to exact local range")
			}
			return &http.Response{StatusCode: 206, Header: http.Header{"Content-Range": {fmt.Sprintf("bytes 0-%d/%d", have-1, total)}, "Etag": {"\"v1\""}}, ContentLength: have, Body: io.NopCloser(bytes.NewReader(head[:have]))}, nil
		})
		c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Range") != fmt.Sprintf("bytes=%d-262143", have) || r.Header.Get("If-Match") != "\"v1\"" {
				t.Fatal("redownloaded probe prefix or mixed validators")
			}
			return cdn.RoundTrip(r)
		})
		trace := newPlayTrace().request(httptest.NewRequest("GET", "/videos/123/original", nil), "stream", "123", "v1", time.Now())
		ctx := trace.context(context.Background())
		if have < startupHead {
			c.block(ctx, key, testLocation, 0, startupHead, "warm")
		}
		response := redirect()
		if !c.serveRange(ctx, response, key, testLocation, 0, startupHead-1) {
			t.Fatal("not reused")
		}
		data, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || !bytes.Equal(data, head) || trace.OMBytes != have || (c.status().Reads == 0) != (have == startupHead) {
			t.Fatalf("bad local result: %d %+v", have, c.status())
		}
	}
}

func TestProbeCannotMixVersionsOrCorruptRanges(t *testing.T) {
	c := allowReads(t, nil, 0)
	for _, cr := range []string{"bytes 2-4/900000", "bytes 0-2/2", "bytes 0-2/900000"} {
		c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 206, Header: http.Header{"Content-Range": {cr}, "Etag": {"\"old\""}}, ContentLength: 3, Body: io.NopCloser(bytes.NewReader([]byte("bad")))}, nil
		})
		if b := c.localBlock(context.Background(), testLocation, 0, 3, "\"new\""); b != nil {
			t.Fatal("stale range")
		}
	}
}

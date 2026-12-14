package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestLargeLayoutEarlyRedirectAndOverlappedIndex(t *testing.T) {
	const total, cues = 120000000, 119999000
	const hint = "120000000:57562520:57561512:119999000"
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprint("truncated=", truncated), func(t *testing.T) {
			head := attachmentHead(1000, 57561512, cues)
			c := allowReads(t, head, total)
			scope := [32]byte{5}
			key := fileKey(scope, testLocation)
			var writes, slots atomic.Int32
			c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == "HEAD" {
					return redirect(), nil
				}
				switch r.URL.Path {
				case "/internal/startup/layout":
					writes.Add(1)
					if r.Header.Get("X-YaMM-Signature") != fmt.Sprintf("%x", sha256.Sum256([]byte(testLocation))) ||
						r.Header.Get("X-YaMM-Layout") != hint || r.Header.Get("ETag") != `"v1"` ||
						r.Header.Get("X-Emby-Token") != "" || r.ContentLength != 0 {
						t.Error("wrong layout or leaked credential")
					}
				case "/internal/startup/warm":
					slots.Add(1)
				}
				return jsonResp(204, nil), nil
			})
			reader, writer := io.Pipe()
			defer writer.Close()
			upstream := c.cdn
			indexStarted := make(chan struct{})
			c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				resp, err := upstream.RoundTrip(r)
				if r.Header.Get("Range") == "bytes=0-262143" {
					resp.Body.Close()
					resp.Body = reader
				} else {
					if r.Header.Get("If-Match") != `"v1"` {
						t.Error("missing ETag")
					}
					close(indexStarted)
				}
				return resp, err
			})
			done := make(chan struct{})
			go func() { defer close(done); c.warm("http://nova", "1", "v1", "user", scope, nil) }()
			if _, err := writer.Write(head[:16384]); err != nil {
				t.Fatal(err)
			}
			select {
			case <-indexStarted:
			case <-time.After(time.Second):
				t.Fatal("index waited for the end of the head")
			}
			trace := newPlayTrace().request(httptest.NewRequest("GET", "/videos/1/original", nil), "stream", "1", "v1", time.Now())
			resp := redirect()
			if c.serveRange(trace.context(context.Background()), resp, key, testLocation, 0, -1) ||
				trace.Layout != "early" || trace.Result != "attachment_direct" || resp.StatusCode != 302 || writes.Load() != 0 {
				t.Fatal("incomplete head must allow a redirect only")
			}
			resp.Body.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			short := redirect()
			if c.serveRange(ctx, short, key, testLocation, 0, 1023) {
				t.Error("served an unverified prefix")
			}
			short.Body.Close()
			cancel()
			if !truncated {
				if _, err := writer.Write(head[16384:]); err != nil {
					t.Fatal(err)
				}
			}
			writer.Close()
			<-done
			var expected int32 = 1
			if truncated {
				expected = 0
				if c.status().Bytes != 0 {
					t.Fatal("speculative index survived a truncated header")
				}
			}
			if writes.Load() != expected || c.status().Reads != 2 || slots.Load() != 2 {
				t.Fatalf("wrong number of writes or ungated reads: %d %d %d", writes.Load(), c.status().Reads, slots.Load())
			}
			r := redirect()
			defer r.Body.Close()
			if c.serveRange(context.Background(), r, key, testLocation, cues, -1) == truncated {
				t.Fatal("index should only be served after successful head validation")
			}
		})
	}
}

func TestSavedLayoutRewarmsOnlyVerifiedIndex(t *testing.T) {
	const total, cues = 120000000, 119999000
	for _, mismatch := range []bool{false, true} {
		c := allowReads(t, nil, total)
		scope := [32]byte{1}
		key := fileKey(scope, testLocation)
		c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == "HEAD" {
				return redirect(), nil
			}
			if r.URL.Path == "/internal/startup/layout" {
				t.Error("rewrote old hint")
			}
			resp := jsonResp(204, nil)
			if r.Header.Get("X-YaMM-Range") == "0-262143" {
				resp.Header.Set("X-YaMM-Layout", "120000000:57562520:57561512:119999000")
				resp.Header.Set("ETag", `"v1"`)
			}
			return resp, nil
		})
		upstream := c.cdn
		c.cdn = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Range") != "bytes=119999000-119999999" || r.Header.Get("If-Match") != `"v1"` {
				t.Error("unexpected upstream request")
			}
			resp, err := upstream.RoundTrip(r)
			if mismatch {
				resp.Header.Set("ETag", `"other"`)
			}
			return resp, err
		})
		c.warm("http://nova", "1", "v1", "user", scope, nil)
		trace := newPlayTrace().request(httptest.NewRequest("GET", "/videos/1/original", nil), "stream", "1", "v1", time.Now())
		for _, end := range []int64{-1, 8191} {
			r := redirect()
			if c.serveRange(trace.context(context.Background()), r, key, testLocation, 0, end) || r.StatusCode != 302 ||
				trace.Layout != "saved" || trace.Result != "attachment_direct" {
				t.Error("layout must not act as media data")
			}
			r.Body.Close()
		}
		r := redirect()
		if c.serveRange(context.Background(), r, key, testLocation, cues, -1) == mismatch || c.status().Reads != 1 {
			t.Fatal("wrong index result")
		}
		if !mismatch {
			got, err := io.ReadAll(r.Body)
			if err != nil || len(got) != total-cues || !bytes.Equal(got[:2], []byte{cues % 251, (cues + 1) % 251}) {
				t.Error("bad index")
			}
		}
		r.Body.Close()
	}
}

func TestSavedLayoutRejectsMalformedOffsets(t *testing.T) {
	for _, s := range []string{"", "x:1:2:3", "120000000:57562520:57561512:119999000:x",
		"120000000:57562520:57561512:119000", "120000000:57562520:57561512:120000000",
		"120000000:57562520:57561512:100000001", "120000000:57562520:57562520:0",
		"120000000:57562520:0:0", "9223372036854775808:57562520:57561512:0"} {
		h := http.Header{}
		h.Set("X-YaMM-Layout", s)
		if savedLayout(h) != nil {
			t.Fatalf("accepted %q", s)
		}
	}
}

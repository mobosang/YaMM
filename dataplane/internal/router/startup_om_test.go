package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDetailDenialKeepsOnlyGlobalThrottle(t *testing.T) {
	c := allowReads(t, nil, 0)
	c.local = roundTripFunc(func(*http.Request) (*http.Response, error) { return jsonResp(503, nil), nil })
	scope := [32]byte{1}
	if !c.beginWarm(scope) {
		t.Fatal("first attempt blocked")
	}
	c.warm("http://nova", "1", "v1", "user", scope, nil)
	if c.beginWarm(scope) {
		t.Fatal("lost global throttle")
	}
	c.lastWarm = time.Now().Add(-3 * time.Second)
	if !c.beginWarm(scope) {
		t.Fatal("denied attempt suppressed later PlaybackInfo")
	}
}

func TestMKVDetailLocalSeekReplay(t *testing.T) {
	// Synthetic 32 KiB heads matching three observed Segment and Cues offsets.
	secondary, err := hex.DecodeString("114D9B74CE4DBB8C53AB841549A96653AC8210034DBB8C53AB841654AE6B53AC82108A4DBB8E53AB841C53BB6B53AC84D7E759C54DBB8E53AB841254C36753AC84D7EC1DCB4DBB8B53AB841043A77053AC8145")
	if err != nil || len(secondary) != 83 {
		t.Fatal("invalid secondary table fixture")
	}
	for _, tc := range []struct {
		name        string
		total, tail int64
		indirect    bool
	}{
		{"direct1", 12531935233, 107158, false}, {"direct2", 10584784636, 122634, false},
		{"secondary", 3622579197, 315908, true}, {"missing", 3622579197, 0, true},
		{"stale", 3622579197, 0, true}, {"truncated", 3622579197, 0, true},
		{"short", 3622579197, 315908, true}, {"selfFirst", 3622579197, 315908, true},
		{"after", 3622579197, 200, true}, {"inside", 3622579197, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := make([]byte, 32<<10)
			if tc.name == "short" {
				head = head[:16<<10]
			}
			copy(head, []byte{0x1a, 0x45, 0xdf, 0xa3, 0xa3})
			binary.BigEndian.PutUint32(head[40:], mkvSegment)
			binary.BigEndian.PutUint64(head[44:], 1<<56|uint64(tc.total-52))
			copy(head[52:], []byte{0x11, 0x4d, 0x9b, 0x74, 0x95, 0x4d, 0xbb, 0x92, 0x53, 0xab, 0x84})
			target, pos := uint32(mkvCues), tc.total-tc.tail
			table := bytes.Clone(secondary)
			if tc.indirect {
				target, pos = mkvSeekHead, tc.total-83
				if tc.name == "after" || tc.name == "inside" {
					pos = tc.total - 512
					cues := tc.total - tc.tail
					if tc.name == "inside" {
						cues = pos + 10
					}
					field := bytes.Index(table, []byte{0xd7, 0xe7, 0x59, 0xc5})
					binary.BigEndian.PutUint32(table[field:], uint32(cues-52))
				}
			}
			binary.BigEndian.PutUint32(head[63:], target)
			copy(head[67:], []byte{0x53, 0xac, 0x88})
			binary.BigEndian.PutUint64(head[70:], uint64(pos-52))
			if tc.name == "selfFirst" {
				copy(head[78:], head[57:78])
				head[56] += 21
				binary.BigEndian.PutUint64(head[70:], 0)
			}
			c := allowReads(t, head, tc.total)
			c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/internal/startup/warm" {
					return jsonResp(204, nil), nil
				}
				start, data, tag := int64(0), head, `"v1"`
				switch r.Header.Get("X-YaMM-Range") {
				case "0-262143":
				case fmt.Sprintf("%d-%d", pos, tc.total-1):
					if r.Header.Get("If-Match") != tag {
						t.Fatal("missing validator")
					}
					start, data = pos, table
					switch tc.name {
					case "missing":
						return jsonResp(204, nil), nil
					case "stale":
						tag = `"v2"`
					case "truncated":
						data = data[:80]
					}
				default:
					t.Fatalf("unexpected request %s", r.URL.Path)
				}
				n := int64(len(data))
				return &http.Response{StatusCode: 206, Header: http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", start, start+n-1, tc.total)}, "Etag": {tag}}, ContentLength: n, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})
			ctx, key := context.Background(), [32]byte{1}
			wantReads, wantLength := 0, len(head)
			if tc.name == "short" {
				wantReads, wantLength = 1, startupHead
			}
			b, _ := c.block(ctx, key, testLocation, 0, startupHead, "warm")
			if b == nil || int(c.status().Reads) != wantReads || len(b.data) != wantLength {
				t.Fatal("unexpected head read")
			}
			if tc.tail > 0 && b.index != tc.total-tc.tail {
				t.Fatalf("wrong Cues %d", b.index)
			}
			resp := redirect()
			if c.serveRange(ctx, resp, key, testLocation, 0, -1) != (tc.tail > 0) {
				t.Fatal("wrong fallback")
			}
			resp.Body.Close()
		})
	}
}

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

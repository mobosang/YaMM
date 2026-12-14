package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func p2Response(data []byte, first, total int64) *http.Response {
	resp := &http.Response{StatusCode: 200, Header: make(http.Header), ContentLength: int64(len(data)), Body: io.NopCloser(bytes.NewReader(data))}
	resp.Header.Set("X-YaMM-P2", fmt.Sprintf("%d:%d:%x", total, first, sha256.Sum256(data)))
	return resp
}

func p2Sample(size int64) ([]byte, int64, int64) {
	first := 256 + 8 + size
	total := first + 65536
	data := attachmentHead(256, 32, total-1000)[:256+8+32]
	data = append(data, 0xec)
	data = binary.BigEndian.AppendUint32(data, 0x10000000|uint32(first-int64(len(data))-4))
	return data, first, total
}

func TestP2AttachmentStartAtHeaderLimit(t *testing.T) {
	for _, start := range []int{startupHead - 8, startupHead - 7, startupHead - 1, startupHead, startupHead + 1} {
		first := int64(start) + 8 + (8 << 20)
		total := first + 65536
		data := make([]byte, start+8+32)
		copy(data, attachmentHead(256, 32, total-1000)[:41])
		binary.BigEndian.PutUint32(data[37:], 0x10000000|uint32(start-41))
		binary.BigEndian.PutUint32(data[start:], 0x1941a469)
		binary.BigEndian.PutUint32(data[start+4:], 0x10000000|32)
		data = append(data, 0xec)
		data = binary.BigEndian.AppendUint32(data, 0x10000000|uint32(first-int64(len(data))-4))
		resp := p2Response(data, first, total)
		got := verifiedP2(resp)
		resp.Body.Close()
		if (got != nil) != (start <= startupHead) {
			t.Errorf("start %d: accepted=%v", start, got != nil)
		}
	}
}

func TestP2LargeFontRanges(t *testing.T) {
	for _, size := range []int64{60 << 20, 100 << 20, (100 << 20) + 1, 128 << 20, 200 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			data, first, total := p2Sample(size)
			c := allowReads(t, nil, total)
			var permits int
			c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/block") {
					if r.Header.Get("X-YaMM-P2") != "1" || r.Header.Get("X-YaMM-Signature") == "" {
						t.Fatal("missing local binding")
					}
					return p2Response(data, first, total), nil
				}
				permits++
				return jsonResp(204, nil), nil
			})
			key := [32]byte{1}
			ctx := context.Background()
			get := func(start, end int64) io.ReadCloser {
				resp := redirect()
				resp.Header.Set("ETag", "old")
				if !c.serveRange(ctx, resp, key, testLocation, start, end) || resp.StatusCode != 206 || resp.Header.Get("ETag") != "" || resp.Header.Get("Location") != "" {
					t.Fatal("incorrect P2 response")
				}
				if end < 0 {
					end = total - 1
				}
				if resp.ContentLength != end-start+1 || resp.Header.Get("Content-Range") != fmt.Sprintf("bytes %d-%d/%d", start, end, total) {
					t.Fatal("offsets changed")
				}
				return resp.Body
			}
			// SenPlayer seeks when it sees the Void. Don't prefetch its body.
			resp := get(0, -1)
			got := make([]byte, len(data))
			_, err := io.ReadFull(resp, got)
			resp.Close()
			if err != nil || !bytes.Equal(got, data) || permits != 0 {
				t.Fatal("unexpected header read", err)
			}
			last := int64(len(data))
			resp = get(last-4, last+3)
			got, err = io.ReadAll(resp)
			resp.Close()
			if err != nil || !bytes.Equal(got, append(bytes.Clone(data[last-4:]), 0, 0, 0, 0)) || permits != 0 {
				t.Fatal("incorrect padding")
			}
			resp = get(first-4, first+7)
			got, err = io.ReadAll(resp)
			resp.Close()
			want := make([]byte, 4)
			for i := first; i < first+8; i++ {
				want = append(want, byte(i%251))
			}
			if err != nil || !bytes.Equal(got, want) || permits != 1 {
				t.Fatalf("incorrect continuation %x, err=%v permits=%d", got, err, permits)
			}
			direct := redirect()
			defer direct.Body.Close()
			if c.serveRange(ctx, direct, key, testLocation, first, -1) || direct.StatusCode != 302 || permits != 1 {
				t.Fatal("an open seek into media must keep the original redirect")
			}
		})
	}
}

func TestP2InvalidProofFallsBack(t *testing.T) {
	data, first, total := p2Sample(128 << 20)
	bad := p2Response(data, first, total)
	bad.Header.Set("X-YaMM-P2", fmt.Sprintf("%d:%d:bad", total, first))
	for _, r := range []*http.Response{bad, p2Response(data, first+1, total), p2Response(data, first, first), p2Response(data[:len(data)-1], first, total)} {
		if verifiedP2(r) != nil {
			t.Fatal("accepted invalid P2 block")
		}
		r.Body.Close()
	}
}

func TestP2ReusesOriginalCuesWithoutAdvertisingSourceETag(t *testing.T) {
	data, first, total := p2Sample(100 << 20)
	c := allowReads(t, nil, total)
	c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-YaMM-P2") == "1" {
			return p2Response(data, first, total), nil
		}
		return jsonResp(204, nil), nil
	})
	key, ctx := [32]byte{2}, context.Background()
	h, _ := c.block(ctx, key, testLocation, 0, startupHead, "warm")
	if h == nil || !h.p2 || h.index != total-1000 {
		t.Fatal("lost SeekHead")
	}
	c.block(ctx, key, testLocation, h.index, total-h.index, "warm")
	resp := redirect()
	if !c.serveRange(ctx, resp, key, testLocation, h.index, -1) || resp.Header.Get("ETag") != "" {
		t.Fatal("lost validated Cues or returned the original validator on P2")
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil || len(got) != 1000 || got[0] != byte(h.index%251) || c.status().Reads != 1 {
		t.Fatal("Cues byte mismatch or duplicate request")
	}
}

func TestP2ReadAheadIsPacedAndCancellable(t *testing.T) {
	data, first, total := p2Sample(100 << 20)
	c := allowReads(t, nil, total)
	head := verifiedP2(p2Response(data, first, total))
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	resp := redirect()
	if !c.serveP2(ctx, resp, testLocation, head, 0, total-1) {
		t.Fatal("P2 header missing")
	}
	defer resp.Body.Close()
	buf := make([]byte, startupHead+32768)
	if n, err := io.ReadFull(resp.Body, buf); err != nil || n != len(buf) || !bytes.Equal(buf[:len(data)], data) ||
		!bytes.Equal(buf[len(data):], make([]byte, len(buf)-len(data))) {
		t.Fatalf("the first player read stalled or changed, got %d, %v", n, err)
	}
	// A player which closes during read-ahead must not receive a flood
	// of Void bytes, or cause a speculative CDN request.
	n, err := io.Copy(io.Discard, resp.Body)
	if err != context.DeadlineExceeded || n > 1<<20 || c.status().Reads != 0 {
		t.Fatalf("padding after first window=%d err=%v", n, err)
	}
}

func TestP2OnlyFirstClusterProbeUsesLocalOpenRange(t *testing.T) {
	const first = int64(57568420)
	const index = first + p2Cluster + 12345
	const total = index + 1000
	data, _, _ := p2Sample(first - 264)
	binary.BigEndian.PutUint64(data[28:], uint64(index-10))
	c := allowReads(t, nil, total)
	cluster := make([]byte, p2Cluster)
	binary.BigEndian.PutUint32(cluster, 0x1f43b675)
	cues := make([]byte, total-index)
	binary.BigEndian.PutUint32(cues, 0x1c53bb6b)
	var opens int
	c.local = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/block") {
			opens++
			return jsonResp(204, nil), nil
		}
		if r.Header.Get("X-YaMM-P2") == "1" {
			return p2Response(data, first, total), nil
		}
		span := r.Header.Get("X-YaMM-Range")
		for start, block := range map[int64][]byte{first: cluster, index: cues} {
			if span == fmt.Sprintf("%d-%d", start, start+int64(len(block))-1) {
				header := http.Header{"Content-Range": {fmt.Sprintf("bytes %s/%d", span, total)}}
				return &http.Response{StatusCode: 206, Header: header, ContentLength: int64(len(block)),
					Body: io.NopCloser(bytes.NewReader(block))}, nil
			}
		}
		return jsonResp(204, nil), nil
	})
	span := &traceSpan{trace: newPlayTrace(), PlayEvent: PlayEvent{Session: "one"}}
	ctx := span.context(context.Background())
	key := [32]byte{1}
	get := func(start int64, want int) *http.Response {
		t.Helper()
		r := redirect()
		hit := c.serveRange(ctx, r, key, testLocation, start, -1)
		if hit != (want == 206) || r.StatusCode != want {
			t.Fatalf("seek to %d returned %d, want %d", start, r.StatusCode, want)
		}
		return r
	}
	c.block(ctx, key, testLocation, 0, startupHead, "local")
	get(first, 302).Body.Close()
	get(0, 206).Body.Close()
	r := get(first, 206)
	buf := make([]byte, startupHead+128<<10)
	_, err := io.ReadFull(r.Body, buf)
	r.Body.Close()
	if err != nil || !bytes.Equal(buf, cluster[:len(buf)]) || r.ContentLength != total-first || r.Header.Get("ETag") != "" {
		t.Fatal("lost initial media bytes, bounds or validator isolation", err)
	}
	get(first, 302).Body.Close()
	get(index, 206).Body.Close()
	get(first+startupHead, 302).Body.Close()
	get(0, 206).Body.Close()
	get(index, 206).Body.Close()
	get(first, 302).Body.Close()
	get(0, 206).Body.Close()
	get(first+1, 302).Body.Close()
	get(0, 206).Body.Close()
	span.Session = "two"
	get(first, 302).Body.Close()
	span.Session = ""
	get(0, 206).Body.Close()
	get(first, 302).Body.Close()
	span.Session = "one"
	get(0, 206).Body.Close()
	c.entries[blockKey{key, 0}].probeUntil = time.Now().Add(-time.Second)
	get(first, 302).Body.Close()
	// An incomplete or missing cache must keep the authorized 302 intact.
	c.entries[blockKey{key, first}].omBytes--
	get(0, 206).Body.Close()
	get(first, 302).Body.Close()
	c.entries[blockKey{key, first}].omBytes++
	c.entries[blockKey{key, first}].data[0] = 0
	get(0, 206).Body.Close()
	get(first, 302).Body.Close()
	c.entries[blockKey{key, first}].data[0] = 0x1f
	c.entries[blockKey{key, index}].data[0] = 0
	get(0, 206).Body.Close()
	get(first, 302).Body.Close()
	c.entries[blockKey{key, index}].data[0] = 0x1c
	if opens != 0 || c.status().Reads != 0 {
		t.Fatal("a local probe opened a CDN request")
	}
	// An actual sequential reader is still entitled to the exact remaining bytes.
	get(0, 206).Body.Close()
	r = get(first, 206)
	got, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil || int64(len(got)) != total-first || !bytes.Equal(got[:p2Cluster], cluster) ||
		got[p2Cluster] != byte((first+p2Cluster)%251) || opens != 1 || c.status().Reads != 1 {
		t.Fatal("sequential continuation failed", err, opens)
	}
}

package router

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// The same SeekHead and attachment offsets as a large Matroska file, without
// any media bodies. All sizes are declared, not inferred from magic strings.
func attachmentHead(offset int, length uint32, cues int64) []byte {
	h := make([]byte, startupHead)
	copy(h, []byte{
		0x1a, 0x45, 0xdf, 0xa3, 0x80,
		0x18, 0x53, 0x80, 0x67, 0xff,
		0x11, 0x4d, 0x9b, 0x74, 0x95,
		0x4d, 0xbb, 0x92,
		0x53, 0xab, 0x84, 0x1c, 0x53, 0xbb, 0x6b,
		0x53, 0xac, 0x88,
	})
	binary.BigEndian.PutUint64(h[28:], uint64(cues-10))
	h[36] = 0xec
	binary.BigEndian.PutUint32(h[37:], 0x10000000|uint32(offset-41))
	binary.BigEndian.PutUint32(h[offset:], 0x1941a469)
	binary.BigEndian.PutUint32(h[offset+4:], 0x10000000|length)
	return h
}

func TestLargeAttachmentStartupReplay(t *testing.T) {
	const size = 57561512
	for _, sample := range []struct {
		offset      int
		total, cues int64
	}{
		{6896, 6240012317, 6239878616},
		{7105, 8410125176, 8410084562},
		{6900, 2340092763, 2340034166},
	} {
		head := attachmentHead(sample.offset, size, sample.cues)
		c := allowReads(t, head, sample.total)
		ctx := context.Background()
		key := [32]byte{9}
		h, _ := c.block(ctx, key, testLocation, 0, startupHead, "warm")
		if h == nil || h.index != sample.cues || h.attachments.end != int64(sample.offset)+size+8 {
			t.Fatal("unexpected layout")
		}
		c.block(ctx, key, testLocation, h.index, h.total-h.index, "warm")
		for _, pos := range [][2]int64{{0, -1}, {0, h.total - 1}, {0, startupHead}, {1, 56 << 20}, {1 << 20, 4 << 20}, {55 << 20, -1}} {
			resp := redirect()
			body := resp.Body
			tr := newPlayTrace().request(httptest.NewRequest("GET", "/videos/1/original", nil), "stream", "1", "1", time.Now())
			if c.serveRange(tr.context(ctx), resp, key, testLocation, pos[0], pos[1]) ||
				resp.StatusCode != 302 || resp.Header.Get("Location") != testLocation || resp.Body != body {
				t.Fatalf("original authorized response not preserved for %v", pos)
			}
			if tr.AttachmentBytes != size || pos[0] == 0 && tr.Result != "attachment_direct" {
				t.Fatalf("wrong trace %+v", tr.PlayEvent)
			}
			resp.Body.Close()
		}
		for _, pos := range [][2]int64{{0, 16383}, {0, startupHead - 1}, {h.index, -1}} {
			resp := redirect()
			if !c.serveRange(ctx, resp, key, testLocation, pos[0], pos[1]) || resp.StatusCode != 206 {
				t.Fatal("lost a bounded read or index")
			}
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || int64(len(data)) != resp.ContentLength || pos[0] == 0 && !bytes.Equal(data, head[:pos[1]+1]) {
				t.Fatal("changed content")
			}
		}
		if c.status().Reads != 2 {
			t.Fatal("extra CDN fetch")
		}
	}
}

func TestAttachmentDetectionRequiresLeadingElement(t *testing.T) {
	const total, cues = 120000000, 119999000
	for _, mutate := range []func([]byte){
		func(h []byte) { binary.BigEndian.PutUint32(h[1004:], 0x10000000+largeAttachment-1) },
		func(h []byte) { h[1004] = 0xff },
		func(h []byte) { binary.BigEndian.PutUint32(h[1004:], 0x10000000+total) },
		func(h []byte) { binary.BigEndian.PutUint32(h[1000:], 0x1f43b675) },
		func(h []byte) { h[37] = 0xff },
		func(h []byte) { h[9] = 0xa0 },
		func(h []byte) { h[0] = 0 },
		func(h []byte) { binary.BigEndian.PutUint32(h[37:], 0x10000000+1000) },
	} {
		h := attachmentHead(1000, largeAttachment, cues)
		mutate(h)
		if leadingAttachments(h, total).size != 0 {
			t.Fatal("false positive")
		}
	}
	head := attachmentHead(1000, largeAttachment, cues)
	if leadingAttachments(head[:1007], total).size != 0 || leadingAttachments(head, total).size != largeAttachment {
		t.Fatal("size boundary")
	}
	normal := allowReads(t, attachmentHead(1000, 1949712, cues), total)
	k := [32]byte{}
	normal.block(context.Background(), k, testLocation, 0, startupHead, "warm")
	resp := redirect()
	if !normal.serveRange(context.Background(), resp, k, testLocation, 0, -1) || resp.ContentLength != total {
		t.Fatal("ordinary MKV changed")
	}
	resp.Body.Close()
}

func TestPartialLocalHeadAvoidsReadingFontsWithoutCues(t *testing.T) {
	const total, start = 120000000, 1000 + 8 + 57561512
	head := attachmentHead(1000, 57561512, 119999000)[:16384]
	head[10] = 0x12 // no usable SeekHead
	c := allowReads(t, head, total)
	scope := [32]byte{5}
	var clusterLookup bool
	c.local = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == "HEAD" {
			return redirect(), nil
		}
		switch req.Header.Get("X-YaMM-Range") {
		case fmt.Sprintf("0-%d", startupHead-1):
			return &http.Response{StatusCode: 206, Header: http.Header{
				"Content-Range": {fmt.Sprintf("bytes 0-%d/%d", len(head)-1, total)},
				"Etag":          {"\"v1\""}}, ContentLength: int64(len(head)), Body: io.NopCloser(bytes.NewReader(head))}, nil
		case fmt.Sprintf("%d-%d", start, start+startupHead-1):
			clusterLookup = true
		}
		return jsonResp(204, nil), nil
	})
	c.warm("http://nova", "1", "v1", "user", scope, nil)
	resp := redirect()
	defer resp.Body.Close()
	if !clusterLookup || c.status().Reads != 0 || c.serveRange(context.Background(), resp, fileKey(scope, testLocation), testLocation, 0, -1) {
		t.Fatal("large attachments should use only the available local prefix and leave playback direct")
	}
}

func TestWarmClusterLocalOnlyAndBounded(t *testing.T) {
	const total, cues = 120000000, 119999000
	const start = 1000 + 8 + 57561512
	c := allowReads(t, attachmentHead(1000, 57561512, cues), total)
	scope := [32]byte{4}
	key := fileKey(scope, testLocation)
	data := make([]byte, 16384)
	binary.BigEndian.PutUint32(data, 0x1f43b675)
	c.local = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == "HEAD" {
			return redirect(), nil
		}
		if req.Header.Get("X-YaMM-Range") == fmt.Sprintf("%d-%d", start, start+startupHead-1) {
			if req.Header.Get("If-Match") != "\"v1\"" {
				t.Fatal("missing validator")
			}
			return &http.Response{StatusCode: 206, Header: http.Header{
				"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", start, start+len(data)-1, total)},
				"Etag":          {"\"v1\""}}, ContentLength: int64(len(data)), Body: io.NopCloser(bytes.NewReader(data))}, nil
		}
		return jsonResp(204, nil), nil
	})
	c.warm("http://nova", "1", "v1", "user", scope, nil)
	ctx := context.Background()
	trace := newPlayTrace().request(httptest.NewRequest("GET", "/videos/1/original", nil), "stream", "1", "v1", time.Now())
	r := redirect()
	if !c.serveRange(trace.context(ctx), r, key, testLocation, start, start+1023) || trace.Result != "cluster_hit" || trace.OMBytes != 1024 {
		t.Fatal("missing local prefix")
	}
	got, err := io.ReadAll(r.Body)
	r.Body.Close()
	if err != nil || !bytes.Equal(got, data[:1024]) {
		t.Fatal("cluster bytes changed")
	}
	for _, end := range []int64{-1, start + 16384} {
		r := redirect()
		if c.serveRange(ctx, r, key, testLocation, start, end) || r.StatusCode != 302 {
			t.Fatal("unsafe partial continuation")
		}
		r.Body.Close()
	}
	if c.status().Reads != 2 {
		t.Fatal("local prefix caused extra CDN traffic")
	}
}

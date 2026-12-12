package router

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type blockKey struct {
	file  [32]byte
	start int64
}

type mediaBlock struct {
	data         []byte
	total, index int64
	mime, etag   string
	expires      time.Time
}

var byteRange = regexp.MustCompile(`^bytes=([0-9]+)-([0-9]*)$`)

func singleRange(h http.Header) (int64, int64, bool) {
	if len(h.Values("Range")) != 1 {
		return 0, 0, false
	}
	for _, name := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if len(h.Values(name)) != 0 {
			return 0, 0, false
		}
	}
	parts := byteRange.FindStringSubmatch(h.Get("Range"))
	if parts == nil {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	if parts[2] == "" {
		return start, -1, true
	}
	end, err := strconv.ParseInt(parts[2], 10, 64)
	return start, end, err == nil && end >= start
}

func (c *startupCache) cachedLocked(key blockKey) *mediaBlock {
	b := c.entries[key]
	if b != nil && !time.Now().Before(b.expires) {
		c.size -= len(b.data)
		delete(c.entries, key)
		return nil
	}
	return b
}

func (c *startupCache) storeLocked(k blockKey, b *mediaBlock) {
	for c.size+len(b.data) > startupCapacity || len(c.entries) >= 256 {
		var oldest blockKey
		var expires time.Time
		for id, e := range c.entries {
			if expires.IsZero() || e.expires.Before(expires) {
				oldest, expires = id, e.expires
			}
		}
		c.size -= len(c.entries[oldest].data)
		delete(c.entries, oldest)
	}
	c.size += len(b.data)
	c.entries[k] = b
}

// Coalesce identical reads. Bound both retained memory and pending allocations.
// An empty lane is a cache-only lookup.
func (c *startupCache) block(ctx context.Context, file [32]byte, location string, start, length int64, lane string) (*mediaBlock, bool) {
	k := blockKey{file, start}
	c.mu.Lock()
	if b := c.cachedLocked(k); b != nil {
		c.mu.Unlock()
		return b, true
	}
	if lane == "" {
		// A cold open must never queue behind speculative I/O.
		if c.loading[k] != nil {
			spanFrom(ctx).result("loading")
		} else {
			spanFrom(ctx).result("cold")
		}
		c.mu.Unlock()
		return nil, false
	}
	if ch := c.loading[k]; ch != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, false
		case <-ch:
		}
		c.mu.Lock()
		b := c.cachedLocked(k)
		c.mu.Unlock()
		return b, b != nil
	}
	if len(c.loading) >= 4 || length < 1 || length > startupIndex || c.ctx.Err() != nil {
		c.mu.Unlock()
		return nil, false
	}
	done := make(chan struct{})
	c.loading[k] = done
	c.mu.Unlock()

	b := c.fetchBlock(ctx, location, start, length, lane)
	c.mu.Lock()
	if b != nil && c.ctx.Err() == nil {
		c.storeLocked(k, b)
	}
	delete(c.loading, k)
	close(done)
	c.mu.Unlock()
	return b, false
}

// Use a separate transport with no cookies, no Emby headers and no redirects.
// Validate the exact requested span before exposing bytes or replacing a 302.
func (c *startupCache) open(ctx context.Context, location string, start, end, total int64, etag, lane string, trace *traceSpan) (*http.Response, int64) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return nil, 0
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	req.Header.Set("Accept-Encoding", "identity")
	if etag != "" {
		req.Header.Set("If-Match", etag)
	}
	admitted := c.admit(ctx, lane)
	if trace != nil {
		trace.GateMS = time.Since(trace.start).Milliseconds()
	}
	if !admitted || ctx.Err() != nil {
		trace.result("gate_denied")
		return nil, 0
	}
	c.reads.Add(1)
	if trace != nil {
		trace.sent = time.Now()
	}
	resp, err := c.cdn.RoundTrip(req)
	if trace != nil {
		trace.UpstreamMS = time.Since(trace.sent).Milliseconds()
	}
	if err != nil {
		trace.result("upstream_error")
		return nil, 0
	}
	if trace != nil {
		trace.Status = resp.StatusCode
	}
	span := resp.Header.Get("Content-Range")
	rawSize, ok := strings.CutPrefix(span, fmt.Sprintf("bytes %d-%d/", start, end))
	size, err := strconv.ParseInt(rawSize, 10, 64)
	if resp.StatusCode != http.StatusPartialContent || !ok || err != nil || size <= end ||
		len(resp.Header.Values("Content-Range")) != 1 || (total != 0 && size != total) ||
		(resp.ContentLength >= 0 && resp.ContentLength != end-start+1) ||
		(resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") ||
		(etag != "" && resp.Header.Get("ETag") != etag) {
		trace.result("invalid_range")
		resp.Body.Close()
		return nil, 0
	}
	return resp, size
}

func (c *startupCache) fetchBlock(ctx context.Context, location string, start, length int64, lane string) *mediaBlock {
	kind := "cdn_head"
	if lane == "stream" {
		kind = "cdn_subtitle"
	} else if start > 0 {
		kind = "cdn_index"
	}
	trace := cdnTrace(ctx, kind, start, start+length-1)
	defer trace.finish()
	resp, total := c.open(ctx, location, start, start+length-1, 0, "", lane, trace)
	if resp == nil {
		return nil
	}
	defer resp.Body.Close()
	data := make([]byte, length)
	trace.result("read_error")
	if _, err := io.ReadFull(firstRead{resp.Body, trace}, data); err != nil {
		return nil
	}
	var extra [1]byte
	if n, err := resp.Body.Read(extra[:]); n != 0 || err != io.EOF {
		return nil
	}
	b := &mediaBlock{data: data, total: total, mime: resp.Header.Get("Content-Type"), expires: time.Now().Add(startupTTL)}
	if e := resp.Header.Get("ETag"); len(e) >= 2 && e[0] == '"' && e[len(e)-1] == '"' {
		b.etag = e
	}
	if start == 0 {
		b.index = tailIndex(data, total)
	}
	trace.result("block_read")
	return b
}

func (c *startupCache) serveRange(ctx context.Context, resp *http.Response, key [32]byte, location string, start, end int64) bool {
	// If the player beats the warmup, keep the original redirect. Never
	// serialise a cold open behind a second network read of the header.
	trace := spanFrom(ctx)
	trace.result("passthrough")
	head, hit := c.block(ctx, key, location, 0, startupHead, "")
	if head == nil || start >= head.total || c.ctx.Err() != nil {
		return false
	}
	if end < 0 || end >= head.total {
		end = head.total - 1
	}
	b, base := head, int64(0)
	result := "head_hit"
	switch {
	case start < startupHead:
		if head.index == 0 && end >= startupHead {
			trace.result("no_index")
			return false
		}
	case head.index > 0 && start >= head.index && head.total-head.index <= startupIndex:
		result = "index_hit"
		base = head.index
		b, hit = c.block(ctx, key, location, base, head.total-base, "")
	case head.index > 0 && head.total-head.index > startupIndex && start < head.index &&
		head.index-start <= 8<<20 && string(head.data[4:8]) == "ftyp":
		// Large MP4s may have interleaved subtitle samples just before moov.
		base = start / startupBlock * startupBlock
		lookup, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
		defer cancel()
		b, hit = c.block(lookup, key, location, base, min(startupBlock, head.total-base), "stream")
		if hit {
			result = "subtitle_hit"
		} else {
			result = "subtitle_read"
		}
	default:
		return false
	}
	if b == nil || b.total != head.total || b.etag != head.etag || start-base >= int64(len(b.data)) || c.ctx.Err() != nil {
		return false
	}
	prefix := b.data[start-base : min(end-base+1, int64(len(b.data)))]
	var body io.ReadCloser = io.NopCloser(bytes.NewReader(prefix))
	if next := start + int64(len(prefix)); next <= end {
		rest := &continuation{ctx: ctx, cache: c, location: location, next: next, end: end, total: b.total, etag: b.etag}
		body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(prefix), rest), rest}
	}
	resp.Body.Close()
	resp.Body = body
	resp.StatusCode = http.StatusPartialContent
	resp.Status = "206 Partial Content"
	resp.ContentLength = end - start + 1
	resp.TransferEncoding = nil
	resp.Trailer = nil
	for _, k := range []string{"Location", "Content-Encoding", "Content-Disposition", "Content-MD5", "Digest", "Last-Modified", "ETag", "Trailer"} {
		resp.Header.Del(k)
	}
	resp.Header.Set("Cache-Control", "private, no-store")
	resp.Header.Set("Accept-Ranges", "bytes")
	resp.Header.Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	resp.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, b.total))
	resp.Header.Set("X-Content-Type-Options", "nosniff")
	if !strings.HasPrefix(b.mime, "video/") {
		resp.Header.Set("Content-Type", "application/octet-stream")
	} else {
		resp.Header.Set("Content-Type", b.mime)
	}
	if b.etag != "" {
		resp.Header.Set("ETag", b.etag)
	}
	if hit {
		c.hits.Add(1)
	}
	trace.result(result)
	return true
}

// An open-ended Range must remain a full response even if the player doesn't
// seek after the prefix. Give it a short chance to disconnect before opening
// the rest. The continuation streams without retaining the body in memory.
type continuation struct {
	ctx              context.Context
	cache            *startupCache
	location, etag   string
	next, end, total int64
	body             io.ReadCloser
}

func (r *continuation) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	var trace *traceSpan
	if r.body == nil {
		select {
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		trace = cdnTrace(r.ctx, "cdn_continue", r.next, r.end)
		resp, _ := r.cache.open(r.ctx, r.location, r.next, r.end, r.total, r.etag, "stream", trace)
		if resp == nil {
			trace.finish()
			return 0, io.ErrUnexpectedEOF
		}
		r.body = resp.Body
	}
	n, err := r.body.Read(p[:min(int64(len(p)), r.end-r.next+1)])
	if trace != nil {
		trace.observe(n)
		if n > 0 {
			trace.result("first_data")
		} else {
			trace.result("read_error")
		}
		trace.finish()
	}
	r.next += int64(n)
	if r.next > r.end {
		return n, io.EOF
	}
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}
func (r *continuation) Close() error {
	if r.body != nil {
		return r.body.Close()
	}
	return nil
}

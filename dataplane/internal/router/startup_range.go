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

// The early notification can only preserve a 302. Range bytes wait for done.
type blockLoad struct {
	done, detected chan struct{}
	hint           *mediaBlock
}

func newBlockLoad() *blockLoad {
	return &blockLoad{done: make(chan struct{}), detected: make(chan struct{})}
}

type mediaBlock struct {
	data          []byte
	total, index  int64
	attachments   attachmentRegion
	layout        string
	p2            bool
	omBytes       int64
	secondaryMiss bool
	mime, etag    string
	expires       time.Time
	// The P2 probe is scoped to a single playback. Protected by startupCache.mu.
	probeUntil   time.Time
	probeSession string
}

// Callers already key both blocks by the exact signed redirect. P2 has no
// source ETag of its own. Only bytes at or after the unchanged first Cluster
// may use the original object's validator for a continuation.
func (b *mediaBlock) matchesHead(head *mediaBlock, start int64) bool {
	if head == nil || b == nil || b.total != head.total {
		return false
	}
	if head.p2 {
		return start >= head.attachments.end
	}
	return b.etag == head.etag
}

var byteRange = regexp.MustCompile(`(?i)^bytes=([0-9]*)-([0-9]*)$`)
var strongTag = regexp.MustCompile(`^"[!#-~]{1,240}"$`)

type startupRange struct {
	start, end int64
	suffix     int64
	reason     string
}

// Only fixed reason codes and parsed offsets may enter the playback trace.
func parseStartupRange(h http.Header) startupRange {
	for _, name := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if len(h.Values(name)) != 0 {
			if name == "If-Range" {
				return startupRange{reason: "range_if_range"}
			}
			return startupRange{reason: "range_conditional"}
		}
	}
	if len(h.Values("Range")) == 0 {
		return startupRange{reason: "range_absent"}
	}
	raw := h.Get("Range")
	if len(h.Values("Range")) > 1 || strings.Contains(raw, ",") {
		return startupRange{reason: "range_multiple"}
	}
	parts := byteRange.FindStringSubmatch(strings.Trim(raw, " \t"))
	if parts == nil {
		return startupRange{reason: "range_invalid"}
	}
	if parts[1] == "" {
		if n, err := strconv.ParseInt(parts[2], 10, 64); err == nil && n > 0 {
			return startupRange{suffix: n}
		}
		return startupRange{reason: "range_invalid"}
	}
	start, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return startupRange{reason: "range_invalid"}
	}
	if parts[2] == "" {
		return startupRange{start: start, end: -1}
	}
	end, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || end < start {
		return startupRange{reason: "range_invalid"}
	}
	return startupRange{start: start, end: end}
}

// A suffix never initiates a read. Require the entire requested tail in
// the same authorized cache, including a matching version and file size.
func (c *startupCache) serveSuffix(resp *http.Response, key [32]byte, size int64, trace *traceSpan) bool {
	if size <= 0 || size > startupIndex || c.ctx.Err() != nil {
		return false
	}
	c.mu.Lock()
	head := c.cachedLocked(blockKey{key, 0})
	var tail *mediaBlock
	if head != nil && !head.p2 && head.index > 0 && head.index <= head.total-size {
		tail = c.cachedLocked(blockKey{key, head.index})
	}
	c.mu.Unlock()
	if tail == nil || !tail.matchesHead(head, head.index) || int64(len(tail.data)) != head.total-head.index {
		return false
	}
	offset := int64(len(tail.data)) - size
	if trace != nil {
		trace.OMBytes = max(0, tail.omBytes-offset)
	}
	return c.respondRange(resp, tail, io.NopCloser(bytes.NewReader(tail.data[offset:])), head.total-size, head.total-1, rangeOutcome{hit: true, result: "suffix_hit", trace: trace})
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

// Only wait on the already scheduled read for this exact signed object.
// A seek without an index must not queue behind a speculative header.
func (c *startupCache) readyBlock(ctx context.Context, key blockKey, wait time.Duration, allowHint bool) (*mediaBlock, bool) {
	c.mu.Lock()
	b, pending := c.cachedLocked(key), c.loading[key]
	c.mu.Unlock()
	if b != nil {
		return b, false
	}
	trace := spanFrom(ctx)
	if pending == nil {
		trace.result("cold")
		return nil, false
	}
	trace.result("loading")
	if wait <= 0 {
		return nil, false
	}
	start := time.Now()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	if trace != nil {
		defer func() { trace.JoinMS = time.Since(start).Milliseconds() }()
	}
	var detected <-chan struct{}
	if allowHint {
		detected = pending.detected
	}
	select {
	case <-ctx.Done():
	case <-c.ctx.Done():
	case <-timer.C:
	case <-detected:
		return pending.hint, true
	case <-pending.done:
		c.mu.Lock()
		b = c.cachedLocked(key)
		c.mu.Unlock()
	}
	return b, b != nil
}

// Coalesce identical reads. Bound both retained memory and pending allocations.
func (c *startupCache) block(ctx context.Context, file [32]byte, location string, start, length int64, lane string) (*mediaBlock, bool) {
	return c.loadBlock(ctx, file, location, start, length, lane, nil)
}

func (c *startupCache) loadBlock(ctx context.Context, file [32]byte, location string, start, length int64, lane string, onLayout func(*mediaBlock)) (*mediaBlock, bool) {
	k := blockKey{file, start}
	c.mu.Lock()
	if b := c.cachedLocked(k); b != nil {
		c.mu.Unlock()
		return b, true
	}
	if lane == "" {
		c.mu.Unlock()
		return nil, false
	}
	if ch := c.loading[k]; ch != nil {
		c.mu.Unlock()
		if lane == "local" {
			return nil, false
		}
		select {
		case <-ctx.Done():
			return nil, false
		case <-ch.done:
		}
		c.mu.Lock()
		b := c.cachedLocked(k)
		c.mu.Unlock()
		return b, b != nil
	}
	if len(c.loading) >= 4 || length < 1 || length > startupIndex || c.ctx.Err() != nil || ctx.Err() != nil {
		c.mu.Unlock()
		return nil, false
	}
	var validator string
	var parent *blockLoad
	headKey := blockKey{file, 0}
	if start != 0 {
		if head := c.cachedLocked(headKey); head != nil {
			validator = head.etag
		} else if load := c.loading[headKey]; load != nil && load.hint != nil && load.hint.index == start {
			parent = load
			validator = load.hint.etag
		} else {
			c.mu.Unlock()
			return nil, false
		}
	}
	load := newBlockLoad()
	c.loading[k] = load
	c.mu.Unlock()

	var publish func(*mediaBlock)
	if onLayout != nil {
		publish = func(h *mediaBlock) {
			c.mu.Lock()
			load.hint = h
			close(load.detected)
			c.mu.Unlock()
			onLayout(h)
		}
	}
	b := c.fetchBlock(ctx, location, start, length, lane, validator, publish)
	// A speculative index may finish first. Don't publish it if the rest
	// of the head fails validation. The header never waits on the index
	// until after it closes its own done channel.
	if b != nil && parent != nil {
		select {
		case <-parent.done:
		case <-ctx.Done():
			b = nil
		case <-c.ctx.Done():
			b = nil
		}
	}
	c.mu.Lock()
	if b != nil && start != 0 {
		head := c.cachedLocked(headKey)
		if !b.matchesHead(head, start) || (parent != nil && head.index != start) {
			b = nil
		}
	}
	if b != nil && c.ctx.Err() == nil {
		c.storeLocked(k, b)
	}
	delete(c.loading, k)
	close(load.done)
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

func (c *startupCache) cachedProbe(ctx context.Context, key [32]byte, location string, start, length int64) *mediaBlock {
	b, _ := c.block(ctx, key, location, start, length, "local")
	return b
}

const minLocalMKVHead = 32 << 10

func (b *mediaBlock) validatedMKV() bool {
	return hasElementID32(b.data, ebmlHeaderID) && strongTag.MatchString(b.etag)
}

func (b *mediaBlock) skipHeadPadding() bool {
	// Padding the prefix cannot recover a missing table at the end of the file.
	return b.secondaryMiss || (b.omBytes >= minLocalMKVHead && b.validatedMKV() &&
		b.index > 0 && b.total-b.index <= startupIndex)
}

func (c *startupCache) fetchBlock(ctx context.Context, location string, start, length int64, lane, validator string, publish func(*mediaBlock)) *mediaBlock {
	local := c.localBlock(ctx, location, start, length, validator)
	// Once an authorized local prefix identifies a large attachment, filling
	// the rest of the head would read font bytes only to return a redirect.
	if lane == "local" || local != nil && (local.omBytes == length || local.attachments.size > 0) {
		return local
	}
	// A validated MKV prefix already locating Cues needs no padding request.
	if lane == "warm" && start == 0 && local != nil && local.skipHeadPadding() {
		return local
	}
	var prefix, total int64
	if local != nil {
		prefix, total, validator = local.omBytes, local.total, local.etag
	}
	kind := "cdn_head"
	if lane == "stream" {
		kind = "cdn_subtitle"
	} else if start > 0 {
		kind = "cdn_index"
	}
	trace := cdnTrace(ctx, kind, start+prefix, start+length-1)
	defer trace.finish()
	resp, total := c.open(ctx, location, start+prefix, start+length-1, total, validator, lane, trace)
	if resp == nil {
		return nil
	}
	defer resp.Body.Close()
	data := make([]byte, length)
	if local != nil {
		copy(data, local.data)
	}
	trace.result("read_error")
	var tag string
	if e := resp.Header.Get("ETag"); len(e) >= 2 && e[0] == '"' && e[len(e)-1] == '"' {
		tag = e
	}
	reader := firstRead{resp.Body, trace}
	var n int
	var err error
	// Inspect the beginning of this same GET. Never add a separate probe or
	// serve this incomplete buffer as a 206, even if the rest is delayed.
	const peek = 16 << 10
	if publish != nil && start == 0 && length >= peek {
		if prefix < peek {
			n, err = io.ReadFull(reader, data[prefix:peek])
		}
		if err == nil {
			if front := leadingAttachments(data[:peek], total); front.size > 0 {
				publish(&mediaBlock{total: total, index: tailIndex(data[:peek], total), etag: tag,
					attachments: front, layout: "early"})
			}
		}
	}
	if err == nil {
		var rest int
		rest, err = io.ReadFull(reader, data[prefix+int64(n):])
		n += rest
	}
	if trace != nil {
		count := int64(n)
		trace.Bytes = &count
	}
	if err != nil {
		return nil
	}
	var extra [1]byte
	if n, err := resp.Body.Read(extra[:]); n != 0 || err != io.EOF {
		return nil
	}
	b := &mediaBlock{data: data, total: total, omBytes: prefix, etag: tag, mime: resp.Header.Get("Content-Type"), expires: time.Now().Add(startupTTL)}
	if start == 0 {
		b.parseHead()
		// parseHead only sees the prefix, not the verified secondary SeekHead.
		if b.index == 0 && b.attachments.size == 0 && local != nil && local.index >= int64(len(b.data)) &&
			b.total == local.total && b.etag == local.etag && local.validatedMKV() {
			b.index = local.index
		}
	}
	trace.result("block_read")
	return b
}

func (c *startupCache) serveRange(ctx context.Context, resp *http.Response, key [32]byte, location string, start, end int64) bool {
	trace := spanFrom(ctx)
	trace.result("passthrough")
	var wait time.Duration
	if start < startupHead {
		wait = 400 * time.Millisecond
	}
	head, joined := c.readyBlock(ctx, blockKey{key, 0}, wait, end < 0 || end >= startupHead)
	if head == nil && wait > 0 && ctx.Err() == nil && c.ctx.Err() == nil {
		// Playback can arrive without any preceding detail request. A local
		// lookup must never turn a miss or timeout into a second CDN GET.
		head = c.cachedProbe(ctx, key, location, 0, startupHead)
	}
	if head == nil || start >= head.total || c.ctx.Err() != nil || ctx.Err() != nil {
		return false
	}
	probe := head.p2 && c.advanceP2Probe(head, start, end, trace)
	if end < 0 || end >= head.total {
		end = head.total - 1
	}
	front := head.attachments
	if head.p2 && start < front.end {
		return c.serveP2(ctx, resp, location, head, start, end)
	}
	if front.size > 0 {
		if trace != nil {
			trace.AttachmentBytes = front.size
			trace.Layout = head.layout
		}
		// Keep the authorized 302 intact. Responding with a 206 prefix would
		// commit us to streaming the entire remaining range, including fonts.
		if start < front.end && end >= int64(len(head.data)) {
			trace.result("attachment_direct")
			return false
		}
	}
	b, base := head, int64(0)
	outcome := rangeOutcome{hit: true, result: "head_hit", trace: trace}
	switch {
	case start < int64(len(head.data)):
		if joined {
			outcome.result = "head_join"
		}
		if head.index == 0 && end >= int64(len(head.data)) {
			trace.result("no_index")
			return false
		}
	case head.index > 0 && start >= head.index && head.total-head.index <= startupIndex:
		outcome.result = "index_hit"
		base = head.index
		b, joined = c.readyBlock(ctx, blockKey{key, base}, 120*time.Millisecond, false)
		if b == nil {
			b = c.cachedProbe(ctx, key, location, base, head.total-base)
		}
		if joined {
			outcome.result = "index_join"
		}
	case probe || front.size > 0 && start >= front.end && end-front.end < startupHead:
		base = front.end
		if probe {
			b = c.localP2Cluster(ctx, key, location, head)
			if b == nil {
				return false
			}
		} else {
			b, _ = c.readyBlock(ctx, blockKey{key, base}, 0, false)
			if b == nil || end-base >= int64(len(b.data)) || !hasElementID32(b.data, mkvCluster) {
				return false
			}
		}
		outcome.result = "cluster_hit"
	case len(head.data) >= 8 && head.index > 0 && head.total-head.index > startupIndex && start < head.index &&
		head.index-start <= 8<<20 && string(head.data[4:8]) == "ftyp":
		// Large MP4s may have interleaved subtitle samples just before moov.
		base = start / startupBlock * startupBlock
		lookup, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
		defer cancel()
		b, outcome.hit = c.block(lookup, key, location, base, min(startupBlock, head.total-base), "stream")
		if outcome.hit {
			outcome.result = "subtitle_hit"
		} else {
			outcome.result = "subtitle_read"
		}
	default:
		return false
	}
	if !b.matchesHead(head, base) || start-base >= int64(len(b.data)) || c.ctx.Err() != nil || ctx.Err() != nil {
		return false
	}
	prefix := b.data[start-base : min(end-base+1, int64(len(b.data)))]
	if trace != nil {
		trace.OMBytes = max(0, min(int64(len(prefix)), b.omBytes-(start-base)))
	}
	var lead io.Reader = bytes.NewReader(prefix)
	if probe {
		lead = io.MultiReader(bytes.NewReader(prefix[:startupHead]),
			&probeReader{ctx: ctx, src: bytes.NewReader(prefix[startupHead:])})
	}
	var body io.ReadCloser = io.NopCloser(lead)
	if next := start + int64(len(prefix)); next <= end {
		rest := &continuation{ctx: ctx, cache: c, location: location, next: next, end: end, total: b.total, etag: b.etag}
		body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(lead, rest), rest}
	}
	if head.p2 {
		// Preserve b.etag for CDN If-Match above, never send it to the player.
		b = head
	}
	return c.respondRange(resp, b, body, start, end, outcome)
}

type rangeOutcome struct {
	hit    bool
	result string
	trace  *traceSpan
}

func (c *startupCache) respondRange(resp *http.Response, b *mediaBlock, body io.ReadCloser, start, end int64, outcome rangeOutcome) bool {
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
	if outcome.hit {
		c.hits.Add(1)
	}
	outcome.trace.result(outcome.result)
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
	trace            *traceSpan
	read             int64
}

func (r *continuation) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	var trace *traceSpan
	if r.body == nil {
		grace := 100 * time.Millisecond
		if r.next <= startupHead {
			grace = 25 * time.Millisecond
		}
		select {
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		case <-time.After(grace):
		}
		trace = cdnTrace(r.ctx, "cdn_continue", r.next, r.end)
		resp, _ := r.cache.open(r.ctx, r.location, r.next, r.end, r.total, r.etag, "stream", trace)
		if resp == nil {
			trace.finish()
			return 0, io.ErrUnexpectedEOF
		}
		r.body = resp.Body
		r.trace = trace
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
	r.read += int64(n)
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
		body := r.body
		r.body = nil
		r.trace.transfer(r.read)
		return body.Close()
	}
	return nil
}

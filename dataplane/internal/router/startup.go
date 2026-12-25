package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	startupHead     = 256 << 10
	startupIndex    = 2 << 20
	startupBlock    = 64 << 10
	startupCapacity = 32 << 20
	startupTTL      = 2 * time.Minute
)

var (
	startupItem  = regexp.MustCompile(`^[0-9]+$`)
	startupVideo = regexp.MustCompile(`(?i)^/(?:emby/)?videos/[0-9]+/original(?:\.(?:mkv|mp4|m4v|mov))?$`)
)

// Only counters cross the control API. No client tokens or CDN URLs are stored.
type StartupStatus struct {
	Active bool  `json:"active"`
	Links  int64 `json:"links"`
	Hits   int64 `json:"hits"`
	Reads  int64 `json:"reads"`
	Bypass int64 `json:"bypass"`
	Bytes  int   `json:"bytes"`
}

type startupCache struct {
	ctx                        context.Context
	cancel                     context.CancelFunc
	gate                       string
	local, cdn                 http.RoundTripper
	links, hits, reads, bypass atomic.Int64

	mu         sync.Mutex
	entries    map[blockKey]*mediaBlock
	loading    map[blockKey]*blockLoad
	size       int
	lastWarm   time.Time
	warming    bool
	recent     map[[32]byte]time.Time
	preferred  map[[32]byte]versionPreference
	details    map[[32]byte]*detailWindow
	simulcast  bool
	copySlots  chan struct{}
	probeToken string
	probeSlots chan struct{}
}

func newStartupCache(port int, local http.RoundTripper) *startupCache {
	ctx, cancel := context.WithCancel(context.Background())
	return &startupCache{
		ctx: ctx, cancel: cancel, local: local,
		probeSlots: make(chan struct{}, 2),
		copySlots:  make(chan struct{}, 16),
		details:    make(map[[32]byte]*detailWindow),
		gate:       fmt.Sprintf("http://127.0.0.1:%d/internal/startup/", port),
		cdn: &http.Transport{DisableCompression: true, MaxIdleConns: 8,
			ResponseHeaderTimeout: 3 * time.Second, TLSHandshakeTimeout: 3 * time.Second, IdleConnTimeout: 30 * time.Second},
		entries: make(map[blockKey]*mediaBlock), loading: make(map[blockKey]*blockLoad),
		recent:    make(map[[32]byte]time.Time),
		preferred: make(map[[32]byte]versionPreference),
	}
}

func (c *startupCache) status() StartupStatus {
	if c == nil {
		return StartupStatus{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.entries {
		c.cachedLocked(k)
	}
	return StartupStatus{Active: true, Links: c.links.Load(), Hits: c.hits.Load(), Reads: c.reads.Load(), Bypass: c.bypass.Load(), Bytes: c.size}
}

func (c *startupCache) close() {
	c.cancel()
	c.mu.Lock()
	clear(c.entries)
	clear(c.preferred)
	clear(c.details)
	c.size = 0
	c.mu.Unlock()
	if tr, ok := c.cdn.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
}

// The Python owner grants each outbound start on the same clock as CD2 and
// native API calls. "idle" only checks readiness for Nova's own paced signer.
func (c *startupCache) admit(ctx context.Context, kind string) bool {
	ctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.gate+kind, nil)
	if err != nil {
		return false
	}
	resp, err := c.local.RoundTrip(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}

func cdnLocation(resp *http.Response) string {
	if resp.StatusCode != http.StatusFound || len(resp.Header.Values("Location")) != 1 {
		return ""
	}
	raw := resp.Header.Get("Location")
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Fragment != "" || (u.Port() != "" && u.Port() != "443") ||
		!strings.HasSuffix(strings.ToLower(u.Hostname()), ".guangyacdn.com") {
		return ""
	}
	return raw
}

func (it *itemDTO) startupSource(selected string, prefixes []string) string {
	switch strings.ToLower(it.Type) {
	case "", "movie", "episode", "video", "musicvideo":
	default:
		return ""
	}
	if selected == "" && len(it.MediaSources) == 1 {
		selected = strings.TrimSpace(it.MediaSources[0].ID)
		// The item may be inside a direct prefix while its only source is not.
		if classifyItemSync(it, prefixes, selected) != classifyDirect {
			return ""
		}
	}
	ms := findMediaSource(it.MediaSources, selected)
	if ms == nil || ms.Size > 0 && ms.Size <= startupHead {
		return ""
	}
	switch strings.ToLower(ms.Container) {
	case "", "mkv", "matroska", "mp4", "isobmff", "mov", "m4v":
		return selected
	}
	return ""
}

func (c *startupCache) handle(r *http.Request, resp *http.Response, base, item, source string, metadata bool, trace *traceSpan) {
	token := ExtractClientToken(r)
	if token == "" || !startupItem.MatchString(item) || c.ctx.Err() != nil {
		return
	}
	scope := sha256.Sum256([]byte(token + "\x00" + item + "\x00" + source))
	if metadata {
		if resp.StatusCode == http.StatusOK {
			if c.beginWarm(scope) {
				trace.result("warm_started")
				go c.warm(base, item, source, token, scope, trace.child("warm_head", "HEAD", "direct", time.Now()))
			} else {
				trace.result("warm_skipped")
			}
		}
		return
	}
	// Every range first passes through NovaEmby, including memory hits.
	if r.Method != http.MethodGet || !startupVideo.MatchString(r.URL.Path) {
		return
	}
	location := cdnLocation(resp)
	if location == "" {
		return
	}
	c.rememberSource(token, item, source)
	key := fileKey(scope, location)
	if trace != nil && c.probeToken != "" {
		trace.probe = &probeRef{key, sha256.Sum256([]byte(location))}
	}
	span := parseStartupRange(r.Header)
	if span.reason != "" {
		trace.result(span.reason)
		return
	}
	if span.suffix > 0 {
		if !c.serveSuffix(resp, key, span.suffix, trace) {
			trace.result("range_suffix")
		}
		return
	}
	if !c.serveRange(trace.context(r.Context()), resp, key, location, span.start, span.end) {
		c.bypass.Add(1)
	}
}

func fileKey(scope [32]byte, location string) [32]byte {
	return sha256.Sum256(append(scope[:], location...))
}

// Coalesce detail and PlaybackInfo. Browsing a list must not fill a work queue.
func (c *startupCache) beginWarm(scope [32]byte) bool {
	return c.beginDetailWarm(scope, nil)
}

func (c *startupCache) beginDetailWarm(scope [32]byte, detail *detailWindow) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if detail != nil && !c.currentDetailLocked(detail) {
		return false
	}
	now := time.Now()
	if c.ctx.Err() != nil || c.warming || now.Sub(c.lastWarm) < 2*time.Second || now.Before(c.recent[scope]) {
		return false
	}
	for k, t := range c.recent {
		if !now.Before(t) {
			delete(c.recent, k)
		}
	}
	c.lastWarm = now
	c.warming = true
	c.recent[scope] = now.Add(15 * time.Second)
	return true
}

func (c *startupCache) warm(base, item, source, token string, scope [32]byte, trace *traceSpan) {
	defer func() { c.mu.Lock(); c.warming = false; c.mu.Unlock() }()
	ctx, cancel := context.WithTimeout(c.ctx, 4*time.Second)
	defer cancel()
	admitted := c.admit(ctx, "idle")
	if trace != nil {
		trace.Range = "0-"
		trace.GateMS = time.Since(trace.start).Milliseconds()
	}
	if !admitted {
		// No HEAD was sent. Keep the global throttle, but let a later
		// PlaybackInfo try again once foreground work has cleared.
		c.mu.Lock()
		delete(c.recent, scope)
		c.mu.Unlock()
		trace.result("gate_denied")
		trace.finish()
		return
	}
	// The user's token, never the classifier's admin credential. RoundTrip
	// deliberately does not follow a redirect with Nova credentials.
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, base+"/emby/Videos/"+item+"/original?MediaSourceId="+url.QueryEscape(source), nil)
	if err != nil {
		trace.result("invalid_request")
		trace.finish()
		return
	}
	req.Header.Set("X-Emby-Token", token)
	req.Header.Set("Range", "bytes=0-")
	sent := time.Now()
	resp, err := c.local.RoundTrip(req)
	if trace != nil {
		trace.UpstreamMS = time.Since(sent).Milliseconds()
	}
	if err != nil {
		trace.result("upstream_error")
		trace.finish()
		return
	}
	resp.Body.Close()
	location := cdnLocation(resp)
	if trace != nil {
		trace.Status = resp.StatusCode
	}
	if location == "" {
		trace.result("no_link")
		trace.finish()
		return
	}
	trace.result("link_ready")
	trace.finish()
	ctx = trace.context(ctx)
	c.links.Add(1)
	key := fileKey(scope, location)
	var indexDone chan struct{}
	warmIndex := func(h *mediaBlock) {
		if h.index <= h.attachments.end || h.total-h.index > startupIndex {
			return
		}
		// Overlap the rest of the header with the same single paced index
		// request. A denied or failed warmup is never automatically retried.
		indexDone = make(chan struct{})
		go func() {
			defer close(indexDone)
			c.block(ctx, key, location, h.index, h.total-h.index, "warm")
		}()
	}
	head, _ := c.loadBlock(ctx, key, location, 0, startupHead, "warm", warmIndex)
	if head == nil {
		cancel()
	}
	if indexDone != nil {
		<-indexDone
	} else if head != nil && head.index > 0 && head.total-head.index <= startupIndex {
		c.block(ctx, key, location, head.index, head.total-head.index, "warm")
	}
	// Warm an existing local media prefix only. A player following the
	// redirect might never ask us for these bytes. Don't spend a CDN slot.
	if head != nil && head.attachments.size > 0 {
		start := head.attachments.end
		limit := head.index
		if limit == 0 {
			limit = head.total
		}
		if start < limit {
			length := int64(startupHead)
			if head.p2 && limit-start >= p2Cluster {
				length = p2Cluster
			}
			c.block(ctx, key, location, start, min(length, limit-start), "local")
		}
		c.saveLayout(ctx, location, head)
	}
	if trace != nil && trace.Hint != "" && trace.Hint != seriesHint && c.probeToken != "" {
		c.offerProbe("detail", probeRef{key, sha256.Sum256([]byte(location))})
	}
}

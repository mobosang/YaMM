package router

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// Process-local references, never a credential, playback URL or raw token.
type probeRef struct {
	file, signature [32]byte
}

// No new reads, no waiting for in-flight blocks, no work on the response
// path. The immutable slices stay alive only until this local POST finishes.
func (c *startupCache) offerProbe(event string, ref probeRef) {
	if c.probeToken == "" || c.ctx.Err() != nil {
		return
	}
	select {
	case c.probeSlots <- struct{}{}:
	default:
		return
	}
	go func() {
		defer func() { <-c.probeSlots }()
		ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
		defer cancel()
		var head, tail []byte
		var tag string
		c.mu.Lock()
		h := c.cachedLocked(blockKey{ref.file, 0})
		if h != nil && !h.p2 && len(h.data) <= startupHead && int64(len(h.data)) <= h.total {
			head, tag = h.data, h.etag
			if h.index >= int64(len(head)) && h.index > 0 && h.index < h.total {
				b := c.cachedLocked(blockKey{ref.file, h.index})
				if b != nil && !b.p2 && b.matchesHead(h, h.index) && len(b.data) <= startupIndex &&
					int64(len(b.data)) == h.total-h.index {
					tail = b.data
				}
			}
		}
		c.mu.Unlock()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.gate+"probe", nil)
		if err != nil {
			return
		}
		req.Header.Set("X-YaMM-Signature", fmt.Sprintf("%x", ref.signature))
		req.Header.Set("X-YaMM-Probe", c.probeToken)
		req.Header.Set("X-YaMM-Event", event)
		if len(head) > 0 {
			req.Header.Set("X-YaMM-Size", strconv.FormatInt(h.total, 10))
			req.Header.Set("X-YaMM-Head", strconv.Itoa(len(head)))
			if strongTag.MatchString(tag) {
				req.Header.Set("ETag", tag)
			}
			req.Body = io.NopCloser(io.MultiReader(bytes.NewReader(head), bytes.NewReader(tail)))
			req.ContentLength = int64(len(head) + len(tail))
		}
		if resp, err := c.local.RoundTrip(req); err == nil {
			resp.Body.Close()
		}
	}()
}

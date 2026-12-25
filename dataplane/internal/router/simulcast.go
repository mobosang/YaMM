package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Only a successful Nova redirect can allocate a copy. The owner resolves the
// signature against its own native bindings. No path, user token or file ID
// supplied by the player is a copy instruction.
func (c *startupCache) selectCopy(r *http.Request, resp *http.Response, span *traceSpan) {
	if span == nil || span.Client == "" || span.Variant == "" || r.Method != http.MethodGet ||
		!startupVideo.MatchString(r.URL.Path) || resp.Header.Get("Set-Cookie") != "" {
		return
	}
	original := cdnLocation(resp)
	if original == "" {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 13*time.Second)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	start := time.Now()
	location := c.copyCall(ctx, span.PlayEvent, fmt.Sprintf("%x", sha256.Sum256([]byte(original))))
	span.SimulcastMS = time.Since(start).Milliseconds()
	span.Simulcast = "original"
	if location == "" || location == original || strings.ContainsAny(location, "\r\n\x00") {
		return
	}
	candidate := http.Header{"Location": {location}}
	if cdnLocation(&http.Response{StatusCode: http.StatusFound, Header: candidate}) == "" {
		return
	}
	// A redirect body may contain a link to the original object.
	if resp.Body != nil {
		resp.Body.Close()
	}
	resp.Body, resp.ContentLength, resp.TransferEncoding = http.NoBody, 0, nil
	resp.Header.Del("ETag")
	resp.Header.Del("Content-Encoding")
	resp.Header.Set("Content-Length", "0")
	resp.Header.Set("Cache-Control", "private, no-store")
	resp.Header.Set("Location", location)
	span.Simulcast = "replica"
}

func (c *startupCache) reportCopy(span *traceSpan) {
	e := span.PlayEvent
	if e.Client == "" || e.Status < 200 || e.Status >= 300 || (e.Session == "" && e.Variant == "") {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(c.ctx, time.Second)
		defer cancel()
		c.copyCall(ctx, e, "")
	}()
}

func (c *startupCache) copyCall(ctx context.Context, e PlayEvent, signature string) string {
	select {
	case c.copySlots <- struct{}{}:
		defer func() { <-c.copySlots }()
	default:
		return ""
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.gate+"simulcast", nil)
	if err != nil {
		return ""
	}
	req.Header.Set("X-YaMM-Probe", c.probeToken)
	req.Header.Set("X-YaMM-Event", e.Kind)
	req.Header.Set("X-YaMM-Client", e.Client)
	req.Header.Set("X-YaMM-Item", e.Item)
	req.Header.Set("X-YaMM-Variant", e.Variant)
	req.Header.Set("X-YaMM-Session", e.Session)
	req.Header.Set("X-YaMM-Signature", signature)
	resp, err := c.local.RoundTrip(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8193))
	if err != nil || len(b) > 8192 {
		return ""
	}
	return string(b)
}

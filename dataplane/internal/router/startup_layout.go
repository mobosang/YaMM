package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// No bytes or URLs in a persisted hint. Only the loopback signer can map
// the current authorized redirect to a trusted hash type, digest and size.
func savedLayout(h http.Header) *mediaBlock {
	fields := strings.Split(h.Get("X-YaMM-Layout"), ":")
	if len(fields) != 4 {
		return nil
	}
	var n [4]int64
	for i, field := range fields {
		v, err := strconv.ParseInt(field, 10, 64)
		if err != nil || v < 0 || strconv.FormatInt(v, 10) != field {
			return nil
		}
		n[i] = v
	}
	total, end, size, index := n[0], n[1], n[2], n[3]
	tag := h.Get("ETag")
	if size < largeAttachment || end-size <= 5 || end-size > startupHead || end > total-5 ||
		(index != 0 && (index <= end || index >= total || total-index > startupIndex)) ||
		(tag != "" && !strongTag.MatchString(tag)) {
		return nil
	}
	return &mediaBlock{total: total, index: index, attachments: attachmentRegion{size, end},
		etag: tag, layout: "saved", expires: time.Now().Add(startupTTL)}
}

// This runs on the background warmup, after the full head passed HTTP checks.
func (c *startupCache) saveLayout(ctx context.Context, location string, head *mediaBlock) {
	if head.attachments.size == 0 || head.layout != "" || int64(len(head.data)) == head.omBytes {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 75*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.gate+"layout", nil)
	if err != nil {
		return
	}
	index := head.index
	if index <= head.attachments.end || head.total-index > startupIndex {
		index = 0
	}
	req.Header.Set("X-YaMM-Signature", fmt.Sprintf("%x", sha256.Sum256([]byte(location))))
	req.Header.Set("X-YaMM-Layout", fmt.Sprintf("%d:%d:%d:%d", head.total, head.attachments.end, head.attachments.size, index))
	if strongTag.MatchString(head.etag) {
		req.Header.Set("ETag", head.etag)
	}
	if resp, err := c.local.RoundTrip(req); err == nil {
		resp.Body.Close()
	}
}

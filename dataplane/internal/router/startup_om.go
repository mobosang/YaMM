package router

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Only the digest of the freshly authorized redirect goes to the loopback
// cache. This is not an arbitrary file-by-hash API or a CDN network request.
func (c *startupCache) localBlock(ctx context.Context, location string, start, length int64, validator string) *mediaBlock {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.gate+"block", nil)
	if err != nil {
		return nil
	}
	req.Header.Set("X-YaMM-Signature", fmt.Sprintf("%x", sha256.Sum256([]byte(location))))
	req.Header.Set("X-YaMM-Range", fmt.Sprintf("%d-%d", start, start+length-1))
	if start == 0 && validator == "" {
		req.Header.Set("X-YaMM-P2", "1")
	}
	if validator != "" {
		req.Header.Set("If-Match", validator)
	}
	resp, err := c.local.RoundTrip(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK && start == 0 && validator == "" {
		return verifiedP2(resp)
	}
	if resp.StatusCode == http.StatusNoContent && start == 0 && validator == "" {
		return savedLayout(resp.Header)
	}
	n := resp.ContentLength
	if resp.StatusCode != http.StatusPartialContent || n <= 0 || n > length || resp.Header.Get("Content-Encoding") != "" {
		return nil
	}
	sizeStr, ok := strings.CutPrefix(resp.Header.Get("Content-Range"), fmt.Sprintf("bytes %d-%d/", start, start+n-1))
	total, err := strconv.ParseInt(sizeStr, 10, 64)
	tag := resp.Header.Get("ETag")
	if !ok || err != nil || total < length || start > total-length || (validator != "" && tag != validator) ||
		(tag != "" && (len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"')) || (n != length && tag == "") {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, n+1))
	if err != nil || int64(len(data)) != n {
		return nil
	}
	b := &mediaBlock{data: data, total: total, etag: tag, omBytes: n, expires: time.Now().Add(startupTTL)}
	if start == 0 {
		b.parseHead()
		if len(data) >= 8 && string(data[4:8]) == "ftyp" {
			b.mime = "video/mp4"
		}
	}
	return b
}

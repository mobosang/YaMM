package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Only the private signer, after binding an authorized native URL to an
// immutable file fingerprint, can issue a verified prefix. Never trust CDN
// response headers, a cached offset or a filename to enable this path.
func verifiedP2(resp *http.Response) *mediaBlock {
	fields := strings.Split(resp.Header.Get("X-YaMM-P2"), ":")
	n := resp.ContentLength
	if len(fields) != 3 || n < 16 || n > startupIndex || resp.Header.Get("Content-Encoding") != "" {
		return nil
	}
	total, e1 := strconv.ParseInt(fields[0], 10, 64)
	first, e2 := strconv.ParseInt(fields[1], 10, 64)
	if e1 != nil || e2 != nil || first < n+(2<<20) || first > total-5 || total <= 0 {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, n+1))
	sum := sha256.Sum256(data)
	if err != nil || int64(len(data)) != n || hex.EncodeToString(sum[:]) != fields[2] {
		return nil
	}
	inside := false
	for pos, step := 0, 0; pos < len(data) && step < 256; step++ {
		id, l, size := ebmlHeader(data[pos:])
		if l == 0 || (step == 0 && id != ebmlHeaderID) || id == mkvCluster {
			return nil
		}
		elementStart := pos
		pos += l
		if id == mkvSegment && !inside {
			if size >= 0 && size != total-int64(pos) {
				return nil
			}
			inside = true
			continue
		}
		if size < 0 || size > n-int64(pos) {
			return nil
		}
		if inside && id == mkvAttachments {
			end := pos + int(size)
			if elementStart > startupHead || size == 0 || end >= len(data) {
				return nil
			}
			void, width, padding := ebmlHeader(data[end:])
			if void != ebmlVoidID || end+width != len(data) || padding != first-n {
				return nil
			}
			return &mediaBlock{data: data, total: total, index: tailIndex(data, total), omBytes: n,
				layout: "p2", p2: true, attachments: attachmentRegion{first - int64(pos), first},
				mime: "video/x-matroska", expires: time.Now().Add(startupTTL)}
		}
		pos += int(size)
	}
	return nil
}

const p2Cluster = 1 << 20

// An open-ended P2 seek needs both windows. A cold cache must never turn
// either local lookup into a CDN read.
func (c *startupCache) localP2Cluster(ctx context.Context, key [32]byte, location string, head *mediaBlock) *mediaBlock {
	first := head.attachments.end
	cluster := c.cachedProbe(ctx, key, location, first, p2Cluster)
	if !cluster.matchesHead(head, first) || cluster.omBytes != p2Cluster ||
		len(cluster.data) != p2Cluster || !hasElementID32(cluster.data, mkvCluster) {
		return nil
	}
	length := head.total - head.index
	index := c.cachedProbe(ctx, key, location, head.index, length)
	if !index.matchesHead(head, head.index) || int64(len(index.data)) != length || !hasElementID32(index.data, mkvCues) {
		return nil
	}
	return cluster
}

// SenPlayer can keep a read outstanding past its 256 KiB logical seek.
// Keep supplying small chunks while the player decides to seek. An idle
// pause here stalls the seek itself; unrestricted writes flood the socket.
type probeReader struct {
	ctx   context.Context
	src   io.Reader
	until time.Time
}

func (r *probeReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.until.IsZero() {
		r.until = time.Now().Add(200 * time.Millisecond)
	} else if time.Now().Before(r.until) {
		select {
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	} else {
		// A sequential reader must still receive the complete, unthrottled tail.
		return r.src.Read(p)
	}
	return r.src.Read(p[:min(len(p), 16<<10)])
}

type voidStream struct{ ctx context.Context }

func (v voidStream) Read(p []byte) (int, error) {
	if err := v.ctx.Err(); err != nil {
		return 0, err
	}
	clear(p)
	return len(p), nil
}

func (c *startupCache) serveP2(ctx context.Context, resp *http.Response, location string, b *mediaBlock, start, end int64) bool {
	last := int64(len(b.data))
	first := b.attachments.end
	readers := make([]io.Reader, 0, 3)
	copied := max(int64(0), min(end+1, last)-start)
	if copied > 0 {
		readers = append(readers, bytes.NewReader(b.data[start:start+copied]))
	}
	if pad := min(first, end+1) - max(start, last); pad > 0 {
		var padding io.Reader = voidStream{ctx}
		if copied > 0 && end >= first {
			align := -copied & (startupHead - 1)
			padding = io.MultiReader(io.LimitReader(padding, align), &probeReader{ctx: ctx, src: padding})
		}
		readers = append(readers, io.LimitReader(padding, pad))
	}
	var closer io.Closer = io.NopCloser(bytes.NewReader(nil))
	if end >= first {
		tail := &continuation{ctx: ctx, cache: c, location: location, next: first, end: end, total: b.total}
		readers = append(readers, tail)
		closer = tail
	}
	trace := spanFrom(ctx)
	if trace != nil {
		trace.OMBytes = copied
		trace.Layout = "p2"
		trace.AttachmentBytes = b.attachments.size
	}
	body := struct {
		io.Reader
		io.Closer
	}{io.MultiReader(readers...), closer}
	// Don't advertise the original ETag on the alternate representation.
	return c.respondRange(resp, b, body, start, end, rangeOutcome{hit: true, result: "p2_hit", trace: trace})
}

// Only the first open seek following a P2 header can be the player's media
// probe. The head belongs to this exact token, item, version and signed URL.
// Consume on ANY subsequent range so a later seek cannot become a proxy.
func (c *startupCache) advanceP2Probe(head *mediaBlock, start, end int64, trace *traceSpan) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	session, until := head.probeSession, head.probeUntil
	head.probeSession, head.probeUntil = "", time.Time{}
	if trace == nil || trace.Session == "" || end >= 0 ||
		head.index-head.attachments.end < p2Cluster || head.total-head.index > startupIndex {
		return false
	}
	if start == 0 {
		head.probeSession, head.probeUntil = trace.Session, now.Add(2*time.Second)
	}
	return session == trace.Session && now.Before(until) && start == head.attachments.end
}

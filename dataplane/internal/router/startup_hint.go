package router

import (
	"context"
	"crypto/sha256"
	"net/http"
	"strings"
	"time"
)

// Hints never decide routing or populate a selected-version cache entry.
type versionHint struct {
	id     string
	lookup bool
}
type versionPreference struct {
	source string
	until  time.Time
}

func (it *itemDTO) versionHints(prefixes []string) []versionHint {
	if len(it.MediaSources) > 16 {
		return nil
	}
	hints := make([]versionHint, len(it.MediaSources))
	seen := make(map[string]bool)
	for i, m := range it.MediaSources {
		id := strings.TrimSpace(m.ID)
		if id == "" || len(id) > 256 || seen[id] {
			return nil
		}
		seen[id] = true
		if (m.ItemID != "" && m.ItemID != it.ID) || it.startupSource(id, prefixes) == "" {
			continue
		}
		kind := classifyItemSync(it, prefixes, id)
		if kind != classifyDefault {
			hints[i] = versionHint{id, kind == classifyNeedsVersionLookup}
		}
	}
	return hints
}

func (c *startupCache) rememberSource(token, item, source string) {
	key := sha256.Sum256([]byte(token + "\x00" + item))
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.preferred) >= 512 {
		for k := range c.preferred {
			delete(c.preferred, k)
			break
		}
	}
	c.preferred[key] = versionPreference{source, time.Now().Add(30 * time.Minute)}
}

const detailDelay = 75 * time.Millisecond

func (c *startupCache) cancelDetail() {
	c.mu.Lock()
	c.invalidateDetailLocked()
	c.mu.Unlock()
}

func (c *startupCache) invalidateDetailLocked() {
	c.detailSeq++
	if c.seriesCancel != nil {
		c.seriesCancel()
		c.seriesCancel = nil
		c.seriesAt = time.Time{}
	}
}

func (c *startupCache) beginDetail(item string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidateDetailLocked()
	now := time.Now()
	burst := c.detailItem != item && now.Sub(c.detailAt) < detailDelay
	c.detailAt, c.detailItem = now, item
	return c.detailSeq, burst
}

// Some clients open a burst of unrelated details on returning to the list.
// Defer only speculative work, never the response or an explicit PlaybackInfo.
func (s *Service) detailWarm(snap snapshot, entry cacheEntry, item, token string, trace *traceSpan) {
	c := snap.startup
	if token == "" || !startupItem.MatchString(item) {
		return
	}
	seq, burst := c.beginDetail(item)
	c.mu.Lock()
	pref := c.preferred[sha256.Sum256([]byte(token+"\x00"+item))]
	c.mu.Unlock()
	hint, reason := versionHint{id: entry.sourceID}, "single"
	if len(entry.hints) > 0 {
		hint, reason = entry.hints[0], "first"
		for _, h := range entry.hints {
			if h.id == pref.source && time.Now().Before(pref.until) {
				hint, reason = h, "previous"
				break
			}
		}
	}
	if burst || !entry.direct || hint.id == "" {
		if entry.direct {
			trace.result("warm_skipped")
		}
		return
	}
	trace.result("detail_pending")
	time.AfterFunc(detailDelay, func() {
		current := func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.ctx.Err() == nil && c.detailSeq == seq }
		if !current() {
			return
		}
		if hint.lookup {
			ctx, cancel := context.WithTimeout(c.ctx, 350*time.Millisecond)
			defer cancel()
			headers := make(http.Header)
			headers.Set("X-Emby-Token", token)
			path := s.lookupVersionRealPath(ctx, snap, item, hint.id, nil, headers)
			if !pathMatchesPrefixes(path, snap.prefixes) || !current() {
				return
			}
		}
		scope := sha256.Sum256([]byte(token + "\x00" + item + "\x00" + hint.id))
		if !c.beginDetailWarm(scope, seq) {
			return
		}
		child := trace.child("warm_head", "HEAD", "direct", time.Now())
		if child != nil {
			child.Variant = child.trace.tag(hint.id)
			child.Hint = reason
		}
		c.warm(snap.directBase, item, hint.id, token, scope, child)
	})
}

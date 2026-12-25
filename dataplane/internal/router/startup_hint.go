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

// Navigation and progress belong to one viewer. The network warm-up
// budget remains global across viewers.
type detailWindow struct {
	owner        [32]byte
	item         string
	at           time.Time
	canceled     bool
	seriesCancel context.CancelFunc
	seriesLast   [32]byte
	seriesAt     time.Time
}

func (c *startupCache) currentDetailLocked(d *detailWindow) bool {
	return !d.canceled && c.details[d.owner] == d && c.ctx.Err() == nil
}

func (c *startupCache) cancelDetail(token string) {
	c.mu.Lock()
	if d := c.details[sha256.Sum256([]byte(token))]; d != nil {
		d.cancelLocked()
	}
	c.mu.Unlock()
}

func (d *detailWindow) cancelLocked() {
	d.canceled = true
	if d.seriesCancel != nil {
		d.seriesCancel()
		d.seriesCancel = nil
		d.seriesAt = time.Time{}
	}
}

func (c *startupCache) beginDetail(token, item string) (*detailWindow, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &detailWindow{owner: sha256.Sum256([]byte(token)), item: item, at: time.Now()}
	burst := false
	if prev := c.details[d.owner]; prev != nil {
		prev.cancelLocked()
		burst = prev.item != item && d.at.Sub(prev.at) < detailDelay
		d.seriesLast, d.seriesAt = prev.seriesLast, prev.seriesAt
	} else if len(c.details) >= 256 {
		for key, prev := range c.details {
			if d.at.Sub(prev.at) > 15*time.Second {
				delete(c.details, key)
			}
		}
		if len(c.details) >= 256 {
			return nil, true
		}
	}
	c.details[d.owner] = d
	return d, burst
}

// Some clients open a burst of unrelated details on returning to the list.
// Defer only speculative work, never the response or an explicit PlaybackInfo.
func (s *Service) detailWarm(snap snapshot, entry cacheEntry, item, token string, trace *traceSpan) {
	c := snap.startup
	if token == "" || !startupItem.MatchString(item) {
		return
	}
	detail, burst := c.beginDetail(token, item)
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
		current := func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.currentDetailLocked(detail) }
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
		if !c.beginDetailWarm(scope, detail) {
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

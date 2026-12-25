package router

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const seriesHint = "series"

var seriesUser = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,80}$`)
var hillsClient = regexp.MustCompile(`(?i)(?:^|[ ,])Client="Hills"`)

func hillsSeriesUser(r *http.Request, entry cacheEntry) string {
	if !entry.direct || !entry.series {
		return ""
	}
	ua := strings.ToLower(r.UserAgent())
	if ua != "hills" && !strings.HasPrefix(ua, "hills/") && !hillsClient.MatchString(r.Header.Get("X-Emby-Authorization")) && !hillsClient.MatchString(r.Header.Get("Authorization")) {
		return ""
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return ""
	}
	user := ""
	for k, values := range query {
		if !strings.EqualFold(k, "userid") {
			continue
		}
		if user != "" || len(values) != 1 || !seriesUser.MatchString(values[0]) {
			return ""
		}
		user = values[0]
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	for i, v := range parts {
		if strings.EqualFold(v, "users") && i+1 < len(parts) {
			pathUser := parts[i+1]
			if user != "" && user != pathUser {
				return ""
			}
			user = pathUser
			break
		}
	}
	if !seriesUser.MatchString(user) {
		return ""
	}
	return user
}

type seriesEpisode struct {
	itemDTO
	SeriesID                       string
	ParentIndexNumber, IndexNumber int
	UserData                       *struct {
		Played                *bool
		PlaybackPositionTicks int64
	}
}

// Require a complete, ordered list. Never substitute another episode when
// the preferred one is ambiguous, unavailable or on a different drive.
func seriesTarget(items []seriesEpisode, series string, prefixes []string) (string, string) {
	var resume, next *seriesEpisode
	var season, number int
	for i := range items {
		e := &items[i]
		if e.Type != "Episode" || e.SeriesID != series || !startupItem.MatchString(e.ID) || e.ParentIndexNumber < 1 || e.IndexNumber < 1 {
			return "", ""
		}
		if e.ParentIndexNumber < season || (e.ParentIndexNumber == season && e.IndexNumber <= number) {
			return "", ""
		}
		if e.UserData == nil || e.UserData.Played == nil || e.UserData.PlaybackPositionTicks < 0 {
			return "", ""
		}
		season, number = e.ParentIndexNumber, e.IndexNumber
		if *e.UserData.Played {
			continue
		}
		if e.UserData.PlaybackPositionTicks > 0 {
			if resume != nil {
				return "", ""
			}
			resume = e
		}
		if next == nil {
			next = e
		}
	}
	if resume != nil {
		next = resume
	}
	if next == nil || len(next.MediaSources) != 1 {
		return "", ""
	}
	m := next.MediaSources[0]
	if (m.ItemID != "" && m.ItemID != next.ID) || !pathMatchesPrefixes(m.realPath(), prefixes) {
		return "", ""
	}
	return next.ID, next.startupSource("", prefixes)
}

func (c *startupCache) seriesWarm(base string, prefixes []string, series, user, token string, trace *traceSpan) {
	if token == "" || !startupItem.MatchString(series) {
		return
	}
	key := sha256.Sum256([]byte(token + "\x00" + user + "\x00" + series))
	detail, burst := c.beginDetail(token, series)
	if burst {
		trace.result("warm_skipped")
		return
	}
	trace.result("series_pending")
	time.AfterFunc(detailDelay, func() {
		c.mu.Lock()
		if !c.currentDetailLocked(detail) || c.warming || (detail.seriesLast == key && time.Since(detail.seriesAt) < 15*time.Second) {
			c.mu.Unlock()
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, 650*time.Millisecond)
		detail.seriesCancel = cancel
		detail.seriesLast, detail.seriesAt = key, time.Now()
		c.mu.Unlock()
		child := trace.child("series_lookup", "GET", "direct", time.Now())
		item, source := c.lookupEpisode(ctx, base, prefixes, series, user, token, child)
		c.mu.Lock()
		detail.seriesCancel = nil
		c.mu.Unlock()
		cancel()
		if item == "" || source == "" {
			if child != nil && child.Result == "" {
				child.result("series_unknown")
			}
			child.finish()
			return
		}
		scope := sha256.Sum256([]byte(token + "\x00" + item + "\x00" + source))
		if !c.beginDetailWarm(scope, detail) {
			child.result("warm_skipped")
			child.finish()
			return
		}
		child.result("warm_started")
		child.finish()
		warm := child.child("warm_head", "HEAD", "direct", time.Now())
		if warm != nil {
			warm.Item, warm.Variant, warm.Hint = item, warm.trace.tag(source), seriesHint
		}
		c.warm(base, item, source, token, scope, warm)
	})
}

func (c *startupCache) lookupEpisode(ctx context.Context, base string, prefixes []string, series, user, token string, trace *traceSpan) (item, source string) {
	start := time.Now()
	defer func() {
		if ctx.Err() != nil {
			item, source = "", ""
		}
		if trace == nil {
			return
		}
		trace.UpstreamMS = time.Since(start).Milliseconds()
		if ctx.Err() == context.Canceled {
			trace.result("canceled")
		} else if ctx.Err() == context.DeadlineExceeded {
			trace.result("series_timeout")
		}
	}()
	q := url.Values{"UserId": {user}, "Fields": {"MediaSources,Path,SeriesId,UserData"}, "EnableUserData": {"true"}, "Limit": {"100"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/emby/Shows/"+series+"/Episodes?"+q.Encode(), nil)
	if err != nil {
		return "", ""
	}
	req.Header.Set("X-Emby-Token", token)
	resp, err := c.local.RoundTrip(req)
	if err != nil {
		trace.result("upstream_error")
		return "", ""
	}
	defer resp.Body.Close()
	const limit = 2 << 20
	if trace != nil {
		trace.Status, trace.UpstreamStatus = resp.StatusCode, resp.StatusCode
	}
	if resp.StatusCode != http.StatusOK {
		trace.result("upstream_error")
		return "", ""
	}
	if resp.ContentLength > limit {
		trace.result("series_oversize")
		return "", ""
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var list struct {
		Items            []seriesEpisode
		TotalRecordCount int
	}
	if err != nil {
		trace.result("upstream_error")
		return "", ""
	}
	if len(data) > limit {
		trace.result("series_oversize")
		return "", ""
	}
	if json.Unmarshal(data, &list) != nil {
		trace.result("series_invalid")
		return "", ""
	}
	if len(list.Items) > 100 || list.TotalRecordCount != len(list.Items) {
		return "", ""
	}
	return seriesTarget(list.Items, series, prefixes)
}

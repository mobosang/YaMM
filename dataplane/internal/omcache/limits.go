package omcache

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Use a fixed UTC+8 boundary even on small VPS images without tzdata.
func dayStart(now time.Time) int64 {
	const offset = 8 * 3600
	return (now.Unix()+offset)/86400*86400 - offset
}

type serverSettings struct {
	GlobalQPS   int `json:"global_qps"`
	LogCapacity int `json:"log_capacity"`
}

type window []time.Time

func (w *window) prune(now time.Time) {
	cut := now.Add(-time.Second)
	for len(*w) > 0 && !(*w)[0].After(cut) {
		*w = (*w)[1:]
	}
}
func (w *window) full(now time.Time, n int) bool {
	w.prune(now)
	return n > 0 && len(*w) >= n
}

const (
	lookupOp     = "lookup"
	publishOp    = "publish"
	downloadOp   = "download"
	uploadOp     = "upload"
	mediaWriteOp = "media_write"
)

type activity struct {
	last               time.Time
	reads, writes      window
	downloads, uploads int
}

type requestLog struct {
	At        int64  `json:"at"`
	UserID    string `json:"user_id"`
	Name      string `json:"name"`
	Operation string `json:"operation"`
	Resource  string `json:"resource"`
	Status    int    `json:"status"`
	Outcome   string `json:"outcome"`
	Millis    int64  `json:"ms"`
	Bytes     int64  `json:"bytes"`
}

type counters struct {
	Requests   int64 `json:"requests"`
	Limited    int64 `json:"limited"`
	Lookups    int64 `json:"lookups"`
	Hits       int64 `json:"hits"`
	Downloaded int64 `json:"downloaded"`
	Uploaded   int64 `json:"uploaded"`
}

type trafficMeter struct {
	mu        sync.Mutex
	settings  serverSettings
	users     map[string]*activity
	nextSweep time.Time
	starts    window
	totals    counters
	logs      []requestLog
}

func newTrafficMeter(settings serverSettings) *trafficMeter {
	return &trafficMeter{settings: settings, users: make(map[string]*activity)}
}

type rejection struct {
	scope   string
	reason  string
	seconds int64
}

func (l rejection) reply(w http.ResponseWriter) {
	w.Header().Set("Retry-After", strconv.FormatInt(l.seconds, 10))
	w.Header().Set("X-OM-Limit-Scope", l.scope)
	send(w, 429, map[string]any{"detail": l.reason, "scope": l.scope, "retry_after": l.seconds})
}

// Count admitted lookups atomically, including misses. Tests of credentials,
// rejected requests, manifests and asset transfers never consume a daily lookup.
func (s *Store) reserveLookup(ctx context.Context, id string, now time.Time) (bool, error) {
	day := dayStart(now)
	var used int
	err := s.db.QueryRowContext(ctx, `UPDATE om_client_limits SET
        used=CASE WHEN day=? THEN used+1 ELSE 1 END,day=?
        WHERE id=? AND enabled=1 AND (expires=0 OR expires>?)
        AND (day<>? OR daily_quota=0 OR used<daily_quota) RETURNING used`, day, day, id, now.Unix(), day).Scan(&used)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Serialize admission only. Never hold the lock across the transfer or a response.
func (s *Store) admit(ctx context.Context, c clientInfo, op string) (*activity, rejection, error) {
	m := s.meter
	m.mu.Lock()
	defer m.mu.Unlock()
	now := s.now()
	if !now.Before(m.nextSweep) {
		for id, u := range m.users {
			if u.downloads == 0 && u.uploads == 0 && now.Sub(u.last) >= time.Minute {
				delete(m.users, id)
			}
		}
		m.nextSweep = now.Add(time.Minute)
	}
	// A known exhausted day outlasts both one-second windows. Skip the
	// redundant short retry. The atomic update below still guards concurrent starts.
	if op == lookupOp && c.DailyQuota > 0 && c.Used >= c.DailyQuota && c.usageDay == dayStart(now) {
		return nil, rejection{op, "daily_quota", c.usageDay + 86400 - now.Unix()}, nil
	}
	if m.starts.full(now, m.settings.GlobalQPS) {
		return nil, rejection{"global", "qps", 1}, nil
	}
	u := m.users[c.ID]
	if u == nil {
		u = &activity{}
		m.users[c.ID] = u
	}
	u.last = now
	switch op {
	case lookupOp:
		if u.reads.full(now, c.QPS) {
			return nil, rejection{op, "qps", 1}, nil
		}
		if c.ID != "system" {
			ok, err := s.reserveLookup(ctx, c.ID, now)
			if err != nil {
				return nil, rejection{}, err
			}
			if !ok {
				return nil, rejection{op, "daily_quota", dayStart(now) + 86400 - now.Unix()}, nil
			}
		}
		u.reads = append(u.reads, now)
	case publishOp:
		if u.writes.full(now, c.WriteQPS) {
			return nil, rejection{op, "qps", 1}, nil
		}
		u.writes = append(u.writes, now)
	case downloadOp:
		if u.downloads >= c.Downloads {
			return nil, rejection{op, "concurrency", 1}, nil
		}
		u.downloads++
	case uploadOp, mediaWriteOp:
		if u.uploads >= c.Uploads {
			return nil, rejection{uploadOp, "concurrency", 1}, nil
		}
		// Unlike an ordinary asset, a media PUT also publishes its index row.
		if op == mediaWriteOp {
			if u.writes.full(now, c.WriteQPS) {
				return nil, rejection{uploadOp, "qps", 1}, nil
			}
			u.writes = append(u.writes, now)
		}
		u.uploads++
	}
	m.starts = append(m.starts, now)
	m.totals.Requests++
	return u, rejection{}, nil
}

func (m *trafficMeter) finish(u *activity, e requestLog) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.Status == 429 {
		m.totals.Limited++
	} else {
		switch e.Operation {
		case downloadOp:
			u.downloads--
			if e.Status == 200 {
				m.totals.Downloaded += e.Bytes
			}
		case uploadOp:
			u.uploads--
			if e.Status == 204 {
				m.totals.Uploaded += e.Bytes
			}
		case lookupOp:
			if e.Status == 200 {
				m.totals.Lookups++
				if e.Outcome == "hit" {
					m.totals.Hits++
				}
			}
		}
	}
	if m.settings.LogCapacity > 0 {
		if len(m.logs) >= m.settings.LogCapacity {
			m.logs = m.logs[1:]
		}
		m.logs = append(m.logs, e)
	}
}

type observedResponse struct {
	http.ResponseWriter
	event *requestLog
}

func (w *observedResponse) WriteHeader(code int) {
	w.event.Status = code
	w.ResponseWriter.WriteHeader(code)
}
func (w *observedResponse) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if w.event.Operation == downloadOp {
		w.event.Bytes += int64(n)
	}
	return n, err
}

func (s *Store) observe(w http.ResponseWriter, r *http.Request, c clientInfo, op string, serve http.HandlerFunc) {
	var resource string
	supplement := r.URL.Path == "/api/om-cache/media" || r.URL.Path == "/api/om-cache/identity"
	if op == lookupOp || supplement {
		parse := queryFingerprint
		if r.URL.Path == "/api/om-cache/compat/ff" {
			parse = ffFingerprint
		}
		fp, err := parse(r)
		if err != nil {
			failure(w, err)
			return
		}
		resource = fp.SHA1
	} else if op == publishOp {
		// Link and batch POST handlers validate fingerprints in the request body.
		if r.Method == http.MethodPut {
			resource = r.PathValue("sha1")
			if !hashPattern.MatchString(resource) {
				failure(w, errInvalid)
				return
			}
		}
	} else {
		resource = r.PathValue("digest")
		if !digestPattern.MatchString(resource) {
			failure(w, errInvalid)
			return
		}
	}
	start := s.now()
	admission := op
	if op == uploadOp && supplement {
		admission = mediaWriteOp
	}
	u, limit, err := s.admit(r.Context(), c, admission)
	if err != nil {
		failure(w, err)
		return
	}
	e := requestLog{At: start.UnixMilli(), UserID: c.ID, Name: c.Name, Operation: op, Resource: resource, Status: 200}
	defer func() {
		e.Millis = s.now().Sub(start).Milliseconds()
		s.meter.finish(u, e)
	}()
	if limit.seconds > 0 {
		e.Status, e.Outcome = 429, limit.reason
		limit.reply(w)
		return
	}
	serve(&observedResponse{w, &e}, r)
}

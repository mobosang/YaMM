package router

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/maphash"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const traceCapacity = 512
const traceTTL = 30 * time.Minute

var reportPath = regexp.MustCompile(`(?i)^/(?:emby/)?sessions/playing(?:/(progress|stopped))?/?$`)

// Only allowlisted fields leave the proxy. Correlation tags are process-local.
// Never retain a request, URL, response body, raw session ID, token or client IP.
type PlayEvent struct {
	ID              uint64 `json:"id"`
	Parent          uint64 `json:"parent,omitempty"`
	At              int64  `json:"at_ms"`
	Item            string `json:"item_id"`
	Client          string `json:"client,omitempty"`
	Session         string `json:"session,omitempty"`
	Variant         string `json:"variant,omitempty"`
	Kind            string `json:"kind"`
	Method          string `json:"method"`
	Route           string `json:"route"`
	Range           string `json:"range,omitempty"`
	Result          string `json:"result,omitempty"`
	UpstreamStatus  int    `json:"upstream_status,omitempty"`
	Status          int    `json:"status,omitempty"`
	LookupMS        int64  `json:"lookup_ms,omitempty"`
	UpstreamMS      int64  `json:"upstream_ms"`
	GateMS          int64  `json:"gate_ms,omitempty"`
	JoinMS          int64  `json:"join_ms,omitempty"`
	Bytes           *int64 `json:"bytes,omitempty"`
	TransferMS      *int64 `json:"transfer_ms,omitempty"`
	Hint            string `json:"hint,omitempty"`
	OMBytes         int64  `json:"om_bytes,omitempty"`
	AttachmentBytes int64  `json:"attachment_bytes,omitempty"`
	Layout          string `json:"layout,omitempty"`
	FirstByteMS     *int64 `json:"first_byte_ms,omitempty"`
	ElapsedMS       int64  `json:"elapsed_ms"`
	InfoToPlayMS    *int64 `json:"info_to_play_ms,omitempty"`
	GetToPlayMS     *int64 `json:"get_to_play_ms,omitempty"`
}

type playTrace struct {
	seed     maphash.Seed
	sequence atomic.Uint64
	mu       sync.Mutex
	ring     [traceCapacity]PlayEvent
	next     int
}

func newPlayTrace() *playTrace { return &playTrace{seed: maphash.MakeSeed()} }

func (t *playTrace) tag(value string) string {
	if value == "" {
		return ""
	}
	return fmt.Sprintf("%016x", maphash.String(t.seed, value))
}

type traceSpan struct {
	PlayEvent
	trace *playTrace
	start time.Time
	sent  time.Time
}

type spanKey struct{}

// Keep the header timestamp for startup correlation. An interrupted Range
// can finish much later, or outlive the original entry in the ring.
func (s *traceSpan) transfer(n int64) {
	if s == nil {
		return
	}
	t := s.trace
	ms := time.Since(s.start).Milliseconds()
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.ring {
		if t.ring[i].ID == s.ID {
			t.ring[i].Bytes = &n
			// An open Range may be cancelled partway through the cached prefix.
			t.ring[i].OMBytes = min(t.ring[i].OMBytes, n)
			t.ring[i].TransferMS = &ms
			return
		}
	}
}

type streamWriter struct {
	http.ResponseWriter
	written int64
}

func (w *streamWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *streamWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.written += int64(n)
	return n, err
}

func (s *traceSpan) context(ctx context.Context) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, spanKey{}, s)
}

func spanFrom(ctx context.Context) *traceSpan {
	s, _ := ctx.Value(spanKey{}).(*traceSpan)
	return s
}

func (s *traceSpan) result(value string) {
	if s != nil {
		s.Result = value
	}
}

func cdnTrace(ctx context.Context, kind string, start, end int64) *traceSpan {
	span := spanFrom(ctx).child(kind, "GET", "cdn", time.Now())
	if span != nil {
		span.Range = fmt.Sprintf("%d-%d", start, end)
		span.Result = "invalid_request"
	}
	return span
}

// Report the first actual media byte (response headers are measured separately).
// This observer only wraps bounded block reads, never a full video copy.
type firstRead struct {
	io.Reader
	span *traceSpan
}

func (r firstRead) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.span.observe(n)
	return n, err
}

func (s *traceSpan) observe(n int) {
	if s != nil && n > 0 && s.FirstByteMS == nil {
		ms := time.Since(s.sent).Milliseconds()
		s.FirstByteMS = &ms
	}
}

func (s *traceSpan) child(kind, method, route string, start time.Time) *traceSpan {
	if s == nil {
		return nil
	}
	return &traceSpan{trace: s.trace, start: start, PlayEvent: PlayEvent{
		ID: s.trace.sequence.Add(1), Parent: s.ID, At: start.UnixMilli(), Item: s.Item,
		Client: s.Client, Session: s.Session, Variant: s.Variant, Kind: kind, Method: method, Route: route,
	}}
}

func (s *traceSpan) finish() {
	if s == nil {
		return
	}
	s.ElapsedMS = time.Since(s.start).Milliseconds()
	t := s.trace
	t.mu.Lock()
	defer t.mu.Unlock()
	if s.Kind == "progress" || s.Kind == "playing" && s.Status >= 200 && s.Status < 300 {
		if !t.matchReport(&s.PlayEvent) {
			return
		}
	}
	t.ring[t.next] = s.PlayEvent
	t.next = (t.next + 1) % traceCapacity
}

// A known mismatch always wins over a single matching tag.
func (e *PlayEvent) belongsTo(report *PlayEvent) bool {
	if e.Item != report.Item || e.At > report.At || e.At < report.At-60000 ||
		e.Status < 200 || e.Status >= 400 || (e.Variant != "" && report.Variant != "" && e.Variant != report.Variant) ||
		(e.Client != "" && report.Client != "" && e.Client != report.Client) {
		return false
	}
	if report.Session != "" && e.Session != "" {
		return e.Session == report.Session
	}
	return e.Client != "" && e.Client == report.Client
}

// Use request arrival times, not completion order. Never include a detail warmup.
func (t *playTrace) matchReport(report *PlayEvent) bool {
	var playing, stopped, info, first, progress int64
	for i := range t.ring {
		e := &t.ring[i]
		if !e.belongsTo(report) {
			continue
		}
		switch e.Kind {
		case "playing":
			playing = max(playing, e.At)
		case "stopped":
			stopped = max(stopped, e.At)
		case "progress":
			progress = max(progress, e.At)
		case "playback_info":
			info = max(info, e.At)
		}
	}
	if report.Kind == "progress" {
		return playing > max(progress, stopped)
	}
	boundary := max(playing, stopped)
	if info > boundary {
		ms := report.At - info
		report.InfoToPlayMS = &ms
	}
	for i := range t.ring {
		e := &t.ring[i]
		if e.Kind != "stream" || e.Method != "GET" || e.At <= boundary || e.At < info || !e.belongsTo(report) {
			continue
		}
		if first == 0 || e.At < first {
			first = e.At
		}
	}
	if first > 0 {
		ms := report.At - first
		report.GetToPlayMS = &ms
	}
	return true
}

// Trace is fetched on demand through the loopback control API, never /healthz.
func (s *Service) Trace() []PlayEvent {
	t := s.currentSnapshot().trace
	events := make([]PlayEvent, 0)
	if t == nil {
		return events
	}
	cutoff := time.Now().Add(-traceTTL).UnixMilli()
	t.mu.Lock()
	for i := range t.ring {
		if t.ring[i].At >= cutoff {
			events = append(events, t.ring[i])
		}
	}
	t.mu.Unlock()
	slices.SortFunc(events, func(a, b PlayEvent) int {
		if a.At != b.At {
			return int(b.At - a.At)
		}
		return int(b.ID - a.ID)
	})
	return events
}

// Inspect a small JSON body without consuming any bytes from the upstream.
func readJSONPrefix(r *http.Request, limit int64, dst any) bool {
	if r.Body == nil || r.ContentLength > limit {
		return false
	}
	body := r.Body
	buf, err := io.ReadAll(io.LimitReader(body, limit+1))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(buf), body), body}
	return err == nil && int64(len(buf)) <= limit && json.Unmarshal(buf, dst) == nil
}

func (t *playTrace) request(r *http.Request, kind, item, source string, start time.Time) *traceSpan {
	if t == nil {
		return nil
	}
	var session string
	if kind == "" {
		if r.Method != http.MethodPost {
			return nil
		}
		match := reportPath.FindStringSubmatch(r.URL.Path)
		if match == nil {
			return nil
		}
		kind = strings.ToLower(match[1])
		if kind == "" {
			kind = "playing"
		}
		var report struct {
			ItemID                       json.RawMessage
			PlaySessionID, MediaSourceID string
			PositionTicks                int64
			IsPaused                     bool
		}
		if readJSONPrefix(r, 32<<10, &report) {
			item = strings.Trim(string(report.ItemID), "\"")
			session, source = report.PlaySessionID, report.MediaSourceID
			if kind == "progress" && (report.IsPaused || report.PositionTicks <= 0) {
				return nil
			}
		} else if kind == "progress" {
			return nil
		}
	}
	for k, v := range r.URL.Query() {
		if len(v) == 0 {
			continue
		}
		switch strings.ToLower(k) {
		case "itemid":
			if item == "" {
				item = v[0]
			}
		case "playsessionid":
			if session == "" {
				session = v[0]
			}
		case "mediasourceid":
			if source == "" {
				source = v[0]
			}
		}
	}
	if len(item) > 20 || !startupItem.MatchString(item) {
		return nil
	}
	e := PlayEvent{ID: t.sequence.Add(1), At: start.UnixMilli(), Item: strings.Clone(item), Kind: kind,
		Client: t.tag(ExtractClientToken(r)), Session: t.tag(session), Variant: t.tag(source), Method: r.Method, Route: "default"}
	if start, end, ok := singleRange(r.Header); ok {
		e.Range = strconv.FormatInt(start, 10) + "-"
		if end >= 0 {
			e.Range += strconv.FormatInt(end, 10)
		}
	} else if r.Header.Get("Range") != "" {
		e.Range = "other"
	}
	return &traceSpan{trace: t, start: start, PlayEvent: e}
}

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
	Simulcast       string `json:"simulcast,omitempty"`
	SimulcastMS     int64  `json:"simulcast_ms,omitempty"`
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
	progressSeen    bool   // Owned by this Playing event, only accessed under playTrace.mu.
}

type playTrace struct {
	seed     maphash.Seed
	sequence atomic.Uint64
	mu       sync.Mutex
	ring     [traceCapacity]PlayEvent
	probes   [traceCapacity]*probeRef // Never included in the public event snapshot.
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
	probe *probeRef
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

func (s *traceSpan) finish() *probeRef {
	if s == nil {
		return nil
	}
	s.ElapsedMS = time.Since(s.start).Milliseconds()
	t := s.trace
	t.mu.Lock()
	defer t.mu.Unlock()
	if s.Kind == "progress" && (s.Status < 200 || s.Status >= 300) {
		return nil
	}
	var ref *probeRef
	if s.Kind == "progress" || s.Kind == "playing" && s.Status >= 200 && s.Status < 300 {
		var ok bool
		if ref, ok = t.matchReport(&s.PlayEvent); !ok {
			return nil
		}
	}
	t.ring[t.next] = s.PlayEvent
	t.probes[t.next] = s.probe
	t.next = (t.next + 1) % traceCapacity
	return ref
}

// Session filtering follows this check: even a different session's stop
// can fence a GET that carried only the client tag.
func (e *PlayEvent) inReportScope(report *PlayEvent) bool {
	if e.Item != report.Item || report.arrivedBefore(e) || e.At < report.At-60000 ||
		e.Status < 200 || e.Status >= 400 || (e.Variant != "" && report.Variant != "" && e.Variant != report.Variant) ||
		e.Client != report.Client {
		return false
	}
	return e.Client != "" && e.Client == report.Client || e.Session != "" && e.Session == report.Session
}

type reportTimes struct {
	playing *PlayEvent
	info    int64
}

func (r *reportTimes) includePlaying(e *PlayEvent) {
	if r.playing == nil || r.playing.arrivedBefore(e) {
		r.playing = e
	}
}

type reportWindow struct {
	reportTimes
	stopped, clientStop int64
	streams             [traceCapacity]uint16
	count               int
}

// Use arrival times, not completion order. Scan the ring once and defer
// choosing among matching GETs until all session boundaries are known.
func (t *playTrace) collectWindow(report *PlayEvent, window *reportWindow) {
	var untagged reportTimes
	for i := range t.ring {
		e := &t.ring[i]
		if !e.inReportScope(report) {
			continue
		}
		if e.Kind == "stopped" {
			window.clientStop = max(window.clientStop, e.At)
		}
		if e.Session != "" && report.Session != "" && e.Session != report.Session {
			continue
		}
		times := &window.reportTimes
		if e.Session == "" {
			times = &untagged
		}
		switch e.Kind {
		case "playing":
			if e.Status < 300 {
				times.includePlaying(e)
			}
		case "stopped":
			window.stopped = max(window.stopped, e.At)
		case "playback_info":
			times.info = max(times.info, e.At)
		case "stream":
			if e.Method == http.MethodGet {
				window.streams[window.count] = uint16(i)
				window.count++
			}
		}
	}
	// A stop on the same client/item/version ends ambiguous evidence only.
	// Concurrent streams explicitly bound to another session remain valid.
	if untagged.playing != nil && untagged.playing.At > window.clientStop {
		window.includePlaying(untagged.playing)
	}
	if untagged.info > window.clientStop {
		window.info = max(window.info, untagged.info)
	}
}

// ID is assigned on arrival. The ring is written in completion order.
func (e *PlayEvent) arrivedBefore(other *PlayEvent) bool {
	return e.At < other.At || e.At == other.At && e.ID < other.ID
}

func (t *playTrace) matchReport(report *PlayEvent) (*probeRef, bool) {
	var window reportWindow
	t.collectWindow(report, &window)
	progress := report.Kind == "progress"
	// Progress may omit the version or session. Restrict both the GETs and
	// session boundaries to the identity established by Playing, when known.
	if play := window.playing; progress && play != nil &&
		(report.Session == "" && play.Session != "" || report.Variant == "" && play.Variant != "") {
		scope := *report
		if scope.Session == "" {
			scope.Session = play.Session
		}
		if scope.Variant == "" {
			scope.Variant = play.Variant
		}
		window = reportWindow{}
		t.collectWindow(&scope, &window)
	}
	boundary := window.stopped
	if progress {
		if window.playing == nil || window.playing.At <= boundary || window.playing.progressSeen {
			return nil, false
		}
		// Claim exactly once even if the response to an earlier progress
		// arrives later and cannot see the newer event in its time window.
		window.playing.progressSeen = true
	} else {
		if window.playing != nil {
			boundary = max(boundary, window.playing.At)
		}
		if window.info > boundary {
			ms := report.At - window.info
			report.InfoToPlayMS = &ms
		}
	}
	var selected *PlayEvent
	var ref *probeRef
	for _, i := range window.streams[:window.count] {
		e := &t.ring[i]
		// PlaybackInfo is inclusive at millisecond precision, Stopped is exclusive.
		if e.At <= boundary || e.At < window.info || (e.Session == "" && e.At <= window.clientStop) {
			continue
		}
		if progress {
			// Only the latest authorized GET from the same client may trigger I/O.
			if report.Client != "" && e.Client == report.Client && t.probes[i] != nil &&
				(selected == nil || selected.arrivedBefore(e)) {
				selected, ref = e, t.probes[i]
			}
		} else if selected == nil || e.arrivedBefore(selected) {
			selected = e
		}
	}
	if !progress && selected != nil {
		ms := report.At - selected.At
		report.GetToPlayMS = &ms
	}
	return ref, true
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
	if span := parseStartupRange(r.Header); span.reason == "" && span.suffix == 0 {
		start, end := span.start, span.end
		e.Range = strconv.FormatInt(start, 10) + "-"
		if end >= 0 {
			e.Range += strconv.FormatInt(end, 10)
		}
	} else if span.suffix > 0 {
		e.Range = "-" + strconv.FormatInt(span.suffix, 10)
	} else if r.Header.Get("Range") != "" {
		e.Range = "other"
	}
	return &traceSpan{trace: t, start: start, PlayEvent: e}
}

package router

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestProbeRequiresSuccessfulMatchedProgress(t *testing.T) {
	tr := newPlayTrace()
	ref := &probeRef{file: [32]byte{1}}
	record := func(kind, user, version string, status int, at int64) *probeRef {
		s := traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{
			Item: "42", Kind: kind, Status: status, At: at, Client: user, Variant: version}}
		if kind == "stream" {
			s.Method = http.MethodGet
			s.probe = ref
		}
		return s.finish()
	}
	record("stream", "u", "v", 206, 100)
	record("playing", "u", "v", 204, 101)
	if record("progress", "v", "v", 204, 102) != nil ||
		record("progress", "u", "other", 204, 103) != nil ||
		record("progress", "u", "v", 403, 104) != nil ||
		record("progress", "u", "v", 204, 105) != ref ||
		record("progress", "u", "v", 204, 106) != nil {
		t.Fatal("only the first authorized progress can enqueue a probe")
	}
	record("stopped", "u", "v", 204, 107)
	record("playing", "u", "v", 204, 108)
	if record("progress", "u", "v", 204, 109) != nil {
		t.Fatal("stale GET from a previous session")
	}
}

func TestProbeProgressUsesPlayingIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, otherVariant, otherSession, progressVariant, progressSession string
	}{
		{"missing variant", "B", "X", "", "X"},
		{"missing session", "A", "Y", "A", ""},
		{"missing both", "B", "Y", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newPlayTrace()
			record := func(kind string, at int64, variant, session string, ref *probeRef) *probeRef {
				s := traceSpan{trace: tr, start: time.Now(), probe: ref, PlayEvent: PlayEvent{
					Item: "42", Client: "user", Variant: variant, Session: session,
					Kind: kind, At: at, Status: 200, Method: http.MethodGet}}
				return s.finish()
			}
			first, other := &probeRef{file: [32]byte{1}}, &probeRef{file: [32]byte{2}}
			record("stream", 100, "A", "X", first)
			record("playing", 101, "A", "X", nil)
			record("stream", 102, tc.otherVariant, tc.otherSession, other)
			if got := record("progress", 103, tc.progressVariant, tc.progressSession, nil); got != first {
				t.Fatalf("progress selected %p, want Playing's GET %p", got, first)
			}
		})
	}
}

func TestProbeOutOfOrderProgressCannotReplaceNewGrant(t *testing.T) {
	tr := newPlayTrace()
	span := func(kind string, at int64) *traceSpan {
		return &traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{
			Item: "42", Client: "user", Variant: "A", Session: "X", At: at,
			Kind: kind, Method: http.MethodGet, Status: 200}}
	}
	old, fresh := span("stream", 100), span("stream", 103)
	old.probe = &probeRef{signature: [32]byte{1}}
	fresh.probe = &probeRef{signature: [32]byte{2}}
	old.finish()
	span("playing", 101).finish()
	delayed := span("progress", 102)
	fresh.finish()
	if span("progress", 104).finish() != fresh.probe || delayed.finish() != nil {
		t.Fatal("an earlier progress response must not enqueue an older grant")
	}
	span("playing", 105).finish()
	if span("progress", 106).finish() != fresh.probe {
		t.Fatal("a new Playing must allow its own progress")
	}
}

func TestProbeSelectsLastAuthorizedGET(t *testing.T) {
	first := &probeRef{file: [32]byte{1}}
	second := &probeRef{file: [32]byte{2}}
	for _, test := range []struct {
		name, method        string
		status              int
		before, after, want *probeRef
	}{
		{"HEAD after GET", http.MethodHead, 200, first, nil, first},
		{"HEAD alone", http.MethodHead, 200, nil, nil, nil},
		{"HEAD cannot authorize", http.MethodHead, 200, first, second, first},
		{"GET without binding", http.MethodGet, 302, first, nil, first},
		{"new authorized GET", http.MethodGet, 206, first, second, second},
		{"denied GET", http.MethodGet, 403, first, second, first},
	} {
		t.Run(test.name, func(t *testing.T) {
			tr := newPlayTrace()
			record := func(kind, method string, at int64, status int, ref *probeRef) *probeRef {
				span := traceSpan{trace: tr, probe: ref, start: time.Now(), PlayEvent: PlayEvent{
					Item: "42", Client: "user", Variant: "v", Kind: kind, Method: method, At: at, Status: status}}
				return span.finish()
			}
			if test.before != nil {
				record("stream", http.MethodGet, 100, 206, test.before)
			}
			record("playing", http.MethodPost, 101, 204, nil)
			record("stream", test.method, 102, test.status, test.after)
			if got := record("progress", http.MethodPost, 103, 204, nil); got != test.want {
				t.Fatalf("got %p, want %p", got, test.want)
			}
		})
	}
}

func TestProbeBreaksSameMillisecondTiesByArrivalID(t *testing.T) {
	for _, tc := range []struct {
		name    string
		slot    int
		reverse bool
	}{
		{"in order", 0, false},
		{"ring wrap", traceCapacity - 1, false},
		{"out of order completion", 0, true},
		{"out of order around wrap", traceCapacity - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newPlayTrace()
			tr.next = tc.slot
			span := func(id uint64, at int64, kind string) *traceSpan {
				return &traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{
					ID: id, At: at, Item: "42", Client: "user", Variant: "v", Session: "A",
					Kind: kind, Status: 200}}
			}
			first, second := span(1, 100, "stream"), span(2, 100, "stream")
			first.Method, second.Method = http.MethodGet, http.MethodGet
			first.probe, second.probe = &probeRef{file: [32]byte{1}}, &probeRef{file: [32]byte{2}}
			if tc.reverse {
				second.finish()
				first.finish()
			} else {
				first.finish()
				second.finish()
			}
			play := span(3, 200, "playing")
			play.finish()
			if play.GetToPlayMS == nil || *play.GetToPlayMS != 100 {
				t.Fatal("same-millisecond GETs changed startup timing")
			}
			if got := span(4, 300, "progress").finish(); got != second.probe {
				t.Fatal("expected the last authorized GET by arrival ID")
			}
		})
	}
}

func TestProbeAndPlaybackTimingUseSameStreamBoundary(t *testing.T) {
	for _, test := range []struct {
		name, boundary string
		getAt          int64
		want           bool
	}{
		{"GET before info", "playback_info", 99, false},
		{"GET with info", "playback_info", 100, true},
		{"GET after info", "playback_info", 101, true},
		{"GET before stop", "stopped", 99, false},
		{"GET with stop", "stopped", 100, false},
		{"GET after stop", "stopped", 101, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			tr := newPlayTrace()
			ref := &probeRef{file: [32]byte{1}}
			span := func(kind string, at int64) *traceSpan {
				return &traceSpan{trace: tr, start: time.Now(), PlayEvent: PlayEvent{
					Item: "42", Client: "user", Variant: "v", Kind: kind, Method: http.MethodPost, At: at, Status: 200}}
			}
			span(test.boundary, 100).finish()
			get := span("stream", test.getAt)
			get.Method, get.probe = http.MethodGet, ref
			get.finish()
			playing := span("playing", 102)
			playing.finish()
			if (playing.GetToPlayMS != nil) != test.want {
				t.Fatalf("incorrect GET timing: %v", playing.GetToPlayMS)
			}
			if got := span("progress", 103).finish(); (got == ref) != test.want {
				t.Fatalf("GET matched for probe: %v, want %v", got == ref, test.want)
			}
		})
	}
}

func TestProbeHandoffDoesNotWaitOrExportVirtualBytes(t *testing.T) {
	for _, p2 := range []bool{false, true} {
		got := make(chan string, 1)
		finish := make(chan struct{})
		c := newStartupCache(1, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("X-YaMM-Probe") != "internal" || r.Header.Get("X-YaMM-Event") != "progress" ||
				strings.Contains(r.URL.String(), "sig=") || r.URL.Hostname() != "127.0.0.1" {
				t.Error("invalid local probe request")
			}
			var data []byte
			if r.Body != nil {
				data, _ = io.ReadAll(r.Body)
			}
			got <- string(data)
			select {
			case <-finish:
			case <-r.Context().Done():
				t.Error("callback blocked caller")
			}
			return jsonResp(204, nil), nil
		}))
		c.probeToken = "internal"
		ref := probeRef{file: [32]byte{1}}
		for offset, data := range map[int64]string{0: "head", 96: "tail"} {
			c.storeLocked(blockKey{ref.file, offset}, &mediaBlock{data: []byte(data), total: 100, index: 96,
				expires: time.Now().Add(time.Minute), p2: p2 && offset == 0})
		}
		c.offerProbe("progress", ref)
		select {
		case data := <-got:
			if p2 && data != "" || !p2 && data != "headtail" {
				t.Fatalf("P2=%t, got %q", p2, data)
			}
		case <-time.After(time.Second):
			t.Fatal("no handoff")
		}
		close(finish)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		for len(c.probeSlots) > 0 && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		cancel()
		c.close()
	}
}

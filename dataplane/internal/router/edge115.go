package router

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"time"
)

var edgePath = regexp.MustCompile(`(?i)^/(emby/)?(sessions/playing(/progress|/stopped)?|videos/[0-9]+/original\.(mkv|mp4)|(users/[^/]+/)?items/[0-9]+(/playbackinfo)?/?)$`)

func edgeEligible(r *http.Request) bool {
	return (r.Method == "GET" || r.Method == "HEAD" || r.Method == "POST") &&
		r.ContentLength >= 0 && r.ContentLength <= 4<<20 && r.Header.Get("Upgrade") == "" && edgePath.MatchString(r.URL.Path)
}

type edgeTransport struct {
	path   string
	local  *http.Transport
	origin http.RoundTripper
}

func newEdgeTransport(path string, origin http.RoundTripper) *edgeTransport {
	dialer := net.Dialer{Timeout: time.Second}
	local := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", path)
		},
		DisableCompression: true, ResponseHeaderTimeout: 35 * time.Second, IdleConnTimeout: 30 * time.Second,
	}
	return &edgeTransport{path, local, origin}
}

func (e *edgeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	local := r.Clone(r.Context())
	local.URL.Scheme = "http"
	// Keep the original body open for fallback only if the socket never connected.
	if r.Body != nil {
		local.Body = io.NopCloser(r.Body)
	}
	resp, err := e.local.RoundTrip(local)
	var op *net.OpError
	dialFailed := errors.As(err, &op) && op.Op == "dial"
	safe := (r.Method == "GET" || r.Method == "HEAD") && r.ContentLength == 0
	if r.Context().Err() == nil && (dialFailed || safe && (err != nil || resp.StatusCode >= 502 && resp.StatusCode <= 504)) {
		if resp != nil {
			resp.Body.Close()
		}
		return e.origin.RoundTrip(r)
	}
	if r.Body != nil {
		r.Body.Close()
	}
	return resp, err
}

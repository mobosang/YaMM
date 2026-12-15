package router

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEdge115Routes(t *testing.T) {
	for _, path := range []string{"/emby/Items/42", "/Videos/42/original.mkv", "/emby/Sessions/Playing/Progress", "/Items/42/PlaybackInfo"} {
		if !edgeEligible(httptest.NewRequest("GET", path, nil)) {
			t.Fatal(path)
		}
	}
	for _, path := range []string{"/socket", "/Items/42/Images/Primary", "/Videos/42/stream.m3u8"} {
		if edgeEligible(httptest.NewRequest("GET", path, nil)) {
			t.Fatal(path)
		}
	}
}

func TestEdge115Fallback(t *testing.T) {
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if r.Method == "POST" && string(body) != "progress" {
			t.Error("lost report body")
		}
		w.WriteHeader(204)
	}))
	defer origin.Close()
	socket := t.TempDir() + "/edge.sock"
	transport := newEdgeTransport(socket, http.DefaultTransport)
	defer transport.local.CloseIdleConnections()
	request := func(method string, expected int) {
		t.Helper()
		var body io.Reader
		if method == "POST" {
			body = strings.NewReader("progress")
		}
		r, _ := http.NewRequest(method, origin.URL+"/Items/42", body)
		resp, err := transport.RoundTrip(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != expected {
			t.Fatal(resp.StatusCode)
		}
	}
	request("GET", 204)
	request("POST", 204)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(502)
	})}
	defer server.Close()
	go server.Serve(listener)
	request("GET", 204)
	request("POST", 502)
	if calls.Load() != 3 {
		t.Fatal("unexpected replay")
	}
}

func TestEdge115KeepAliveDisconnect(t *testing.T) {
	var fallback atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallback.Add(1)
		w.WriteHeader(204)
	}))
	defer origin.Close()
	socket := t.TempDir() + "/edge.sock"
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(204)
			return
		}
		panic(http.ErrAbortHandler)
	})}
	defer server.Close()
	go server.Serve(listener)
	transport := newEdgeTransport(socket, http.DefaultTransport)
	defer transport.local.CloseIdleConnections()
	for _, method := range []string{"GET", "GET", "POST"} {
		req, _ := http.NewRequest(method, origin.URL+"/Items/42", nil)
		resp, err := transport.RoundTrip(req)
		if method == "POST" {
			if err == nil {
				resp.Body.Close()
				t.Fatal("interrupted POST was replayed")
			}
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.Fatal(resp.StatusCode)
		}
	}
	if fallback.Load() != 1 {
		t.Fatal("expected exactly one fallback GET")
	}
}

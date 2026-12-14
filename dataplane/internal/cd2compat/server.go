package cd2compat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	rpcPrefix         = "/clouddrive.CloudDriveFileSrv/"
	streamIdleTimeout = 14 * time.Second
)

var (
	allowedMethods = map[string]bool{
		"FindFileByPath":     true,
		"GetSubFiles":        true,
		"GetDownloadUrlPath": true,
	}
	grpcWebTypes = map[string]bool{
		"application/grpc-web+proto": true,
		"application/grpc-web":       true,
	}
	forwardHeaders = []string{
		"Authorization", "Content-Type", "Accept", "User-Agent",
		"X-Grpc-Web", "X-User-Agent", "Grpc-Timeout", "Grpc-Accept-Encoding",
	}
	replyHeaders = []string{
		"Content-Type", "Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin",
		"Grpc-Encoding", "Grpc-Accept-Encoding", "WWW-Authenticate",
	}
)

// Config defines hot-reloadable CD2 compat proxy settings.
type Config struct {
	Enabled         bool     `json:"enabled"`
	ListenHost      string   `json:"listen_host"`
	ListenPort      int      `json:"listen_port"`
	UpstreamCD2URL  string   `json:"upstream_cd2_url"`
	ManagedLinkPort int      `json:"managed_link_port,omitempty"`
	SourceRoots     []string `json:"source_roots"`
	ConfigVersion   uint64   `json:"config_version,omitempty"`
}

// Status reports live state back to the control plane.
type Status struct {
	Running        bool     `json:"running"`
	BoundHost      string   `json:"bound_host"`
	BoundPort      int      `json:"bound_port"`
	UpstreamCD2URL string   `json:"upstream_cd2_url"`
	SourceRoots    []string `json:"source_roots"`
	ConfigVersion  uint64   `json:"config_version"`
	Error          string   `json:"error"`
}

// NormalizeSourceRoots validates and normalizes CD2 archive prefixes to "/.../" form.
func NormalizeSourceRoots(raw []string) ([]string, error) {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		val := strings.TrimSpace(item)
		if val == "" {
			continue
		}
		for _, r := range val {
			if r < 32 || r == '\\' {
				return nil, fmt.Errorf("光鸭缓存前缀包含无效字符：%s", val)
			}
		}
		parts := make([]string, 0)
		for _, p := range strings.Split(val, "/") {
			if p == "" {
				continue
			}
			if p == "." || p == ".." {
				return nil, fmt.Errorf("光鸭缓存前缀格式无效：%s", val)
			}
			parts = append(parts, p)
		}
		if len(parts) == 0 {
			return nil, fmt.Errorf("光鸭缓存前缀格式无效：%s", val)
		}
		norm := "/" + strings.Join(parts, "/") + "/"
		if _, ok := seen[norm]; !ok {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}
	return out, nil
}

// Service runs the gRPC-Web compat server with shared SQLite direct-link caching.
type Service struct {
	mu          sync.RWMutex
	cfgGen      uint64
	appliedVer  uint64
	appliedCfg  Config
	upstream    string
	sourceRoots []string
	cache       *LinkCache
	httpClient  *http.Client
	server      *http.Server
	reqHost     string
	reqPort     int
	boundHost   string
	boundPort   int
	lastErr     string
	idleTimeout time.Duration
	linkLocks   [64]sync.Mutex
}

// NewService creates a managed CD2 compat service.
func NewService(cache *LinkCache, transport http.RoundTripper) *Service {
	if transport == nil {
		transport = &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          64,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   4 * time.Second,
			ResponseHeaderTimeout: streamIdleTimeout,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	return &Service{
		cache:       cache,
		idleTimeout: streamIdleTimeout,
		httpClient: &http.Client{
			Transport: transport,
			// Do NOT set a total Client.Timeout: long GetSubFiles streams may legitimately exceed 14s
			// as long as chunks keep arriving within idleTimeout.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

type idleTimeoutReader struct {
	r       io.Reader
	cancel  context.CancelFunc
	timeout time.Duration
}

func (ir *idleTimeoutReader) Read(p []byte) (int, error) {
	if ir.timeout <= 0 {
		return ir.r.Read(p)
	}
	timer := time.AfterFunc(ir.timeout, ir.cancel)
	n, err := ir.r.Read(p)
	timer.Stop()
	return n, err
}

// Handler returns the HTTP handler for gRPC-Web requests, sample probes, and /healthz.
func (s *Service) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.handleGET(w, r)
		case http.MethodPost:
			s.handlePOST(w, r)
		default:
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		}
	})
}

func (s *Service) handleGET(w http.ResponseWriter, r *http.Request) {
	rawPath := r.URL.RequestURI()
	if IsSampleProbe(rawPath, r.Header.Get("Range")) {
		s.mu.RLock()
		upstream := s.upstream
		s.mu.RUnlock()
		if upstream == "" {
			http.Error(w, "Upstream not configured", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Location", upstream+rawPath)
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusTemporaryRedirect)
		return
	}
	if r.URL.Path != "/healthz" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Length", "3")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func sendCached(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/grpc-web+proto")
	w.Header().Set("Grpc-Status", "0")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Connection", "close")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (s *Service) handlePOST(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, rpcPrefix) {
		http.NotFound(w, r)
		return
	}
	method := strings.TrimPrefix(r.URL.Path, rpcPrefix)
	if !allowedMethods[method] {
		http.NotFound(w, r)
		return
	}
	mediaType := strings.ToLower(strings.TrimSpace(strings.SplitN(r.Header.Get("Content-Type"), ";", 2)[0]))
	if !grpcWebTypes[mediaType] {
		http.Error(w, "Unsupported Media Type", http.StatusUnsupportedMediaType)
		return
	}
	authParts := strings.Fields(r.Header.Get("Authorization"))
	if len(authParts) != 2 || !strings.EqualFold(authParts[0], "bearer") {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	if r.ContentLength <= 0 {
		if r.ContentLength < 0 {
			http.Error(w, "Length Required", http.StatusLengthRequired)
			return
		}
		http.Error(w, "Payload Too Large", http.StatusRequestEntityTooLarge)
		return
	}
	if r.ContentLength > MaxMessageBytes {
		http.Error(w, "Payload Too Large", http.StatusRequestEntityTooLarge)
		return
	}

	s.mu.RLock()
	upstream := s.upstream
	roots := append([]string(nil), s.sourceRoots...)
	cache := s.cache
	linkPort := s.appliedCfg.ManagedLinkPort
	s.mu.RUnlock()

	body, err := io.ReadAll(io.LimitReader(r.Body, MaxMessageBytes+1))
	if err != nil || int64(len(body)) != r.ContentLength {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}

	var path string
	if method == "GetDownloadUrlPath" {
		path = ArchivePath(body, roots)
	}
	// The managed service shares the application's OAuth session, rate limiter,
	// STRM index and link cache. Never satisfy its requests from a second cache.
	managed := path != "" && linkPort != 0
	if managed {
		upstream = "http://127.0.0.1:" + strconv.Itoa(linkPort)
		path = ""
	}
	if upstream == "" {
		http.Error(w, "Upstream not configured", http.StatusServiceUnavailable)
		return
	}
	var key string
	var lock *sync.Mutex
	if path != "" && cache != nil {
		h := sha256.New()
		h.Write([]byte(upstream))
		h.Write([]byte{0})
		h.Write([]byte(authParts[1]))
		h.Write([]byte{0})
		h.Write(body)
		key = hex.EncodeToString(h.Sum(nil))
		b, _ := strconv.ParseUint(key[:2], 16, 8)
		lock = &s.linkLocks[b%64]
		lock.Lock()
		defer lock.Unlock()
	}

	var generation int64
	hasGen := false
	ua := r.Header.Get("User-Agent")
	if key != "" && cache != nil {
		cached, gen, hit, lerr := cache.Lookup(key, nowSeconds())
		if lerr != nil {
			log.Printf("nova_cd2_compat: cache lookup failed err=%v", lerr)
		} else if hit {
			_ = cache.RecordEvent(path, nowSeconds(), true, ua)
			sendCached(w, cached)
			return
		} else {
			generation = gen
			hasGen = true
		}
	}

	upCtx, upCancel := context.WithCancel(r.Context())
	defer upCancel()
	upReq, err := http.NewRequestWithContext(upCtx, http.MethodPost, upstream+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
		return
	}
	for _, h := range forwardHeaders {
		if v := r.Header.Get(h); v != "" {
			upReq.Header.Set(h, v)
		}
	}
	upReq.Header.Set("Accept-Encoding", "identity")
	if path != "" {
		upReq.Header.Set("Grpc-Accept-Encoding", "identity")
	}

	// Managed links are admitted on the Python side only on a cache miss.
	// Other RPCs keep streaming here, but share the same application clock.
	if !managed && linkPort != 0 && !s.admitProxy(upCtx, linkPort, method, body) {
		http.Error(w, "CD2 admission unavailable", http.StatusServiceUnavailable)
		return
	}
	upResp, err := s.httpClient.Do(upReq)
	if err != nil {
		log.Printf("nova_cd2_compat: CloudDrive2 %s failed err=%v", method, err)
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
		return
	}
	defer func() { _ = upResp.Body.Close() }()

	idleBody := &idleTimeoutReader{r: upResp.Body, cancel: upCancel, timeout: s.idleTimeout}
	replyType := strings.ToLower(strings.TrimSpace(strings.SplitN(upResp.Header.Get("Content-Type"), ";", 2)[0]))
	grpcStatus := upResp.Header.Get("Grpc-Status")
	canAdapt := path != "" && upResp.StatusCode == http.StatusOK && grpcWebTypes[replyType] && (grpcStatus == "" || grpcStatus == "0")

	if canAdapt {
		buf, rerr := io.ReadAll(io.LimitReader(idleBody, MaxMessageBytes+1))
		if rerr != nil {
			http.Error(w, "Bad Gateway", http.StatusBadGateway)
			return
		}
		if len(buf) <= MaxMessageBytes {
			adapted, host := WithoutAdvisoryAgent(buf)
			if host != "" && hasGen && cache != nil {
				now := nowSeconds()
				if serr := cache.Save(key, path, adapted, generation, now); serr != nil {
					log.Printf("nova_cd2_compat: cache write failed err=%v", serr)
				} else {
					_ = cache.RecordEvent(path, now, false, ua)
				}
			}
			w.Header().Set("Connection", "close")
			w.Header().Set("Content-Length", strconv.Itoa(len(adapted)))
			for _, h := range replyHeaders {
				if v := upResp.Header.Get(h); v != "" {
					w.Header().Set(h, v)
				}
			}
			w.WriteHeader(upResp.StatusCode)
			_, _ = w.Write(adapted)
			return
		}
		// Exceeded MaxMessageBytes: stream untouched prefix + remainder
		w.Header().Set("Connection", "close")
		for _, h := range replyHeaders {
			if v := upResp.Header.Get(h); v != "" {
				w.Header().Set(h, v)
			}
		}
		w.WriteHeader(upResp.StatusCode)
		if _, werr := w.Write(buf); werr != nil {
			return
		}
		if _, cerr := io.Copy(w, idleBody); cerr != nil {
			log.Printf("nova_cd2_compat: stream copy failed method=%s err=%v", method, cerr)
			panic(http.ErrAbortHandler)
		}
		return
	}

	// Reuse the client connection only for complete, bounded managed replies.
	// Pass-through streams and the legacy adapter keep their existing framing.
	if managed && upResp.StatusCode == http.StatusOK && upResp.ContentLength > 0 && upResp.ContentLength <= MaxMessageBytes {
		w.Header().Set("Content-Length", strconv.FormatInt(upResp.ContentLength, 10))
	} else {
		w.Header().Set("Connection", "close")
	}
	for _, h := range replyHeaders {
		if v := upResp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(upResp.StatusCode)
	if _, cerr := io.Copy(w, idleBody); cerr != nil {
		log.Printf("nova_cd2_compat: stream copy failed method=%s err=%v", method, cerr)
		panic(http.ErrAbortHandler)
	}
}

func (s *Service) admitProxy(ctx context.Context, port int, method string, body []byte) bool {
	ctx, cancel := context.WithTimeout(ctx, 13*time.Second)
	defer cancel()
	endpoint := "http://127.0.0.1:" + strconv.Itoa(port) + "/internal/cd2-slot/" + method
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return false
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent
}

func sameCD2Config(a, b Config) bool {
	if a.ManagedLinkPort != b.ManagedLinkPort {
		return false
	}
	if a.Enabled != b.Enabled || a.ListenHost != b.ListenHost || a.ListenPort != b.ListenPort || a.UpstreamCD2URL != b.UpstreamCD2URL {
		return false
	}
	if len(a.SourceRoots) != len(b.SourceRoots) {
		return false
	}
	for i := range a.SourceRoots {
		if a.SourceRoots[i] != b.SourceRoots[i] {
			return false
		}
	}
	return true
}

// UpdateConfig hot-reloads upstream/source roots and starts/stops the listener.
func (s *Service) UpdateConfig(cfg Config) error {
	if cfg.ManagedLinkPort < 0 || cfg.ManagedLinkPort > 65535 || (cfg.ManagedLinkPort != 0 && cfg.ManagedLinkPort == cfg.ListenPort) {
		return errors.New("invalid managed link port")
	}
	roots, err := NormalizeSourceRoots(cfg.SourceRoots)
	if err != nil {
		return err
	}
	upstream := strings.TrimRight(strings.TrimSpace(cfg.UpstreamCD2URL), "/")
	if upstream != "" {
		u, perr := url.Parse(upstream)
		if perr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("上游 CD2 地址格式无效")
		}
	}
	normCfg := Config{
		ManagedLinkPort: cfg.ManagedLinkPort,
		Enabled:         cfg.Enabled,
		ListenHost:      strings.TrimSpace(cfg.ListenHost),
		ListenPort:      cfg.ListenPort,
		UpstreamCD2URL:  upstream,
		SourceRoots:     roots,
		ConfigVersion:   cfg.ConfigVersion,
	}

	s.mu.Lock()
	if s.appliedVer > 0 {
		if cfg.ConfigVersion < s.appliedVer {
			s.mu.Unlock()
			return nil
		}
		if cfg.ConfigVersion == s.appliedVer && !sameCD2Config(s.appliedCfg, normCfg) {
			s.mu.Unlock()
			return nil
		}
	}
	if cfg.ConfigVersion > s.appliedVer {
		s.appliedVer = cfg.ConfigVersion
	}
	s.appliedCfg = normCfg
	s.cfgGen++
	myGen := s.cfgGen
	s.upstream = upstream
	s.sourceRoots = roots

	if !cfg.Enabled {
		srv := s.server
		s.server = nil
		s.reqHost = ""
		s.reqPort = 0
		s.boundHost = ""
		s.boundPort = 0
		s.lastErr = ""
		s.mu.Unlock()
		if srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = srv.Shutdown(ctx)
		}
		return nil
	}

	host := strings.TrimSpace(cfg.ListenHost)
	if host == "" {
		host = "0.0.0.0"
	}
	port := cfg.ListenPort
	if port == 0 {
		port = 19799
	}
	if s.server != nil && s.reqHost == host && s.reqPort == port {
		s.lastErr = ""
		s.mu.Unlock()
		return nil
	}

	oldSrv := s.server
	s.server = nil
	s.reqHost = ""
	s.reqPort = 0
	s.boundHost = ""
	s.boundPort = 0
	s.mu.Unlock()

	if oldSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = oldSrv.Shutdown(ctx)
		cancel()
	}

	// Re-check config version after waiting for old listener shutdown; abort if superseded.
	s.mu.Lock()
	if s.cfgGen != myGen {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	ln, err := net.Listen("tcp", net.JoinHostPort(host, fmt.Sprintf("%d", port)))
	if err != nil {
		s.mu.Lock()
		if s.cfgGen == myGen {
			s.lastErr = fmt.Sprintf("端口 %s:%d 启动失败：%v", host, port, err)
		}
		s.mu.Unlock()
		return err
	}
	addr := ln.Addr().(*net.TCPAddr)
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.mu.Lock()
	if s.cfgGen != myGen {
		s.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	s.server = srv
	s.reqHost = host
	s.reqPort = port
	s.boundHost = addr.IP.String()
	s.boundPort = addr.Port
	s.lastErr = ""
	s.mu.Unlock()

	go func() {
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			log.Printf("nova_cd2_compat: serve exited err=%v", serveErr)
			s.mu.Lock()
			if s.server == srv {
				s.server = nil
				s.boundHost = ""
				s.boundPort = 0
				s.lastErr = serveErr.Error()
			}
			s.mu.Unlock()
		}
	}()
	return nil
}

// Stop gracefully shuts down the active listener.
func (s *Service) Stop(ctx context.Context) error {
	s.mu.Lock()
	s.cfgGen++
	srv := s.server
	s.server = nil
	s.reqHost = ""
	s.reqPort = 0
	s.boundHost = ""
	s.boundPort = 0
	s.mu.Unlock()
	if srv != nil {
		return srv.Shutdown(ctx)
	}
	return nil
}

// Status returns live state.
func (s *Service) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Status{
		Running:        s.server != nil,
		BoundHost:      s.boundHost,
		BoundPort:      s.boundPort,
		UpstreamCD2URL: s.upstream,
		SourceRoots:    append([]string(nil), s.sourceRoots...),
		ConfigVersion:  s.appliedVer,
		Error:          s.lastErr,
	}
}

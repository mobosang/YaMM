package router

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	DefaultCacheTTL  = 300 * time.Second
	CacheMaxEntries  = 10000
	ItemLookupTimout = 5 * time.Second
)

var (
	itemDetailRe   = regexp.MustCompile(`(?i)^/(?:emby/)?(?:users/[^/]+/)?items/([0-9]+)/?$`)
	playbackInfoRe = regexp.MustCompile(`(?i)^/(?:emby/)?items/([^/]+)/playbackinfo/?$`)
	videoStreamRe  = regexp.MustCompile(`(?i)^/(?:emby/)?videos/([^/]+)/(?:original(?:\.[^/]+)?|stream(?:\.[^/]+)?|master\.m3u8|main\.m3u8)$`)
	authTokenRe    = regexp.MustCompile(`(?i)(?:^|[,\s])Token\s*=\s*"([^"]+)"`)
)

// Config defines runtime routing settings pushed from the Python control plane or CLI.
type Config struct {
	Enabled          bool     `json:"enabled"`
	ListenHost       string   `json:"listen_host"`
	ListenPort       int      `json:"listen_port"`
	DefaultUpstream  string   `json:"default_upstream"`
	DirectUpstream   string   `json:"direct_upstream"`
	NovaAPIKey       string   `json:"nova_api_key"`
	DirectPrefixes   []string `json:"direct_prefixes"`
	ConfigVersion    uint64   `json:"config_version,omitempty"`
	Edge115Socket    string   `json:"edge115_socket,omitempty"`
	StartupPort      int      `json:"startup_port,omitempty"`
	ProbeToken       string   `json:"probe_token,omitempty"`
	GuangyaSimulcast bool     `json:"guangya_simulcast,omitempty"`
}

// Status reports live state and counters back to the control plane.
type Status struct {
	Edge115Socket   string        `json:"edge115_socket,omitempty"`
	Running         bool          `json:"running"`
	BoundHost       string        `json:"bound_host"`
	BoundPort       int           `json:"bound_port"`
	DefaultUpstream string        `json:"default_upstream"`
	DirectUpstream  string        `json:"direct_upstream"`
	DirectPrefixes  []string      `json:"direct_prefixes"`
	ConfigVersion   uint64        `json:"config_version"`
	CacheSize       int           `json:"cache_size"`
	DirectHits      int64         `json:"direct_hits"`
	DefaultHits     int64         `json:"default_hits"`
	Startup         StartupStatus `json:"startup"`
	Error           string        `json:"error"`
}

type cacheKey struct {
	view          [32]byte
	itemID        string
	mediaSourceID string
}

type cacheEntry struct {
	direct    bool
	series    bool
	sourceID  string
	hints     []versionHint
	expiresAt time.Time
}

type snapshot struct {
	trace       *playTrace
	edge115     *edgeTransport
	startup     *startupCache
	generation  uint64
	defaultBase string
	directBase  string
	defaultURL  *url.URL
	directURL   *url.URL
	prefixes    []string
	novaAPIKey  string
}

// NormalizePrefixes cleans and deduplicates path prefixes to "/.../" form.
func NormalizePrefixes(raw []string) ([]string, error) {
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		val := strings.TrimSpace(item)
		if val == "" {
			continue
		}
		for _, r := range val {
			if r < 32 || r == '\\' {
				return nil, fmt.Errorf("分流路径前缀包含无效字符：%s", val)
			}
		}
		if !strings.HasPrefix(val, "/") {
			val = "/" + val
		}
		if !strings.HasSuffix(val, "/") {
			val += "/"
		}
		if _, ok := seen[val]; !ok {
			seen[val] = struct{}{}
			out = append(out, val)
		}
	}
	return out, nil
}

// MatchVideoItemID extracts the item ID from Emby/NovaEmby video stream paths.
func MatchVideoItemID(rawPath string) string {
	m := videoStreamRe.FindStringSubmatch(rawPath)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

// ExtractMediaSourceID reads MediaSourceId case-insensitively from query params.
func ExtractMediaSourceID(r *http.Request) string {
	for k, vals := range r.URL.Query() {
		if strings.EqualFold(k, "mediasourceid") {
			for _, v := range vals {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	if r.Method == http.MethodPost && playbackInfoRe.MatchString(r.URL.Path) && r.Body != nil {
		var info struct{ MediaSourceID string }
		if readJSONPrefix(r, 256<<10, &info) {
			return strings.TrimSpace(info.MediaSourceID)
		}
	}
	return ""
}

// ExtractClientToken extracts X-Emby-Token / api_key / Authorization Token from request.
func ExtractClientToken(r *http.Request) string {
	var token string
	add := func(raw string) bool {
		v := strings.TrimSpace(raw)
		if v == "" {
			return true
		}
		if token != "" && token != v {
			return false
		}
		token = v
		return true
	}
	for _, h := range []string{"X-Emby-Token", "X-MediaBrowser-Token"} {
		for _, value := range r.Header.Values(h) {
			if !add(value) {
				return ""
			}
		}
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return ""
	}
	for k, values := range q {
		switch strings.ToLower(k) {
		case "api_key", "x-emby-token", "token":
			for _, v := range values {
				if !add(v) {
					return ""
				}
			}
		}
	}
	for _, h := range []string{"X-Emby-Authorization", "Authorization"} {
		for _, auth := range r.Header.Values(h) {
			for _, m := range authTokenRe.FindAllStringSubmatch(auth, -1) {
				if !add(m[1]) {
					return ""
				}
			}
		}
	}
	return token
}

func isVirtualStreamPath(candidate string) bool {
	trimmed := strings.TrimSpace(candidate)
	if trimmed == "" {
		return true
	}
	lower := strings.ToLower(trimmed)
	return strings.HasPrefix(lower, "/videos/") ||
		strings.HasPrefix(lower, "/emby/videos/") ||
		strings.HasPrefix(lower, "http://") ||
		strings.HasPrefix(lower, "https://")
}

func pathMatchesPrefixes(candidate string, prefixes []string) bool {
	if candidate == "" || len(prefixes) == 0 {
		return false
	}
	for _, prefix := range prefixes {
		if strings.HasPrefix(candidate, prefix) || candidate == strings.TrimSuffix(prefix, "/") {
			return true
		}
	}
	return false
}

type mediaSourceDTO struct {
	ID         string `json:"Id"`
	Container  string `json:"Container"`
	Size       int64  `json:"Size"`
	ItemID     string `json:"ItemId"`
	Path       string `json:"Path"`
	FilePath   string `json:"FilePath"`
	RealPath   string `json:"RealPath"`
	SourcePath string `json:"SourcePath"`
	StrmPath   string `json:"StrmPath"`
}

func (m *mediaSourceDTO) realPath() string {
	for _, v := range []string{m.Path, m.FilePath, m.RealPath, m.SourcePath, m.StrmPath} {
		if trimmed := strings.TrimSpace(v); trimmed != "" && !isVirtualStreamPath(trimmed) {
			return trimmed
		}
	}
	return ""
}

type itemDTO struct {
	ID           string           `json:"Id"`
	Type         string           `json:"Type"`
	Path         string           `json:"Path"`
	FilePath     string           `json:"FilePath"`
	RealPath     string           `json:"RealPath"`
	SourcePath   string           `json:"SourcePath"`
	StrmPath     string           `json:"StrmPath"`
	MediaSources []mediaSourceDTO `json:"MediaSources"`
}

func (it *itemDTO) realPath() string {
	for _, v := range []string{it.Path, it.FilePath, it.RealPath, it.SourcePath, it.StrmPath} {
		if trimmed := strings.TrimSpace(v); trimmed != "" && !isVirtualStreamPath(trimmed) {
			return trimmed
		}
	}
	return ""
}

type itemsResponseDTO struct {
	Items []itemDTO `json:"Items"`
}

type classifyResult int

const (
	classifyDefault classifyResult = iota
	classifyDirect
	classifyNeedsVersionLookup
)

func findMediaSource(sources []mediaSourceDTO, mediaSourceID string) *mediaSourceDTO {
	if mediaSourceID == "" {
		return nil
	}
	for i := range sources {
		if strings.TrimSpace(sources[i].ID) == mediaSourceID {
			return &sources[i]
		}
	}
	return nil
}

func classifyItemSync(item *itemDTO, prefixes []string, mediaSourceID string) classifyResult {
	if item == nil || len(prefixes) == 0 {
		return classifyDefault
	}
	sources := item.MediaSources
	if mediaSourceID != "" && len(sources) > 0 {
		selected := findMediaSource(sources, mediaSourceID)
		if selected != nil {
			if rp := selected.realPath(); rp != "" {
				if pathMatchesPrefixes(rp, prefixes) {
					return classifyDirect
				}
				return classifyDefault
			}
			// Only single-version items may safely fall back to Item.Path; in multi-version items,
			// NovaEmby sets the same parent ItemId on every version, so always run source-level lookup.
			if len(sources) == 1 {
				if pathMatchesPrefixes(item.Path, prefixes) {
					return classifyDirect
				}
				return classifyDefault
			}
			return classifyNeedsVersionLookup
		}
		hasAnyID := false
		for i := range sources {
			if strings.TrimSpace(sources[i].ID) != "" {
				hasAnyID = true
				break
			}
		}
		if len(sources) > 1 || hasAnyID {
			return classifyDefault
		}
	}
	if len(sources) > 1 {
		// Omitting MediaSourceId: preserve primary-version routing via Item.Path.
		if pathMatchesPrefixes(item.Path, prefixes) {
			return classifyDirect
		}
		allRealDirect := true
		for i := range sources {
			rp := sources[i].realPath()
			if rp == "" || !pathMatchesPrefixes(rp, prefixes) {
				allRealDirect = false
				break
			}
		}
		if allRealDirect {
			return classifyDirect
		}
		return classifyDefault
	}
	if pathMatchesPrefixes(item.Path, prefixes) {
		return classifyDirect
	}
	for i := range sources {
		if rp := sources[i].realPath(); rp != "" && pathMatchesPrefixes(rp, prefixes) {
			return classifyDirect
		}
	}
	return classifyDefault
}

// Service manages the live HTTP reverse proxy and its hot-reloadable configuration.
type Service struct {
	mu          sync.RWMutex
	cfgGen      uint64
	appliedVer  uint64
	appliedCfg  Config
	snap        snapshot
	cache       map[cacheKey]cacheEntry
	cacheTTL    time.Duration
	httpClient  *http.Client
	transport   http.RoundTripper
	server      *http.Server
	reqHost     string
	reqPort     int
	boundHost   string
	boundPort   int
	lastErr     string
	directHits  atomic.Int64
	defaultHits atomic.Int64
}

// NewService constructs a managed play router service.
func NewService(transport http.RoundTripper) *Service {
	if transport == nil {
		transport = &http.Transport{
			Proxy:                 nil, // Direct LAN/container communication
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     false,
			MaxIdleConns:          128,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	return &Service{
		cache:     make(map[cacheKey]cacheEntry),
		cacheTTL:  DefaultCacheTTL,
		transport: transport,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   ItemLookupTimout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// Handler builds the HTTP handler for routing video streams and proxying all other requests.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/", s.handleProxy)
	return mux
}

func (s *Service) handleHealthz(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	prefixes := append([]string(nil), s.snap.prefixes...)
	cacheSize := len(s.cache)
	s.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":              true,
		"direct_prefixes": prefixes,
		"cache_size":      cacheSize,
	})
}

func (s *Service) currentSnapshot() snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap
}

func (s *Service) lookupVersionRealPath(ctx context.Context, snap snapshot, itemID, mediaSourceID string, selected *mediaSourceDTO, headers http.Header) string {
	candidates := make([]string, 0, 2)
	addCand := func(raw string) {
		cid := strings.TrimSpace(raw)
		if cid == "" || cid == itemID {
			return
		}
		for _, existing := range candidates {
			if existing == cid {
				return
			}
		}
		candidates = append(candidates, cid)
	}
	addCand(mediaSourceID)
	if selected != nil {
		addCand(selected.ItemID)
	}
	for _, cid := range candidates {
		reqURL := fmt.Sprintf("%s/emby/Items?Ids=%s&Fields=Path,MediaSources", snap.directBase, url.QueryEscape(cid))
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			continue
		}
		if tok := headers.Get("X-Emby-Token"); tok != "" {
			req.Header.Set("X-Emby-Token", tok)
		}
		resp, err := s.httpClient.Do(req)
		if err != nil {
			continue
		}
		var payload itemsResponseDTO
		decErr := json.NewDecoder(resp.Body).Decode(&payload)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || decErr != nil {
			continue
		}
		for i := range payload.Items {
			vItem := &payload.Items[i]
			if selected == nil && vItem.ID != itemID && vItem.ID != mediaSourceID {
				continue
			}
			matchedMS := findMediaSource(vItem.MediaSources, mediaSourceID)
			if matchedMS != nil {
				if rp := matchedMS.realPath(); rp != "" {
					return rp
				}
				if len(vItem.MediaSources) == 1 {
					if vp := vItem.realPath(); vp != "" {
						return vp
					}
				}
				continue
			}
			// Reject unrelated items or multi-source items that do not contain mediaSourceID.
			if len(vItem.MediaSources) == 0 && strings.TrimSpace(vItem.ID) == cid {
				if vp := vItem.realPath(); vp != "" {
					return vp
				}
			}
		}
	}
	return ""
}

func (s *Service) resolveStreamUpstream(ctx context.Context, snap snapshot, itemID, mediaSourceID string, r *http.Request) cacheEntry {
	if len(snap.prefixes) == 0 || snap.directBase == "" || snap.directURL == nil {
		return cacheEntry{}
	}
	token := snap.novaAPIKey
	if token == "" {
		token = ExtractClientToken(r)
	}
	// A caller-scoped lookup can see a different set of versions. A configured
	// catalog key has a single view and never authorizes playback.
	key := cacheKey{view: sha256.Sum256([]byte(token)), itemID: itemID, mediaSourceID: mediaSourceID}
	now := time.Now()

	s.mu.RLock()
	if s.snap.generation == snap.generation {
		if entry, ok := s.cache[key]; ok && entry.expiresAt.After(now) {
			s.mu.RUnlock()
			return entry
		}
	}
	s.mu.RUnlock()

	reqHeaders := make(http.Header)
	if token != "" {
		reqHeaders.Set("X-Emby-Token", token)
	}
	reqURL := fmt.Sprintf("%s/emby/Items?Ids=%s&Fields=Path,MediaSources", snap.directBase, url.QueryEscape(itemID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return cacheEntry{}
	}
	if token != "" {
		req.Header.Set("X-Emby-Token", token)
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		log.Printf("nova_play_router: item lookup error item_id=%s err=%v", itemID, err)
		return cacheEntry{}
	}
	var payload itemsResponseDTO
	decErr := json.NewDecoder(resp.Body).Decode(&payload)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || decErr != nil || len(payload.Items) == 0 {
		return cacheEntry{}
	}

	itemObj := &payload.Items[0]
	classified := classifyItemSync(itemObj, snap.prefixes, mediaSourceID)
	var matched bool
	if classified == classifyNeedsVersionLookup {
		selected := findMediaSource(itemObj.MediaSources, mediaSourceID)
		versionPath := s.lookupVersionRealPath(ctx, snap, itemID, mediaSourceID, selected, reqHeaders)
		if versionPath == "" {
			log.Printf("nova_play_router: multi-version virtual source missing real path instance=%s item_id=%s media_source_id=%s; routing default without caching",
				snap.directBase, itemID, mediaSourceID)
			return cacheEntry{}
		}
		matched = pathMatchesPrefixes(versionPath, snap.prefixes)
	} else {
		matched = classified == classifyDirect
	}

	entry := cacheEntry{direct: matched, expiresAt: time.Now().Add(s.cacheTTL)}
	if matched && itemObj.ID == itemID && snap.startup != nil {
		entry.series = strings.EqualFold(itemObj.Type, "Series")
		entry.sourceID = itemObj.startupSource(mediaSourceID, snap.prefixes)
		if mediaSourceID == "" && len(itemObj.MediaSources) > 1 {
			entry.hints = itemObj.versionHints(snap.prefixes)
		}
	}
	s.mu.Lock()
	if s.snap.generation == snap.generation {
		if len(s.cache) >= CacheMaxEntries-1 {
			clear(s.cache)
		}
		s.cache[key] = entry
		if mediaSourceID == "" && entry.sourceID != "" {
			key.mediaSourceID = entry.sourceID
			s.cache[key] = entry
		}
	}
	s.mu.Unlock()
	return entry
}

func (s *Service) handleProxy(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	snap := s.currentSnapshot()
	targetURL := snap.defaultURL
	var entry cacheEntry
	var itemID, source, kind string
	if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodPost {
		if info := playbackInfoRe.FindStringSubmatch(r.URL.Path); info != nil {
			itemID, kind = info[1], "playback_info"
		} else if detail := itemDetailRe.FindStringSubmatch(r.URL.Path); detail != nil && r.Method == http.MethodGet && snap.startup != nil {
			itemID, kind = detail[1], "detail"
		} else if r.Method != http.MethodPost {
			itemID = MatchVideoItemID(r.URL.Path)
		}
		if itemID != "" {
			if kind == "" {
				kind = "stream"
			}
			if len(snap.prefixes) > 0 && snap.directURL != nil {
				source = ExtractMediaSourceID(r)
			}
		}
	}
	// Reserve the arrival sequence before a slow lookup can reorder two GETs.
	trace := snap.trace.request(r, kind, itemID, source, start)
	if snap.startup != nil && (kind == "playback_info" || kind == "stream") && r.Method != http.MethodHead {
		// Stop speculative lookups before waiting for the real stream upstream.
		snap.startup.cancelDetail(ExtractClientToken(r))
	}
	if itemID != "" {
		entry = s.resolveStreamUpstream(r.Context(), snap, itemID, source, r)
		if entry.direct {
			targetURL = snap.directURL
			s.directHits.Add(1)
		} else {
			s.defaultHits.Add(1)
		}
	}
	if trace != nil {
		trace.LookupMS = time.Since(start).Milliseconds()
		if kind == "stream" && trace.Variant == "" && entry.sourceID != "" {
			trace.Variant = snap.trace.tag(entry.sourceID)
		}
		if entry.direct {
			trace.Route = "direct"
		}
	}
	if targetURL == nil {
		if trace != nil {
			trace.Status = http.StatusServiceUnavailable
			trace.finish()
		}
		http.Error(w, "Upstream not configured", http.StatusServiceUnavailable)
		return
	}
	upstreamStart := time.Now()
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(targetURL)
			// Preserve prior X-Forwarded-For chain from trusted reverse proxies before SetXForwarded appends RemoteAddr.
			if prior := pr.In.Header["X-Forwarded-For"]; len(prior) > 0 {
				pr.Out.Header["X-Forwarded-For"] = append([]string(nil), prior...)
			}
			pr.SetXForwarded()
			// Preserve trusted reverse-proxy headers from upstream HTTPS proxies (e.g. Nginx/Caddy).
			if fwd := pr.In.Header.Get("Forwarded"); fwd != "" {
				pr.Out.Header.Set("Forwarded", fwd)
			}
			if xfh := pr.In.Header.Get("X-Forwarded-Host"); xfh != "" {
				pr.Out.Header.Set("X-Forwarded-Host", xfh)
			}
			if xfp := pr.In.Header.Get("X-Forwarded-Proto"); xfp != "" {
				pr.Out.Header.Set("X-Forwarded-Proto", xfp)
			}
			pr.Out.Host = targetURL.Host
			if pr.In.Header.Get("X-Real-Ip") == "" {
				if host, _, err := net.SplitHostPort(pr.In.RemoteAddr); err == nil && host != "" {
					pr.Out.Header.Set("X-Real-Ip", host)
				}
			}
		},
		Transport: s.transport,
		ErrorHandler: func(rw http.ResponseWriter, req *http.Request, err error) {
			if trace != nil {
				trace.UpstreamMS = time.Since(upstreamStart).Milliseconds()
				trace.Status = http.StatusBadGateway
				trace.Result = "upstream_error"
				if errors.Is(err, context.Canceled) {
					trace.Result = "canceled"
				}
				trace.finish()
			}
			if !errors.Is(err, context.Canceled) {
				log.Printf("nova_play_router: upstream error host=%s err=%T", targetURL.Host, err)
			}
			http.Error(rw, "Upstream unavailable", http.StatusBadGateway)
		},
	}
	if !entry.direct && snap.edge115 != nil && edgeEligible(r) {
		proxy.Transport = snap.edge115
	}
	accelerate := snap.startup != nil && kind != "" && r.Method != http.MethodHead
	if trace != nil || accelerate {
		proxy.ModifyResponse = func(resp *http.Response) error {
			if trace != nil {
				trace.UpstreamMS = time.Since(upstreamStart).Milliseconds()
				trace.UpstreamStatus = resp.StatusCode
			}
			if accelerate {
				if kind == "detail" && resp.StatusCode == http.StatusOK {
					if user := hillsSeriesUser(r, entry); user != "" {
						snap.startup.seriesWarm(snap.directBase, snap.prefixes, itemID, user, ExtractClientToken(r), trace)
					} else {
						s.detailWarm(snap, entry, itemID, ExtractClientToken(r), trace)
					}
				} else if kind != "detail" {
					// Also invalidate details that arrived while the upstream was in flight.
					snap.startup.cancelDetail(ExtractClientToken(r))
					if entry.sourceID != "" {
						if entry.direct && kind == "stream" && snap.startup.simulcast {
							snap.startup.selectCopy(r, resp, trace)
						}
						snap.startup.handle(r, resp, snap.directBase, itemID, entry.sourceID, kind != "stream", trace)
					}
				}
			}
			if trace != nil {
				trace.Status = resp.StatusCode
				if snap.startup != nil && snap.startup.simulcast && kind == "" {
					snap.startup.reportCopy(trace)
				}
				if ref := trace.finish(); ref != nil && snap.startup != nil {
					snap.startup.offerProbe("progress", *ref)
				}
			}
			return nil
		}
	}
	if trace != nil && entry.direct && kind == "stream" && r.Method == http.MethodGet {
		out := &streamWriter{ResponseWriter: w}
		defer func() {
			if trace.Status == http.StatusPartialContent {
				trace.transfer(out.written)
			}
		}()
		w = out
	}
	proxy.ServeHTTP(w, r)
}

// ClearCache flushes the classification cache and bumps the generation counter.
func (s *Service) ClearCache() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	cleared := len(s.cache)
	clear(s.cache)
	s.snap.generation++
	s.snap.trace = newPlayTrace()
	s.resetStartup(s.appliedCfg)
	return cleared
}

func (s *Service) resetStartup(cfg Config) {
	if s.snap.startup != nil {
		s.snap.startup.close()
		s.snap.startup = nil
	}
	if cfg.Enabled && cfg.StartupPort > 0 && cfg.StartupPort <= 65535 {
		s.snap.startup = newStartupCache(cfg.StartupPort, s.transport)
		s.snap.startup.probeToken = cfg.ProbeToken
		s.snap.startup.simulcast = cfg.GuangyaSimulcast && cfg.ProbeToken != ""
	}
}

func sameRouterConfig(a, b Config) bool {
	return a.Enabled == b.Enabled &&
		a.Edge115Socket == b.Edge115Socket &&
		a.StartupPort == b.StartupPort &&
		a.ProbeToken == b.ProbeToken &&
		a.GuangyaSimulcast == b.GuangyaSimulcast &&
		a.ListenHost == b.ListenHost &&
		a.ListenPort == b.ListenPort &&
		a.DefaultUpstream == b.DefaultUpstream &&
		a.DirectUpstream == b.DirectUpstream &&
		a.NovaAPIKey == b.NovaAPIKey &&
		equalStrings(a.DirectPrefixes, b.DirectPrefixes)
}

// UpdateConfig hot-reloads routing parameters and starts/stops the listener as needed.
func (s *Service) UpdateConfig(cfg Config) error {
	prefixes, err := NormalizePrefixes(cfg.DirectPrefixes)
	if err != nil {
		return err
	}
	var defaultURL, directURL *url.URL
	defaultBase := strings.TrimRight(strings.TrimSpace(cfg.DefaultUpstream), "/")
	directBase := strings.TrimRight(strings.TrimSpace(cfg.DirectUpstream), "/")
	if defaultBase != "" {
		defaultURL, err = url.Parse(defaultBase)
		if err != nil || (defaultURL.Scheme != "http" && defaultURL.Scheme != "https") || defaultURL.Host == "" {
			return fmt.Errorf("默认上游地址格式无效")
		}
	}
	if directBase != "" {
		directURL, err = url.Parse(directBase)
		if err != nil || (directURL.Scheme != "http" && directURL.Scheme != "https") || directURL.Host == "" {
			return fmt.Errorf("NovaEmby 直连地址格式无效")
		}
	}
	normCfg := Config{
		Edge115Socket:    cfg.Edge115Socket,
		StartupPort:      cfg.StartupPort,
		ProbeToken:       cfg.ProbeToken,
		GuangyaSimulcast: cfg.GuangyaSimulcast,
		Enabled:          cfg.Enabled,
		ListenHost:       strings.TrimSpace(cfg.ListenHost),
		ListenPort:       cfg.ListenPort,
		DefaultUpstream:  defaultBase,
		DirectUpstream:   directBase,
		NovaAPIKey:       cfg.NovaAPIKey,
		DirectPrefixes:   prefixes,
		ConfigVersion:    cfg.ConfigVersion,
	}

	s.mu.Lock()
	if s.appliedVer > 0 {
		if cfg.ConfigVersion < s.appliedVer {
			s.mu.Unlock()
			return nil
		}
		if cfg.ConfigVersion == s.appliedVer && !sameRouterConfig(s.appliedCfg, normCfg) {
			s.mu.Unlock()
			return nil
		}
	}
	if cfg.ConfigVersion > s.appliedVer {
		s.appliedVer = cfg.ConfigVersion
	}
	startupChanged := s.appliedCfg.StartupPort != normCfg.StartupPort || s.appliedCfg.Enabled != normCfg.Enabled ||
		s.appliedCfg.ProbeToken != normCfg.ProbeToken || s.appliedCfg.GuangyaSimulcast != normCfg.GuangyaSimulcast
	changedConfig := !sameRouterConfig(s.appliedCfg, normCfg)
	if changedConfig || s.snap.trace == nil {
		s.snap.trace = newPlayTrace()
	}
	reset := changedConfig || s.snap.startup == nil
	s.appliedCfg = normCfg
	if reset {
		s.resetStartup(normCfg)
	}
	s.cfgGen++
	myGen := s.cfgGen
	changed := s.snap.directBase != directBase || s.snap.novaAPIKey != cfg.NovaAPIKey || !equalStrings(s.snap.prefixes, prefixes)
	if changed || startupChanged {
		clear(s.cache)
		s.snap.generation++
	}
	if s.snap.edge115 != nil && (!cfg.Enabled || s.snap.edge115.path != cfg.Edge115Socket) {
		s.snap.edge115.local.CloseIdleConnections()
		s.snap.edge115 = nil
	}
	if cfg.Enabled && s.snap.edge115 == nil && cfg.Edge115Socket != "" {
		s.snap.edge115 = newEdgeTransport(cfg.Edge115Socket, s.transport)
	}
	s.snap.defaultBase = defaultBase
	s.snap.directBase = directBase
	s.snap.defaultURL = defaultURL
	s.snap.directURL = directURL
	s.snap.prefixes = prefixes
	s.snap.novaAPIKey = cfg.NovaAPIKey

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
		port = 29991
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
			log.Printf("nova_play_router: serve exited err=%v", serveErr)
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
	s.snap.trace = nil
	s.resetStartup(Config{})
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

// Status returns live state and counters.
func (s *Service) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var edgeSocket string
	if s.snap.edge115 != nil {
		edgeSocket = s.snap.edge115.path
	}
	return Status{
		Edge115Socket:   edgeSocket,
		Startup:         s.snap.startup.status(),
		Running:         s.server != nil,
		BoundHost:       s.boundHost,
		BoundPort:       s.boundPort,
		DefaultUpstream: s.snap.defaultBase,
		DirectUpstream:  s.snap.directBase,
		DirectPrefixes:  append([]string(nil), s.snap.prefixes...),
		ConfigVersion:   s.appliedVer,
		CacheSize:       len(s.cache),
		DirectHits:      s.directHits.Load(),
		DefaultHits:     s.defaultHits.Load(),
		Error:           s.lastErr,
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

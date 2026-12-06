package traffic

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	_ "modernc.org/sqlite"
)

const (
	SampleInterval = 5 * time.Second
	rpcDownloads   = "/clouddrive.CloudDriveFileSrv/GetDownloadFileList"
)

var probeProcessRe = regexp.MustCompile(`(?i)(?:^|[/\\(])(?:ffprobe|mediainfo)(?:\.exe)?(?:\)|\s|$)`)

// rawCodec passes raw protobuf bytes directly over gRPC without generated stubs.
type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("rawCodec: expected []byte, got %T", v)
	}
	return b, nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	dst, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("rawCodec: expected *[]byte, got %T", v)
	}
	*dst = append((*dst)[:0], data...)
	return nil
}

func (rawCodec) Name() string { return "proto" }

func init() {
	encoding.RegisterCodec(rawCodec{})
}

// Config configures the 5-second CD2 download traffic sampler.
type Config struct {
	Enabled       bool   `json:"enabled"`
	CD2URL        string `json:"cd2_url"`
	CD2Token      string `json:"cd2_token"`
	CloudPath     string `json:"cloud_path"`
	ConfigVersion uint64 `json:"config_version,omitempty"`
}

// Sample represents one live traffic measurement.
type Sample struct {
	Timestamp float64 `json:"timestamp"`
	TotalBPS  float64 `json:"total_bps"`
	ProbeBPS  float64 `json:"probe_bps"`
}

// Status reports live sampler state back to the Python control plane.
type Status struct {
	Enabled       bool    `json:"enabled"`
	Running       bool    `json:"running"`
	Source        string  `json:"source"`
	ConfigHash    string  `json:"config_hash"`
	ConfigVersion uint64  `json:"config_version"`
	OwnerID       string  `json:"owner_id"`
	Current       *Sample `json:"current"`
	Error         string  `json:"error"`
}

// ConfigHash returns a one-way SHA-256 fingerprint of (address, root, token) without exposing the token.
func ConfigHash(address, root, token string) string {
	h := sha256.Sum256([]byte(address + "\n" + root + "\n" + token))
	return hex.EncodeToString(h[:])
}

// DownloadInfo represents a decoded entry from CD2 GetDownloadFileListResult.
type DownloadInfo struct {
	FilePath       string
	Process        []string
	BytesPerSecond float64
}

func decodeVarint(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, c := range b {
		if i >= 10 {
			return 0, 0
		}
		if c < 0x80 {
			if i == 9 && c > 1 {
				return 0, 0
			}
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}

func consumeField(b []byte, wireType uint64) int {
	switch wireType {
	case 0:
		_, n := decodeVarint(b)
		return n
	case 1:
		if len(b) < 8 {
			return 0
		}
		return 8
	case 2:
		l, n := decodeVarint(b)
		if n == 0 || uint64(len(b)-n) < l {
			return 0
		}
		return n + int(l)
	case 5:
		if len(b) < 4 {
			return 0
		}
		return 4
	default:
		return 0
	}
}

func decodeDownloadInfo(msg []byte) DownloadInfo {
	var info DownloadInfo
	pos := 0
	for pos < len(msg) {
		tag, n := decodeVarint(msg[pos:])
		if n == 0 {
			break
		}
		pos += n
		fieldNum := tag >> 3
		wireType := tag & 7
		vlen := consumeField(msg[pos:], wireType)
		if vlen == 0 {
			break
		}
		val := msg[pos : pos+vlen]
		pos += vlen
		switch fieldNum {
		case 1: // filePath (string)
			if wireType == 2 {
				l, ln := decodeVarint(val)
				if ln > 0 && uint64(len(val)-ln) == l {
					info.FilePath = string(val[ln:])
				}
			}
		case 5: // repeated string process
			if wireType == 2 {
				l, ln := decodeVarint(val)
				if ln > 0 && uint64(len(val)-ln) == l {
					info.Process = append(info.Process, string(val[ln:]))
				}
			}
		case 8: // double bytesPerSecond (64-bit little-endian IEEE 754)
			if wireType == 1 && len(val) == 8 {
				info.BytesPerSecond = math.Float64frombits(binary.LittleEndian.Uint64(val))
			}
		}
	}
	return info
}

// DecodeDownloadFileList parses GetDownloadFileListResult (field 4 repeated DownloadFileInfo).
func DecodeDownloadFileList(msg []byte) []DownloadInfo {
	var items []DownloadInfo
	pos := 0
	for pos < len(msg) {
		tag, n := decodeVarint(msg[pos:])
		if n == 0 {
			break
		}
		pos += n
		fieldNum := tag >> 3
		wireType := tag & 7
		vlen := consumeField(msg[pos:], wireType)
		if vlen == 0 {
			break
		}
		val := msg[pos : pos+vlen]
		pos += vlen
		if fieldNum == 4 && wireType == 2 {
			l, ln := decodeVarint(val)
			if ln > 0 && uint64(len(val)-ln) == l {
				items = append(items, decodeDownloadInfo(val[ln:]))
			}
		}
	}
	return items
}

// DownloadRates computes total and probe-only byte rates under root (matching Python organizer_traffic.py).
func DownloadRates(items []DownloadInfo, root string) (total float64, probe float64) {
	prefix := root + "/"
	for _, item := range items {
		if item.FilePath != root && !strings.HasPrefix(item.FilePath, prefix) {
			continue
		}
		speed := item.BytesPerSecond
		if math.IsNaN(speed) || math.IsInf(speed, 0) || speed <= 0 {
			continue
		}
		total += speed
		if len(item.Process) > 0 {
			allProbe := true
			for _, proc := range item.Process {
				if !probeProcessRe.MatchString(proc) {
					allProbe = false
					break
				}
			}
			if allProbe {
				probe += speed
			}
		}
	}
	return total, probe
}

// SourceKey matches OrganizerTraffic.key(address, root) in Python.
func SourceKey(address, root string) string {
	sum := sha256.Sum256([]byte(address + "\n" + root))
	return hex.EncodeToString(sum[:])
}

// FetchFunc abstracts fetching CD2 download entries (for unit testing).
type FetchFunc func(ctx context.Context, address, token string) ([]DownloadInfo, error)

func grpcFetchDownloads(ctx context.Context, address, token string) ([]DownloadInfo, error) {
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("CD2 地址格式无效")
	}
	host := u.Host
	if u.Port() == "" {
		if u.Scheme == "https" {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	var dialOpt grpc.DialOption
	if u.Scheme == "https" {
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(nil))
	} else {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	conn, err := grpc.NewClient(host, dialOpt, grpc.WithNoProxy())
	if err != nil {
		return nil, fmt.Errorf("连接 CD2 失败：%v", err)
	}
	defer func() { _ = conn.Close() }()

	callCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	callCtx = metadata.AppendToOutgoingContext(callCtx, "authorization", "Bearer "+token)
	var reply []byte
	err = conn.Invoke(callCtx, rpcDownloads, []byte{}, &reply, grpc.ForceCodec(rawCodec{}))
	if err != nil {
		if st, ok := status.FromError(err); ok {
			if st.Code() == codes.PermissionDenied || st.Code() == codes.Unauthenticated {
				return nil, fmt.Errorf("CD2 令牌无法查看传输任务，请在流量设置中填写有任务查看权限的令牌")
			}
			return nil, fmt.Errorf("CD2 GetDownloadFileList 未成功（%s）", st.Code().String())
		}
		return nil, fmt.Errorf("CD2 流量采样失败：%v", err)
	}
	return DecodeDownloadFileList(reply), nil
}

type sampleState struct {
	prevTime float64
	prevRate [2]float64
	hasPrev  bool
}

// Sampler periodically polls CD2 download speeds and writes trapezoidal buckets into state.sqlite3.
type Sampler struct {
	stateDBPath string
	fetch       FetchFunc

	mu           sync.RWMutex
	gen          uint64
	appliedVer   uint64
	appliedCfg   Config
	running      bool
	cfg          Config
	source       string
	configHash   string
	ownerID      string
	current      *Sample
	lastErr      string
	cancelFn     context.CancelFunc
	doneCh       chan struct{}
	defaultState sampleState
}

// NewSampler creates a managed traffic sampler writing to state.sqlite3.
func NewSampler(stateDBPath string, fetch FetchFunc) *Sampler {
	if fetch == nil {
		fetch = grpcFetchDownloads
	}
	return &Sampler{
		stateDBPath: stateDBPath,
		fetch:       fetch,
		ownerID:     fmt.Sprintf("go-%d", os.Getpid()),
	}
}

func (s *Sampler) openDB() (*sql.DB, error) {
	db, err := sql.Open("sqlite", s.stateDBPath+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS organizer_cd2_traffic (
		source TEXT NOT NULL, minute INTEGER NOT NULL, bytes REAL NOT NULL,
		probe_bytes REAL NOT NULL, sampled_seconds REAL NOT NULL, PRIMARY KEY(source,minute)
	)`)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS organizer_cd2_traffic_lease (
		source TEXT PRIMARY KEY, owner TEXT NOT NULL, owner_id TEXT NOT NULL DEFAULT '', config_hash TEXT NOT NULL, expires_at REAL NOT NULL
	)`)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	_, _ = db.Exec(`ALTER TABLE organizer_cd2_traffic_lease ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''`)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS organizer_cd2_traffic_cursor (
		source TEXT PRIMARY KEY, sampled_at REAL NOT NULL, total_bps REAL NOT NULL, probe_bps REAL NOT NULL
	)`)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func upsertTrafficLease(db *sql.DB, source, ownerID, cfgHash string, now float64) {
	if db == nil || source == "" || cfgHash == "" {
		return
	}
	expiresAt := now + 3.0*SampleInterval.Seconds()
	_, _ = db.Exec(`
		INSERT INTO organizer_cd2_traffic_lease(source, owner, owner_id, config_hash, expires_at)
		VALUES (?, 'go', ?, ?, ?)
		ON CONFLICT(source) DO UPDATE SET
			owner=excluded.owner,
			owner_id=excluded.owner_id,
			config_hash=excluded.config_hash,
			expires_at=excluded.expires_at
	`, source, ownerID, cfgHash, expiresAt)
}

func clearTrafficLease(db *sql.DB, source, ownerID, cfgHash string) {
	if db == nil || source == "" || cfgHash == "" {
		return
	}
	_, _ = db.Exec(`DELETE FROM organizer_cd2_traffic_lease WHERE source=? AND owner='go' AND owner_id=? AND config_hash=?`, source, ownerID, cfgHash)
}

// RecordSample integrates (prev -> now) via trapezoidal rule and writes per-minute buckets to SQLite.
func (s *Sampler) RecordSample(db *sql.DB, source string, now float64, total, probe float64) error {
	return recordSampleWithState(db, &s.defaultState, source, now, total, probe)
}

func recordSampleWithState(db *sql.DB, st *sampleState, source string, now float64, total, probe float64) error {
	conn, err := db.Conn(context.Background())
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	// Use BEGIN IMMEDIATE so cursor read, traffic integration, and cursor update execute atomically under SQLite's write lock.
	if _, err := conn.ExecContext(context.Background(), `BEGIN IMMEDIATE`); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	var hasPrev bool
	var start float64
	var old [2]float64
	// Check shared settings table (if present): if the user disabled traffic monitoring in SQLite
	// and the HTTP disable notification to Go was lost, never record traffic during the paused window.
	var settingsRaw string
	if err := conn.QueryRowContext(context.Background(), `SELECT value FROM settings WHERE key='organizer_traffic'`).Scan(&settingsRaw); err == nil && settingsRaw != "" {
		var saved struct {
			Enabled *bool `json:"enabled"`
		}
		if json.Unmarshal([]byte(settingsRaw), &saved) == nil && saved.Enabled != nil && !*saved.Enabled {
			_, _ = conn.ExecContext(context.Background(), `DELETE FROM organizer_cd2_traffic_cursor WHERE source=?`, source)
			st.hasPrev = false
			if _, err := conn.ExecContext(context.Background(), `COMMIT`); err != nil {
				return err
			}
			committed = true
			return nil
		}
	}

	if err := conn.QueryRowContext(context.Background(), `SELECT sampled_at, total_bps, probe_bps FROM organizer_cd2_traffic_cursor WHERE source=?`, source).
		Scan(&start, &old[0], &old[1]); err == nil {
		hasPrev = true
	}

	if hasPrev && now <= start {
		// Newer or equal sample already recorded by another writer; never double-count or rewind cursor.
		st.prevTime = start
		st.prevRate = old
		st.hasPrev = true
		if _, err := conn.ExecContext(context.Background(), `COMMIT`); err != nil {
			return err
		}
		committed = true
		return nil
	}

	st.prevTime = now
	st.prevRate = [2]float64{total, probe}
	st.hasPrev = true

	maxGap := 3.0 * SampleInterval.Seconds()
	if hasPrev && now-start <= maxGap {
		avgTotal := (old[0] + total) / 2.0
		avgProbe := (old[1] + probe) / 2.0
		cur := start
		for cur < now {
			minute := int64(cur/60.0) * 60
			stop := math.Min(now, float64(minute+60))
			duration := stop - cur
			_, err := conn.ExecContext(context.Background(), `
				INSERT INTO organizer_cd2_traffic VALUES (?,?,?,?,?)
				ON CONFLICT(source,minute) DO UPDATE SET
					bytes=bytes+excluded.bytes,
					probe_bytes=probe_bytes+excluded.probe_bytes,
					sampled_seconds=sampled_seconds+excluded.sampled_seconds
			`, source, minute, avgTotal*duration, avgProbe*duration, duration)
			if err != nil {
				return err
			}
			cur = stop
		}
	}
	if _, err := conn.ExecContext(context.Background(), `
		INSERT INTO organizer_cd2_traffic_cursor(source, sampled_at, total_bps, probe_bps)
		VALUES (?,?,?,?)
		ON CONFLICT(source) DO UPDATE SET
			sampled_at=excluded.sampled_at,
			total_bps=excluded.total_bps,
			probe_bps=excluded.probe_bps
		WHERE excluded.sampled_at > organizer_cd2_traffic_cursor.sampled_at
	`, source, now, total, probe); err != nil {
		return err
	}
	if _, err := conn.ExecContext(context.Background(), `COMMIT`); err != nil {
		return err
	}
	committed = true
	return nil
}

func sameTrafficConfig(a, b Config) bool {
	return a.Enabled == b.Enabled &&
		a.CD2URL == b.CD2URL &&
		a.CD2Token == b.CD2Token &&
		a.CloudPath == b.CloudPath
}

// UpdateConfig hot-reloads the traffic sampler configuration.
func (s *Sampler) UpdateConfig(cfg Config) error {
	s.mu.Lock()
	cfg.CD2URL = strings.TrimRight(strings.TrimSpace(cfg.CD2URL), "/")
	cfg.CD2Token = strings.TrimSpace(cfg.CD2Token)
	cfg.CloudPath = strings.TrimRight(strings.TrimSpace(cfg.CloudPath), "/")
	if cfg.CloudPath == "" {
		cfg.CloudPath = "/光鸭云盘"
	}
	if s.appliedVer > 0 {
		if cfg.ConfigVersion < s.appliedVer {
			s.mu.Unlock()
			return nil
		}
		if cfg.ConfigVersion == s.appliedVer && !sameTrafficConfig(s.appliedCfg, cfg) {
			s.mu.Unlock()
			return nil
		}
	}
	skippedVersion := s.appliedVer > 0 && cfg.ConfigVersion > s.appliedVer+1
	if cfg.ConfigVersion > s.appliedVer {
		s.appliedVer = cfg.ConfigVersion
	}
	s.appliedCfg = cfg
	if !skippedVersion && s.running && s.cancelFn != nil && sameTrafficConfig(s.cfg, cfg) {
		s.mu.Unlock()
		return nil
	}
	oldSource := s.source
	s.gen++
	myGen := s.gen
	oldCancel := s.cancelFn
	oldDone := s.doneCh
	s.running = false
	s.cancelFn = nil
	s.doneCh = nil
	s.cfg = cfg
	s.current = nil
	s.lastErr = ""
	s.configHash = ""
	if cfg.CD2URL != "" && cfg.CloudPath != "" {
		s.source = SourceKey(cfg.CD2URL, cfg.CloudPath)
	} else {
		s.source = ""
	}
	nextSource := s.source
	s.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
		if oldDone != nil {
			<-oldDone
		}
	}

	if !cfg.Enabled {
		if s.isCurrentGen(myGen) && s.stateDBPath != "" && (oldSource != "" || nextSource != "") {
			if db, err := s.openDB(); err == nil {
				if s.isCurrentGen(myGen) {
					if oldSource != "" {
						_, _ = db.Exec(`DELETE FROM organizer_cd2_traffic_cursor WHERE source=?`, oldSource)
					}
					if nextSource != "" && nextSource != oldSource {
						_, _ = db.Exec(`DELETE FROM organizer_cd2_traffic_cursor WHERE source=?`, nextSource)
					}
				}
				_ = db.Close()
			}
		}
		return nil
	}

	if cfg.CD2URL == "" || cfg.CD2Token == "" || s.stateDBPath == "" {
		return nil
	}

	// Open SQLite synchronously before reporting running=true so callers never assume takeover on DB open failure.
	db, err := s.openDB()
	if err != nil {
		s.mu.Lock()
		if s.gen == myGen {
			s.lastErr = fmt.Sprintf("打开流量数据库失败：%v", err)
		}
		s.mu.Unlock()
		return nil
	}

	source := SourceKey(cfg.CD2URL, cfg.CloudPath)
	cfgHash := ConfigHash(cfg.CD2URL, cfg.CloudPath, cfg.CD2Token)
	leaseOwner := fmt.Sprintf("%s-%d", s.ownerID, myGen)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.mu.Lock()
	if s.gen != myGen {
		s.mu.Unlock()
		cancel()
		_ = db.Close()
		return nil
	}
	s.running = true
	s.configHash = cfgHash
	s.cancelFn = cancel
	s.doneCh = done
	s.mu.Unlock()

	go s.loop(ctx, done, myGen, cfg, source, leaseOwner, cfgHash, db)
	return nil
}

func (s *Sampler) isCurrentGen(gen uint64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.gen == gen
}

func (s *Sampler) loop(ctx context.Context, done chan struct{}, gen uint64, cfg Config, source, leaseOwner, cfgHash string, db *sql.DB) {
	defer func() {
		clearTrafficLease(db, source, leaseOwner, cfgHash)
		_ = db.Close()
		s.mu.Lock()
		if s.gen == gen {
			s.running = false
			s.configHash = ""
			s.cancelFn = nil
			s.doneCh = nil
		}
		s.mu.Unlock()
		close(done)
	}()

	ticker := time.NewTicker(SampleInterval)
	defer ticker.Stop()

	state := &sampleState{}
	sampleOnce := func() {
		if ctx.Err() != nil || !s.isCurrentGen(gen) {
			return
		}
		items, ferr := s.fetch(ctx, cfg.CD2URL, cfg.CD2Token)
		if ctx.Err() != nil || !s.isCurrentGen(gen) {
			return
		}
		if ferr != nil {
			state.hasPrev = false
			clearTrafficLease(db, source, leaseOwner, cfgHash)
			s.mu.Lock()
			if s.gen == gen && ctx.Err() == nil {
				s.current = nil
				s.lastErr = ferr.Error()
			}
			s.mu.Unlock()
			return
		}
		total, probe := DownloadRates(items, cfg.CloudPath)
		now := float64(time.Now().UnixNano()) / 1e9
		upsertTrafficLease(db, source, leaseOwner, cfgHash, now)
		if rerr := recordSampleWithState(db, state, source, now, total, probe); rerr != nil {
			log.Printf("traffic: sqlite write failed: %v", rerr)
		}
		s.mu.Lock()
		if s.gen == gen && ctx.Err() == nil {
			s.current = &Sample{Timestamp: now, TotalBPS: total, ProbeBPS: probe}
			s.lastErr = ""
		}
		s.mu.Unlock()
	}

	sampleOnce()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sampleOnce()
		}
	}
}

// Stop halts the background sampling loop.
func (s *Sampler) Stop() {
	s.mu.Lock()
	s.gen++
	cancel := s.cancelFn
	done := s.doneCh
	s.running = false
	s.cancelFn = nil
	s.doneCh = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
		if done != nil {
			<-done
		}
	}
}

// Status returns the live sampler status.
func (s *Sampler) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var cur *Sample
	if s.current != nil {
		cp := *s.current
		cur = &cp
	}
	return Status{
		Enabled:       s.cfg.Enabled,
		Running:       s.running,
		Source:        s.source,
		ConfigHash:    s.configHash,
		ConfigVersion: s.appliedVer,
		OwnerID:       s.ownerID,
		Current:       cur,
		Error:         s.lastErr,
	}
}

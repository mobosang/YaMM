package strmio

import (
	"context"
	"database/sql"

	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	_ "modernc.org/sqlite"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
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
)

const (
	DefaultMaxSubtitleBytes = 64 * 1024 * 1024
	rpcPushMessage          = "/clouddrive.CloudDriveFileSrv/PushMessage"
)

type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("rawCodec: expected []byte")
	}
	return b, nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	dst, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("rawCodec: expected *[]byte")
	}
	*dst = append((*dst)[:0], data...)
	return nil
}

func (rawCodec) Name() string { return "proto" }

func init() {
	encoding.RegisterCodec(rawCodec{})
}

// DownloadRequest defines a streaming download-and-atomic-write operation.
type DownloadRequest struct {
	URL            string            `json:"url"`
	Headers        map[string]string `json:"headers"`
	RootPath       string            `json:"root_path"`
	DestPath       string            `json:"dest_path"`
	ExpectedSHA256 string            `json:"expected_sha256"`
	MaxBytes       int64             `json:"max_bytes"`
}

// DownloadResult returns the written file's SHA-256 and byte count.
type DownloadResult struct {
	SHA256  string `json:"sha256"`
	Bytes   int64  `json:"bytes"`
	Written bool   `json:"written"`
}

var urlQueryRe = regexp.MustCompile(`(https?://[^\s?#"'<>]+)\?[^\s"'<>]+`)

func sanitizeURLString(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
			return raw[:idx]
		}
		return raw
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	return parsed.String()
}

func sanitizeURLError(err error) string {
	if err == nil {
		return ""
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		inner := sanitizeURLError(ue.Err)
		return fmt.Sprintf("%s %q: %s", ue.Op, sanitizeURLString(ue.URL), inner)
	}
	return urlQueryRe.ReplaceAllString(err.Error(), "$1")
}

// Downloader streams remote subtitles/images directly to disk with constant memory overhead.
type Downloader struct {
	client *http.Client
}

// NewDownloader creates a streaming downloader with direct HTTP transport.
func NewDownloader(transport http.RoundTripper) *Downloader {
	if transport == nil {
		transport = &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          32,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: 1 * time.Second,
		}
	}
	return &Downloader{
		client: &http.Client{
			Transport: transport,
			Timeout:   120 * time.Second,
		},
	}
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validateTargetPath(rootPath, destPath string) (string, string, error) {
	if !filepath.IsAbs(rootPath) || !filepath.IsAbs(destPath) {
		return "", "", errors.New("本地输出路径必须是绝对路径")
	}
	cleanRoot := filepath.Clean(rootPath)
	cleanDest := filepath.Clean(destPath)
	rel, err := filepath.Rel(cleanRoot, cleanDest)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return "", "", errors.New("本地输出路径越界")
	}
	if realRoot, err := filepath.EvalSymlinks(cleanRoot); err == nil && realRoot != cleanRoot {
		return "", "", errors.New("本地输出路径包含符号链接")
	}
	// Check existing ancestors for symlinks
	cur := cleanDest
	for cur != cleanRoot {
		if fi, err := os.Lstat(cur); err == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return "", "", errors.New("本地输出路径包含符号链接")
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return cleanRoot, cleanDest, nil
}

// DownloadToFile streams a remote URL into a temp file beside dest_path, computes SHA-256 on the fly,
// enforces size limits and ownership checks, and atomically commits to dest_path.
func (d *Downloader) DownloadToFile(ctx context.Context, req DownloadRequest) (DownloadResult, error) {
	u, err := url.Parse(strings.TrimSpace(req.URL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return DownloadResult{}, errors.New("下载链接地址无效")
	}
	_, dest, err := validateTargetPath(req.RootPath, req.DestPath)
	if err != nil {
		return DownloadResult{}, err
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSubtitleBytes
	}

	if fi, err := os.Lstat(dest); err == nil {
		if fi.IsDir() {
			return DownloadResult{}, errors.New("本地输出位置被同名目录占用")
		}
		if fi.Size() > maxBytes {
			return DownloadResult{}, errors.New("本地同名文件不属于本次生成")
		}
	}

	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return DownloadResult{}, fmt.Errorf("创建本地目录失败：%v", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return DownloadResult{}, err
	}
	for k, v := range req.Headers {
		if !strings.ContainsAny(k+v, "\r\n") {
			httpReq.Header.Set(k, v)
		}
	}
	resp, err := d.client.Do(httpReq)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("流式下载失败：%s", sanitizeURLError(err))
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return DownloadResult{}, fmt.Errorf("字幕下载失败（HTTP %d）", resp.StatusCode)
	}

	tmpFile, err := os.CreateTemp(filepath.Dir(dest), ".sbtg-strm-*")
	if err != nil {
		return DownloadResult{}, fmt.Errorf("创建临时文件失败：%v", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		_ = tmpFile.Close()
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(tmpFile, h), io.LimitReader(resp.Body, maxBytes+1))
	if copyErr != nil {
		return DownloadResult{}, fmt.Errorf("读取下载流失败：%s", sanitizeURLError(copyErr))
	}
	if written > maxBytes {
		return DownloadResult{}, fmt.Errorf("文件超过大小上限（%d MB）", maxBytes/(1024*1024))
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		return DownloadResult{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return DownloadResult{}, err
	}

	nextHash := hex.EncodeToString(h.Sum(nil))
	if _, err := os.Lstat(dest); err == nil {
		oldHash, herr := fileSHA256(dest)
		if herr != nil {
			return DownloadResult{}, herr
		}
		if oldHash == nextHash {
			// Preserve existing ownership: only return expected_sha256 (empty if user-placed).
			return DownloadResult{SHA256: req.ExpectedSHA256, Bytes: written, Written: false}, nil
		}
		if req.ExpectedSHA256 == "" || oldHash != req.ExpectedSHA256 {
			return DownloadResult{}, errors.New("本地同名文件已有其他内容，请核对输出目录")
		}
	}

	if err := os.Rename(tmpPath, dest); err != nil {
		return DownloadResult{}, fmt.Errorf("原子落盘失败：%v", err)
	}
	cleanupTmp = false
	return DownloadResult{SHA256: nextHash, Bytes: written, Written: true}, nil
}

// --- CD2 PushMessage long-lived gRPC stream watcher ---

// WatcherSpec defines one STRM push plan's CD2 subscription.
type WatcherSpec struct {
	Epoch    string `json:"epoch"`
	PlanID   int    `json:"plan_id"`
	CD2URL   string `json:"cd2_url"`
	CD2Token string `json:"cd2_token"`
	Source   string `json:"source"`
}

// ChangeEvent represents a decoded CD2 FileSystemChange path pair.
type ChangeEvent struct {
	Path        string `json:"path"`
	NewPath     string `json:"new_path"`
	IsDirectory bool   `json:"is_directory"`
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

// DecodePushMessage extracts FileSystemChange (field 5 -> path=3, newPath=4) from CloudDrivePushMessage.
func DecodePushMessage(msg []byte) (ChangeEvent, bool) {
	pos := 0
	for pos < len(msg) {
		tag, n := decodeVarint(msg[pos:])
		if n == 0 {
			return ChangeEvent{}, false
		}
		pos += n
		fieldNum := tag >> 3
		wireType := tag & 7
		vlen := consumeField(msg[pos:], wireType)
		if vlen == 0 {
			return ChangeEvent{}, false
		}
		val := msg[pos : pos+vlen]
		pos += vlen
		if fieldNum == 5 && wireType == 2 {
			l, ln := decodeVarint(val)
			if ln > 0 && uint64(len(val)-ln) == l {
				return decodeFileSystemChange(val[ln:]), true
			}
		}
	}
	return ChangeEvent{}, false
}

func decodeFileSystemChange(msg []byte) ChangeEvent {
	var ev ChangeEvent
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
		if wireType == 0 && fieldNum == 2 {
			if v, vn := decodeVarint(val); vn > 0 {
				ev.IsDirectory = v != 0
			}
			continue
		}
		if wireType == 2 && (fieldNum == 3 || fieldNum == 4) {
			l, ln := decodeVarint(val)
			if ln > 0 && uint64(len(val)-ln) == l {
				if fieldNum == 3 {
					ev.Path = string(val[ln:])
				} else {
					ev.NewPath = string(val[ln:])
				}
			}
		}
	}
	return ev
}

type managedWatcher struct {
	spec   WatcherSpec
	cancel context.CancelFunc
	done   chan struct{}
}

// WatcherManager manages long-lived CD2 PushMessage streams for STRM push plans.
type WatcherManager struct {
	mu          sync.Mutex
	watchers    map[int]*managedWatcher
	connections map[int]string
	db          *sql.DB
}

// The Python service owns the schema. Push delivery and consumer acknowledgement
// use the shared WAL, independent of the lifetime of an HTTP control response.
func NewWatcherManager(statePath string) (*WatcherManager, error) {
	db, err := sql.Open("sqlite", statePath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return &WatcherManager{
		watchers:    make(map[int]*managedWatcher),
		connections: make(map[int]string),
		db:          db,
	}, nil
}

// SyncWatchers reconciles running push watchers to match specs.
func (m *WatcherManager) SyncWatchers(specs []WatcherSpec) {
	desired := make(map[int]WatcherSpec, len(specs))
	for _, sp := range specs {
		sp.CD2URL = strings.TrimRight(strings.TrimSpace(sp.CD2URL), "/")
		sp.Source = strings.TrimRight(strings.TrimSpace(sp.Source), "/")
		if sp.PlanID > 0 && sp.CD2URL != "" && sp.CD2Token != "" && sp.Source != "" {
			desired[sp.PlanID] = sp
		}
	}

	var toStop []*managedWatcher
	m.mu.Lock()
	for id, w := range m.watchers {
		next, ok := desired[id]
		if !ok || w.spec != next {
			toStop = append(toStop, w)
			delete(m.watchers, id)
			delete(m.connections, id)
		}
	}
	for id, sp := range desired {
		if _, exists := m.watchers[id]; !exists {
			ctx, cancel := context.WithCancel(context.Background())
			w := &managedWatcher{spec: sp, cancel: cancel, done: make(chan struct{})}
			m.watchers[id] = w
			m.connections[id] = "连接中（Go）"
			go m.runWatcher(ctx, w)
		}
	}
	m.mu.Unlock()

	for _, w := range toStop {
		w.cancel()
		<-w.done
	}
}

func underPrefix(path, base string) bool {
	return path == base || strings.HasPrefix(path, base+"/")
}

func (m *WatcherManager) setConn(planID int, text string) {
	m.mu.Lock()
	if _, ok := m.watchers[planID]; ok {
		m.connections[planID] = text
	}
	m.mu.Unlock()
}

const maxQueuedEventsPerPlan = 500

func (m *WatcherManager) pushEvent(ctx context.Context, sp WatcherSpec, ev ChangeEvent) error {
	// A single statement serializes overflow checks with the consumer. Once
	// full, a root event covers subsequent changes until Python takes the batch.
	_, err := m.db.ExecContext(ctx, `
		INSERT INTO strm_push_inbox(plan_id,epoch,path,new_path,directory)
		SELECT ?,?,CASE WHEN n=? THEN ? ELSE ? END,
			CASE WHEN n=? THEN '' ELSE ? END, CASE WHEN n=? THEN 1 ELSE ? END
		FROM (SELECT COUNT(*) n FROM strm_push_inbox WHERE plan_id=?)
		WHERE n<=? AND EXISTS (SELECT 1 FROM strm_plans WHERE id=? AND push_epoch=?)`,
		sp.PlanID, sp.Epoch, maxQueuedEventsPerPlan, sp.Source, ev.Path,
		maxQueuedEventsPerPlan, ev.NewPath, maxQueuedEventsPerPlan, ev.IsDirectory,
		sp.PlanID, maxQueuedEventsPerPlan, sp.PlanID, sp.Epoch)
	return err
}

func (m *WatcherManager) runWatcher(ctx context.Context, w *managedWatcher) {
	defer close(w.done)
	sp := w.spec
	for {
		if ctx.Err() != nil {
			return
		}
		err := m.streamOnce(ctx, sp)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			m.setConn(sp.PlanID, err.Error())
		} else {
			m.setConn(sp.PlanID, "CD2 推送断开，等待重连（Go）")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (m *WatcherManager) streamOnce(ctx context.Context, sp WatcherSpec) error {
	u, err := url.Parse(sp.CD2URL)
	if err != nil || u.Host == "" {
		return errors.New("CD2 地址格式无效")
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
		return fmt.Errorf("连接 CD2 失败：%v", err)
	}
	defer func() { _ = conn.Close() }()

	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+sp.CD2Token)
	desc := &grpc.StreamDesc{StreamName: "PushMessage", ServerStreams: true}
	stream, err := conn.NewStream(callCtx, desc, rpcPushMessage, grpc.ForceCodec(rawCodec{}))
	if err != nil {
		return fmt.Errorf("CD2 推送订阅失败：%v", err)
	}
	if err := stream.SendMsg([]byte{}); err != nil {
		return fmt.Errorf("CD2 推送初始化失败：%v", err)
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	m.setConn(sp.PlanID, "已监听 CD2 推送（Go）")
	for {
		var raw []byte
		if err := stream.RecvMsg(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.PermissionDenied || st.Code() == codes.Unauthenticated {
					return errors.New("CD2 拒绝消息订阅，请检查令牌的「推送消息」权限")
				}
				if st.Code() == codes.Canceled && ctx.Err() != nil {
					return nil
				}
			}
			log.Printf("strmio: PushMessage stream ended plan=%d err=%v", sp.PlanID, err)
			return fmt.Errorf("CD2 推送中断，等待重连（Go）")
		}
		if ev, ok := DecodePushMessage(raw); ok {
			if underPrefix(ev.Path, sp.Source) || (ev.NewPath != "" && underPrefix(ev.NewPath, sp.Source)) {
				retried := false
				for m.pushEvent(ctx, sp, ev) != nil {
					retried = true
					m.setConn(sp.PlanID, "推送写入失败，等待重试（Go）")
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Second):
					}
				}
				if retried {
					m.setConn(sp.PlanID, "已监听 CD2 推送（Go）")
				}
			}
		}
	}
}

// Connections returns a snapshot without consuming pending notifications.
func (m *WatcherManager) Connections() map[int]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	conns := make(map[int]string, len(m.connections))
	for id, c := range m.connections {
		conns[id] = c
	}
	return conns
}

// StopAll shuts down all active CD2 push watchers.
func (m *WatcherManager) StopAll() {
	m.SyncWatchers(nil)
	_ = m.db.Close()
}

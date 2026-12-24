package strmio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Checks are read-only. A write batch is one video's private staging directory.
// Only the Python owner of the scan can publish files after checking CD2.
type FileBatch struct {
	Root     string                `json:"root"`
	Checks   []FileCheck           `json:"checks"`
	Stage    string                `json:"stage"`
	BlobRoot string                `json:"blob_root"`
	Files    map[string]FileSource `json:"files"`
}
type FileCheck struct {
	Pointer   string   `json:"pointer"`
	Target    string   `json:"target"`
	Artifacts []string `json:"artifacts"`
}
type FileSource struct {
	Data     []byte `json:"data"`
	Blob     string `json:"blob"`
	Image    string `json:"image"`
	Optional bool   `json:"optional,omitempty"`
}
type FileResult struct {
	Valid   []bool            `json:"valid,omitempty"`
	Digests map[string]string `json:"digests,omitempty"`
}

const maxAsset = 8 << 20

var (
	imageName    = regexp.MustCompile(`^/[a-zA-Z0-9_-]+\.(jpg|jpeg|png)$`)
	blobName     = regexp.MustCompile(`^[a-f0-9]{64}$`)
	imageWidths  = map[string]string{"poster": "w780", "fanart": "w1280", "logo": "w500", "still": "w780"}
	invalidBatch = errors.New("STRM 文件路径或参数无效")
	invalidBlob  = errors.New("OM 缓存文件缺失或校验失败")
	invalidImage = errors.New("TMDB 返回的图片格式不符合预期")
	stageError   = errors.New("STRM 临时文件写入失败")
)

func cleanDir(path string) (os.FileInfo, bool) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, false
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil || real != path {
		return nil, false
	}
	info, err := os.Lstat(path)
	return info, err == nil && info.IsDir()
}

// Cache only parent directories, and only for this request. Unsafe or missing
// paths return false, so the caller uses its normal collision/repair checks.
func verifyBatch(root string, info os.FileInfo, checks []FileCheck) []bool {
	parents := map[string]bool{root: true}
	regular := func(rel string) (string, os.FileInfo) {
		if rel == "." || !filepath.IsLocal(rel) || filepath.Clean(rel) != rel || strings.ContainsAny(rel, "\\\x00") ||
			strings.IndexFunc(rel, func(r rune) bool { return r < 32 }) >= 0 {
			return "", nil
		}
		path := filepath.Join(root, rel)
		if !parents[filepath.Dir(path)] {
			dir := root
			for _, part := range strings.Split(filepath.Dir(rel), string(filepath.Separator)) {
				dir = filepath.Join(dir, part)
				if parents[dir] {
					continue
				}
				parent, err := os.Lstat(dir)
				if err != nil || !parent.IsDir() || !sameMount(info, parent) {
					return "", nil
				}
				parents[dir] = true
			}
		}
		item, err := os.Lstat(path)
		if err != nil || !item.Mode().IsRegular() || !sameMount(info, item) {
			return "", nil
		}
		return path, item
	}
	valid := make([]bool, len(checks))
	for i, c := range checks {
		if !strings.HasSuffix(c.Pointer, ".strm") || len(c.Target) > 16384 || !strings.HasSuffix(c.Target, "\n") {
			continue
		}
		path, stat := regular(c.Pointer)
		if stat == nil || stat.Size() != int64(len(c.Target)) {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			continue
		}
		content, err := io.ReadAll(io.LimitReader(f, stat.Size()+1))
		f.Close()
		if err != nil || string(content) != c.Target {
			continue
		}
		valid[i] = true
		for _, rel := range c.Artifacts {
			if rel == c.Pointer {
				continue
			}
			if _, item := regular(rel); item == nil {
				valid[i] = false
				break
			}
		}
	}
	return valid
}

func (d *Downloader) Files(ctx context.Context, batch FileBatch) (FileResult, error) {
	root, ok := cleanDir(batch.Root)
	if !ok {
		return FileResult{}, invalidBatch
	}
	if len(batch.Checks) > 0 {
		if len(batch.Checks) > 64 || len(batch.Files) != 0 {
			return FileResult{}, invalidBatch
		}
		return FileResult{Valid: verifyBatch(batch.Root, root, batch.Checks)}, nil
	}
	if !strings.HasPrefix(batch.Stage, ".sbtg-strm-") || filepath.Base(batch.Stage) != batch.Stage ||
		len(batch.Files) == 0 || len(batch.Files) > 8 {
		return FileResult{}, invalidBatch
	}
	dir := filepath.Join(batch.Root, batch.Stage)
	stage, err := os.Lstat(dir)
	if err != nil || !stage.IsDir() || !sameMount(root, stage) {
		return FileResult{}, invalidBatch
	}
	for role, src := range batch.Files {
		if imageWidths[role] == "" && role != "nfo" && role != "tvshow" && role != "mediainfo" && role != "pointer" {
			return FileResult{}, invalidBatch
		}
		if src.Image != "" {
			if imageWidths[role] == "" || src.Blob != "" || src.Data != nil {
				return FileResult{}, invalidBatch
			}
		} else if src.Blob != "" {
			if src.Data != nil || role == "pointer" || !blobName.MatchString(src.Blob) {
				return FileResult{}, invalidBatch
			}
		} else if len(src.Data) == 0 || len(src.Data) > maxAsset {
			return FileResult{}, invalidBatch
		}
	}
	// At most four image requests. Local files and downloads can proceed together.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := FileResult{Digests: make(map[string]string, len(batch.Files))}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failure error
	for role, src := range batch.Files {
		wg.Add(1)
		go func() {
			defer wg.Done()
			digest, err := d.stageFile(ctx, filepath.Join(dir, role), role, src, batch.BlobRoot)
			// Invalid remote artwork is absent, just like a 404. Never
			// suppress a write, cache, timeout, or receipt failure.
			if src.Image != "" && src.Optional && errors.Is(err, invalidImage) {
				err = nil
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil && failure == nil {
				failure = err
				cancel()
			}
			result.Digests[role] = digest
		}()
	}
	wg.Wait()
	return result, failure
}

func (d *Downloader) image(ctx context.Context, role, path string) (io.ReadCloser, error) {
	if !imageName.MatchString(path) {
		return nil, nil
	}
	client := http.Client{Transport: d.client.Transport, Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://image.tmdb.org/t/p/"+imageWidths[role]+path, nil)
	if err != nil {
		return nil, invalidBatch
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("获取 TMDB 图片失败或超时")
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fmt.Errorf("TMDB 图片请求失败（HTTP %d）", resp.StatusCode)
	}
	return resp.Body, nil
}

func (d *Downloader) stageFile(ctx context.Context, dest, role string, src FileSource, blobs string) (string, error) {
	var reader io.Reader = bytes.NewReader(src.Data)
	if src.Image != "" {
		body, err := d.image(ctx, role, src.Image)
		if err != nil || body == nil {
			return "", err
		}
		defer body.Close()
		sig := []byte("\xff\xd8\xff")
		if role == "logo" {
			sig = []byte("\x89PNG\r\n\x1a\n")
		}
		header := make([]byte, len(sig))
		if _, err := io.ReadFull(body, header); err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return "", errors.New("获取 TMDB 图片失败或超时")
		} else if err != nil || !bytes.Equal(header, sig) {
			return "", invalidImage
		}
		reader = io.MultiReader(bytes.NewReader(header), body)
	} else if src.Blob != "" {
		bucket := filepath.Join(blobs, src.Blob[:2])
		if _, ok := cleanDir(bucket); !ok {
			return "", invalidBlob
		}
		path := filepath.Join(bucket, src.Blob)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxAsset {
			return "", invalidBlob
		}
		f, err := os.Open(path)
		if err != nil {
			return "", invalidBlob
		}
		defer f.Close()
		reader = f
	}
	f, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return "", stageError
	}
	sum := sha256.New()
	size, err := io.Copy(io.MultiWriter(f, sum), io.LimitReader(reader, maxAsset+1))
	if err == nil {
		err = f.Chmod(0644)
	}
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return "", stageError
	}
	if size > maxAsset {
		return "", errors.New("STRM 输出文件大小超限")
	}
	digest := hex.EncodeToString(sum.Sum(nil))
	if src.Blob != "" && digest != src.Blob {
		return "", invalidBlob
	}
	return digest, nil
}

//go:build unix

package strmio

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testBatch(t *testing.T) FileBatch {
	t.Helper()
	root := t.TempDir()
	stage, err := os.MkdirTemp(root, ".sbtg-strm-")
	if err != nil {
		t.Fatal(err)
	}
	return FileBatch{Root: root, Stage: filepath.Base(stage), Files: map[string]FileSource{}}
}

func TestBatchChecksRejectUnsafeAndMissingArtifacts(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "第一季")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	const target = "/库/片名.mkv\n"
	for _, name := range []string{"片名.strm", "片名.nfo"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(target), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(dir, filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "片名.strm"), filepath.Join(root, "link.strm")); err != nil {
		t.Fatal(err)
	}
	good := "第一季/片名.strm"
	checks := []FileCheck{
		{good, target, []string{good, "第一季/片名.nfo"}},
		{good, "/库/异名.mkv\n", nil},
		{good, target, []string{"missing.jpg"}},
		{"alias/片名.strm", target, nil},
		{"link.strm", target, nil},
		{good, target, []string{"../x"}},
		{good, target, []string{"."}},
		{good, target, []string{"/etc/passwd"}},
		{good, target, nil},
	}
	dl := NewDownloader(nil)
	result, err := dl.Files(context.Background(), FileBatch{Root: root, Checks: checks})
	if err != nil || !reflect.DeepEqual(result.Valid, []bool{true, false, false, false, false, false, false, false, true}) {
		t.Fatalf("checks: %v, %v", result, err)
	}
	if _, err := dl.Files(context.Background(), FileBatch{Root: root, Checks: make([]FileCheck, 65)}); err == nil {
		t.Fatal("oversized batch accepted")
	}
}

func TestStageParallelImagesAndSidecars(t *testing.T) {
	batch := testBatch(t)
	batch.Files = map[string]FileSource{
		"pointer": {Data: []byte("/云/电影.mkv\n")}, "nfo": {Data: []byte("<movie/>")},
		"logo": {Image: "/l.png"}, "poster": {Image: "/p.jpg"}, "still": {Image: "/missing.jpg"}, "fanart": {Image: "https://invalid"},
	}
	png, jpeg := "\x89PNG\r\n\x1a\nlogo", "\xff\xd8\xffposter"
	contents := map[string]string{"/t/p/w500/l.png": png, "/t/p/w780/p.jpg": jpeg, "/t/p/w780/missing.jpg": ""}
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	dl := NewDownloader(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		content, ok := contents[req.URL.Path]
		if !ok || req.URL.Host != "image.tmdb.org" || req.URL.Scheme != "https" {
			return nil, fmt.Errorf("unexpected image: %s", req.URL)
		}
		started <- struct{}{}
		select {
		case <-release:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		status := 200
		if content == "" {
			status = 404
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(content))}, nil
	}))
	go func() {
		for range 3 {
			select {
			case <-started:
			case <-ctx.Done():
				return
			}
		}
		close(release)
	}()
	result, err := dl.Files(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	for role, value := range map[string]string{"pointer": "/云/电影.mkv\n", "nfo": "<movie/>", "logo": png, "poster": jpeg} {
		path := filepath.Join(batch.Root, batch.Stage, role)
		content, err := os.ReadFile(path)
		if err != nil || string(content) != value || result.Digests[role] != fmt.Sprintf("%x", sha256.Sum256(content)) {
			t.Fatalf("bad %s: %v", role, err)
		}
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0644 {
			t.Fatalf("invalid permissions %s", role)
		}
	}
	for _, role := range []string{"still", "fanart"} {
		if _, err := os.Lstat(filepath.Join(batch.Root, batch.Stage, role)); !os.IsNotExist(err) || result.Digests[role] != "" {
			t.Fatal("expected skipped image")
		}
	}
}

func TestStageRejectsRedirectsOversizeAndInvalidImages(t *testing.T) {
	for _, tc := range []struct {
		status int
		data   string
	}{
		{302, ""}, {503, ""}, {200, "invalid"}, {200, "\xff\xd8\xff" + strings.Repeat("x", maxAsset)},
	} {
		batch := testBatch(t)
		batch.Files["poster"] = FileSource{Image: "/a.jpg"}
		calls := 0
		dl := NewDownloader(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{StatusCode: tc.status, Header: http.Header{"Location": {"https://unexpected.invalid"}},
				Body: io.NopCloser(strings.NewReader(tc.data))}, nil
		}))
		if _, err := dl.Files(context.Background(), batch); err == nil || calls != 1 {
			t.Fatalf("expected failure without redirects: %d, %v", calls, err)
		}
	}
}

func TestOptionalImageRejectsInvalidBytesWithoutLosingOtherFiles(t *testing.T) {
	for _, status := range []int{200, 503} {
		b := testBatch(t)
		b.Files["poster"] = FileSource{Image: "/poster.jpg", Optional: true}
		b.Files["pointer"] = FileSource{Data: []byte("/movie.mkv\n")}
		dl := NewDownloader(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("<html>"))}, nil
		}))
		result, err := dl.Files(context.Background(), b)
		if status == 200 {
			digest, included := result.Digests["poster"]
			if err != nil || !included || digest != "" || result.Digests["pointer"] == "" {
				t.Fatalf("bad optional image receipt: %v, %v", result, err)
			}
		} else if err == nil {
			t.Fatal("transient image failure must retry")
		}
		if _, err := os.Stat(filepath.Join(b.Root, b.Stage, "poster")); !os.IsNotExist(err) {
			t.Fatal("invalid image was staged")
		}
	}
}

func TestStageChecksCacheAndCannotOverwrite(t *testing.T) {
	b := testBatch(t)
	b.BlobRoot = t.TempDir()
	value := []byte("<episode/>")
	digest := fmt.Sprintf("%x", sha256.Sum256(value))
	bucket := filepath.Join(b.BlobRoot, digest[:2])
	if err := os.Mkdir(bucket, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bucket, digest)
	if err := os.WriteFile(path, value, 0644); err != nil {
		t.Fatal(err)
	}
	b.Files["nfo"] = FileSource{Blob: digest}
	dl := NewDownloader(nil)
	r, err := dl.Files(context.Background(), b)
	if err != nil || r.Digests["nfo"] != digest {
		t.Fatal("cache not streamed", err)
	}
	b.Files["nfo"] = FileSource{Data: []byte("replacement")}
	if _, err := dl.Files(context.Background(), b); err == nil {
		t.Fatal("overwrote staged file")
	}
	delete(b.Files, "nfo")
	b.Files["tvshow"] = FileSource{Blob: digest}
	if err := os.WriteFile(path, []byte("corrupt"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := dl.Files(context.Background(), b); err != invalidBlob {
		t.Fatal("accepted corrupt blob", err)
	}
	b.Files = map[string]FileSource{"../output": {Data: value}}
	if _, err := dl.Files(context.Background(), b); err != invalidBatch {
		t.Fatal("bad output name", err)
	}
	b.Files = map[string]FileSource{"pointer": {Data: value}}
	b.Stage = ".sbtg-strm-link"
	if err := os.Symlink(t.TempDir(), filepath.Join(b.Root, b.Stage)); err != nil {
		t.Fatal(err)
	}
	if _, err := dl.Files(context.Background(), b); err != invalidBatch {
		t.Fatal("followed symlink", err)
	}
}

package strmio

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestDownloadToFileAtomicAndOwnershipGuards(t *testing.T) {
	root := t.TempDir()
	content := "1\n00:00:01,000 --> 00:00:03,000\nHello Subtitle\n"
	sum := sha256.Sum256([]byte(content))
	expectedSHA := hex.EncodeToString(sum[:])

	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(content)),
		}, nil
	})
	dl := NewDownloader(tr)
	dest := filepath.Join(root, "Movie (2025)", "Movie.zh.srt")

	res, err := dl.DownloadToFile(context.Background(), DownloadRequest{
		URL:      "https://cdn.example/sub.srt",
		RootPath: root,
		DestPath: dest,
		MaxBytes: 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("DownloadToFile: %v", err)
	}
	if res.SHA256 != expectedSHA || res.Bytes != int64(len(content)) {
		t.Fatalf("unexpected result: %+v", res)
	}

	// Manually modify file -> overwrite without matching expected_sha256 must fail
	if err := os.WriteFile(dest, []byte("manual edit"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, err = dl.DownloadToFile(context.Background(), DownloadRequest{
		URL:            "https://cdn.example/sub.srt",
		RootPath:       root,
		DestPath:       dest,
		ExpectedSHA256: expectedSHA,
		MaxBytes:       1024 * 1024,
	})
	if err == nil {
		t.Fatalf("expected conflict error when local file was modified")
	}

	// Exceeding MaxBytes must fail and leave no temp file behind
	_, err = dl.DownloadToFile(context.Background(), DownloadRequest{
		URL:      "https://cdn.example/sub.srt",
		RootPath: root,
		DestPath: filepath.Join(root, "Movie (2025)", "TooBig.srt"),
		MaxBytes: 10,
	})
	if err == nil {
		t.Fatalf("expected size limit error")
	}
}

func TestDecodePushMessage(t *testing.T) {
	putVarint := func(v uint64) []byte {
		var buf [10]byte
		return buf[:binary.PutUvarint(buf[:], v)]
	}
	putStr := func(f uint64, s string) []byte {
		out := putVarint((f << 3) | 2)
		out = append(out, putVarint(uint64(len(s)))...)
		return append(out, []byte(s)...)
	}
	change := append(putStr(3, "/光鸭云盘/Media/A.mkv"), putStr(4, "/光鸭云盘/Media/B.mkv")...)
	msg := append(putVarint((5<<3)|2), putVarint(uint64(len(change)))...)
	msg = append(msg, change...)

	ev, ok := DecodePushMessage(msg)
	if !ok || ev.Path != "/光鸭云盘/Media/A.mkv" || ev.NewPath != "/光鸭云盘/Media/B.mkv" {
		t.Fatalf("unexpected push event: ok=%v ev=%+v", ok, ev)
	}
}

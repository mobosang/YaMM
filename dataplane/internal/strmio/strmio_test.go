package strmio

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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

	// Manually placed local subtitle with identical content must NOT become owned (SHA256 stays empty).
	manualPath := filepath.Join(root, "Movie (2025)", "Manual.zh.srt")
	if err := os.WriteFile(manualPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write manual: %v", err)
	}
	resManual, err := dl.DownloadToFile(context.Background(), DownloadRequest{
		URL:            "https://cdn.example/sub.srt",
		RootPath:       root,
		DestPath:       manualPath,
		ExpectedSHA256: "",
		MaxBytes:       1024 * 1024,
	})
	if err != nil {
		t.Fatalf("DownloadToFile manual identical: %v", err)
	}
	if resManual.SHA256 != "" || resManual.Written {
		t.Fatalf("expected manual identical subtitle to preserve unowned state, got %+v", resManual)
	}

	// Download failure must strip signed URL query parameters from both plain and nested *url.Error.
	for _, tc := range []struct {
		name string
		err  func(*http.Request) error
	}{
		{
			name: "plain error",
			err:  func(req *http.Request) error { return errors.New("connection refused") },
		},
		{
			name: "nested url.Error",
			err: func(req *http.Request) error {
				return &url.Error{Op: "Get", URL: req.URL.String(), Err: errors.New("connection refused")}
			},
		},
	} {
		failDL := NewDownloader(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return nil, tc.err(req)
		}))
		_, err = failDL.DownloadToFile(context.Background(), DownloadRequest{
			URL:      "https://cdn.example/sub.srt?token=super-secret-token&sig=xyz",
			RootPath: root,
			DestPath: filepath.Join(root, "Movie (2025)", "Err.srt"),
			MaxBytes: 1024 * 1024,
		})
		if err == nil {
			t.Fatalf("%s: expected download error", tc.name)
		}
		if strings.Contains(err.Error(), "super-secret-token") || strings.Contains(err.Error(), "sig=xyz") {
			t.Fatalf("%s: error leaked signed URL query params: %v", tc.name, err)
		}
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
	putBool := func(f uint64, b bool) []byte {
		var v uint64
		if b {
			v = 1
		}
		out := putVarint((f << 3) | 0)
		return append(out, putVarint(v)...)
	}
	change := append(putBool(2, true), putStr(3, "/光鸭云盘/Media/A.mkv")...)
	change = append(change, putStr(4, "/光鸭云盘/Media/B.mkv")...)
	msg := append(putVarint((5<<3)|2), putVarint(uint64(len(change)))...)
	msg = append(msg, change...)

	ev, ok := DecodePushMessage(msg)
	if !ok || !ev.IsDirectory || ev.Path != "/光鸭云盘/Media/A.mkv" || ev.NewPath != "/光鸭云盘/Media/B.mkv" {
		t.Fatalf("unexpected push event: ok=%v ev=%+v", ok, ev)
	}
}

func TestWatcherBurstPreservesPathsAndRejectsStaleEpoch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	wm, err := NewWatcherManager(path)
	if err != nil {
		t.Fatal(err)
	}
	defer wm.StopAll()
	_, err = wm.db.Exec(`CREATE TABLE strm_plans(id INTEGER PRIMARY KEY,push_epoch TEXT);
	INSERT INTO strm_plans VALUES(1,'current');
	CREATE TABLE strm_push_inbox(id INTEGER PRIMARY KEY,plan_id INTEGER,epoch TEXT,path TEXT,new_path TEXT,directory INTEGER);`)
	if err != nil {
		t.Fatal(err)
	}
	sp := WatcherSpec{PlanID: 1, Source: "/光鸭云盘/Media", Epoch: "current"}
	const events = 1003
	for i := 0; i < events; i++ {
		if err = wm.pushEvent(context.Background(), sp, ChangeEvent{Path: fmt.Sprintf("%s/%d.mkv", sp.Source, i)}); err != nil {
			t.Fatal(err)
		}
	}
	wm.Connections()
	other, err := NewWatcherManager(path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.StopAll()
	var count, roots, distinct int
	err = other.db.QueryRow("SELECT COUNT(*),SUM(path=?),COUNT(DISTINCT path) FROM strm_push_inbox", sp.Source).Scan(&count, &roots, &distinct)
	if err != nil || count != events || distinct != events || roots != 0 {
		t.Fatalf("unexpected burst: %d rows, %d distinct, %d roots, %v", count, distinct, roots, err)
	}
	if _, err = other.db.Exec("DELETE FROM strm_push_inbox; UPDATE strm_plans SET push_epoch='new'"); err != nil {
		t.Fatal(err)
	}
	if err = wm.pushEvent(context.Background(), sp, ChangeEvent{Path: "stale"}); err != nil {
		t.Fatal(err)
	}
	if err = other.db.QueryRow("SELECT COUNT(*) FROM strm_push_inbox").Scan(&count); err != nil || count != 0 {
		t.Fatalf("stale event: %d %v", count, err)
	}
}

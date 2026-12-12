package omcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func movie() Resource {
	return Resource{Fingerprint: Fingerprint{3, strings.Repeat("a", 40), 9000}, Identity: Identity{Kind: "movie", ID: 112, Episodes: []int{}},
		Assets: map[string]string{}, Metadata: map[string]json.RawMessage{"id": []byte("112"), "title": []byte("\"影片\"")}}
}
func openTest(t *testing.T, root string, writable bool) *Store {
	t.Helper()
	db, err := Open(root, writable)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}
func TestContractAndPermissions(t *testing.T) {
	root := t.TempDir()
	db := openTest(t, root, true)
	handler := db.Handler("reader", "")
	call := func(method, path, key string, body []byte, status int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, "/api/om-cache/"+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s: got %d expected %d: %s", method, path, w.Code, status, w.Body)
		}
		return w.Body.Bytes()
	}
	r := movie()
	asset := []byte("<movie><title>影片</title><tmdbid>112</tmdbid></movie>")
	digest := fmt.Sprintf("%x", sha256.Sum256(asset))
	r.Assets["nfo"] = digest
	jsonR, _ := json.Marshal(r)
	put := "resources/" + r.Fingerprint.SHA1
	get := "lookup?hash_type=3&size=9000&sha1=" + strings.ToUpper(r.Fingerprint.SHA1)
	call("GET", get, "bad", nil, 401)
	call("GET", get, "retired-key", nil, 401)
	call("GET", "lookup?sha1="+strings.Repeat("0", 40)+"&size=1&hash_type=2", "reader", nil, 400)
	call("PUT", put, "retired-key", jsonR, 401)
	call("PUT", put, "reader", jsonR, 412)
	if !bytes.Contains(call("GET", get, "reader", nil, 200), []byte("\"resource\":null")) {
		t.Fatal("partial publication")
	}
	call("PUT", put, "reader", jsonR, 428)
	call("PUT", "assets/"+digest, "reader", []byte("wrong"), 400)
	call("GET", "assets/"+digest, "reader", nil, 412)
	call("PUT", "assets/"+digest, "reader", asset, 204)
	call("PUT", put, "reader", jsonR, 204)
	call("PUT", put, "reader", jsonR, 204)
	call("GET", "assets/"+digest, "reader", nil, 412)
	call("GET", get, "reader", nil, 200)
	if !bytes.Equal(call("GET", "assets/"+digest, "reader", nil, 200), asset) {
		t.Fatal("wrong bytes")
	}
	if !bytes.Contains(call("GET", get, "reader", nil, 200), []byte(digest)) {
		t.Fatal("missing assets")
	}
	call("PUT", put, "reader", bytes.Replace(jsonR, []byte("9000"), []byte("9001"), 1), 412)
	if !bytes.Contains(call("GET", strings.Replace(get, "9000", "9001", 1), "reader", nil, 200), []byte("null")) {
		t.Fatal("wrong size")
	}
	handler = openTest(t, root, false).Handler("reader", "")
	call("PUT", put, "reader", jsonR, 403)
	call("GET", get, "reader", nil, 200)
	if err := os.WriteFile(filepath.Join(root, "assets", digest[:2], digest), []byte("corrupt!"), 0600); err != nil {
		t.Fatal(err)
	}
	call("GET", "assets/"+digest, "reader", nil, 400)
}

func TestSeriesIdentityConflictAndMerge(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	ctx := context.Background()
	r := movie()
	season := 0
	r.Identity = Identity{"tv", 112, &season, []int{1, 2}}
	r.Metadata = map[string]json.RawMessage{"id": []byte("112"), "name": []byte("\"剧名\"")}
	asset := []byte("<episodedetails><title>特辑</title><tmdbid>421</tmdbid><season>0</season><episode>1</episode></episodedetails>")
	digest := fmt.Sprintf("%x", sha256.Sum256(asset))
	if err := s.putAsset(digest, bytes.NewReader(asset), grant{role: "nfo", identity: r.Identity, fp: r.Fingerprint}); err != nil {
		t.Fatal(err)
	}
	r.Assets["nfo"] = digest
	if missing, err := s.publish(ctx, r, "owner"); err != nil || len(missing) > 0 {
		t.Fatal(missing, err)
	}
	r.Assets = map[string]string{}
	r.Metadata = map[string]json.RawMessage{"credits": []byte("{}"), "id": []byte("112"), "name": []byte("\"新名字\"")}
	if _, err := s.publish(ctx, r, "owner"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Lookup(ctx, r.Fingerprint)
	if err != nil || got.Identity.key() != r.Identity.key() || got.Assets["nfo"] != digest ||
		string(got.Metadata["name"]) != "\"剧名\"" || string(got.Metadata["credits"]) != "{}" {
		t.Fatal(got, err)
	}
	r.Identity.Episodes = []int{2}
	r.Assets["nfo"] = strings.Repeat("a", 64)
	if _, err := s.publish(ctx, r, "owner"); err != errConflict {
		t.Fatal("episode conflict accepted", err)
	}
	r.Identity.Episodes = []int{-1}
	if _, err := s.publish(ctx, r, "owner"); err != errInvalid {
		t.Fatal("negative episode accepted", err)
	}
}

func TestBlobLimitsAndPaths(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	oversized := strings.Repeat("x", MaxAsset+1)
	large := fmt.Sprintf("%x", sha256.Sum256([]byte(oversized)))
	if err := s.putAsset(large, strings.NewReader(oversized), grant{}); err != errInvalid {
		t.Fatal(err)
	}
	if err := s.putAsset("../outside", strings.NewReader("x"), grant{}); err != errInvalid {
		t.Fatal(err)
	}
	out := t.TempDir()
	data := "<movie><title>影片</title><tmdbid>112</tmdbid></movie>"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	if err := os.Symlink(out, filepath.Join(s.blobs, digest[:2])); err != nil {
		t.Skip("no symlinks")
	}
	if err := s.putAsset(digest, strings.NewReader(data), grant{role: "nfo", identity: movie().Identity}); err != errInvalid {
		t.Fatal(err)
	}
	if files, _ := os.ReadDir(out); len(files) > 0 {
		t.Fatal("wrote through symlink")
	}
	s.blobs = filepath.Join(t.TempDir(), "linked")
	if err := os.Symlink(out, s.blobs); err != nil {
		t.Fatal(err)
	}
	if err := s.putAsset(digest, strings.NewReader(data), grant{role: "nfo", identity: movie().Identity}); err != errInvalid {
		t.Fatal(err)
	}
	if files, _ := os.ReadDir(out); len(files) > 0 {
		t.Fatal("created bucket through symlink")
	}
}

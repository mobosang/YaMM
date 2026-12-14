package omcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func manifest(r Resource) string {
	raw, _ := json.Marshal(r)
	return string(raw)
}

func TestContributionRequiresPersonalMissAndAssetGrants(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "admin")}
	now := time.Now()
	s.now = func() time.Time { return now }
	owner := a.change("POST", "clients", `{"name":"A","writable":true,"write_qps":100,"qps":100}`, 201)
	other := a.change("POST", "clients", `{"name":"B","writable":true,"write_qps":100,"qps":100}`, 201)
	r := movie()
	path := "resources/" + r.Fingerprint.SHA1
	data := "<movie><title>影片</title><tmdbid>112</tmdbid></movie>"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
	asset := "assets/" + digest
	r.Assets["nfo"] = digest
	body := manifest(r)
	for _, key := range []string{"", "invalid", "admin"} {
		a.call("GET", lookupPath, key, "", 401)
		a.call("PUT", path, key, body, 401)
		a.call("PUT", asset, key, data, 401)
		a.call("GET", asset, key, "", 401)
	}
	req := httptest.NewRequest("GET", "/api/om-cache/"+lookupPath, nil)
	req.Header.Add("Authorization", "Bearer "+owner.Token)
	req.Header.Add("Authorization", "Bearer "+other.Token)
	resp := httptest.NewRecorder()
	a.h.ServeHTTP(resp, req)
	if resp.Code != 401 {
		t.Fatal("ambiguous authorization")
	}
	a.call("GET", lookupPath+"&sha1="+r.Fingerprint.SHA1, owner.Token, "", 400)
	a.call("PUT", path, owner.Token, body, 412)
	a.call("GET", lookupPath, owner.Token, "", 200)
	a.call("PUT", path, other.Token, body, 412)
	a.call("PUT", path, owner.Token, strings.Replace(body, "9000", "9001", 1), 412)
	a.call("PUT", asset, owner.Token, data, 412)
	a.call("PUT", path, owner.Token, body, 428)
	a.call("PUT", asset, other.Token, data, 412)
	a.call("PUT", asset, owner.Token, data, 204)
	a.call("GET", lookupPath, other.Token, "", 200)
	a.call("PUT", path, owner.Token, body, 204)
	a.call("PUT", path, other.Token, body, 409)
	a.call("GET", asset, owner.Token, "", 412)
	a.call("GET", lookupPath, other.Token, "", 200)
	a.call("GET", asset, other.Token, "", 200)
	a.call("GET", asset, owner.Token, "", 412)
	now = now.Add(25 * time.Hour)
	a.call("GET", asset, other.Token, "", 412)
	a.call("PUT", path, owner.Token, body, 412)
	a.call("GET", lookupPath, owner.Token, "", 200)
	a.call("PUT", path, owner.Token, body, 412)
	a.call("DELETE", "clients/"+owner.Client.ID, "admin", "", 204)
	a.call("GET", asset, owner.Token, "", 401)
	a.call("PUT", asset, owner.Token, data, 401)
}

func TestMalformedSubmissionCannotPopulateDatabase(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "")}
	r := movie()
	path := "resources/" + r.Fingerprint.SHA1
	a.call("GET", lookupPath, "reader", "", 200)
	raw := manifest(r)
	for _, bad := range []string{
		raw + raw, strings.Replace(raw, "\"size\":9000", "\"size\":9000,\"size\":9000", 1),
		strings.Replace(raw, "\"season\":null,", "", 1),
		strings.Replace(raw, "\"assets\"", "\"Assets\"", 1),
		strings.Replace(raw, "\"tmdb_id\":112", "\"tmdb_id\":40", 1),
		strings.Replace(raw, "\"size\":9000", "\"size\":0", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":[]", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"  \"", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"影片\",\"secret\":\"private\"", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"影片\",\"genres\":[{\"id\":\"1\"}]", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"影片\",\"credits\":{\"cast\":[{\"id\":1,\"token\":\"x\"}]}", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"影片\",\"release_date\":\"2025-02-29\"", 1),
		strings.Replace(raw, "\"title\":\"影片\"", "\"title\":\"影片\",\"vote_average\":11", 1),
	} {
		a.call("PUT", path, "reader", bad, 400)
	}
	for _, data := range []string{"not XML", "<movie/>", "<movie><title>片名</title><tmdbid>113</tmdbid></movie>",
		"<!DOCTYPE movie><movie><title>影片</title><tmdbid>112</tmdbid></movie>",
		"<movie><title>影片</title><tmdbid>112</tmdbid><path>private</path></movie>"} {
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
		r.Assets["nfo"] = digest
		a.call("PUT", path, "reader", manifest(r), 428)
		a.call("PUT", "assets/"+digest, "reader", data, 400)
		if _, err := s.readAsset(digest); err == nil {
			t.Fatal("invalid blob persisted")
		}
	}
	for _, table := range []string{"om_entries", "om_archive_metadata", "om_contributors"} {
		var count int
		if err := s.db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&count); err != nil || count != 0 {
			t.Fatal(table, count, err)
		}
	}
}

func TestMediaValidationAndNoCrossTitleOverwrite(t *testing.T) {
	r := movie()
	data := `[{"MediaSourceInfo":{"Type":"Default","Protocol":"File","Size":9000,"Container":"mkv","RunTimeTicks":120,"MediaStreams":[{"Type":"Video","Protocol":"File","Index":0,"Codec":"hevc","Width":1920,"Height":1080,"VideoRange":"HDR","IsDefault":true}]},"Chapters":[{"Name":"Intro","StartPositionTicks":0}]}]`
	if !validMediaInfo([]byte(data), 9000) {
		t.Fatal("valid media rejected")
	}
	for _, bad := range []string{"{}", strings.Replace(data, "9000", "8000", 1), strings.Replace(data, "\"Size\"", "\"Path\":\"/local\",\"Size\"", 1), strings.Replace(data, "120", "-2", 1)} {
		if validMediaInfo([]byte(bad), 9000) {
			t.Fatal("unsafe media accepted")
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 3, 3)), nil); err != nil {
		t.Fatal(err)
	}
	if !validAsset("poster", buf.Bytes(), r.Fingerprint, r.Identity) || validAsset("poster", buf.Bytes()[:15], r.Fingerprint, r.Identity) ||
		validAsset("logo", buf.Bytes(), r.Fingerprint, r.Identity) {
		t.Fatal("image validation")
	}
	s := openTest(t, t.TempDir(), true)
	ctx := context.Background()
	if _, err := s.publish(ctx, r, "one"); err != nil {
		t.Fatal(err)
	}
	r.Fingerprint.SHA1 = strings.Repeat("b", 40)
	r.Metadata["title"] = []byte("\"不应覆盖\"")
	r.Metadata["genres"] = []byte("[{\"id\":1,\"name\":\"剧情\"}]")
	if _, err := s.publish(ctx, r, "two"); err != nil {
		t.Fatal(err)
	}
	original, err := s.Lookup(ctx, movie().Fingerprint)
	if err != nil || string(original.Metadata["title"]) != "\"影片\"" || original.Metadata["genres"] == nil {
		t.Fatal("cross-user metadata overwrite", original, err)
	}
}

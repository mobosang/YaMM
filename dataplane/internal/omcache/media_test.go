package omcache

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMediaGrantAndImmutableFingerprint(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "admin")}
	owner := a.change("POST", "clients", `{"name":"A","qps":100,"write_qps":100}`, 201).Token
	other := a.change("POST", "clients", `{"name":"B","qps":100,"write_qps":100}`, 201).Token
	path := strings.Replace(lookupPath, "lookup", "media", 1)
	offer := func(query string) string {
		req := httptest.NewRequest("GET", "/api/om-cache/"+query, nil)
		req.Header.Set("Authorization", "Bearer "+owner)
		req.Header.Set("X-OM-Media", "1")
		w := httptest.NewRecorder()
		a.h.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
		return w.Body.String()
	}
	data := string(sampleMediaInfoJSON(9000))
	a.call("GET", path, "", "", 401)
	a.call("GET", lookupPath, owner, "", 200)
	a.call("PUT", path, owner, data, 412)
	if !strings.Contains(offer(lookupPath), `"media_digest":null`) {
		t.Fatal("missing grant")
	}
	a.call("PUT", path, other, data, 412)
	a.call("PUT", path, owner, string(sampleMediaInfoJSON(9001)), 400)
	a.call("PUT", path, owner, data, 204)
	a.call("PUT", path, owner, data, 204)
	a.call("PUT", path, owner, data+" ", 409)
	compat := "compat/ff?size=+9000+&hash_type=+3+&sha1=+" + strings.Repeat("A", 40) + "+&extra=1"
	if !strings.Contains(a.call("GET", compat, owner, "", 200).Body.String(), `"source":"shenyi"`) {
		t.Fatal("compat lookup did not use normalized fingerprint")
	}
	a.call("GET", compat+"&size=9000", owner, "", 400)
	a.call("GET", lookupPath+"&extra=1", owner, "", 400)
	ff := a.call("GET", strings.Replace(lookupPath, "lookup", "compat/ff", 1), owner, "", 200)
	if !strings.Contains(ff.Body.String(), `"source":"shenyi"`) || strings.Contains(ff.Body.String(), "identity") {
		t.Fatal(ff.Body.String())
	}
	for _, query := range []string{strings.Replace(lookupPath, "type=3", "type=2", 1), strings.Replace(lookupPath, "9000", "9001", 1)} {
		if !strings.Contains(offer(query), `"media_digest":null`) {
			t.Fatal("fingerprint collision")
		}
	}
	if strings.Contains(a.call("GET", lookupPath, owner, "", 200).Body.String(), "media_digest") {
		t.Fatal("legacy response changed")
	}
	offer(lookupPath)
	a.call("GET", path, other, "", 412)
	if a.call("GET", path, owner, "", 200).Body.String() != data {
		t.Fatal("content mismatch")
	}

	// OneMedia can arrive after a grant was issued, including after the
	// supplement was stored. Neither stale grant may shadow the primary.
	record := movie()
	for role, body := range map[string]string{
		"nfo":       "<movie><title>Test</title><tmdbid>112</tmdbid></movie>",
		"mediainfo": strings.Replace(data, "hevc", "h264", 1),
	} {
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
		record.Assets[role] = digest
		if err := s.putAsset(digest, strings.NewReader(body), grant{fp: record.Fingerprint, role: role, identity: record.Identity}); err != nil {
			t.Fatal(err)
		}
	}
	if missing, err := s.publish(context.Background(), record, "system"); err != nil || len(missing) != 0 {
		t.Fatalf("publish: %v %v", missing, err)
	}
	a.call("GET", path, owner, "", 409)
	a.call("PUT", path, owner, data, 409)
	reply := offer(lookupPath)
	if strings.Contains(reply, "media_digest") || !strings.Contains(reply, record.Assets["mediainfo"]) {
		t.Fatal("OneMedia must take precedence")
	}
}

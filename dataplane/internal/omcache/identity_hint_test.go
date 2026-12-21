package omcache

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIdentityHintIsolation(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "admin")}
	owner := a.change("POST", "clients", `{"name":"A","qps":100,"write_qps":100}`, 201).Token
	other := a.change("POST", "clients", `{"name":"B","qps":100,"write_qps":100}`, 201).Token
	query := strings.Replace(lookupPath, "type=3", "type=2", 1)
	path := strings.Replace(query, "lookup", "identity", 1)
	offer := func() string {
		req := httptest.NewRequest("GET", "/api/om-cache/"+query, nil)
		req.Header.Set("Authorization", "Bearer "+owner)
		req.Header.Set("X-OM-Identity", "1")
		w := httptest.NewRecorder()
		a.h.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
		return w.Body.String()
	}
	data := sampleMediaInfoJSON(9000)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	body := `{"identity":{"media_type":"movie","tmdb_id":112,"season":null,"episodes":[]},"title":"Movie","media_digest":"` + digest + `"}`
	a.call("PUT", path, "", body, 401)
	if strings.Contains(offer(), "identity_hint") {
		t.Fatal("unbound grant")
	}
	fp := movie().Fingerprint
	fp.HashType = 2
	if _, err := s.db.Exec("INSERT INTO om_media_cache VALUES(2,?,9000,?,'shenyi',1,1,?)", fp.SHA1, digest, data); err != nil {
		t.Fatal(err)
	}
	a.call("PUT", path, owner, body, 412)
	if !strings.Contains(offer(), `"identity_hint":null`) {
		t.Fatal("missing grant")
	}
	a.call("PUT", path, other, body, 412)
	for _, bad := range []string{body[:len(body)-1] + `,"poster":"image"}`, strings.Replace(body, "Movie", "https://example.test/a.jpg", 1), strings.Replace(body, "112", "0", 1), strings.Replace(body, "[]", "[1]", 1), strings.Replace(body, `"title"`, `"title":"A","title"`, 1)} {
		a.call("PUT", path, owner, bad, 400)
	}
	a.call("PUT", path, owner, strings.Replace(body, digest, strings.Repeat("b", 64), 1), 409)
	a.call("PUT", path, owner, body, 204)
	a.call("PUT", path, owner, body, 204)
	a.call("PUT", path, owner, strings.Replace(body, "Movie", "Different", 1), 409)
	a.call("PUT", path, owner, strings.Replace(body, "112", "113", 1), 409)
	if reply := offer(); !strings.Contains(reply, `"tmdb_id":112`) || !strings.Contains(reply, `"identity_nfo"`) {
		t.Fatal(reply)
	}
	if r, err := s.Lookup(context.Background(), fp); err != nil || r != nil {
		t.Fatal("hint shadowed primary")
	}
	if _, err := s.db.Exec(`INSERT INTO om_entries(sha1,hash_type,size,identity,media_name,search_name,strm_name,assets,created)
 VALUES(?,2,9000,'["movie",113,null,[]]','','','','{}',1)`, fp.SHA1); err != nil {
		t.Fatal(err)
	}
	if reply := offer(); strings.Contains(reply, "identity_hint") || !strings.Contains(reply, `"tmdb_id":113`) {
		t.Fatal(reply)
	}
	a.call("PUT", path, owner, body, 409)
}

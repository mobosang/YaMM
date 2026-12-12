package omcache

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

type apiTest struct {
	t *testing.T
	h http.Handler
}

func request(h http.Handler, method, path, key, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func (a apiTest) call(method, path, key, body string, status int) *httptest.ResponseRecorder {
	a.t.Helper()
	w := request(a.h, method, "/api/om-cache/"+path, key, body)
	if w.Code != status {
		a.t.Fatalf("%s %s: got %d want %d", method, path, w.Code, status)
	}
	return w
}

type credentials struct {
	Client clientInfo `json:"client"`
	Read   string     `json:"token"`
	Write  string     `json:"write_token"`
}

func (a apiTest) change(method, path, body string, code int) credentials {
	a.t.Helper()
	w := a.call(method, path, "admin", body, code)
	var c credentials
	if err := json.Unmarshal(w.Body.Bytes(), &c); err != nil {
		a.t.Fatal(err)
	}
	return c
}

func (a apiTest) users() []clientInfo {
	var list struct {
		Clients []clientInfo `json:"clients"`
	}
	if err := json.Unmarshal(a.call("GET", "clients", "admin", "", 200).Body.Bytes(), &list); err != nil {
		a.t.Fatal(err)
	}
	return list.Clients
}

var lookupPath = "lookup?size=9000&hash_type=3&sha1=" + strings.Repeat("a", 40)

func TestConsoleElementIDsAreUnique(t *testing.T) {
	body, err := console.ReadFile("web/index.html")
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]bool)
	for _, m := range regexp.MustCompile(`\bid="([^"]+)"`).FindAllSubmatch(body, -1) {
		id := string(m[1])
		if ids[id] {
			t.Fatal("duplicate console element ID", id)
		}
		ids[id] = true
	}
	if !ids["logout"] || !ids["token"] {
		t.Fatal("missing authentication controls")
	}
}

func TestAdminConsoleIsIndependentAndGated(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	for _, path := range []string{"/", "/admin.css", "/admin.js"} {
		w := request(a.h, "GET", path, "", "")
		if w.Code != 200 || w.Body.Len() < 500 || !strings.Contains(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") {
			t.Fatalf("bad embedded %s", path)
		}
		for _, bad := range []string{"localStorage", "sessionStorage", "innerHTML", "https://cdn."} {
			if strings.Contains(w.Body.String(), bad) {
				t.Fatalf("unexpected %s", bad)
			}
		}
	}
	for _, key := range []string{"", "reader", "writer"} {
		for _, path := range []string{"admin/status", "admin/logs", "admin/entries", "clients"} {
			a.call("GET", path, key, "", 403)
		}
		a.call("PUT", "admin/settings", key, "{}", 403)
	}
	a.call("GET", "access", "admin", "", 401)
	off := apiTest{t, s.Handler("reader", "writer", "")}
	off.call("GET", "admin/status", "admin", "", 403)
	if request(off.h, "GET", "/", "", "").Code == 200 {
		t.Fatal("console enabled without admin token")
	}
	a.call("GET", "admin/status", "admin", "", 200)
	a.call("GET", "admin/entries", "admin", "", 200)
}

func TestUpgradeKeepsClientKeysAndDailyUsage(t *testing.T) {
	root := t.TempDir()
	s := openTest(t, root, true)
	key := strings.Repeat("k", 64)
	if _, err := s.db.Exec("DROP TABLE om_client_limits"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("INSERT INTO om_clients VALUES('abc','legacy',?,NULL,1)", keyHash(key)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = openTest(t, root, true)
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	a.call("GET", lookupPath, key, "", 200)
	c := a.users()[0]
	if c.Name != "legacy" || c.Used != 1 || c.QPS != 5 || c.Writable || !c.Enabled {
		t.Fatalf("bad upgrade %+v", c)
	}
	a.call("PATCH", "clients/abc", "admin", `{"daily_quota":1}`, 200)
	s.Close()
	a.h = openTest(t, root, true).Handler("reader", "writer", "admin")
	a.call("GET", lookupPath, key, "", 429)
	if a.users()[0].Used != 1 {
		t.Fatal("restart lost quota")
	}
}

func TestAdminKeyRotationPermissionsDisableAndExpiry(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Unix(1720000000, 0)
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	created := a.change("POST", "clients", `{"name":"Alice","writable":true,"daily_quota":1}`, 201)
	path := "clients/" + created.Client.ID
	a.call("GET", lookupPath, created.Read, "", 200)
	for _, bad := range []string{`{"qps":0}`, `{"qps":1.2}`, `{"write_qps":-1}`, `{"downloads":9}`, `{"daily_quota":-3}`, `{"enabled":null}`, `{"read_hash":"x"}`, `{"expires":-1}`, `{"id":"xx"}`} {
		a.call("PATCH", path, "admin", bad, 400)
	}
	edited := a.change("PATCH", path, `{"writable":false,"name":"Edited"}`, 200)
	if edited.Read != "" || edited.Write != "" || edited.Client.Writable || edited.Client.Used != 1 {
		t.Fatal("permissions update")
	}
	a.call("GET", "access", created.Write, "", 401)
	a.call("GET", "access", created.Read, "", 200)
	elevated := a.change("PATCH", path, `{"writable":true}`, 200)
	if elevated.Write == "" || elevated.Read != "" || elevated.Write == created.Write {
		t.Fatal("invalid grant")
	}
	a.call("GET", "access", elevated.Write, "", 200)
	rotated := a.change("POST", path+"/reset", "", 200)
	a.call("GET", "access", created.Read, "", 401)
	a.call("GET", "access", elevated.Write, "", 401)
	a.call("GET", "access", rotated.Read, "", 200)
	a.call("GET", "access", rotated.Write, "", 200)
	a.call("GET", lookupPath, rotated.Read, "", 429)
	a.call("PATCH", path, "admin", `{"enabled":false}`, 200)
	a.call("GET", "access", rotated.Read, "", 401)
	a.call("GET", "access", rotated.Write, "", 401)
	a.call("PATCH", path, "admin", `{"enabled":true,"expires":1720000001}`, 200)
	a.call("GET", "access", rotated.Read, "", 200)
	now = now.Add(time.Second)
	a.call("GET", "access", rotated.Read, "", 401)
	a.call("GET", "access", rotated.Write, "", 401)
	a.call("DELETE", path, "admin", "", 204)
	if len(a.users()) != 0 {
		t.Fatal("orphaned client")
	}
}

func TestAdminEntriesLogsAndSettings(t *testing.T) {
	root := t.TempDir()
	s := openTest(t, root, true)
	a := apiTest{t, s.Handler("reader", "writer", "admin")}
	c := a.change("POST", "clients", `{"name":"echo","writable":true}`, 201)
	record, _ := json.Marshal(movie())
	a.call("PUT", "resources/"+movie().Fingerprint.SHA1, c.Write, string(record), 204)
	a.call("GET", lookupPath+"&private=secret-input", c.Read, "", 200)
	for _, q := range []string{"112", "%E5%BD%B1", movie().Fingerprint.SHA1} {
		if !strings.Contains(a.call("GET", "admin/entries?q="+q, "admin", "", 200).Body.String(), "影片") {
			t.Fatal("not found")
		}
	}
	a.call("GET", "admin/entries/"+movie().Fingerprint.SHA1, "admin", "", 200)
	for _, path := range []string{"clients", "admin/status", "admin/logs"} {
		out := a.call("GET", path, "admin", "", 200).Body.String()
		for _, s := range []string{c.Read, c.Write, keyHash(c.Read), keyHash(c.Write), "secret-input"} {
			if strings.Contains(out, s) {
				t.Fatal("leaked secret in", path)
			}
		}
		if path == "admin/status" && !strings.Contains(out, `"hits":1`) {
			t.Fatal("missing hit")
		}
	}
	a.call("PUT", "admin/settings", "admin", `{"global_qps":-1,"log_capacity":0}`, 400)
	a.call("PUT", "admin/settings", "admin", `{"global_qps":1,"log_capacity":1}`, 200)
	w := a.call("GET", lookupPath, "reader", "", 429)
	if w.Header().Get("X-OM-Limit-Scope") != "global" {
		t.Fatal("static key bypassed global rate")
	}
	log := a.call("GET", "admin/logs", "admin", "", 200).Body.String()
	if strings.Count(log, `"status":`) != 1 || !strings.Contains(log, `"status":429`) {
		t.Fatal(log)
	}
	a.call("PUT", "admin/settings", "admin", `{"global_qps":6,"log_capacity":0}`, 200)
	if !strings.Contains(a.call("GET", "admin/logs", "admin", "", 200).Body.String(), `"logs":[]`) {
		t.Fatal("logs not cleared")
	}
	s.Close()
	a.h = openTest(t, root, true).Handler("reader", "writer", "admin")
	if !strings.Contains(a.call("GET", "admin/status", "admin", "", 200).Body.String(), `"global_qps":6`) {
		t.Fatal("lost settings")
	}
}

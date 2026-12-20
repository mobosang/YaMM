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
	Token  string     `json:"token"`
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
	a := apiTest{t, s.Handler("reader", "admin")}
	for _, path := range []string{"/", "/admin.css", "/admin.js"} {
		w := request(a.h, "GET", path, "", "")
		if w.Code != 200 || w.Body.Len() < 500 || !strings.Contains(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") {
			t.Fatalf("bad embedded %s", path)
		}
		for _, bad := range []string{"innerHTML", "https://cdn."} {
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
	off := apiTest{t, s.Handler("reader", "")}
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
	if _, err := s.db.Exec("DROP TABLE om_client_limits; DROP TABLE om_clients; CREATE TABLE om_clients(id TEXT PRIMARY KEY,name TEXT,read_hash TEXT,write_hash TEXT,created INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("INSERT INTO om_clients VALUES('abc','legacy',?,NULL,1)", keyHash(key)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = openTest(t, root, true)
	a := apiTest{t, s.Handler("reader", "admin")}
	a.call("GET", lookupPath, key, "", 200)
	c := a.users()[0]
	if c.Name != "legacy" || c.Used != 1 || c.QPS != 5 || c.Writable || !c.Enabled {
		t.Fatalf("bad upgrade %+v", c)
	}
	a.call("PATCH", "clients/abc", "admin", `{"daily_quota":1}`, 200)
	s.Close()
	a.h = openTest(t, root, true).Handler("reader", "admin")
	a.call("GET", lookupPath, key, "", 429)
	if a.users()[0].Used != 1 {
		t.Fatal("restart lost quota")
	}
}

func TestUpgradeUsesExistingReadKeyForBothOperations(t *testing.T) {
	root := t.TempDir()
	s := openTest(t, root, true)
	read, write := strings.Repeat("r", 64), strings.Repeat("w", 64)
	if _, err := s.db.Exec("DROP TABLE om_clients; CREATE TABLE om_clients(id TEXT PRIMARY KEY,name TEXT,read_hash TEXT,write_hash TEXT,created INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("INSERT INTO om_clients VALUES('abc','legacy',?,?,1)", keyHash(read), keyHash(write)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("INSERT INTO om_client_limits(id,qps,daily_quota) VALUES('abc',7,99)"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	a := apiTest{t, openTest(t, root, true).Handler("reader", "admin")}
	a.call("GET", "access", write, "", 401)
	a.call("GET", lookupPath, read, "", 200)
	body, err := json.Marshal(movie())
	if err != nil {
		t.Fatal(err)
	}
	a.call("PUT", "resources/"+movie().Fingerprint.SHA1, read, string(body), 204)
	if c := a.users()[0]; !c.Writable || c.QPS != 7 || c.DailyQuota != 99 || c.Used != 1 {
		t.Fatalf("lost client settings: %+v", c)
	}
}

func TestAdminKeyRotationPermissionsDisableAndExpiry(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	now := time.Unix(1720000000, 0)
	s.now = func() time.Time { return now }
	a := apiTest{t, s.Handler("reader", "admin")}
	created := a.change("POST", "clients", `{"name":"Alice","writable":true,"daily_quota":1}`, 201)
	path := "clients/" + created.Client.ID
	a.call("GET", lookupPath, created.Token, "", 200)
	for _, bad := range []string{`{"qps":0}`, `{"qps":1.2}`, `{"write_qps":-1}`, `{"downloads":9}`, `{"daily_quota":-3}`, `{"enabled":null}`, `{"read_hash":"x"}`, `{"expires":-1}`, `{"id":"xx"}`} {
		a.call("PATCH", path, "admin", bad, 400)
	}
	edited := a.change("PATCH", path, `{"writable":false,"name":"Edited"}`, 200)
	if edited.Token != "" || edited.Client.Writable || edited.Client.Used != 1 {
		t.Fatal("permissions update")
	}
	a.call("PUT", "resources/"+movie().Fingerprint.SHA1, created.Token, "{}", 403)
	a.call("GET", "access", created.Token, "", 200)
	elevated := a.change("PATCH", path, `{"writable":true}`, 200)
	if !elevated.Client.Writable || elevated.Token != "" {
		t.Fatal("invalid grant")
	}
	a.call("GET", "access", created.Token, "", 200)
	rotated := a.change("POST", path+"/reset", "", 200)
	a.call("GET", "access", created.Token, "", 401)
	a.call("GET", "access", rotated.Token, "", 200)
	a.call("GET", lookupPath, rotated.Token, "", 429)
	a.call("PATCH", path, "admin", `{"enabled":false}`, 200)
	a.call("GET", "access", rotated.Token, "", 401)
	a.call("PATCH", path, "admin", `{"enabled":true,"expires":1720000001}`, 200)
	a.call("GET", "access", rotated.Token, "", 200)
	now = now.Add(time.Second)
	a.call("GET", "access", rotated.Token, "", 401)
	a.call("DELETE", path, "admin", "", 204)
	if len(a.users()) != 0 {
		t.Fatal("orphaned client")
	}
}

func TestManagedFingerprintLinkAndDetail(t *testing.T) {
	s := openTest(t, t.TempDir(), true)
	a := apiTest{t, s.Handler("reader", "admin")}
	client := a.change("POST", "clients", `{"name":"linker","writable":true,"write_qps":3}`, 201)
	fp := movie().Fingerprint
	a.call("GET", lookupPath, client.Token, "", 200)
	a.call("PUT", "resources/"+fp.SHA1, client.Token, manifest(movie()), 204)
	link := LinkFingerprintRequest{Fingerprint: fp, CanonicalSHA1: fp.SHA1}
	for _, digest := range []string{"", strings.Repeat("b", 64)} {
		link.HeadTailHash = digest
		body, err := json.Marshal(link)
		if err != nil {
			t.Fatal(err)
		}
		a.call("POST", "fingerprints/link", client.Token, string(body), 200)
	}
	a.call("GET", "admin/entries/"+link.HeadTailHash, "admin", "", 200)
}

func TestAdminEntriesLogsAndSettings(t *testing.T) {
	root := t.TempDir()
	s := openTest(t, root, true)
	a := apiTest{t, s.Handler("reader", "admin")}
	c := a.change("POST", "clients", `{"name":"echo","writable":true}`, 201)
	record, _ := json.Marshal(movie())
	a.call("GET", lookupPath, c.Token, "", 200)
	a.call("PUT", "resources/"+movie().Fingerprint.SHA1, c.Token, string(record), 204)
	a.call("GET", lookupPath+"&private=secret-input", c.Token, "", 400)
	a.call("GET", lookupPath, c.Token, "", 200)
	for _, q := range []string{"112", "%E5%BD%B1", movie().Fingerprint.SHA1} {
		if !strings.Contains(a.call("GET", "admin/entries?q="+q, "admin", "", 200).Body.String(), "影片") {
			t.Fatal("not found")
		}
	}
	a.call("GET", "admin/entries/"+movie().Fingerprint.SHA1, "admin", "", 200)
	for _, path := range []string{"clients", "admin/status", "admin/logs"} {
		out := a.call("GET", path, "admin", "", 200).Body.String()
		for _, s := range []string{c.Token, keyHash(c.Token), "secret-input"} {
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
	a.h = openTest(t, root, true).Handler("reader", "admin")
	if !strings.Contains(a.call("GET", "admin/status", "admin", "", 200).Body.String(), `"global_qps":6`) {
		t.Fatal("lost settings")
	}
}

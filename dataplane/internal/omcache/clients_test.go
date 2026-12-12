package omcache

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDelegatedClientKeysAndRevocation(t *testing.T) {
	db := openTest(t, t.TempDir(), true)
	handler := db.Handler("read", "write", "admin")
	call := func(method, path, key, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, "/api/om-cache/"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+key)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: got %d want %d", method, path, w.Code, want)
		}
		return w.Body.String()
	}
	call("GET", "clients", "read", "", 403)
	call("POST", "clients", "write", `{"name":"bad"}`, 403)
	call("GET", "access", "admin", "", 401)
	call("POST", "clients", "admin", `{"name":"   "}`, 400)
	for _, write := range []bool{false, true} {
		body, _ := json.Marshal(map[string]any{"name": "第三方", "writable": write})
		var created struct {
			Client     clientInfo `json:"client"`
			Token      string     `json:"token"`
			WriteToken string     `json:"write_token"`
		}
		if json.Unmarshal([]byte(call("POST", "clients", "admin", string(body), 201)), &created) != nil || len(created.Token) != 64 || (created.WriteToken != "") != write {
			t.Fatal("unexpected issued key")
		}
		list := call("GET", "clients", "admin", "", 200)
		if !strings.Contains(list, created.Client.ID) || strings.Contains(list, created.Token) || strings.Contains(list, keyHash(created.Token)) {
			t.Fatal("unexpected client list")
		}
		target := "resources/" + strings.Repeat("b", 40)
		call("GET", "clients", created.Token, "", 403)
		call("PUT", target, created.Token, "", 403)
		call("GET", "lookup?sha1="+strings.Repeat("a", 40)+"&size=1&hash_type=2", created.Token, "", 200)
		if !strings.Contains(call("GET", "access", created.Token, "", 200), `"role":"read"`) {
			t.Fatal("read scope")
		}
		if write {
			if !strings.Contains(call("GET", "access", created.WriteToken, "", 200), `"role":"write"`) {
				t.Fatal("write scope")
			}
			call("GET", "clients", created.WriteToken, "", 403)
			call("PUT", target, created.WriteToken, "{}", 400)
		}
		call("DELETE", "clients/"+created.Client.ID, "admin", "", 204)
		call("GET", "access", created.Token, "", 401)
		if write {
			call("GET", "access", created.WriteToken, "", 401)
		}
	}
}

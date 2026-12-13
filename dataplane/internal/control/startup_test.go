package control

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestPrivateStartupIndex(t *testing.T) {
	t.Setenv("SBTG_STRM_IO_TOKEN", "only-local")
	h := (&Server{}).Handler()
	head := make([]byte, 256<<10)
	binary.BigEndian.PutUint32(head, 16)
	copy(head[4:], "ftyp")
	binary.BigEndian.PutUint32(head[16:], 500000-16)
	copy(head[20:], "mdat")
	for _, tc := range []struct {
		token string
		size  int
		code  int
		want  int
	}{
		{"", 500100, 403, 0},
		{"only-local", 500100, 200, 500000},
		{"only-local", 500000 + (2 << 20) + 1, 200, 0},
	} {
		data, _ := json.Marshal(map[string]any{"head": head, "size": tc.size})
		r := httptest.NewRequest("POST", "/control/startup/index", bytes.NewReader(data))
		r.Header.Set("X-STRM-Token", tc.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var out map[string]int
		if w.Code != tc.code || w.Code == 200 && (json.Unmarshal(w.Body.Bytes(), &out) != nil || out["offset"] != tc.want) {
			t.Fatalf("status %d, offset %d", w.Code, out["offset"])
		}
	}
}

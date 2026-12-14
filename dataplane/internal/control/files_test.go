//go:build unix

package control

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sbtg2cloud/dataplane/internal/strmio"
)

func TestFilesRequiresPerProcessSecret(t *testing.T) {
	for _, tc := range []struct {
		env, header string
		status      int
	}{
		{"", "", 403}, {"secret", "", 403}, {"secret", "other", 403}, {"secret", "secret", 400},
	} {
		t.Setenv("SBTG_STRM_IO_TOKEN", tc.env)
		srv := Server{Downloader: strmio.NewDownloader(nil)}
		r := httptest.NewRequest(http.MethodPost, "/control/strm/files", strings.NewReader("{}"))
		r.Header.Set("X-STRM-Token", tc.header)
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("status %d, want %d", w.Code, tc.status)
		}
	}
}

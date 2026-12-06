package traffic

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func putVarint(v uint64) []byte {
	var buf [10]byte
	return buf[:binary.PutUvarint(buf[:], v)]
}

func putString(field uint64, s string) []byte {
	out := putVarint((field << 3) | 2)
	out = append(out, putVarint(uint64(len(s)))...)
	out = append(out, []byte(s)...)
	return out
}

func putDouble(field uint64, f float64) []byte {
	out := putVarint((field << 3) | 1)
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
	return append(out, b[:]...)
}

func TestDecodeDownloadFileListAndRates(t *testing.T) {
	item1 := append(putString(1, "/光鸭云盘/Media/a.mkv"), putString(5, "/usr/bin/ffprobe")...)
	item1 = append(item1, putDouble(8, 1000.0)...)

	item2 := append(putString(1, "/光鸭云盘/Media/b.mkv"), putString(5, "emby")...)
	item2 = append(item2, putDouble(8, 2500.0)...)

	item3 := append(putString(1, "/115/other.mkv"), putDouble(8, 9999.0)...)

	var msg []byte
	for _, item := range [][]byte{item1, item2, item3} {
		msg = append(msg, putVarint((4<<3)|2)...)
		msg = append(msg, putVarint(uint64(len(item)))...)
		msg = append(msg, item...)
	}

	decoded := DecodeDownloadFileList(msg)
	if len(decoded) != 3 {
		t.Fatalf("expected 3 items, got %d", len(decoded))
	}
	total, probe := DownloadRates(decoded, "/光鸭云盘")
	if total != 3500.0 || probe != 1000.0 {
		t.Fatalf("expected total=3500 probe=1000, got total=%v probe=%v", total, probe)
	}
}

func TestRecordSampleSplitsMinuteBoundaryInSQLite(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	s := NewSampler(dbPath, nil)
	db, err := s.openDB()
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	src := SourceKey("http://cd2:19798", "/光鸭云盘")
	// Sample 1 at t=118s (rate=100), Sample 2 at t=123s (rate=200) -> avg=150 across 2s in min 60 and 3s in min 120
	if err := s.RecordSample(db, src, 118.0, 100.0, 20.0); err != nil {
		t.Fatalf("RecordSample 1: %v", err)
	}
	if err := s.RecordSample(db, src, 123.0, 200.0, 40.0); err != nil {
		t.Fatalf("RecordSample 2: %v", err)
	}

	rows, err := db.Query(`SELECT minute, bytes, probe_bytes, sampled_seconds FROM organizer_cd2_traffic WHERE source=? ORDER BY minute`, src)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct {
		min  int64
		b, p float64
		sec  float64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.min, &r.b, &r.p, &r.sec); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 2 || got[0].min != 60 || got[0].b != 300 || got[0].sec != 2 || got[1].min != 120 || got[1].b != 450 || got[1].sec != 3 {
		t.Fatalf("unexpected buckets: %+v", got)
	}
}

func TestSamplerClearsRunningOnDBOpenFailureAndAllowsRestart(t *testing.T) {
	// Point stateDBPath at a directory so SQLite open/exec fails.
	badDir := filepath.Join(t.TempDir(), "not-a-file")
	if err := os.MkdirAll(badDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	s := NewSampler(badDir, func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		return nil, nil
	})
	defer s.Stop()

	cfg := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"}
	if err := s.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig: %v", err)
	}
	// Must IMMEDIATELY report Running=false and non-empty Error (no premature running=true before openDB).
	st := s.Status()
	if st.Running {
		t.Fatalf("expected Running=false immediately after DB open failure, got %+v", st)
	}
	if st.Error == "" {
		t.Fatalf("expected non-empty error immediately after DB open failure")
	}

	// Replace with valid file path and re-apply the exact same cfg -> must start cleanly.
	if err := os.Remove(badDir); err != nil {
		t.Fatalf("remove dir: %v", err)
	}
	if err := s.UpdateConfig(cfg); err != nil {
		t.Fatalf("UpdateConfig retry: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st = s.Status()
		if st.Running && st.Current != nil && st.Error == "" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected sampler to recover after re-applying same cfg, got %+v", s.Status())
}

func TestSamplerSwitchSourceDoesNotBleedPreviousSample(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	fetch := func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		if address == "http://old-cd2:19798" {
			select {
			case <-oldStarted:
			default:
				close(oldStarted)
			}
			<-releaseOld
			return []DownloadInfo{{FilePath: "/光鸭云盘/a.mkv", BytesPerSecond: 1000.0}}, nil
		}
		return []DownloadInfo{}, nil
	}
	s := NewSampler(dbPath, fetch)
	defer s.Stop()

	if err := s.UpdateConfig(Config{Enabled: true, CD2URL: "http://old-cd2:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"}); err != nil {
		t.Fatalf("UpdateConfig old: %v", err)
	}
	<-oldStarted

	switched := make(chan error, 1)
	go func() {
		switched <- s.UpdateConfig(Config{Enabled: true, CD2URL: "http://new-cd2:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"})
	}()
	time.Sleep(50 * time.Millisecond)
	close(releaseOld)
	if err := <-switched; err != nil {
		t.Fatalf("UpdateConfig new: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := s.Status()
		if st.Current != nil {
			if st.Current.TotalBPS != 0 {
				t.Fatalf("new source contaminated with old rate: %+v", st.Current)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("new source never produced a sample: %+v", s.Status())
}

func TestSamplerConcurrentUpdateConfigDoesNotStartSupersededSource(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	aStarted := make(chan struct{})
	releaseA := make(chan struct{})
	fetch := func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		switch address {
		case "http://cd2-a:19798":
			select {
			case <-aStarted:
			default:
				close(aStarted)
			}
			<-releaseA
			return []DownloadInfo{{FilePath: "/光鸭云盘/a.mkv", BytesPerSecond: 1000.0}}, nil
		case "http://cd2-b:19798":
			return []DownloadInfo{{FilePath: "/光鸭云盘/b.mkv", BytesPerSecond: 1000.0}}, nil
		default:
			return []DownloadInfo{}, nil
		}
	}
	s := NewSampler(dbPath, fetch)
	defer s.Stop()

	if err := s.UpdateConfig(Config{Enabled: true, CD2URL: "http://cd2-a:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"}); err != nil {
		t.Fatalf("start A: %v", err)
	}
	<-aStarted

	// Request 1 switches A -> B (blocks waiting for A's fetch to exit).
	bDone := make(chan error, 1)
	go func() {
		bDone <- s.UpdateConfig(Config{Enabled: true, CD2URL: "http://cd2-b:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"})
	}()
	time.Sleep(50 * time.Millisecond)

	// Request 2 supersedes B with C (0 B/s).
	if err := s.UpdateConfig(Config{Enabled: true, CD2URL: "http://cd2-c:19798", CD2Token: "tok", CloudPath: "/光鸭云盘"}); err != nil {
		t.Fatalf("switch C: %v", err)
	}
	expectedSrc := SourceKey("http://cd2-c:19798", "/光鸭云盘")

	// Release A so Request 1 (B) finishes waiting; B must NOT start or overwrite C.
	close(releaseA)
	if err := <-bDone; err != nil {
		t.Fatalf("B switch err: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := s.Status()
		if st.Running && st.Source == expectedSrc && st.Current != nil {
			if st.Current.TotalBPS != 0 {
				t.Fatalf("C source contaminated with non-zero rate: %+v", st.Current)
			}
			// Disable and confirm no lingering running state.
			if err := s.UpdateConfig(Config{Enabled: false}); err != nil {
				t.Fatalf("disable: %v", err)
			}
			if st2 := s.Status(); st2.Running {
				t.Fatalf("expected Running=false after disable, got %+v", st2)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected C source active with 0 B/s, got %+v", s.Status())
}

func TestSamplerWritesAndClearsSQLiteLeaseAndConfigHash(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	s := NewSampler(dbPath, func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		return nil, nil
	})
	defer s.Stop()

	cfgOld := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "tok-old", CloudPath: "/光鸭云盘"}
	if err := s.UpdateConfig(cfgOld); err != nil {
		t.Fatalf("start old: %v", err)
	}
	wantHashOld := ConfigHash("http://cd2:19798", "/光鸭云盘", "tok-old")
	waitSample := func(wantHash string) {
		t.Helper()
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			st := s.Status()
			if st.Running && st.ConfigHash == wantHash && st.Current != nil {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for sample with hash %q, status=%+v", wantHash, s.Status())
	}
	waitSample(wantHashOld)

	db, err := s.openDB()
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	src := SourceKey("http://cd2:19798", "/光鸭云盘")
	var owner, gotHash string
	var expires float64
	if err := db.QueryRow(`SELECT owner, config_hash, expires_at FROM organizer_cd2_traffic_lease WHERE source=?`, src).Scan(&owner, &gotHash, &expires); err != nil {
		t.Fatalf("expected lease row: %v", err)
	}
	if owner != "go" || gotHash != wantHashOld || expires <= float64(time.Now().Unix()) {
		t.Fatalf("unexpected lease: owner=%q hash=%q expires=%v", owner, gotHash, expires)
	}

	// Switch token on same (url, path) -> ConfigHash and SQLite lease must update.
	cfgNew := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "tok-new", CloudPath: "/光鸭云盘"}
	if err := s.UpdateConfig(cfgNew); err != nil {
		t.Fatalf("switch token: %v", err)
	}
	wantHashNew := ConfigHash("http://cd2:19798", "/光鸭云盘", "tok-new")
	waitSample(wantHashNew)
	if err := db.QueryRow(`SELECT config_hash FROM organizer_cd2_traffic_lease WHERE source=?`, src).Scan(&gotHash); err != nil {
		t.Fatalf("expected updated lease row: %v", err)
	}
	if gotHash != wantHashNew {
		t.Fatalf("expected lease hash %q, got %q", wantHashNew, gotHash)
	}

	// Rapid disable + re-enable with same config must NOT let exiting old goroutine delete new goroutine's lease.
	if err := s.UpdateConfig(Config{Enabled: false}); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if err := s.UpdateConfig(cfgNew); err != nil {
		t.Fatalf("re-enable: %v", err)
	}
	waitSample(wantHashNew)
	var activeCnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM organizer_cd2_traffic_lease WHERE source=?`, src).Scan(&activeCnt); err != nil {
		t.Fatalf("count lease after re-enable: %v", err)
	}
	if activeCnt != 1 {
		t.Fatalf("expected 1 active lease after rapid disable+re-enable, got %d", activeCnt)
	}

	// Stop -> lease must be cleared.
	s.Stop()
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM organizer_cd2_traffic_lease WHERE source=?`, src).Scan(&cnt); err != nil {
		t.Fatalf("count lease: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("expected lease cleared on Stop, got count=%d", cnt)
	}
}

func TestSamplerFetchErrorDoesNotWriteLease(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	s := NewSampler(dbPath, func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		return nil, errors.New("CD2 令牌无法查看传输任务")
	})
	defer s.Stop()

	cfg := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "bad-tok", CloudPath: "/光鸭云盘"}
	if err := s.UpdateConfig(cfg); err != nil {
		t.Fatalf("start: %v", err)
	}
	dl := time.Now().Add(2 * time.Second)
	for time.Now().Before(dl) {
		if s.Status().Error != "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if s.Status().Error == "" {
		t.Fatalf("expected fetch error in status")
	}
	db, err := s.openDB()
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	var cnt int
	src := SourceKey("http://cd2:19798", "/光鸭云盘")
	if err := db.QueryRow(`SELECT COUNT(*) FROM organizer_cd2_traffic_lease WHERE source=?`, src).Scan(&cnt); err != nil {
		t.Fatalf("count lease: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("failing fetch must not hold lease, got count=%d", cnt)
	}
}

func TestSamplerRejectsStaleConfigVersion(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	s := NewSampler(dbPath, func(ctx context.Context, address, token string) ([]DownloadInfo, error) {
		return nil, nil
	})
	defer s.Stop()

	cfgNew := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "tok", CloudPath: "/new-dir", ConfigVersion: 2}
	if err := s.UpdateConfig(cfgNew); err != nil {
		t.Fatalf("start new: %v", err)
	}
	wantSrc := SourceKey("http://cd2:19798", "/new-dir")

	// Late stale version 1 pointing to /old-dir must be ignored.
	cfgOld := Config{Enabled: true, CD2URL: "http://cd2:19798", CD2Token: "tok", CloudPath: "/old-dir", ConfigVersion: 1}
	if err := s.UpdateConfig(cfgOld); err != nil {
		t.Fatalf("stale v1: %v", err)
	}
	if st := s.Status(); !st.Running || st.Source != wantSrc || st.ConfigVersion != 2 {
		t.Fatalf("stale config overwrote traffic sampler: %+v", st)
	}
}

func TestRecordSampleContinuesFromSharedSQLiteCursorAcrossHandoff(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.sqlite3")
	s := NewSampler(dbPath, nil)
	db, err := s.openDB()
	if err != nil {
		t.Fatalf("openDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	src := SourceKey("http://cd2:19798", "/光鸭云盘")
	// Simulate Python having written the previous cursor at t=100s with rate=200 B/s.
	if _, err := db.Exec(`INSERT INTO organizer_cd2_traffic_cursor(source, sampled_at, total_bps, probe_bps) VALUES (?,?,?,?)`, src, 100.0, 200.0, 40.0); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	// Brand-new Go sampler (hasPrev=false) receives its first sample at t=105s -> must integrate 100..105s immediately.
	if err := s.RecordSample(db, src, 105.0, 200.0, 40.0); err != nil {
		t.Fatalf("RecordSample: %v", err)
	}
	var bytesSum, secSum float64
	if err := db.QueryRow(`SELECT COALESCE(SUM(bytes),0), COALESCE(SUM(sampled_seconds),0) FROM organizer_cd2_traffic WHERE source=?`, src).Scan(&bytesSum, &secSum); err != nil {
		t.Fatalf("query traffic: %v", err)
	}
	if bytesSum != 1000.0 || secSum != 5.0 {
		t.Fatalf("expected seamless 5s/1000B integration across handoff, got bytes=%v sec=%v", bytesSum, secSum)
	}

	// Manually disabling traffic clears the cursor so a quick re-enable does NOT backfill the paused interval.
	if err := s.UpdateConfig(Config{Enabled: false, CD2URL: "http://cd2:19798", CloudPath: "/光鸭云盘"}); err != nil {
		t.Fatalf("disable: %v", err)
	}
	var cursorCnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM organizer_cd2_traffic_cursor WHERE source=?`, src).Scan(&cursorCnt); err != nil {
		t.Fatalf("count cursor: %v", err)
	}
	if cursorCnt != 0 {
		t.Fatalf("expected cursor cleared on disable, got count=%d", cursorCnt)
	}

	// Simulate lost HTTP disable: settings table in SQLite says enabled=false while Go still calls RecordSample.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatalf("create settings: %v", err)
	}
	if _, err := db.Exec(`INSERT OR REPLACE INTO organizer_cd2_traffic_cursor VALUES (?,?,?,?)`, src, 200.0, 500.0, 0.0); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}
	if _, err := db.Exec(`INSERT OR REPLACE INTO settings VALUES ('organizer_traffic', '{"enabled":false}')`); err != nil {
		t.Fatalf("disable in settings: %v", err)
	}
	if err := s.RecordSample(db, src, 205.0, 500.0, 0.0); err != nil {
		t.Fatalf("RecordSample while disabled: %v", err)
	}
	// Traffic must remain unchanged (still 5s/1000B) and cursor must be deleted.
	if err := db.QueryRow(`SELECT COALESCE(SUM(bytes),0), COALESCE(SUM(sampled_seconds),0) FROM organizer_cd2_traffic WHERE source=?`, src).Scan(&bytesSum, &secSum); err != nil {
		t.Fatalf("query traffic after disabled sample: %v", err)
	}
	if bytesSum != 1000.0 || secSum != 5.0 {
		t.Fatalf("disabled period was counted despite settings.enabled=false: bytes=%v sec=%v", bytesSum, secSum)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM organizer_cd2_traffic_cursor WHERE source=?`, src).Scan(&cursorCnt); err != nil {
		t.Fatalf("count cursor after disabled sample: %v", err)
	}
	if cursorCnt != 0 {
		t.Fatalf("expected cursor cleared when settings.enabled=false, got %d", cursorCnt)
	}
}

package traffic

import (
	"encoding/binary"
	"math"
	"path/filepath"
	"testing"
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

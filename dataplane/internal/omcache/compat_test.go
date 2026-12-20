package omcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func sampleMediaInfoJSON(size int64) []byte {
	return []byte(`[{
		"MediaSourceInfo": {
			"Protocol": "File",
			"Type": "Default",
			"Container": "mkv",
			"Size": ` + jsonInt(size) + `,
			"RunTimeTicks": 27000000000,
			"Bitrate": 14431859,
			"IsRemote": false,
			"MediaStreams": [
				{
					"Index": 0, "Type": "Video", "Codec": "hevc", "Protocol": "File",
					"Width": 3840, "Height": 2160, "BitDepth": 10, "AverageFrameRate": 25,
					"VideoRange": "HDR", "VideoRangeType": "HDR10"
				},
				{
					"Index": 1, "Type": "Audio", "Codec": "eac3", "Profile": "Dolby Digital Plus + Dolby Atmos",
					"Protocol": "File", "Channels": 6, "ChannelLayout": "5.1"
				},
				{
					"Index": 2, "Type": "Subtitle", "Codec": "srt", "Language": "chi", "Protocol": "File"
				}
			]
		},
		"Chapters": []
	}]`)
}

func jsonInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestMediaInfoToFFAndCrossCloudAlias(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, true)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	const fileSize int64 = 4641148906
	guangyaSHA1 := strings.Repeat("a", 40)
	sha115 := strings.Repeat("b", 40)
	mi := sampleMediaInfoJSON(fileSize)
	sum := sha256.Sum256(mi)
	miDigest := hex.EncodeToString(sum[:])
	nfo := []byte("<movie><title>测试影片</title><tmdbid>277870</tmdbid></movie>")
	nfoSum := sha256.Sum256(nfo)
	nfoDigest := hex.EncodeToString(nfoSum[:])

	// Publish a Guangya (hash_type=3) resource with nfo + mediainfo
	rec := Resource{
		Fingerprint: Fingerprint{HashType: 3, SHA1: guangyaSHA1, Size: fileSize},
		Identity:    Identity{Kind: "movie", ID: 277870, Episodes: []int{}},
		Metadata:    map[string]json.RawMessage{"id": []byte("277870"), "title": []byte(`"测试影片"`)},
		Assets:      map[string]string{"nfo": nfoDigest, "mediainfo": miDigest},
	}
	missing, err := store.publish(context.Background(), rec, "system")
	if err != nil || len(missing) != 2 {
		t.Fatalf("expected 2 missing assets, got missing=%v err=%v", missing, err)
	}
	if err := store.putAsset(nfoDigest, bytes.NewReader(nfo), grant{fp: rec.Fingerprint, role: "nfo", identity: rec.Identity}); err != nil {
		t.Fatalf("putAsset nfo: %v", err)
	}
	if err := store.putAsset(miDigest, bytes.NewReader(mi), grant{fp: rec.Fingerprint, role: "mediainfo", identity: rec.Identity}); err != nil {
		t.Fatalf("putAsset mediainfo: %v", err)
	}
	missing, err = store.publish(context.Background(), rec, "system")
	if err != nil || len(missing) != 0 {
		t.Fatalf("second publish failed: missing=%v err=%v", missing, err)
	}

	// Verify MediaInfoToFF conversion
	ff, err := MediaInfoToFF(mi)
	if err != nil {
		t.Fatalf("MediaInfoToFF: %v", err)
	}
	if ff.Width != 3840 || ff.Height != 2160 || ff.VideoCodec != "H.265" || ff.Resolution != "2160p" ||
		ff.ColorDepth != "10-bit" || ff.DynamicRange != "HDR10" || !ff.HasAtmos || ff.AudioChannels != "5.1" || ff.VideoDuration != "45m" {
		t.Fatalf("unexpected FFProbe conversion: %+v", ff)
	}

	// Batch match 115 SHA-1 (hash_type=2) against the Guangya entry via HTTP
	const apiKey = "0123456789abcdef0123456789abcdef"
	h := store.Handler(apiKey, "")
	batchBody, _ := json.Marshal(map[string]any{
		"items": []map[string]any{
			{
				"sha1":     sha115,
				"hash_type": 2,
				"size":     fileSize,
				"probe": map[string]any{
					"width":      3840,
					"height":     2160,
					"videoCodec": "HEVC",
					"bitrate":    14450000, // within 3% tolerance
				},
			},
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/api/om-cache/compat/ff/match", bytes.NewReader(batchBody))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	recW := httptest.NewRecorder()
	h.ServeHTTP(recW, req)
	if recW.Code != http.StatusOK {
		t.Fatalf("match status=%d body=%s", recW.Code, recW.Body.String())
	}
	var matchResp map[string]int
	_ = json.Unmarshal(recW.Body.Bytes(), &matchResp)
	if matchResp["linked"] != 1 {
		t.Fatalf("expected linked=1, got %+v", matchResp)
	}

	// 1. Standard OM lookup now hits using the 115 SHA-1 (hash_type=2)!
	req2 := httptest.NewRequest(http.MethodGet, "/api/om-cache/lookup?hash_type=2&sha1="+sha115+"&size="+jsonInt(fileSize), nil)
	req2.Header.Set("Authorization", "Bearer "+apiKey)
	recW2 := httptest.NewRecorder()
	h.ServeHTTP(recW2, req2)
	if recW2.Code != http.StatusOK || !strings.Contains(recW2.Body.String(), miDigest) {
		t.Fatalf("115 OM lookup failed: status=%d body=%s", recW2.Code, recW2.Body.String())
	}

	// 2. MediaTidy FF compat endpoint returns the converted FFProbe JSON for 115 SHA-1!
	req3 := httptest.NewRequest(http.MethodGet, "/api/om-cache/compat/ff?sha1="+sha115+"&size="+jsonInt(fileSize), nil)
	req3.Header.Set("Authorization", "Bearer "+apiKey)
	recW3 := httptest.NewRecorder()
	h.ServeHTTP(recW3, req3)
	if recW3.Code != http.StatusOK {
		t.Fatalf("compat/ff status=%d body=%s", recW3.Code, recW3.Body.String())
	}
	var ffResp struct {
		Found bool    `json:"found"`
		Probe FFProbe `json:"probe"`
	}
	if err := json.Unmarshal(recW3.Body.Bytes(), &ffResp); err != nil || !ffResp.Found || ffResp.Probe.VideoCodec != "H.265" {
		t.Fatalf("unexpected compat/ff response: %s", recW3.Body.String())
	}
}

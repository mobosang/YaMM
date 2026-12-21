package omcache

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const HashTypeHeadTail = 10 // SHA-256 of head 64 KiB + tail 64 KiB

// FFProbe matches MediaTidy's organize_file_probe_cache.probe_json schema.
type FFProbe struct {
	Width         int    `json:"width"`
	Height        int    `json:"height"`
	Bitrate       int64  `json:"bitrate"`
	HasAtmos      bool   `json:"hasAtmos"`
	Subtitle      string `json:"subtitle"`
	FrameRate     string `json:"frameRate"`
	AudioCodec    string `json:"audioCodec"`
	ColorDepth    string `json:"colorDepth"`
	Resolution    string `json:"resolution"`
	VideoCodec    string `json:"videoCodec"`
	DynamicRange  string `json:"dynamicRange"`
	AudioChannels string `json:"audioChannels"`
	FileExtension string `json:"fileExtension"`
	VideoDuration string `json:"videoDuration"`
}

func normVideoCodec(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "hevc", "h265", "h.265", "x265":
		return "H.265"
	case "h264", "h.264", "avc", "avc1", "x264":
		return "H.264"
	case "av1", "av01":
		return "AV1"
	case "vc1", "vc-1":
		return "VC-1"
	case "vp9":
		return "VP9"
	case "mpeg2video", "mpeg2":
		return "MPEG2"
	default:
		return strings.ToUpper(strings.TrimSpace(raw))
	}
}

func normAudioCodec(raw, profile string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	p := strings.ToLower(strings.TrimSpace(profile))
	hasAtmos := strings.Contains(p, "atmos") || strings.Contains(s, "atmos")
	switch {
	case s == "eac3" || s == "ec-3" || strings.Contains(s, "ddp") || strings.Contains(s, "dolby digital plus"):
		return "EAC3", hasAtmos
	case s == "ac3" || s == "a_ac3":
		return "AC3", hasAtmos
	case s == "truehd":
		return "TrueHD", hasAtmos
	case s == "dts" || strings.HasPrefix(s, "dts"):
		if strings.Contains(p, "ma") {
			return "DTS-HD MA", hasAtmos
		}
		if strings.Contains(p, "x") {
			return "DTS:X", hasAtmos
		}
		return "DTS", hasAtmos
	case s == "aac":
		return "AAC", hasAtmos
	case s == "flac":
		return "FLAC", hasAtmos
	case s == "opus":
		return "Opus", hasAtmos
	case s == "mp3":
		return "MP3", hasAtmos
	default:
		return strings.ToUpper(strings.TrimSpace(raw)), hasAtmos
	}
}

func normResolution(w, h int) string {
	if w >= 3800 || h >= 2000 {
		return "2160p"
	}
	if w >= 1900 || h >= 1000 {
		return "1080p"
	}
	if w >= 1200 || h >= 700 {
		return "720p"
	}
	if h > 0 {
		return fmt.Sprintf("%dp", h)
	}
	return ""
}

func normChannels(ch float64, layout string) string {
	switch int(math.Round(ch)) {
	case 8:
		return "7.1"
	case 6:
		return "5.1"
	case 2:
		return "2.0"
	case 1:
		return "1.0"
	}
	if strings.TrimSpace(layout) != "" {
		return strings.TrimSpace(layout)
	}
	if ch > 0 {
		return strconv.Itoa(int(math.Round(ch)))
	}
	return ""
}

func normDynamicRange(vRange, vRangeType, transfer string) string {
	rt := strings.ToLower(strings.TrimSpace(vRangeType))
	r := strings.ToLower(strings.TrimSpace(vRange))
	t := strings.ToLower(strings.TrimSpace(transfer))
	switch {
	case strings.Contains(rt, "dovi") || strings.Contains(rt, "dolby"):
		return "Dolby Vision"
	case strings.Contains(rt, "hdr10+"):
		return "HDR10+"
	case strings.Contains(rt, "hlg") || strings.Contains(t, "arib-std-b67"):
		return "HLG"
	case strings.Contains(rt, "hdr10") || strings.Contains(r, "hdr") || strings.Contains(t, "smpte2084"):
		return "HDR10"
	default:
		return "SDR"
	}
}

func formatDurationMinutes(ticks int64) string {
	if ticks <= 0 {
		return ""
	}
	mins := int(math.Round(float64(ticks) / 10_000_000.0 / 60.0))
	if mins < 1 {
		mins = 1
	}
	return fmt.Sprintf("%dm", mins)
}

// MediaInfoToFF converts an OM OneMedia mediainfo JSON blob into MediaTidy's FFProbe summary format.
func MediaInfoToFF(data []byte) (FFProbe, error) {
	var records []struct {
		MediaSourceInfo struct {
			Container    string        `json:"Container"`
			Size         int64         `json:"Size"`
			RunTimeTicks int64         `json:"RunTimeTicks"`
			Bitrate      int64         `json:"Bitrate"`
			MediaStreams []mediaStream `json:"MediaStreams"`
		} `json:"MediaSourceInfo"`
	}
	if err := json.Unmarshal(data, &records); err != nil || len(records) != 1 {
		return FFProbe{}, errInvalid
	}
	m := records[0].MediaSourceInfo
	var out FFProbe
	out.Bitrate = m.Bitrate
	out.FileExtension = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(m.Container), "."))
	if idx := strings.Index(out.FileExtension, ","); idx > 0 {
		out.FileExtension = out.FileExtension[:idx]
	}
	out.VideoDuration = formatDurationMinutes(m.RunTimeTicks)

	var videoFound, audioFound bool
	var subs []string
	seenSub := map[string]bool{}
	for _, st := range m.MediaStreams {
		switch st.Type {
		case "Video":
			if videoFound {
				continue
			}
			videoFound = true
			out.Width = int(math.Round(st.Width))
			out.Height = int(math.Round(st.Height))
			out.VideoCodec = normVideoCodec(st.Codec)
			out.Resolution = normResolution(out.Width, out.Height)
			if st.BitDepth > 0 {
				out.ColorDepth = fmt.Sprintf("%d-bit", int(math.Round(st.BitDepth)))
			}
			fps := st.AverageFrameRate
			if fps <= 0 {
				fps = st.RealFrameRate
			}
			if fps > 0 {
				out.FrameRate = fmt.Sprintf("%dfps", int(math.Round(fps)))
			}
			out.DynamicRange = normDynamicRange(st.VideoRange, st.VideoRangeType, st.ColorTransfer)
		case "Audio":
			ac, atmos := normAudioCodec(st.Codec, st.Profile)
			if atmos {
				out.HasAtmos = true
			}
			if !audioFound {
				audioFound = true
				out.AudioCodec = ac
				out.AudioChannels = normChannels(st.Channels, st.ChannelLayout)
			}
		case "Subtitle":
			label := strings.ToUpper(strings.TrimSpace(st.Codec))
			if st.Language != "" {
				label = strings.TrimSpace(label + " " + st.Language)
			}
			if label != "" && !seenSub[label] && len(subs) < 4 {
				seenSub[label] = true
				subs = append(subs, label)
			}
		}
	}
	if !videoFound {
		return FFProbe{}, errInvalid
	}
	out.Subtitle = strings.Join(subs, ", ")
	return out, nil
}

// ffMatchesCandidate verifies that an external FFProbe summary matches an OM candidate's MediaInfo strongly.
func ffMatchesCandidate(ext FFProbe, cand FFProbe) bool {
	if ext.Width <= 0 || ext.Height <= 0 || cand.Width <= 0 || cand.Height <= 0 {
		return false
	}
	if ext.Width != cand.Width || ext.Height != cand.Height {
		return false
	}
	if normVideoCodec(ext.VideoCodec) != normVideoCodec(cand.VideoCodec) {
		return false
	}
	// Bitrate tolerance: allow up to 3% difference between ffprobe and OneMedia container bitrate calculations.
	if ext.Bitrate > 0 && cand.Bitrate > 0 {
		diff := math.Abs(float64(ext.Bitrate - cand.Bitrate))
		base := math.Max(float64(ext.Bitrate), float64(cand.Bitrate))
		if diff/base > 0.03 {
			return false
		}
	}
	return true
}

// LinkFingerprintRequest binds an alternate cloud fingerprint (e.g. 115 SHA-1 or head_tail_hash) to an existing OM entry.
type LinkFingerprintRequest struct {
	Fingerprint   Fingerprint `json:"fingerprint"`
	CanonicalSHA1 string      `json:"canonical_sha1,omitempty"`
	VerifiedBy    string      `json:"verified_by,omitempty"`
	FFProbe       *FFProbe    `json:"ff_probe,omitempty"`
	HeadTailHash  string      `json:"head_tail_hash,omitempty"`
}

func (s *Store) LinkFingerprint(ctx context.Context, req LinkFingerprintRequest) (string, bool, error) {
	if !s.writable || !s.hasAliases {
		return "", false, errInvalid
	}
	fp := Fingerprint{
		HashType: req.Fingerprint.HashType,
		SHA1:     strings.ToLower(strings.TrimSpace(req.Fingerprint.SHA1)),
		Size:     req.Fingerprint.Size,
	}
	if !fp.valid() {
		return "", false, errInvalid
	}
	headTail := strings.ToLower(strings.TrimSpace(req.HeadTailHash))
	if headTail != "" && !digestPattern.MatchString(headTail) {
		return "", false, errInvalid
	}

	canonical := strings.ToLower(strings.TrimSpace(req.CanonicalSHA1))
	verifiedBy := strings.TrimSpace(req.VerifiedBy)
	if canonical != "" {
		if !hashPattern.MatchString(canonical) {
			return "", false, errInvalid
		}
		var exists int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM om_entries WHERE sha1=? AND size=?`, canonical, fp.Size).Scan(&exists); err != nil {
			return "", false, err
		}
		if exists == 0 {
			return "", false, os.ErrNotExist
		}
		if verifiedBy == "" {
			verifiedBy = "direct"
		}
	} else {
		// Resolve canonical candidate strictly by exact size + (head_tail_hash OR verified FFProbe match).
		if headTail != "" {
			var found string
			err := s.db.QueryRowContext(ctx,
				`SELECT canonical_sha1 FROM om_fingerprints WHERE hash_type=? AND digest=? AND size=?`,
				HashTypeHeadTail, headTail, fp.Size).Scan(&found)
			if err == nil && found != "" {
				canonical = found
				verifiedBy = "head_tail"
			}
		}
		if canonical == "" {
			if req.FFProbe == nil {
				return "", false, errInvalid
			}
			rows, err := s.db.QueryContext(ctx, `SELECT sha1, assets FROM om_entries WHERE size=? LIMIT 10`, fp.Size)
			if err != nil {
				return "", false, err
			}
			type candRow struct {
				sha1   string
				assets string
			}
			var cands []candRow
			for rows.Next() {
				var c candRow
				if err := rows.Scan(&c.sha1, &c.assets); err != nil {
					rows.Close()
					return "", false, err
				}
				cands = append(cands, c)
			}
			rows.Close()
			var matched []string
			for _, c := range cands {
				var amap map[string]string
				if json.Unmarshal([]byte(c.assets), &amap) != nil {
					continue
				}
				miDigest := amap["mediainfo"]
				if miDigest == "" {
					continue
				}
				raw, err := s.readAsset(miDigest)
				if err != nil {
					continue
				}
				ff, err := MediaInfoToFF(raw)
				if err != nil {
					continue
				}
				if ffMatchesCandidate(*req.FFProbe, ff) {
					matched = append(matched, c.sha1)
				}
			}
			if len(matched) == 0 {
				return "", false, os.ErrNotExist
			}
			if len(matched) > 1 {
				return "", false, errConflict
			}
			canonical = matched[0]
			verifiedBy = "meta_4d"
		}
	}

	// Check if already bound
	var existing string
	err := s.db.QueryRowContext(ctx,
		`SELECT canonical_sha1 FROM om_fingerprints WHERE hash_type=? AND digest=? AND size=?`,
		fp.HashType, fp.SHA1, fp.Size).Scan(&existing)
	if err == nil {
		if strings.EqualFold(existing, canonical) {
			if headTail != "" {
				now := float64(s.now().UnixNano()) / 1e9
				res, ierr := s.db.ExecContext(ctx,
					`INSERT OR IGNORE INTO om_fingerprints(hash_type,digest,size,canonical_sha1,verified_by,created) VALUES(?,?,?,?,?,?)`,
					HashTypeHeadTail, headTail, fp.Size, canonical, "head_tail", now)
				if ierr != nil {
					return "", false, ierr
				}
				if n, _ := res.RowsAffected(); n > 0 {
					return canonical, true, nil
				}
			}
			return canonical, false, nil
		}
		return "", false, errConflict
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", false, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback()
	now := float64(s.now().UnixNano()) / 1e9
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO om_fingerprints(hash_type,digest,size,canonical_sha1,verified_by,created) VALUES(?,?,?,?,?,?)`,
		fp.HashType, fp.SHA1, fp.Size, canonical, verifiedBy, now); err != nil {
		return "", false, err
	}
	if headTail != "" {
		_, _ = tx.ExecContext(ctx,
			`INSERT OR IGNORE INTO om_fingerprints(hash_type,digest,size,canonical_sha1,verified_by,created) VALUES(?,?,?,?,?,?)`,
			HashTypeHeadTail, headTail, fp.Size, canonical, "head_tail", now)
	}
	if err := tx.Commit(); err != nil {
		return "", false, err
	}
	return canonical, true, nil
}

// FF clients may supply extra parameters and omit the cloud type.
func ffFingerprint(r *http.Request) (Fingerprint, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["sha1"]) != 1 || len(q["size"]) != 1 || len(q["hash_type"]) > 1 {
		return Fingerprint{}, errInvalid
	}
	sha1 := strings.ToLower(strings.TrimSpace(q.Get("sha1")))
	size, err := strconv.ParseInt(strings.TrimSpace(q.Get("size")), 10, 64)
	if err != nil || size <= 0 || !hashPattern.MatchString(sha1) || sha1 == strings.Repeat("0", 40) {
		return Fingerprint{}, errInvalid
	}
	fp := Fingerprint{SHA1: sha1, Size: size}
	if rawType := strings.TrimSpace(q.Get("hash_type")); rawType != "" {
		ht, terr := strconv.Atoi(rawType)
		if terr != nil || (ht != 2 && ht != 3) {
			return Fingerprint{}, errInvalid
		}
		fp.HashType = ht
	}
	return fp, nil
}

func (s *Store) lookupFFCompat(w http.ResponseWriter, r *http.Request) {
	fp, err := ffFingerprint(r)
	if err != nil {
		failure(w, err)
		return
	}
	sha1, size := fp.SHA1, fp.Size
	types := []int{2, 3}
	if fp.HashType != 0 {
		types = []int{fp.HashType}
	}
	var res *Resource
	for _, ht := range types {
		found, lerr := s.Lookup(r.Context(), Fingerprint{HashType: ht, SHA1: sha1, Size: size})
		if lerr != nil {
			failure(w, lerr)
			return
		}
		if found != nil {
			res = found
			break
		}
	}
	// Never infer a cloud for file-only data. A full OneMedia record wins.
	if s.hasMedia && len(types) == 1 && (res == nil || res.Assets["mediainfo"] == "") {
		if data, err := s.readMedia(r, fp); err == nil {
			if ff, err := MediaInfoToFF(data); err == nil {
				reply := map[string]any{"found": true, "source": "shenyi", "sha1": sha1, "size": size, "probe": ff}
				if res != nil {
					reply["identity"] = res.Identity
				}
				send(w, http.StatusOK, reply)
				return
			}
		}
	}
	if res == nil {
		// Fall back to standalone om_ff_cache (e.g. 115-only MediaTidy FF probe records)
		var probeRaw string
		var storedSize int64
		ferr := s.db.QueryRowContext(r.Context(),
			`SELECT size, probe_json FROM om_ff_cache WHERE sha1=?`, sha1).Scan(&storedSize, &probeRaw)
		if ferr == nil && (storedSize == 0 || storedSize == size) {
			var ff FFProbe
			if json.Unmarshal([]byte(probeRaw), &ff) == nil {
				send(w, http.StatusOK, map[string]any{
					"found":  true,
					"source": "ff_cache",
					"sha1":   sha1,
					"size":   size,
					"probe":  ff,
				})
				return
			}
		}
		send(w, http.StatusOK, map[string]any{"found": false})
		return
	}
	miDigest := res.Assets["mediainfo"]
	if miDigest == "" {
		send(w, http.StatusOK, map[string]any{
			"found":    true,
			"source":   "om",
			"sha1":     sha1,
			"size":     size,
			"identity": res.Identity,
			"probe":    nil,
		})
		return
	}
	raw, err := s.readAsset(miDigest)
	if err != nil {
		failure(w, err)
		return
	}
	ff, err := MediaInfoToFF(raw)
	if err != nil {
		failure(w, err)
		return
	}
	send(w, http.StatusOK, map[string]any{
		"found":    true,
		"source":   "om",
		"sha1":     sha1,
		"size":     size,
		"identity": res.Identity,
		"probe":    ff,
	})
}

// linkFingerprintHTTP handles POST /api/om-cache/fingerprints/link
func (s *Store) linkFingerprintHTTP(w http.ResponseWriter, r *http.Request) {
	var req LinkFingerprintRequest
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
	if err != nil || json.Unmarshal(raw, &req) != nil {
		failure(w, errInvalid)
		return
	}
	canonical, created, err := s.LinkFingerprint(r.Context(), req)
	if err != nil {
		failure(w, err)
		return
	}
	send(w, http.StatusOK, map[string]any{
		"ok":             true,
		"canonical_sha1": canonical,
		"created":        created,
	})
}

// matchFFBatchHTTP handles POST /api/om-cache/compat/ff/match (batch link 115 MediaTidy FF cache entries)
func (s *Store) matchFFBatchHTTP(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Items []struct {
			SHA1         string  `json:"sha1"`
			HashType     int     `json:"hash_type,omitempty"`
			Size         int64   `json:"size"`
			Probe        FFProbe `json:"probe"`
			HeadTailHash string  `json:"head_tail_hash,omitempty"`
		} `json:"items"`
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil || json.Unmarshal(raw, &payload) != nil || len(payload.Items) == 0 || len(payload.Items) > 500 {
		failure(w, errInvalid)
		return
	}
	linked, already, storedFF, unmatched, conflicts := 0, 0, 0, 0, 0
	now := float64(s.now().UnixNano()) / 1e9
	for _, item := range payload.Items {
		ht := item.HashType
		if ht == 0 {
			ht = 2 // default 115 standard SHA-1
		}
		probeCopy := item.Probe
		_, created, lerr := s.LinkFingerprint(r.Context(), LinkFingerprintRequest{
			Fingerprint:  Fingerprint{HashType: ht, SHA1: item.SHA1, Size: item.Size},
			FFProbe:      &probeCopy,
			HeadTailHash: item.HeadTailHash,
		})
		switch {
		case lerr == nil && created:
			linked++
		case lerr == nil && !created:
			already++
		case errors.Is(lerr, errConflict):
			conflicts++
		default:
			sha := strings.ToLower(strings.TrimSpace(item.SHA1))
			if hashPattern.MatchString(sha) && item.Size > 0 && item.Probe.Width > 0 && item.Probe.Height > 0 {
				if pBytes, perr := json.Marshal(item.Probe); perr == nil {
					if _, ierr := s.db.ExecContext(r.Context(),
						`INSERT OR IGNORE INTO om_ff_cache(sha1,hash_type,size,probe_json,source_name,source_ext,updated) VALUES(?,?,?,?,?,?,?)`,
						sha, ht, item.Size, string(pBytes), "", item.Probe.FileExtension, now); ierr == nil {
						storedFF++
						continue
					}
				}
			}
			unmatched++
		}
	}
	send(w, http.StatusOK, map[string]any{
		"total":          len(payload.Items),
		"linked":         linked,
		"already_linked": already,
		"stored_ff":      storedFF,
		"unmatched":      unmatched,
		"conflicts":      conflicts,
	})
}

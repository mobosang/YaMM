package omcache

import (
	"database/sql"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode"
)

// Supplemental identities never occupy a primary manifest or grant blob access.
const hintSchema = `CREATE TABLE IF NOT EXISTS om_identity_hints (
 hash_type INTEGER NOT NULL CHECK(hash_type=2),sha1 TEXT NOT NULL,size INTEGER NOT NULL,
 media_digest TEXT NOT NULL, identity TEXT NOT NULL,title TEXT NOT NULL,verified_at INTEGER NOT NULL,
 PRIMARY KEY(hash_type,sha1,size)) WITHOUT ROWID`

type identityHint struct {
	Identity Identity `json:"identity"`
	Title    string   `json:"title"`
	Digest   string   `json:"media_digest"`
}

func (h identityHint) valid() bool {
	return h.Identity.valid() && len(h.Identity.Episodes) <= 1 && digestPattern.MatchString(h.Digest) &&
		h.Title != "" && len(h.Title) <= 1024 && strings.TrimSpace(h.Title) == h.Title &&
		!strings.ContainsAny(h.Title, "/\\<>") && strings.IndexFunc(h.Title, unicode.IsControl) < 0
}

// Only emit a minimal movie/show NFO. A series ID is never an episode ID.
func (h identityHint) nfo() string {
	tag := "movie"
	if h.Identity.Kind == "tv" {
		tag = "tvshow"
	}
	var title strings.Builder
	xml.EscapeText(&title, []byte(h.Title))
	return fmt.Sprintf("<%s><title>%s</title><tmdbid>%d</tmdbid></%s>", tag, title.String(), h.Identity.ID, tag)
}

func hintKey(fp Fingerprint) string { return "identity:" + mediaKey(fp) }

func (s *Store) offerHint(r *http.Request, fp Fingerprint, record *Resource, reply map[string]any) error {
	if !s.hasHints || fp.HashType != 2 || record != nil || r.Method != http.MethodGet || r.Header.Get("X-OM-Identity") != "1" {
		return nil
	}
	var h identityHint
	var key sql.NullString
	var title sql.NullString
	err := s.db.QueryRowContext(r.Context(), `SELECT m.media_digest,h.identity,h.title FROM om_media_cache m
 LEFT JOIN om_identity_hints h USING(hash_type,sha1,size,media_digest)
 WHERE m.hash_type=? AND m.sha1=? AND m.size=? AND m.source='shenyi' AND m.schema_version=1`, fp.HashType, fp.SHA1, fp.Size).Scan(&h.Digest, &key, &title)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !key.Valid {
		c := principal(r.Context())
		if c.Writable {
			s.allow(c.keyID, uploadOp, hintKey(fp), grant{fp: fp})
			reply["identity_hint"] = nil
		}
		return nil
	}
	h.Identity, err = decodeIdentity(key.String)
	h.Title = title.String
	if err != nil || !h.valid() {
		return errInvalid
	}
	reply["identity_hint"] = h
	reply["identity_nfo"] = h.nfo()
	return nil
}

func (s *Store) putHint(w http.ResponseWriter, r *http.Request) {
	fp, err := queryFingerprint(r)
	if err != nil || fp.HashType != 2 {
		failure(w, errInvalid)
		return
	}
	if g, ok := s.permitted(r.Context(), uploadOp, hintKey(fp)); !ok || g.fp != fp {
		w.WriteHeader(412)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 8193))
	var obj fields
	var h identityHint
	if err != nil || len(raw) > 8192 || !singleJSON(raw) || !exactKeys(raw, "identity", "title", "media_digest") ||
		json.Unmarshal(raw, &obj) != nil || !exactKeys(obj["identity"], "media_type", "tmdb_id", "season", "episodes") ||
		json.Unmarshal(raw, &h) != nil || !h.valid() {
		failure(w, errInvalid)
		return
	}
	record, err := s.Lookup(r.Context(), fp)
	if err != nil {
		failure(w, err)
		return
	}
	if record != nil {
		failure(w, errConflict)
		return
	}
	// Compare and insert atomically. A primary or alias published after the grant wins.
	res, err := s.db.ExecContext(r.Context(), `INSERT INTO om_identity_hints
 SELECT hash_type,sha1,size,media_digest,?,?,? FROM om_media_cache m
 WHERE hash_type=? AND sha1=? AND size=? AND media_digest=? AND source='shenyi' AND schema_version=1
 AND NOT EXISTS(SELECT 1 FROM om_entries WHERE sha1=m.sha1)
 AND NOT EXISTS(SELECT 1 FROM om_fingerprints WHERE hash_type=m.hash_type AND digest=m.sha1 AND size=m.size)
 ON CONFLICT(hash_type,sha1,size) DO UPDATE SET title=excluded.title
 WHERE om_identity_hints.media_digest=excluded.media_digest
 AND om_identity_hints.identity=excluded.identity AND om_identity_hints.title=excluded.title`, h.Identity.key(), h.Title, s.now().Unix(), fp.HashType, fp.SHA1, fp.Size, h.Digest)
	if err != nil {
		failure(w, err)
		return
	}
	if n, _ := res.RowsAffected(); n != 1 {
		failure(w, errConflict)
		return
	}
	if rw, ok := w.(*observedResponse); ok {
		rw.event.Bytes = int64(len(raw))
	}
	w.WriteHeader(http.StatusNoContent)
}

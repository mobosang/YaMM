package omcache

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
)

const mediaSchema = `CREATE TABLE IF NOT EXISTS om_media_cache (
    hash_type INTEGER NOT NULL CHECK(hash_type IN (2,3)), sha1 TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size>0), media_digest TEXT NOT NULL,
    source TEXT NOT NULL, schema_version INTEGER NOT NULL,
    verified_at REAL NOT NULL, media BLOB NOT NULL,
    PRIMARY KEY(hash_type,sha1,size)
) WITHOUT ROWID`

// File-level metadata never grants access to an archive or creates a cloud alias.
func mediaKey(fp Fingerprint) string {
	return fmt.Sprintf("media:%d:%s:%d", fp.HashType, fp.SHA1, fp.Size)
}

// A regular lookup charges the normal daily quota. Only opted-in clients see
// this extension, so legacy clients can still recognize an exact empty reply.
func (s *Store) offerMedia(r *http.Request, fp Fingerprint, record *Resource, reply map[string]any) error {
	if !s.hasMedia || r.Method != http.MethodGet || r.Header.Get("X-OM-Media") != "1" || (record != nil && record.Assets["mediainfo"] != "") {
		return nil
	}
	var digest string
	err := s.db.QueryRowContext(r.Context(), "SELECT media_digest FROM om_media_cache WHERE hash_type=? AND sha1=? AND size=? AND schema_version=1", fp.HashType, fp.SHA1, fp.Size).Scan(&digest)
	c := principal(r.Context())
	if errors.Is(err, sql.ErrNoRows) {
		if c.Writable {
			s.allow(c.keyID, uploadOp, mediaKey(fp), grant{fp: fp})
			reply["media_digest"] = nil
		}
		return nil
	}
	if err != nil {
		return err
	}
	if !digestPattern.MatchString(digest) {
		return errInvalid
	}
	s.allow(c.keyID, downloadOp, mediaKey(fp), grant{fp: fp})
	reply["media_digest"] = digest
	return nil
}

func (s *Store) readMedia(r *http.Request, fp Fingerprint) ([]byte, error) {
	var data []byte
	var digest string
	err := s.db.QueryRowContext(r.Context(), "SELECT media_digest,media FROM om_media_cache WHERE hash_type=? AND sha1=? AND size=? AND schema_version=1", fp.HashType, fp.SHA1, fp.Size).Scan(&digest, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	if len(data) > MaxAsset || fmt.Sprintf("%x", sha256.Sum256(data)) != digest || !validMediaInfo(data, fp.Size) {
		return nil, errInvalid
	}
	return data, nil
}

func (s *Store) media(w http.ResponseWriter, r *http.Request) {
	fp, err := queryFingerprint(r)
	if err != nil {
		failure(w, err)
		return
	}
	op := downloadOp
	if r.Method == http.MethodPut {
		op = uploadOp
	}
	if g, ok := s.permitted(r.Context(), op, mediaKey(fp)); !ok || g.fp != fp {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	// A complete manifest (including a resolved cross-cloud alias) always wins,
	// even if it arrived after the initial miss.
	record, err := s.Lookup(r.Context(), fp)
	if err != nil {
		failure(w, err)
		return
	}
	if record != nil && record.Assets["mediainfo"] != "" {
		failure(w, errConflict)
		return
	}
	if op == downloadOp {
		data, err := s.readMedia(r, fp)
		if err != nil {
			failure(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxAsset+1))
	if err != nil || len(data) > MaxAsset || !validMediaInfo(data, fp.Size) {
		failure(w, errInvalid)
		return
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	// Immutable first contribution. A concurrent retry with different bytes
	// must not be acknowledged as if it had replaced the previous record.
	_, err = s.db.ExecContext(r.Context(), `INSERT INTO om_media_cache
 (hash_type,sha1,size,media_digest,source,schema_version,verified_at,media)
 VALUES(?,?,?,?,'shenyi',1,?,?) ON CONFLICT(hash_type,sha1,size) DO NOTHING`,
		fp.HashType, fp.SHA1, fp.Size, digest, s.now().Unix(), data)
	if err != nil {
		failure(w, err)
		return
	}
	var saved string
	err = s.db.QueryRowContext(r.Context(), "SELECT media_digest FROM om_media_cache WHERE hash_type=? AND sha1=? AND size=?", fp.HashType, fp.SHA1, fp.Size).Scan(&saved)
	if err != nil {
		failure(w, err)
		return
	}
	if saved != digest {
		failure(w, errConflict)
		return
	}
	if rw, ok := w.(*observedResponse); ok {
		rw.event.Bytes = int64(len(data))
	}
	w.WriteHeader(http.StatusNoContent)
}

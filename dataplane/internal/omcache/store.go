// Package omcache serves portable, content-addressed OM records. It never opens
// the YaMM state database or accepts a path from an API caller.
package omcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const MaxAsset = 8 << 20
const clientsSchema = `CREATE TABLE IF NOT EXISTS om_clients (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE,
  writable INTEGER NOT NULL DEFAULT 1, created INTEGER NOT NULL
) WITHOUT ROWID;`

const schema = clientsSchema + `
CREATE TABLE IF NOT EXISTS om_entries (
  sha1 TEXT PRIMARY KEY COLLATE NOCASE CHECK(length(sha1)=40 AND lower(sha1) NOT GLOB '*[^0-9a-f]*'),
  hash_type INTEGER NOT NULL, size INTEGER NOT NULL, identity TEXT NOT NULL,
  tmdb_id INTEGER, media_name TEXT NOT NULL, search_name TEXT NOT NULL,
  strm_name TEXT NOT NULL, assets TEXT NOT NULL, created REAL NOT NULL, last_used REAL, hits INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS om_entries_recent ON om_entries(created DESC);
CREATE INDEX IF NOT EXISTS om_entries_tmdb ON om_entries(tmdb_id,created DESC);
CREATE TABLE IF NOT EXISTS om_contributors (
  sha1 TEXT PRIMARY KEY COLLATE NOCASE, client TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS om_client_limits (
  id TEXT PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1, expires INTEGER NOT NULL DEFAULT 0,
  qps INTEGER NOT NULL DEFAULT 5, write_qps INTEGER NOT NULL DEFAULT 2, daily_quota INTEGER NOT NULL DEFAULT 0,
  downloads INTEGER NOT NULL DEFAULT 4, uploads INTEGER NOT NULL DEFAULT 2,
  day INTEGER NOT NULL DEFAULT 0, used INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
INSERT OR IGNORE INTO om_client_limits(id) SELECT id FROM om_clients;
CREATE TABLE IF NOT EXISTS om_settings (
  id INTEGER PRIMARY KEY CHECK(id=1), global_qps INTEGER NOT NULL, log_capacity INTEGER NOT NULL
);
INSERT OR IGNORE INTO om_settings VALUES(1,0,200);
CREATE TABLE IF NOT EXISTS om_archive_metadata (
  kind TEXT NOT NULL, tmdb_id INTEGER NOT NULL, detail TEXT NOT NULL, PRIMARY KEY(kind,tmdb_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS om_fingerprints (
  hash_type INTEGER NOT NULL, digest TEXT NOT NULL COLLATE NOCASE, size INTEGER NOT NULL,
  canonical_sha1 TEXT NOT NULL COLLATE NOCASE, verified_by TEXT NOT NULL DEFAULT 'direct',
  created REAL NOT NULL, PRIMARY KEY(hash_type,digest,size)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS om_fingerprints_canonical ON om_fingerprints(canonical_sha1);
CREATE INDEX IF NOT EXISTS om_entries_size ON om_entries(size);
CREATE TABLE IF NOT EXISTS om_ff_cache (
  sha1 TEXT PRIMARY KEY COLLATE NOCASE, hash_type INTEGER NOT NULL DEFAULT 2, size INTEGER NOT NULL,
  probe_json TEXT NOT NULL, source_name TEXT NOT NULL DEFAULT '', source_ext TEXT NOT NULL DEFAULT '',
  updated REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS om_ff_cache_size ON om_ff_cache(size);`

var (
	hashPattern   = regexp.MustCompile("^[a-f0-9]{40}$")
	digestPattern = regexp.MustCompile("^[a-f0-9]{64}$")
	roles         = map[string]bool{"nfo": true, "mediainfo": true, "tvshow": true, "poster": true, "fanart": true, "logo": true, "still": true}
	errConflict   = errors.New("conflicting identity or fingerprint")
	errInvalid    = errors.New("invalid OM resource")
)

type Fingerprint struct {
	HashType int    `json:"hash_type"`
	SHA1     string `json:"sha1"`
	Size     int64  `json:"size"`
}

func (f Fingerprint) valid() bool {
	return (f.HashType == 2 || f.HashType == 3) && f.Size > 0 && hashPattern.MatchString(f.SHA1) && f.SHA1 != strings.Repeat("0", 40)
}

type Identity struct {
	Kind     string `json:"media_type"`
	ID       int32  `json:"tmdb_id"`
	Season   *int   `json:"season"`
	Episodes []int  `json:"episodes"`
}

func (id Identity) valid() bool {
	if id.ID <= 0 || id.Episodes == nil {
		return false
	}
	if id.Kind == "movie" {
		return id.Season == nil && len(id.Episodes) == 0
	}
	if id.Kind != "tv" || id.Season == nil || *id.Season < 0 || *id.Season > 2147483647 || len(id.Episodes) == 0 || len(id.Episodes) > 1024 {
		return false
	}
	seen := make(map[int]bool)
	for _, ep := range id.Episodes {
		if ep <= 0 || ep > 2147483647 || seen[ep] {
			return false
		}
		seen[ep] = true
	}
	return true
}

func (id Identity) key() string {
	data, _ := json.Marshal([]any{id.Kind, id.ID, id.Season, id.Episodes})
	return string(data)
}

func decodeIdentity(key string) (Identity, error) {
	var id Identity
	parts := []any{&id.Kind, &id.ID, &id.Season, &id.Episodes}
	if err := json.Unmarshal([]byte(key), &parts); err != nil || len(parts) != 4 || !id.valid() {
		return Identity{}, errInvalid
	}
	return id, nil
}

type Resource struct {
	Fingerprint Fingerprint                `json:"fingerprint"`
	Identity    Identity                   `json:"identity"`
	Metadata    map[string]json.RawMessage `json:"archive_metadata"`
	Assets      map[string]string          `json:"assets"`
}

func (r Resource) valid() bool {
	if !r.Fingerprint.valid() || !r.Identity.valid() || r.Metadata == nil || r.Assets == nil {
		return false
	}
	if raw, ok := r.Metadata["id"]; ok {
		var id int32
		if json.Unmarshal(raw, &id) != nil || id != r.Identity.ID {
			return false
		}
	}
	for role, digest := range r.Assets {
		if !roles[role] || !digestPattern.MatchString(digest) {
			return false
		}
	}
	return true
}

type Store struct {
	grants     grantWindow
	db         *sql.DB
	lookupSQL  string
	hasAliases bool
	hasMedia   bool
	hasHints   bool
	blobs      string
	writable   bool
	meter      *trafficMeter
	now        func() time.Time
}

// Open accepts a dedicated writable store or a current YaMM cache in read-only mode.
func Open(dir string, writable bool) (*Store, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	mode := "ro"
	if writable {
		mode = "rwc"
		if err = os.MkdirAll(filepath.Join(root, "assets"), 0700); err != nil {
			return nil, err
		}
	}
	indexPath := filepath.ToSlash(filepath.Join(root, "index.sqlite3"))
	// Keep the Windows drive letter in the URI path, not the authority.
	if !strings.HasPrefix(indexPath, "/") {
		indexPath = "/" + indexPath
	}
	dsn := url.URL{Scheme: "file", Path: indexPath, RawQuery: "mode=" + mode + "&_pragma=busy_timeout(3000)&_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if writable {
		if err = initialize(db); err != nil {
			db.Close()
			return nil, err
		}
	}
	var pk string
	var hasPartial bool
	if err = db.QueryRow(`SELECT group_concat(name) FILTER (WHERE pk>0),
        count(*) FILTER (WHERE name='partial_mediainfo') FROM pragma_table_info('om_entries')`).Scan(&pk, &hasPartial); err != nil || pk != "sha1" {
		db.Close()
		return nil, errors.New("open a current YaMM OM index or initialize an empty writable cache")
	}
	s := &Store{db: db, blobs: filepath.Join(root, "assets"), writable: writable, now: time.Now}
	var aliasTable int
	if err = db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='om_fingerprints'").Scan(&aliasTable); err == nil && aliasTable > 0 {
		s.hasAliases = true
	}
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='om_media_cache')").Scan(&s.hasMedia); err != nil {
		db.Close()
		return nil, err
	}
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='om_identity_hints')").Scan(&s.hasHints); err != nil {
		db.Close()
		return nil, err
	}
	// Dedicated servers and older read-only indexes lack the local probe marker.
	partial := "NULL"
	if hasPartial {
		partial = "e.partial_mediainfo"
	}
	s.lookupSQL = fmt.Sprintf(`SELECT e.identity,e.assets,COALESCE(m.detail,'{}'),%s FROM om_entries e
        LEFT JOIN om_archive_metadata m ON m.tmdb_id=e.tmdb_id AND m.kind=json_extract(e.identity,'$[0]')
        WHERE e.sha1=? AND e.hash_type=? AND e.size=?`, partial)
	if writable {
		var limits serverSettings
		if err := db.QueryRow("SELECT global_qps, log_capacity FROM om_settings WHERE id=1").Scan(&limits.GlobalQPS, &limits.LogCapacity); err != nil {
			db.Close()
			return nil, err
		}
		s.meter = newTrafficMeter(limits)
	}
	return s, nil
}

// Keep each existing read key, permissions and usage. The separate write
// hashes are deliberately retired, including for users who had both keys.
func initialize(db *sql.DB) error {
	if _, err := db.Exec(hintSchema); err != nil {
		return err
	}
	if _, err := db.Exec(mediaSchema); err != nil {
		return err
	}
	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var legacy bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM pragma_table_info('om_clients') WHERE name='write_hash')").Scan(&legacy); err != nil {
		return err
	}
	if legacy {
		if _, err = tx.Exec("ALTER TABLE om_clients RENAME TO om_old_clients;" + clientsSchema +
			`INSERT INTO om_clients(id,name,token_hash,writable,created)
            SELECT id,name,read_hash,write_hash IS NOT NULL,created FROM om_old_clients;
            DROP TABLE om_old_clients;`); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(schema); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Lookup(ctx context.Context, f Fingerprint) (*Resource, error) {
	if !f.valid() {
		return nil, errInvalid
	}
	var key, assets, detail string
	var partial sql.NullString
	err := s.db.QueryRowContext(ctx, s.lookupSQL, f.SHA1, f.HashType, f.Size).Scan(&key, &assets, &detail, &partial)
	if errors.Is(err, sql.ErrNoRows) && s.hasAliases {
		var canonical string
		aerr := s.db.QueryRowContext(ctx,
			`SELECT canonical_sha1 FROM om_fingerprints WHERE hash_type=? AND digest=? AND size=?`,
			f.HashType, f.SHA1, f.Size).Scan(&canonical)
		if aerr == nil && canonical != "" {
			err = s.db.QueryRowContext(ctx,
				strings.Replace(s.lookupSQL, "WHERE e.sha1=? AND e.hash_type=? AND e.size=?", "WHERE e.sha1=? AND e.size=?", 1),
				canonical, f.Size).Scan(&key, &assets, &detail, &partial)
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	id, err := decodeIdentity(key)
	if err != nil {
		return nil, err
	}
	r := Resource{Fingerprint: f, Identity: id}
	if json.Unmarshal([]byte(assets), &r.Assets) != nil || json.Unmarshal([]byte(detail), &r.Metadata) != nil || !r.valid() {
		return nil, errInvalid
	}
	if partial.Valid && r.Assets["mediainfo"] == partial.String {
		delete(r.Assets, "mediainfo")
	}
	return &r, nil
}

func (s *Store) blobPath(digest string, create bool) (string, error) {
	if !digestPattern.MatchString(digest) {
		return "", errInvalid
	}
	dir := filepath.Join(s.blobs, digest[:2])
	if create {
		// Check the parent before creating even a bucket in it.
		parent, err := filepath.EvalSymlinks(s.blobs)
		if err != nil || parent != s.blobs {
			return "", errInvalid
		}
		if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	canonical, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	if canonical != dir {
		return "", errInvalid
	}
	return filepath.Join(dir, digest), nil
}

func (s *Store) readAsset(digest string) ([]byte, error) {
	path, err := s.blobPath(digest, false)
	if err != nil {
		return nil, err
	}
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Size() < 1 || stat.Size() > MaxAsset {
		return nil, errInvalid
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data := make([]byte, stat.Size())
	_, err = io.ReadFull(f, data)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(stat, info) || info.Size() != stat.Size() || fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		return nil, errInvalid
	}
	return data, nil
}

func (s *Store) putAsset(digest string, body io.Reader, allowed grant) error {
	if !s.writable || !digestPattern.MatchString(digest) {
		return errInvalid
	}
	data, err := io.ReadAll(io.LimitReader(body, MaxAsset+1))
	if err != nil || len(data) == 0 || len(data) > MaxAsset || fmt.Sprintf("%x", sha256.Sum256(data)) != digest ||
		!validAsset(allowed.role, data, allowed.fp, allowed.identity) {
		return errInvalid
	}
	path, err := s.blobPath(digest, true)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".om-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

// publish does not expose a partial manifest. A delayed archive-only update
// cannot erase STRM assets, nor can another client silently relabel a file.
func (s *Store) publish(ctx context.Context, r Resource, client string) ([]string, error) {
	if !s.writable || client == "" || !r.validUpload() {
		return nil, errInvalid
	}
	var missing []string
	checked := map[string]bool{}
	for role, digest := range r.Assets {
		// Recheck even an existing blob: a valid poster is not a valid NFO.
		data, err := s.readAsset(digest)
		if err != nil && !checked[digest] {
			missing = append(missing, digest)
		} else if err == nil && !validAsset(role, data, r.Fingerprint, r.Identity) {
			return nil, errInvalid
		}
		checked[digest] = true
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	fp, id := r.Fingerprint, r.Identity
	var current, oldAssets, owner string
	var oldType int
	var oldSize int64
	err = tx.QueryRowContext(ctx, `SELECT hash_type,size,identity,assets,COALESCE(c.client,'')
	    FROM om_entries LEFT JOIN om_contributors c USING(sha1) WHERE sha1=?`, fp.SHA1).Scan(&oldType, &oldSize, &current, &oldAssets, &owner)
	if err == nil {
		prev, e := decodeIdentity(current)
		if e != nil || owner != client || oldType != fp.HashType || oldSize != fp.Size || prev.key() != id.key() {
			return nil, errConflict
		}
		var prior map[string]string
		if json.Unmarshal([]byte(oldAssets), &prior) != nil {
			return nil, errInvalid
		}
		for role, digest := range r.Assets {
			if prior[role] != "" && prior[role] != digest {
				return nil, errConflict
			}
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	// Never solicit uploads for a conflicting identity.
	if len(missing) > 0 {
		sort.Strings(missing)
		return missing, nil
	}
	var detail string
	err = tx.QueryRowContext(ctx, "SELECT detail FROM om_archive_metadata WHERE kind=? AND tmdb_id=?", id.Kind, id.ID).Scan(&detail)
	if err == nil {
		var old map[string]json.RawMessage
		if json.Unmarshal([]byte(detail), &old) != nil {
			return nil, errInvalid
		}
		for k, v := range old {
			// Metadata is shared by all files of this title. Another contributor
			// may fill a missing field but cannot overwrite a known value.
			if _, found := r.Metadata[k]; !found || !bytes.Equal(v, []byte("null")) {
				r.Metadata[k] = v
			}
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var title string
	field := "title"
	if id.Kind == "tv" {
		field = "name"
	}
	_ = json.Unmarshal(r.Metadata[field], &title)
	if title == "" {
		title = fmt.Sprintf("%s-%d", id.Kind, id.ID)
	}
	assets, _ := json.Marshal(r.Assets)
	metadata, _ := json.Marshal(r.Metadata)
	if len(metadata) > 2<<20 || !r.validUpload() {
		return nil, errInvalid
	}
	if current == "" {
		if _, err = tx.ExecContext(ctx, "INSERT INTO om_contributors(sha1,client) VALUES(?,?)", fp.SHA1, client); err != nil {
			return nil, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO om_entries
        (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created)
        VALUES (?,?,?,?,?,?,?,'',?,?)
        ON CONFLICT(sha1) DO UPDATE SET assets=json_patch(om_entries.assets,excluded.assets),
        media_name=excluded.media_name,search_name=excluded.search_name`,
		fp.SHA1, fp.HashType, fp.Size, id.key(), id.ID, title, strings.ToLower(title), string(assets), float64(time.Now().UnixMilli())/1000)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO om_archive_metadata (kind,tmdb_id,detail) VALUES (?,?,?)
        ON CONFLICT(kind,tmdb_id) DO UPDATE SET detail=excluded.detail`, id.Kind, id.ID, string(metadata))
	if err != nil {
		return nil, err
	}
	return nil, tx.Commit()
}

// Package omcache serves portable, content-addressed OM records. It never opens
// the YaMM state database or accepts a path from an API caller.
package omcache

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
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
const schema = `
CREATE TABLE IF NOT EXISTS om_entries (
  sha1 TEXT PRIMARY KEY COLLATE NOCASE CHECK(length(sha1)=40 AND lower(sha1) NOT GLOB '*[^0-9a-f]*'),
  hash_type INTEGER NOT NULL, size INTEGER NOT NULL, identity TEXT NOT NULL,
  tmdb_id INTEGER, media_name TEXT NOT NULL, search_name TEXT NOT NULL,
  strm_name TEXT NOT NULL, assets TEXT NOT NULL, created REAL NOT NULL, last_used REAL, hits INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS om_entries_recent ON om_entries(created DESC);
CREATE INDEX IF NOT EXISTS om_entries_tmdb ON om_entries(tmdb_id,created DESC);
CREATE TABLE IF NOT EXISTS om_clients (
  id TEXT PRIMARY KEY, name TEXT NOT NULL, read_hash TEXT NOT NULL UNIQUE,
  write_hash TEXT UNIQUE, created INTEGER NOT NULL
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
) WITHOUT ROWID;`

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
	if id.Kind != "tv" || id.Season == nil || *id.Season < 0 || len(id.Episodes) == 0 {
		return false
	}
	for _, ep := range id.Episodes {
		if ep <= 0 {
			return false
		}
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
	db       *sql.DB
	blobs    string
	writable bool
	meter    *trafficMeter
	now      func() time.Time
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
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(filepath.Join(root, "index.sqlite3")), RawQuery: "mode=" + mode + "&_pragma=busy_timeout(3000)&_txlock=immediate"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if writable {
		if _, err = db.Exec("PRAGMA journal_mode=WAL;" + schema); err != nil {
			db.Close()
			return nil, err
		}
	}
	var pk string
	if err = db.QueryRow("SELECT group_concat(name) FROM pragma_table_info('om_entries') WHERE pk>0").Scan(&pk); err != nil || pk != "sha1" {
		db.Close()
		return nil, errors.New("open a current YaMM OM index or initialize an empty writable cache")
	}
	s := &Store{db: db, blobs: filepath.Join(root, "assets"), writable: writable, now: time.Now}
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

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Lookup(ctx context.Context, f Fingerprint) (*Resource, error) {
	if !f.valid() {
		return nil, errInvalid
	}
	var key, assets, detail string
	err := s.db.QueryRowContext(ctx, `SELECT e.identity,e.assets,COALESCE(m.detail,'{}') FROM om_entries e
        LEFT JOIN om_archive_metadata m ON m.tmdb_id=e.tmdb_id AND m.kind=json_extract(e.identity,'$[0]')
        WHERE e.sha1=? AND e.hash_type=? AND e.size=?`, f.SHA1, f.HashType, f.Size).Scan(&key, &assets, &detail)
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

func (s *Store) putAsset(digest string, body io.Reader) error {
	if !s.writable {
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
	sum := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, sum), io.LimitReader(body, MaxAsset+1))
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if n == 0 || n > MaxAsset || hex.EncodeToString(sum.Sum(nil)) != digest {
		return errInvalid
	}
	return os.Rename(f.Name(), path)
}

// publish does not expose a partial manifest. A delayed archive-only update
// cannot erase STRM assets, nor can another client silently relabel a file.
func (s *Store) publish(ctx context.Context, r Resource) ([]string, error) {
	if !s.writable || !r.valid() {
		return nil, errInvalid
	}
	checked := map[string]bool{}
	var missing []string
	for _, digest := range r.Assets {
		if checked[digest] {
			continue
		}
		checked[digest] = true
		if _, err := s.readAsset(digest); err != nil {
			missing = append(missing, digest)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	fp, id := r.Fingerprint, r.Identity
	var current string
	var oldType int
	var oldSize int64
	err = tx.QueryRowContext(ctx, "SELECT hash_type,size,identity FROM om_entries WHERE sha1=?", fp.SHA1).Scan(&oldType, &oldSize, &current)
	if err == nil {
		prev, e := decodeIdentity(current)
		if e != nil || oldType != fp.HashType || oldSize != fp.Size || prev.key() != id.key() {
			return nil, errConflict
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
			if raw, found := r.Metadata[k]; !found || string(raw) == "null" {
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

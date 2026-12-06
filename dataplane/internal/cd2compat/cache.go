package cd2compat

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const (
	LinkCacheSeconds   = 300.0
	EventRetentionDays = 30.0
	MaxLinkEvents      = 10000
)

// LinkCache shares the exact SQLite WAL schema with Python's app/cd2_link_cache.py.
type LinkCache struct {
	db *sql.DB
}

// OpenLinkCache opens or initializes the shared links.sqlite3 database.
func OpenLinkCache(path string) (*LinkCache, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(2000)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	schema := `
		CREATE TABLE IF NOT EXISTS cache_generation (id INTEGER PRIMARY KEY CHECK(id=1), value INTEGER NOT NULL);
		INSERT OR IGNORE INTO cache_generation VALUES (1, 0);
		CREATE TABLE IF NOT EXISTS links (
			id INTEGER PRIMARY KEY,
			request_key TEXT NOT NULL UNIQUE,
			path TEXT NOT NULL,
			response BLOB NOT NULL,
			created REAL NOT NULL,
			expires_at REAL NOT NULL,
			hits INTEGER NOT NULL DEFAULT 0,
			last_used REAL NOT NULL
		);
		CREATE INDEX IF NOT EXISTS links_expiry ON links(expires_at);
		CREATE TABLE IF NOT EXISTS link_events (
			id INTEGER PRIMARY KEY,
			path TEXT NOT NULL,
			created REAL NOT NULL,
			cached INTEGER NOT NULL DEFAULT 0,
			user_agent TEXT NOT NULL DEFAULT ''
		);
		CREATE INDEX IF NOT EXISTS link_events_path ON link_events(path, created DESC);
		CREATE INDEX IF NOT EXISTS link_events_created ON link_events(created DESC);
	`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &LinkCache{db: db}, nil
}

// Close closes the underlying SQLite connection.
func (c *LinkCache) Close() error {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.Close()
}

// Lookup checks for a valid cached response or returns the current cache generation on miss.
func (c *LinkCache) Lookup(key string, now float64) ([]byte, int64, bool, error) {
	tx, err := c.db.Begin()
	if err != nil {
		return nil, 0, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var resp []byte
	err = tx.QueryRow(
		`UPDATE links SET hits=hits+1,last_used=? WHERE request_key=? AND expires_at>? RETURNING response`,
		now, key, now,
	).Scan(&resp)
	if err == nil {
		if err := tx.Commit(); err != nil {
			return nil, 0, false, err
		}
		return resp, 0, true, nil
	}
	if err != sql.ErrNoRows {
		return nil, 0, false, err
	}

	var gen int64
	if err := tx.QueryRow(`SELECT value FROM cache_generation WHERE id=1`).Scan(&gen); err != nil {
		return nil, 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, false, err
	}
	return nil, gen, false, nil
}

// Save stores a direct link response if the cache generation has not been cleared since Lookup.
func (c *LinkCache) Save(key, path string, response []byte, generation int64, now float64) error {
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM links WHERE expires_at<=?`, now); err != nil {
		return err
	}
	_, err = tx.Exec(`
		INSERT INTO links(request_key,path,response,created,expires_at,last_used)
		SELECT ?,?,?,?,?,? FROM cache_generation WHERE id=1 AND value=?
		ON CONFLICT(request_key) DO UPDATE SET path=excluded.path,response=excluded.response,
			created=excluded.created,expires_at=excluded.expires_at,last_used=excluded.last_used,hits=0
	`, key, path, response, now, now+LinkCacheSeconds, now, generation)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func cleanUA(ua string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(ua) {
		if r >= 32 && r != 127 {
			b.WriteRune(r)
			if b.Len() >= 160 {
				break
			}
		}
	}
	return b.String()
}

// RecordEvent records a direct-link fetch event for traffic auditing.
func (c *LinkCache) RecordEvent(path string, now float64, cached bool, userAgent string) error {
	if path == "" {
		return nil
	}
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	cachedInt := 0
	if cached {
		cachedInt = 1
	}
	if _, err := tx.Exec(
		`INSERT INTO link_events(path, created, cached, user_agent) VALUES (?, ?, ?, ?)`,
		path, now, cachedInt, cleanUA(userAgent),
	); err != nil {
		return err
	}
	cutoff := now - EventRetentionDays*86400
	if _, err := tx.Exec(`DELETE FROM link_events WHERE created < ?`, cutoff); err != nil {
		return err
	}
	if _, err := tx.Exec(`
		DELETE FROM link_events WHERE id <= (
			SELECT id FROM link_events ORDER BY id DESC LIMIT 1 OFFSET ?
		)`, MaxLinkEvents); err != nil {
		return err
	}
	return tx.Commit()
}

// Clear increments generation and purges all cached direct links.
func (c *LinkCache) Clear() (int64, error) {
	tx, err := c.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`UPDATE cache_generation SET value=value+1 WHERE id=1`); err != nil {
		return 0, err
	}
	res, err := tx.Exec(`DELETE FROM links`)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

func nowSeconds() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

package omcache

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode"
)

type clientSettings struct {
	Name       string `json:"name"`
	Writable   bool   `json:"writable"`
	Enabled    bool   `json:"enabled"`
	Expires    int64  `json:"expires"`
	QPS        int    `json:"qps"`
	WriteQPS   int    `json:"write_qps"`
	DailyQuota int    `json:"daily_quota"`
	Downloads  int    `json:"downloads"`
	Uploads    int    `json:"uploads"`
}

type clientInfo struct {
	ID       string `json:"id"`
	Created  int64  `json:"created"`
	Used     int    `json:"used"`
	usageDay int64
	keyID    string // Request grants do not survive an API key reset.
	clientSettings
}

func (c clientSettings) valid() bool {
	return c.Name != "" && len([]rune(c.Name)) <= 60 && strings.IndexFunc(c.Name, unicode.IsControl) < 0 &&
		c.QPS >= 1 && c.QPS <= 10000 && c.WriteQPS >= 1 && c.WriteQPS <= 10000 &&
		c.DailyQuota >= 0 && c.DailyQuota <= 1_000_000_000 &&
		c.Expires >= 0 && c.Expires <= 253402300799 &&
		c.Downloads >= 1 && c.Downloads <= 8 && c.Uploads >= 1 && c.Uploads <= 8
}

func decodeForm(w http.ResponseWriter, r *http.Request, form any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if decoder.Decode(form) != nil || decoder.Decode(new(any)) != io.EOF {
		failure(w, errInvalid)
		return false
	}
	return true
}

func secret() (string, error) {
	var buf [32]byte
	_, err := rand.Read(buf[:])
	return hex.EncodeToString(buf[:]), err
}

func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// The join upgrades existing keys in place. No key hash is exposed to the UI.
const clientSelect = `SELECT c.id,c.created,c.name,c.writable,
    p.enabled,p.expires,p.qps,p.write_qps,p.daily_quota,p.downloads,p.uploads,
    CASE WHEN p.day=? THEN p.used ELSE 0 END,p.day`
const clientJoin = ` FROM om_clients c JOIN om_client_limits p ON c.id=p.id `

type scanner interface{ Scan(...any) error }

func readClient(row scanner, extra ...any) (clientInfo, error) {
	var c clientInfo
	dest := []any{&c.ID, &c.Created, &c.Name, &c.Writable, &c.Enabled, &c.Expires, &c.QPS, &c.WriteQPS,
		&c.DailyQuota, &c.Downloads, &c.Uploads, &c.Used, &c.usageDay}
	err := row.Scan(append(dest, extra...)...)
	return c, err
}

func (s *Store) clientAccess(ctx context.Context, auth string) (clientInfo, error) {
	token, ok := strings.CutPrefix(auth, "Bearer ")
	if !ok || len(token) != 64 {
		return clientInfo{}, nil
	}
	now := s.now()
	c, err := readClient(s.db.QueryRowContext(ctx, clientSelect+clientJoin+"WHERE c.token_hash=?", dayStart(now), keyHash(token)))
	if errors.Is(err, sql.ErrNoRows) {
		return clientInfo{}, nil
	}
	if err != nil {
		return clientInfo{}, err
	}
	if !c.Enabled || (c.Expires > 0 && c.Expires <= now.Unix()) {
		return clientInfo{}, nil
	}
	return c, nil
}

func (s *Store) listClients(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.QueryContext(r.Context(), clientSelect+clientJoin+"ORDER BY c.created DESC,c.id", dayStart(s.now()))
	if err != nil {
		failure(w, err)
		return
	}
	defer rows.Close()
	clients := []clientInfo{}
	for rows.Next() {
		item, err := readClient(rows)
		if err != nil {
			failure(w, err)
			return
		}
		clients = append(clients, item)
	}
	if err := rows.Err(); err != nil {
		failure(w, err)
		return
	}
	send(w, 200, map[string]any{"clients": clients})
}

// Creation, edits and key rotation share a transaction. Updating permissions never
// resets usage or changes the single API key.
func (s *Store) saveClient(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	create := id == ""
	reset := !create && r.Method == http.MethodPost
	var c clientInfo
	var tokenHash string
	var err error
	var form map[string]json.RawMessage
	if !reset {
		if !decodeForm(w, r, &form) {
			return
		}
		if len(form) == 0 {
			failure(w, errInvalid)
			return
		}
		for _, v := range form {
			if string(v) == "null" {
				failure(w, errInvalid)
				return
			}
		}
	}
	ctx := r.Context()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		failure(w, err)
		return
	}
	defer tx.Rollback()
	now := s.now()
	if create {
		key, e := secret()
		if e != nil {
			failure(w, e)
			return
		}
		c = clientInfo{ID: key[:32], Created: now.Unix(), clientSettings: clientSettings{
			Enabled: true, Writable: true, QPS: 5, WriteQPS: 2, Downloads: 4, Uploads: 2}}
	} else {
		c, err = readClient(tx.QueryRowContext(ctx, clientSelect+",c.token_hash"+clientJoin+"WHERE c.id=?",
			dayStart(now), id), &tokenHash)
		if errors.Is(err, sql.ErrNoRows) {
			w.WriteHeader(404)
			return
		}
		if err != nil {
			failure(w, err)
			return
		}
	}
	if !reset {
		body, _ := json.Marshal(form)
		decoder := json.NewDecoder(strings.NewReader(string(body)))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&c.clientSettings) != nil {
			failure(w, errInvalid)
			return
		}
		c.Name = strings.TrimSpace(c.Name)
		if !c.valid() {
			failure(w, errInvalid)
			return
		}
	}
	var token string
	if create || reset {
		if token, err = secret(); err != nil {
			failure(w, err)
			return
		}
		tokenHash = keyHash(token)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO om_clients(id,name,token_hash,writable,created) VALUES(?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET name=excluded.name,token_hash=excluded.token_hash,writable=excluded.writable`,
		c.ID, c.Name, tokenHash, c.Writable, c.Created)
	if err == nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO om_client_limits(id,enabled,expires,qps,write_qps,daily_quota,downloads,uploads)
            VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled,expires=excluded.expires,
            qps=excluded.qps,write_qps=excluded.write_qps,daily_quota=excluded.daily_quota,
            downloads=excluded.downloads,uploads=excluded.uploads`, c.ID, c.Enabled, c.Expires, c.QPS, c.WriteQPS,
			c.DailyQuota, c.Downloads, c.Uploads)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		failure(w, err)
		return
	}
	code := 200
	if create {
		code = 201
	}
	send(w, code, map[string]any{"client": c, "token": token})
}

func (s *Store) revokeClient(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		failure(w, err)
		return
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "DELETE FROM om_clients WHERE id=?", id)
	if err != nil {
		failure(w, err)
		return
	}
	if n, _ := result.RowsAffected(); n == 0 {
		w.WriteHeader(404)
		return
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM om_client_limits WHERE id=?", id)
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		failure(w, err)
		return
	}
	w.WriteHeader(204)
}

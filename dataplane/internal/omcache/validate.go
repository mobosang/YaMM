package omcache

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// encoding/json normally accepts duplicate and case-insensitive keys. Do not
// let different clients interpret a persisted identity or asset differently.
func singleJSON(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var consume func(int) bool
	consume = func(depth int) bool {
		if depth > 16 {
			return false
		}
		token, err := d.Token()
		if err != nil {
			return false
		}
		if token != json.Delim('{') && token != json.Delim('[') {
			return true
		}
		var keys map[string]bool
		if token == json.Delim('{') {
			keys = make(map[string]bool)
		}
		for d.More() {
			if keys != nil {
				key, err := d.Token()
				str, ok := key.(string)
				if err != nil || !ok || len(str) > 80 {
					return false
				}
				k := strings.ToLower(str)
				if keys[k] {
					return false
				}
				keys[k] = true
			}
			if !consume(depth + 1) {
				return false
			}
		}
		_, err = d.Token()
		return err == nil
	}
	if !consume(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

type fields = map[string]json.RawMessage

func exactKeys(raw []byte, keys ...string) bool {
	var obj fields
	if json.Unmarshal(raw, &obj) != nil || len(obj) != len(keys) {
		return false
	}
	for _, key := range keys {
		if _, ok := obj[key]; !ok {
			return false
		}
	}
	return true
}

func decodeManifest(raw []byte, r *Resource) bool {
	var obj fields
	if !singleJSON(raw) || json.Unmarshal(raw, &obj) != nil || len(obj) != 4 ||
		obj["archive_metadata"] == nil || obj["assets"] == nil ||
		!exactKeys(obj["fingerprint"], "sha1", "hash_type", "size") ||
		!exactKeys(obj["identity"], "media_type", "tmdb_id", "season", "episodes") {
		return false
	}
	return json.Unmarshal(raw, r) == nil && r.validUpload()
}

func textValue(raw json.RawMessage) (string, bool) {
	var v string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &v) != nil || len(v) > 4096 || strings.IndexFunc(v, unicode.IsControl) >= 0 {
		return "", false
	}
	return v, true
}

func positiveID(raw json.RawMessage) bool {
	var n int32
	return json.Unmarshal(raw, &n) == nil && n > 0
}

func validRow(row fields, required string) bool {
	if row == nil || required == "id" && !positiveID(row["id"]) {
		return false
	}
	if required == "iso_3166_1" {
		if code, ok := textValue(row[required]); !ok || len(code) != 2 {
			return false
		}
	}
	for k, v := range row {
		if string(v) == "null" {
			continue
		}
		switch k {
		case "id":
			if !positiveID(v) {
				return false
			}
		case "cast_id", "order", "gender":
			var n int32
			if json.Unmarshal(v, &n) != nil || n < 0 {
				return false
			}
		case "popularity":
			var n float64
			if json.Unmarshal(v, &n) != nil {
				return false
			}
		case "adult":
			var b bool
			if json.Unmarshal(v, &b) != nil {
				return false
			}
		case "name", "original_name", "iso_3166_1", "origin_country", "profile_path", "logo_path", "poster_path", "backdrop_path",
			"credit_id", "known_for_department", "character", "department", "job":
			if _, ok := textValue(v); !ok {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func validRows(raw json.RawMessage, required string) bool {
	var rows []fields
	if json.Unmarshal(raw, &rows) != nil || rows == nil {
		return false
	}
	for _, row := range rows {
		if !validRow(row, required) {
			return false
		}
	}
	return true
}

func validParts(key string, raw json.RawMessage) bool {
	if key == "keywords" && len(raw) > 0 && raw[0] == '[' {
		return validRows(raw, "id")
	}
	var groups fields
	if json.Unmarshal(raw, &groups) != nil || groups == nil {
		return false
	}
	for k, part := range groups {
		if key == "keywords" && k != "keywords" && k != "results" || key == "credits" && k != "cast" && k != "crew" {
			return false
		}
		if !validRows(part, "id") {
			return false
		}
	}
	return true
}

// Keep older, incomplete local databases readable. Require the portable TMDB
// projection and a matching ID + title for new contributions.
func (r Resource) validUpload() bool {
	if !r.valid() || !positiveID(r.Metadata["id"]) {
		return false
	}
	title := "title"
	if r.Identity.Kind == "tv" {
		title = "name"
	}
	if v, ok := textValue(r.Metadata[title]); !ok || strings.TrimSpace(v) == "" {
		return false
	}
	if len(r.Assets) > 0 && r.Assets["nfo"] == "" {
		return false
	}
	if r.Identity.Kind == "movie" && (r.Assets["tvshow"] != "" || r.Assets["still"] != "") {
		return false
	}
	for k, raw := range r.Metadata {
		empty := string(raw) == "null"
		switch k {
		case "id": // Checked against identity by valid().
		case "name", "title", "original_name", "original_title", "status", "original_language":
			if _, ok := textValue(raw); !empty && !ok {
				return false
			}
		case "first_air_date", "release_date":
			if empty {
				continue
			}
			v, ok := textValue(raw)
			if !ok {
				return false
			}
			if _, err := time.Parse("2006-01-02", v); v != "" && err != nil {
				return false
			}
		case "vote_average":
			var score float64
			if !empty && (json.Unmarshal(raw, &score) != nil || score < 0 || score > 10) {
				return false
			}
		case "origin_country":
			var codes []string
			if !empty && json.Unmarshal(raw, &codes) != nil {
				return false
			}
			for _, code := range codes {
				if len(code) != 2 {
					return false
				}
			}
		case "production_countries":
			if !empty && !validRows(raw, "iso_3166_1") {
				return false
			}
		case "production_companies", "networks", "genres":
			if !empty && !validRows(raw, "id") {
				return false
			}
		case "belongs_to_collection":
			var row fields
			if !empty && (json.Unmarshal(raw, &row) != nil || !validRow(row, "id")) {
				return false
			}
		case "credits", "keywords":
			if !empty && !validParts(k, raw) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

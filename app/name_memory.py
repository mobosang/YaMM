"""Persistent title aliases. No file metadata or OM cache dependency."""
from collections import Counter
import json
import re
import secrets
import sqlite3
import time
import unicodedata


def memory_key(text):
    # Symbols can carry pronunciation (🐷, 🦌). Keep them out of the general TMDB normalizer.
    return ''.join(c for c in unicodedata.normalize('NFKC', text).casefold()
                   if c.isalnum() or unicodedata.category(c) == 'So')


def usable_alias(key):
    plain = ''.join(c for c in key if c.isalnum())
    if not 2 <= len(key) <= 300 or plain.isdigit():
        return False
    if re.fullmatch(r'(?:s|e|ep|season|episode)\d+|(?:[248]k|\d{3,4}p|hdr|uhd|bluray|webdl|hevc|h26[45])+', plain):
        return False
    if re.search(r'(?:待刮削|待整理|合集|系列|collection|boxset)$|\d+季电影番外', plain):
        return False
    return not re.fullmatch(
        r'(?:[a-z]+|\d{4}年?)?(?:华语|欧美|美国|日本|韩国|港台|大陆|国产|日韩|最新|热门|海外|亚洲|中国|外国|高清|经典|其他|中国大陆)?'
        r'(?:电影|影片|剧集|电视剧|动漫|动画|综艺|新番|电影片|剧场版|movies?|tvshows?|tvdrama|tvseries|inbox|downloads?|tv)', plain)


def sequel(key):
    suffix = re.search(r'([0-9]+|iii|ii|iv|vi{0,3}|ix|[一二三四五六七八九十])$', key)
    return suffix[1] if suffix else ''


class NameMemory:
    def init_name_memory(self):
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS name_proofs (
                memory_id INTEGER, evidence TEXT, source TEXT, created REAL,
                PRIMARY KEY(memory_id,evidence));
            CREATE TABLE IF NOT EXISTS name_rejections (
                alias_key TEXT, media_type TEXT, tmdb_id INTEGER, raw_alias TEXT, title TEXT, created REAL,
                PRIMARY KEY(alias_key,media_type,tmdb_id));
            CREATE TABLE IF NOT EXISTS name_chars (
                ch TEXT, memory_id INTEGER, PRIMARY KEY(ch,memory_id)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS name_chars_memory ON name_chars(memory_id);
        ''')
        if 'verified_count' in {r[1] for r in self.db.execute('PRAGMA table_info(organizer_name_memory)')}:
            return
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            self.db.execute('DROP VIEW IF EXISTS organizer_name_memory_training')
            self.db.execute('ALTER TABLE organizer_name_memory ADD COLUMN verified_count INTEGER NOT NULL DEFAULT 0')
            rows = self.rows('SELECT * FROM organizer_name_memory')
            counts = Counter((memory_key(r['raw_alias']), r['media_type']) for r in rows)
            # Normalization can collapse formerly distinct aliases. Keep both for manual review.
            self.db.execute("UPDATE organizer_name_memory SET alias_key=':legacy:' || id")
            for row in rows:
                key = memory_key(row['raw_alias'])
                conflict = counts[key, row['media_type']] > 1
                self.db.execute("""UPDATE organizer_name_memory SET alias_key=?,version=?,verified_count=?
                                   WHERE id=?""", (f":legacy:{row['id']}" if conflict else key,
                                   row['version'] or secrets.token_hex(16), -1 if conflict else 0, row['id']))
                if not conflict:
                    self.index_alias(row['id'], key)
            self.db.execute('''CREATE VIEW IF NOT EXISTS organizer_name_memory_training AS
            SELECT id AS memory_id, version, raw_alias, alias_key, media_type, tmdb_id,
                   title, original_title, year, confirmed_at
            FROM organizer_name_memory WHERE source_kind='manual' AND confirmed_at IS NOT NULL
              AND EXISTS (SELECT 1 FROM name_chars c WHERE c.memory_id=organizer_name_memory.id)''')
            # Replay explicit corrections, never infer trust from historical hit counts.
            for change in self.rows("SELECT * FROM organizer_name_memory_revisions WHERE action='corrected' ORDER BY id"):
                if change['before_value']:
                    self.reject_mapping(json.loads(change['before_value']), change['created'])
            self.db.execute('''DELETE FROM name_rejections WHERE EXISTS (
                SELECT 1 FROM organizer_name_memory m WHERE m.source_kind='manual'
                AND m.alias_key=name_rejections.alias_key AND m.media_type=name_rejections.media_type
                AND m.tmdb_id=name_rejections.tmdb_id)''')

    def index_alias(self, mid, key):
        self.db.execute('DELETE FROM name_chars WHERE memory_id=?', (mid,))
        if usable_alias(key):
            self.db.executemany('INSERT INTO name_chars VALUES (?,?)', [(c, mid) for c in set(key)])

    def reject_mapping(self, row, now):
        self.db.execute('INSERT OR REPLACE INTO name_rejections VALUES (?,?,?,?,?,?)',
                        (memory_key(row['raw_alias']), row['media_type'], row['tmdb_id'],
                         row['raw_alias'], row['title'], now))

    def rejected(self, key, kind, fid):
        return bool(key and self.rows('SELECT 1 FROM name_rejections WHERE alias_key=? AND media_type=? AND tmdb_id=?',
                                      (key, kind, fid)))

    def learn_alias(self, sample, evidence=None):
        raw = sample['raw_alias']
        key = memory_key(raw)
        kind, fid = sample['media_type'], sample['tmdb_id']
        if not usable_alias(key) or self.rejected(key, kind, fid):
            return
        now = time.time()
        with self.db:
            rows = self.rows('SELECT * FROM organizer_name_memory WHERE alias_key=? AND media_type=?', (key, kind))
            if rows:
                row = rows[0]
                if row['source_kind'] == 'manual':
                    return
                if row['tmdb_id'] != fid:
                    # Competing works must never promote each other or overwrite a confirmed mapping.
                    if row['verified_count'] != -1:
                        self.db.execute('UPDATE organizer_name_memory SET verified_count=-1,version=? WHERE id=?',
                                        (secrets.token_hex(16), row['id']))
                        self.record_name_memory_revision(row['id'], 'conflict', row, sample, now)
                    return
                mid = row['id']
            else:
                mid = self.db.execute('''INSERT INTO organizer_name_memory
                    (alias_key,raw_alias,media_type,tmdb_id,title,en_title,original_title,year,source_kind,created,updated,version)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''', (key, raw, kind, fid, sample['title'], sample.get('en_title') or '',
                    sample.get('original_title') or '', sample.get('year'), sample['source_kind'], now, now,
                    secrets.token_hex(16))).lastrowid
                self.index_alias(mid, key)
                self.record_name_memory_revision(mid, 'learned', None, self.name_memory(mid), now)
            if evidence and self.db.execute('INSERT OR IGNORE INTO name_proofs VALUES (?,?,?,?)',
                                            (mid, evidence, sample['source_kind'], now)).rowcount:
                self.db.execute('''UPDATE organizer_name_memory SET verified_count=verified_count+1,updated=?
                                   WHERE id=? AND verified_count>=0''', (now, mid))

    def remember_name(self, alias_key, raw_alias, media_type, tmdb_id, title, en_title='', year=None, source_kind='ai',
                      *, original_title=''):
        if not alias_key or len(alias_key) < 2 or media_type not in ('movie', 'tv') or not tmdb_id or not title:
            return
        self.learn_alias(dict(raw_alias=raw_alias, media_type=media_type, tmdb_id=tmdb_id, title=title,
                              en_title=en_title, original_title=original_title, year=year, source_kind=source_kind))

    def save_name_memory(self, alias_key, raw_alias, work, *, memory_id=None, expected_version=None):
        now = time.time()
        version = secrets.token_hex(16)
        alias_key = memory_key(raw_alias)
        fields = (alias_key, raw_alias, work['media_type'], work['tmdb_id'], work['title'],
                  work['original_title'], work['year'])
        try:
            with self.db:
                before = None
                if memory_id is None:
                    memory_id = self.db.execute('''INSERT INTO organizer_name_memory
                        (alias_key, raw_alias, media_type, tmdb_id, title, original_title, year,
                         source_kind, created, updated, confirmed_at, version)
                        VALUES (?,?,?,?,?,?,?,'manual',?,?,?,?)''', (*fields, now, now, now, version)).lastrowid
                    action = 'added'
                else:
                    before = self.name_memory(memory_id)
                    if before['version'] != expected_version:
                        raise ValueError('这条记忆已更新，请刷新列表后重新编辑')
                    same_work = (before['media_type'], before['tmdb_id']) == (work['media_type'], work['tmdb_id'])
                    same_mapping = same_work and before['alias_key'] == alias_key
                    changed = self.db.execute('''UPDATE organizer_name_memory SET
                        alias_key=?, raw_alias=?, media_type=?, tmdb_id=?, title=?, original_title=?, year=?,
                        en_title=?, hits=?, source_kind='manual', updated=?, confirmed_at=?, version=?
                        WHERE id=? AND version=?''', (*fields, before['en_title'] if same_work else '',
                                                     before['hits'] if same_mapping else 0, now, now, version,
                                                     memory_id, expected_version)).rowcount
                    if not changed:
                        raise ValueError('这条记忆已更新，请刷新列表后重新编辑')
                    action = 'confirmed' if same_mapping else 'corrected'
                if before and (not same_mapping or before['verified_count'] < 0):
                    if not same_work or memory_key(before['raw_alias']) != alias_key:
                        self.reject_mapping(before, now)
                    self.db.execute('DELETE FROM name_proofs WHERE memory_id=?', (memory_id,))
                    self.db.execute('UPDATE organizer_name_memory SET verified_count=0 WHERE id=?', (memory_id,))
                self.db.execute('DELETE FROM name_rejections WHERE alias_key=? AND media_type=? AND tmdb_id=?',
                                (alias_key, work['media_type'], work['tmdb_id']))
                self.index_alias(memory_id, alias_key)
                after = self.name_memory(memory_id)
                self.record_name_memory_revision(memory_id, action, before, after, now)
        except sqlite3.IntegrityError:
            raise ValueError('该原始片名已有同类型记忆，请编辑已有条目') from None
        return after

    def name_memory(self, memory_id):
        entries = self.rows('SELECT * FROM organizer_name_memory WHERE id=?', (memory_id,))
        if not entries:
            raise ValueError('记忆条目不存在')
        return entries[0]

    def record_name_memory_revision(self, memory_id, action, before, after, now):
        self.db.execute('''INSERT INTO organizer_name_memory_revisions
            (memory_id,action,before_value,after_value,created) VALUES (?,?,?,?,?)''',
                        (memory_id, action, json.dumps(before, ensure_ascii=False) if before else None,
                         json.dumps(after, ensure_ascii=False) if after else None, now))

    def touch_name_memory(self, memory_id, version):
        with self.db:
            self.db.execute('UPDATE organizer_name_memory SET hits=hits+1, updated=? WHERE id=? AND version=?',
                            (time.time(), memory_id, version))

    @staticmethod
    def _bigram_similarity(a, b):
        if not a or not b:
            return 0.0
        if a == b:
            return 1.0
        if min(len(a), len(b)) >= 4 and (a in b or b in a):
            ratio = min(len(a), len(b)) / max(len(a), len(b))
            if ratio >= 0.72:
                return max(ratio, 0.82)
        if len(a) < 2 or len(b) < 2:
            return 0.0
        ga = {a[i:i + 2] for i in range(len(a) - 1)}
        gb = {b[i:i + 2] for i in range(len(b) - 1)}
        return (2.0 * len(ga & gb)) / (len(ga) + len(gb))

    def recall_name_memory(self, alias_keys, kind_hint=None, *, year_hint=None, manual_only=False):
        keys = [k for k in dict.fromkeys(alias_keys) if k and usable_alias(k)]
        if not keys:
            return None
        placeholders = ','.join('?' for _ in keys)
        filters, params = [], []
        if kind_hint in ('movie', 'tv'):
            filters.append('media_type=?')
            params.append(kind_hint)
        filters.append("source_kind='manual'" if manual_only else "(source_kind='manual' OR verified_count>=2)")
        if year_hint:
            filters.append("(media_type!='movie' OR year IS NULL OR year=?)")
            params.append(year_hint)
        query = 'SELECT * FROM organizer_name_memory'
        exact = self.rows(query + ' WHERE ' + ' AND '.join([f'alias_key IN ({placeholders})', *filters]),
                          (*keys, *params))
        if exact:
            targets = {(r['media_type'], r['tmdb_id']) for r in exact}
            if len(targets) == 1:
                return {**exact[0], 'match_mode': 'exact'}
            return None
        return None

    @staticmethod
    def _rag_similarity(a, b):
        base = NameMemory._bigram_similarity(a, b)
        if not a or not b or min(len(a), len(b)) < 2:
            return base
        sa, sb = set(a), set(b)
        char_dice = (2.0 * len(sa & sb)) / (len(sa) + len(sb))
        return max(base, char_dice * 0.85)

    def title_context(self, key, kind=None, year=None):
        """Only examine indexed overlaps. Similarity is evidence for a prompt, never an identity."""
        if not usable_alias(key):
            return {}
        chars = sorted(set(key))
        marks = ','.join('?' for _ in chars)
        candidates = self.rows(f"""SELECT m.* FROM name_chars c JOIN organizer_name_memory m ON m.id=c.memory_id
            WHERE c.ch IN ({marks}) AND m.verified_count>=0 AND (?='' OR m.media_type=?)
              AND (m.media_type!='movie' OR ? IS NULL OR m.year IS NULL OR m.year=?)
            GROUP BY m.id ORDER BY m.alias_key=? DESC, COUNT(*) DESC, m.source_kind='manual' DESC,
            m.verified_count DESC, m.id DESC LIMIT 128""", (*chars, kind or '', kind, year, year, key))
        scored = []
        for row in candidates:
            score = self._rag_similarity(key, row['alias_key'])
            if score >= 0.35:
                scored.append((score, row))
        scored.sort(key=lambda pair: (pair[0], pair[1]['source_kind']=='manual', pair[1]['verified_count']), reverse=True)
        negatives = self.rows('SELECT * FROM name_rejections WHERE alias_key=? ORDER BY created DESC', (key,))
        denied = {(r['media_type'], r['tmdb_id']) for r in negatives}
        hints, examples, works = [], [], set()
        for score, row in scored:
            if len(hints) >= 3 and len(examples) >= 3:
                break
            work = row['media_type'], row['tmdb_id']
            if work in works or work in denied:
                continue
            trusted = row['source_kind'] == 'manual' or row['verified_count'] >= 2
            if sequel(key) != sequel(row['alias_key']):
                continue
            if trusted and row['alias_key'] != key and len(examples) < 3:
                examples.append({'original': row['raw_alias'], 'restored': row['title']})
            if len(hints) >= 3:
                continue
            works.add(work)
            hint = {k: row[k] for k in ('raw_alias', 'title', 'original_title', 'en_title', 'year',
                                        'media_type', 'source_kind', 'verified_count')}
            hint.update(similarity=round(score, 3), level='L4' if key != row['alias_key'] else
                        'L1' if row['source_kind']=='manual' else 'L2' if trusted else 'L3')
            hints.append(hint)
        rejected = [{k: row[k] for k in ('raw_alias', 'title', 'media_type')} for row in negatives[:5]]
        return {k: v for k,v in (('memory_hints', hints), ('restoration_examples', examples),
                                  ('rejected_candidates', rejected)) if v}

    def list_name_memory(self, page=1, query=''):
        page = max(1, int(page))
        q = (query or '').strip().lower()
        where, params = '', []
        if q:
            where = ''' WHERE instr(lower(raw_alias), ?)>0 OR instr(lower(title), ?)>0
                OR instr(lower(original_title), ?)>0 OR CAST(tmdb_id AS TEXT)=?'''
            params = [q, q, q, q]
        total = self.rows('SELECT COUNT(*) AS n FROM organizer_name_memory' + where, params)[0]['n']
        page = min(page, max(1, (total + 19) // 20))
        items = self.rows(
            'SELECT * FROM organizer_name_memory' + where + ' ORDER BY hits DESC, updated DESC, id DESC LIMIT 20 OFFSET ?',
            (*params, (page - 1) * 20),
        )
        rejected = {}
        if items:
            marks = ','.join('?' for _ in items)
            for row in self.rows(f'SELECT alias_key,title FROM name_rejections WHERE alias_key IN ({marks}) ORDER BY created DESC',
                                 [item['alias_key'] for item in items]):
                rejected.setdefault(row['alias_key'], []).append(row['title'])
        for item in items:
            item['level'] = ('待核对' if item['verified_count'] < 0 or not usable_alias(item['alias_key']) else
                             'L1' if item['source_kind']=='manual' else
                             'L2' if item['verified_count'] >= 2 else 'L3')
            item['rejected_titles'] = rejected.get(item['alias_key'], [])[:5]
        return {'items': items, 'page': page, 'total': total}

    def delete_name_memory(self, memory_id, expected_version):
        with self.db:
            before = self.name_memory(memory_id)
            if before['version'] != expected_version:
                raise ValueError('这条记忆已更新，请刷新后重新确认')
            self.reject_mapping(before, time.time())
            self.db.execute('DELETE FROM name_chars WHERE memory_id=?', (memory_id,))
            self.db.execute('DELETE FROM name_proofs WHERE memory_id=?', (memory_id,))
            self.db.execute('DELETE FROM organizer_name_memory WHERE id=?', (memory_id,))
            self.record_name_memory_revision(memory_id, 'deleted', before, None, time.time())

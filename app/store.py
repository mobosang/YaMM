import json
import secrets
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


BYTES_PER_GB = 1_000_000_000
DEFAULT_DAILY_TRANSFER_LIMIT_GB = 1_000
DEFAULT_GUANGYA_MOUNT = '/光鸭云盘'
TRANSFER_DAY_TIMEZONE = timezone(timedelta(hours=8))


class Store:
    def __init__(self, directory):
        Path(directory).mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(Path(directory) / 'state.sqlite3')
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=5000;
        CREATE TABLE IF NOT EXISTS duplicate_shares (
          id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
          message_id INTEGER, created REAL NOT NULL, title TEXT NOT NULL,
          UNIQUE(job_id,source_id,message_id));
        CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS daily_transfer_usage (
          day TEXT PRIMARY KEY, used_bytes INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS organizer_files (
          id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, source TEXT NOT NULL,
          profile_id INTEGER NOT NULL DEFAULT 1,
          file_id TEXT NOT NULL, size INTEGER NOT NULL, modified TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'waiting', destination TEXT NOT NULL DEFAULT '',
          plan TEXT NOT NULL DEFAULT '', cursor INTEGER NOT NULL DEFAULT 0, message TEXT NOT NULL DEFAULT '',
          review_action TEXT NOT NULL DEFAULT '',
          created REAL NOT NULL, updated REAL NOT NULL, UNIQUE(scope,source,file_id,size,modified));
        CREATE INDEX IF NOT EXISTS organizer_in_progress ON organizer_files(scope,state,id);
        CREATE INDEX IF NOT EXISTS organizer_history ON organizer_files(updated DESC,id DESC);
        CREATE TABLE IF NOT EXISTS organizer_profiles (
          id INTEGER PRIMARY KEY, name TEXT NOT NULL, settings TEXT NOT NULL, next_scan REAL);
        CREATE TABLE IF NOT EXISTS organizer_runs (
          id INTEGER PRIMARY KEY, profile_id INTEGER NOT NULL, trigger TEXT NOT NULL, state TEXT NOT NULL,
          created REAL NOT NULL, started REAL, finished REAL, message TEXT NOT NULL DEFAULT '', cd2_metadata_bytes INTEGER);
        CREATE INDEX IF NOT EXISTS organizer_run_history ON organizer_runs(profile_id,id DESC);
        CREATE UNIQUE INDEX IF NOT EXISTS organizer_run_active ON organizer_runs(profile_id)
          WHERE state IN ('queued','running','stopping');
        CREATE TABLE IF NOT EXISTS organizer_scan_checkpoints (
          profile_id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL, payload TEXT NOT NULL,
          scanned INTEGER NOT NULL, processed INTEGER NOT NULL, paused INTEGER NOT NULL, updated REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS organizer_events (
          id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL, created REAL NOT NULL,
          level TEXT NOT NULL, message TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS organizer_event_history ON organizer_events(run_id,id DESC);
        CREATE TABLE IF NOT EXISTS organizer_lookup_calls (
          id INTEGER PRIMARY KEY, profile_id INTEGER NOT NULL, run_id INTEGER, preview INTEGER NOT NULL,
          provider TEXT NOT NULL, operation TEXT NOT NULL, filename TEXT NOT NULL, started REAL NOT NULL,
          state TEXT NOT NULL DEFAULT 'running', http_status INTEGER, elapsed_ms INTEGER,
          request_payload TEXT NOT NULL DEFAULT '', response_detail TEXT NOT NULL DEFAULT '',
          credential_mask TEXT NOT NULL DEFAULT '', strm_plan_id INTEGER);
        CREATE INDEX IF NOT EXISTS organizer_call_provider ON organizer_lookup_calls(provider,id DESC);
        CREATE INDEX IF NOT EXISTS organizer_call_profile ON organizer_lookup_calls(profile_id,id DESC);
        CREATE INDEX IF NOT EXISTS organizer_call_run ON organizer_lookup_calls(run_id,id DESC);
        CREATE TABLE IF NOT EXISTS organizer_name_memory (
          id INTEGER PRIMARY KEY, alias_key TEXT NOT NULL, raw_alias TEXT NOT NULL,
          media_type TEXT NOT NULL, tmdb_id INTEGER NOT NULL, title TEXT NOT NULL,
          en_title TEXT NOT NULL DEFAULT '', year INTEGER, source_kind TEXT NOT NULL DEFAULT 'ai',
          hits INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL, updated REAL NOT NULL,
          original_title TEXT NOT NULL DEFAULT '', confirmed_at REAL, version TEXT NOT NULL DEFAULT '',
          UNIQUE(alias_key, media_type));
        CREATE INDEX IF NOT EXISTS organizer_memory_tmdb ON organizer_name_memory(media_type, tmdb_id);
        CREATE TABLE IF NOT EXISTS organizer_name_memory_revisions (
          id INTEGER PRIMARY KEY, memory_id INTEGER NOT NULL, action TEXT NOT NULL,
          before_value TEXT, after_value TEXT, created REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS strm_plans (
          id INTEGER PRIMARY KEY, settings TEXT NOT NULL, source_identity TEXT NOT NULL DEFAULT '');
        CREATE TABLE IF NOT EXISTS strm_runs (
          id INTEGER PRIMARY KEY, plan_id INTEGER NOT NULL, trigger TEXT NOT NULL, state TEXT NOT NULL,
          started REAL NOT NULL, finished REAL, message TEXT NOT NULL DEFAULT '',
          generated INTEGER NOT NULL DEFAULT 0, unchanged INTEGER NOT NULL DEFAULT 0,
          removed INTEGER NOT NULL DEFAULT 0, issues INTEGER NOT NULL DEFAULT 0,
          probe_bytes INTEGER NOT NULL DEFAULT 0, probe_unknown INTEGER NOT NULL DEFAULT 0,
          om_hits INTEGER NOT NULL DEFAULT 0,
          directory_bytes INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS strm_run_history ON strm_runs(plan_id,id DESC);
        CREATE TABLE IF NOT EXISTS strm_events (
          id INTEGER PRIMARY KEY AUTOINCREMENT, plan_id INTEGER NOT NULL, run_id INTEGER NOT NULL,
          created REAL NOT NULL, state TEXT NOT NULL, source TEXT NOT NULL, output TEXT NOT NULL,
          message TEXT NOT NULL DEFAULT '');
        CREATE INDEX IF NOT EXISTS strm_event_history ON strm_events(plan_id,id DESC);
        CREATE TABLE IF NOT EXISTS strm_onemedia_reads (
          id INTEGER PRIMARY KEY, run_id INTEGER NOT NULL, cd2_address TEXT NOT NULL, source TEXT NOT NULL,
          started REAL NOT NULL, finished REAL, bytes INTEGER, media_kind TEXT NOT NULL DEFAULT '');
        CREATE INDEX IF NOT EXISTS strm_onemedia_period ON strm_onemedia_reads(cd2_address,finished);
        CREATE INDEX IF NOT EXISTS strm_onemedia_run ON strm_onemedia_reads(run_id);
        CREATE TABLE IF NOT EXISTS strm_items (
          plan_id INTEGER NOT NULL, source TEXT NOT NULL, fingerprint TEXT NOT NULL DEFAULT '',
          artifacts TEXT NOT NULL DEFAULT '{}', state TEXT NOT NULL DEFAULT 'waiting',
          probe_key TEXT NOT NULL DEFAULT '', probe_status TEXT NOT NULL DEFAULT '',
          probe_result TEXT NOT NULL DEFAULT '', probe_bytes INTEGER,
          om_hash TEXT NOT NULL DEFAULT '', om_status TEXT NOT NULL DEFAULT '',
          notice_type TEXT NOT NULL DEFAULT '', notice_due REAL, notice_status TEXT NOT NULL DEFAULT '',
          notice_path TEXT NOT NULL DEFAULT '', subtitle_state TEXT NOT NULL DEFAULT '{}',
          message TEXT NOT NULL DEFAULT '', updated REAL NOT NULL, PRIMARY KEY(plan_id,source));
        CREATE INDEX IF NOT EXISTS strm_item_history ON strm_items(plan_id,updated DESC);
        CREATE INDEX IF NOT EXISTS strm_notice_queue ON strm_items(notice_due) WHERE notice_due IS NOT NULL;
        CREATE TABLE IF NOT EXISTS organizer_cd2_traffic (
          source TEXT NOT NULL, minute INTEGER NOT NULL, bytes REAL NOT NULL, probe_bytes REAL NOT NULL,
          sampled_seconds REAL NOT NULL, PRIMARY KEY(source,minute));
        CREATE TABLE IF NOT EXISTS organizer_retirement_runs (
          id INTEGER PRIMARY KEY, profile_id INTEGER NOT NULL, retired_root TEXT NOT NULL, cloud_owner TEXT NOT NULL,
          created REAL NOT NULL, state TEXT NOT NULL, message TEXT NOT NULL, keep_days INTEGER NOT NULL, scheduled_time TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS organizer_retirement_history ON organizer_retirement_runs(profile_id,id DESC);
        CREATE TABLE IF NOT EXISTS organizer_retirement_schedule (profile_id INTEGER PRIMARY KEY, next_at REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS directory_clears (
          id TEXT PRIMARY KEY,parent_id TEXT NOT NULL,parent_name TEXT NOT NULL,
          items TEXT NOT NULL,state TEXT NOT NULL,created REAL NOT NULL,error TEXT NOT NULL DEFAULT '',
          retirement_run_id INTEGER,organizer_run_id INTEGER);
        CREATE TABLE IF NOT EXISTS directory_clear_parts (
          clear_id TEXT NOT NULL,part INTEGER NOT NULL,ids TEXT NOT NULL,state TEXT NOT NULL,
          task TEXT NOT NULL DEFAULT '',next_at REAL NOT NULL DEFAULT 0,PRIMARY KEY(clear_id,part));
        CREATE TABLE IF NOT EXISTS directory_clear_claims (file_id TEXT PRIMARY KEY,clear_id TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS sources (
          id INTEGER PRIMARY KEY, title TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 0,
          target_id TEXT, target_name TEXT, enabled_at REAL NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS jobs (
          id INTEGER PRIMARY KEY AUTOINCREMENT, share_id TEXT UNIQUE NOT NULL,
          url TEXT NOT NULL, code TEXT NOT NULL DEFAULT '', source_id INTEGER,
          message_id INTEGER, target_id TEXT NOT NULL, target_name TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'queued', attempts INTEGER NOT NULL DEFAULT 0,
          next_at REAL NOT NULL DEFAULT 0, remote_task TEXT, error TEXT NOT NULL DEFAULT '',
          created REAL NOT NULL, updated REAL NOT NULL);
        ''')
        if 'profile_id' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_files)')}:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN profile_id INTEGER NOT NULL DEFAULT 1')
        if 'review_action' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_files)')}:
            self.db.execute("ALTER TABLE organizer_files ADD COLUMN review_action TEXT NOT NULL DEFAULT ''")
        memory_columns = {row[1] for row in self.db.execute('PRAGMA table_info(organizer_name_memory)')}
        for column, definition in {'original_title': "TEXT NOT NULL DEFAULT ''", 'confirmed_at': 'REAL',
                                   'version': "TEXT NOT NULL DEFAULT ''"}.items():
            if column not in memory_columns:
                self.db.execute(f'ALTER TABLE organizer_name_memory ADD COLUMN {column} {definition}')
        self.db.execute('''CREATE VIEW IF NOT EXISTS organizer_name_memory_training AS
            SELECT id AS memory_id, version, raw_alias, alias_key, media_type, tmdb_id,
                   title, original_title, year, confirmed_at
            FROM organizer_name_memory WHERE source_kind='manual' AND confirmed_at IS NOT NULL''')
        if 'cd2_metadata_bytes' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_runs)')}:
            self.db.execute('ALTER TABLE organizer_runs ADD COLUMN cd2_metadata_bytes INTEGER')
        strm_run_columns = {row[1] for row in self.db.execute('PRAGMA table_info(strm_runs)')}
        for name in ('om_hits', 'probe_unknown'):
            if name not in strm_run_columns:
                self.db.execute(f'ALTER TABLE strm_runs ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0')
        self.db.execute('CREATE INDEX IF NOT EXISTS strm_run_probe_period ON strm_runs(finished) WHERE probe_bytes>0 OR probe_unknown>0')
        strm_columns = {row[1] for row in self.db.execute('PRAGMA table_info(strm_items)')}
        for name in ('om_hash', 'om_status', 'notice_path', 'subtitle_state'):
            if name not in strm_columns:
                default = "'{}'" if name == 'subtitle_state' else "''"
                self.db.execute(f"ALTER TABLE strm_items ADD COLUMN {name} TEXT NOT NULL DEFAULT {default}")
        if 'media_kind' not in {row[1] for row in self.db.execute('PRAGMA table_info(strm_onemedia_reads)')}:
            self.db.execute("ALTER TABLE strm_onemedia_reads ADD COLUMN media_kind TEXT NOT NULL DEFAULT ''")
        clear_columns = {row[1] for row in self.db.execute('PRAGMA table_info(directory_clears)')}
        for column in ('retirement_run_id', 'organizer_run_id'):
            if column not in clear_columns:
                self.db.execute(f'ALTER TABLE directory_clears ADD COLUMN {column} INTEGER')
        call_columns = {row[1] for row in self.db.execute('PRAGMA table_info(organizer_lookup_calls)')}
        for name in ('request_payload', 'response_detail', 'credential_mask'):
            if name not in call_columns:
                self.db.execute(f"ALTER TABLE organizer_lookup_calls ADD COLUMN {name} TEXT NOT NULL DEFAULT ''")
        if 'strm_plan_id' not in call_columns:
            self.db.execute('ALTER TABLE organizer_lookup_calls ADD COLUMN strm_plan_id INTEGER')
        self.db.execute('''CREATE INDEX IF NOT EXISTS organizer_call_strm_plan
            ON organizer_lookup_calls(strm_plan_id,id DESC) WHERE strm_plan_id IS NOT NULL''')
        self.db.execute('CREATE INDEX IF NOT EXISTS directory_clears_retirement ON directory_clears(retirement_run_id)')
        self.db.execute('CREATE INDEX IF NOT EXISTS organizer_profile_history ON organizer_files(profile_id,updated DESC,id DESC)')
        self.db.execute('CREATE INDEX IF NOT EXISTS organizer_profile_state_source ON organizer_files(profile_id,state,source)')
        if 'resource_name' not in {row[1] for row in self.db.execute('PRAGMA table_info(jobs)')}:
            self.db.execute("ALTER TABLE jobs ADD COLUMN resource_name TEXT NOT NULL DEFAULT ''")
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(jobs)')}
        for name, definition in {
            'completed_at': 'REAL', 'cleanup_enabled': 'INTEGER NOT NULL DEFAULT 0',
            'cleanup_folder': "TEXT NOT NULL DEFAULT ''", 'cleanup_name': "TEXT NOT NULL DEFAULT ''",
            'cleanup_manifest': "TEXT NOT NULL DEFAULT ''", 'cleanup_state': "TEXT NOT NULL DEFAULT ''",
            'cleanup_task': "TEXT NOT NULL DEFAULT ''", 'cleanup_error': "TEXT NOT NULL DEFAULT ''",
            'cleanup_next': 'REAL NOT NULL DEFAULT 0',
            'cleanup_completed_at': 'REAL',
            'cleanup_plan': "TEXT NOT NULL DEFAULT ''", 'cleanup_targets': "TEXT NOT NULL DEFAULT ''",
            'quota_wait': 'INTEGER NOT NULL DEFAULT 0', 'transfer_bytes': 'INTEGER',
        }.items():
            if name not in columns:
                self.db.execute(f'ALTER TABLE jobs ADD COLUMN {name} {definition}')
        self.db.execute("""CREATE INDEX IF NOT EXISTS jobs_transfer_completions ON jobs(completed_at)
            WHERE status='success' AND transfer_bytes IS NOT NULL""")
        self.db.execute("UPDATE jobs SET cleanup_state='uncertain', cleanup_error='删除提交期间服务中断，请手动核对；不会再次删除' WHERE cleanup_state='deleting'")
        self.db.execute("UPDATE jobs SET cleanup_state='blocked', cleanup_error='未记录完整目录快照，不会自动删除' WHERE status='success' AND cleanup_enabled=1 AND cleanup_state=''")
        self.db.execute('CREATE TABLE IF NOT EXISTS cleanup_claims (file_id TEXT PRIMARY KEY, job_id INTEGER NOT NULL)')
        for job in self.rows("SELECT id,cleanup_folder,cleanup_targets FROM jobs WHERE cleanup_enabled=1"):
            ids = [job['cleanup_folder']] if job['cleanup_folder'] else [x['id'] for x in json.loads(job['cleanup_targets'] or '[]')]
            for fid in ids:
                self.db.execute('INSERT OR IGNORE INTO cleanup_claims VALUES (?,?)', (fid, job['id']))
        # A request in flight may already have changed the cloud: never blindly resubmit.
        self.db.execute("UPDATE jobs SET status='uncertain', error='上次提交期间服务中断，请先核对云盘，再决定是否重试' WHERE status='submitting'")
        self.db.execute("UPDATE jobs SET status='queued' WHERE status='preparing'")
        self.db.execute("UPDATE directory_clears SET state='uncertain',error='删除提交中断，请核对回收站；不会重发' WHERE id IN (SELECT clear_id FROM directory_clear_parts WHERE state='deleting')")
        self.db.execute("UPDATE directory_clear_parts SET state='uncertain' WHERE state='deleting'")
        self.db.execute("UPDATE organizer_lookup_calls SET state='interrupted' WHERE state='running'")
        self.db.execute("UPDATE strm_runs SET state='interrupted' WHERE state='running'")
        self.db.execute("UPDATE strm_items SET probe_status='interrupted' WHERE probe_status='reading'")
        self.db.execute('UPDATE strm_onemedia_reads SET finished=started WHERE finished IS NULL')
        if self.get('cloud_token') and not self.get('cloud_cache_owner'):
            self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                            ('cloud_cache_owner', json.dumps(secrets.token_hex(16))))
        self.db.commit()

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM settings WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def claim_cleanup(self, job_id, ids):
        with self.db:
            for fid in ids:
                old = self.db.execute('SELECT job_id FROM cleanup_claims WHERE file_id=?', (fid,)).fetchone()
                if old and old[0] != job_id:
                    raise ValueError('目标已被其他任务登记清理')
                self.db.execute('INSERT OR IGNORE INTO cleanup_claims VALUES (?,?)', (fid, job_id))

    def set(self, key, value):
        self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)', (key, json.dumps(value)))
        self.db.commit()

    def guangya_mount(self):
        value = self.get('guangya_mount', DEFAULT_GUANGYA_MOUNT)
        if not isinstance(value, str):
            return DEFAULT_GUANGYA_MOUNT
        cleaned = '/' + '/'.join(part for part in value.strip().split('/') if part)
        return cleaned if cleaned != '/' else DEFAULT_GUANGYA_MOUNT

    def set_guangya_mount(self, value):
        if not isinstance(value, str):
            raise ValueError('光鸭挂载根路径格式错误')
        raw = value.strip()
        if not raw or any(ord(c) < 32 or c == '\\' for c in raw):
            raise ValueError('光鸭挂载根路径包含无效字符')
        parts = [part for part in raw.split('/') if part]
        if not parts or any(part in ('.', '..') for part in parts):
            raise ValueError('请输入有效的 CD2 光鸭挂载根路径，例如 /光鸭云盘')
        cleaned = '/' + '/'.join(parts)
        self.set('guangya_mount', cleaned)
        return cleaned

    def transfer_quota(self):
        now = datetime.fromtimestamp(time.time(), TRANSFER_DAY_TIMEZONE)
        day = now.date().isoformat()
        midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        limit = self.get('daily_transfer_limit_gb', DEFAULT_DAILY_TRANSFER_LIMIT_GB)
        row = self.db.execute('SELECT used_bytes FROM daily_transfer_usage WHERE day=?', (day,)).fetchone()
        used = row[0] if row else 0
        return {'day': day, 'limit_gb': limit, 'used_bytes': used, 'resets_at': midnight.timestamp(),
                'remaining_bytes': max(0, limit * BYTES_PER_GB - used)}

    def transfer_quota_status(self):
        quota = self.transfer_quota()
        midnight = quota['resets_at']
        completed = self.db.execute("""SELECT transfer_bytes FROM jobs
            WHERE status='success' AND transfer_bytes IS NOT NULL AND completed_at>=? AND completed_at<?""",
            (midnight - 86_400, midnight))
        return {**quota, 'completed_bytes': sum(size for (size,) in completed)}

    def set_daily_transfer_limit(self, gb):
        previous = self.get('daily_transfer_limit_gb', DEFAULT_DAILY_TRANSFER_LIMIT_GB)
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)', ('daily_transfer_limit_gb', json.dumps(gb)))
            if gb > previous:
                self.db.execute("UPDATE jobs SET next_at=0 WHERE status='queued' AND quota_wait=1")

    def reserve_transfer(self, job_id, size):
        # Commit the charge with the submitting state before the request can reach the cloud.
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            quota = self.transfer_quota()
            if quota['remaining_bytes'] < max(size, 1):
                return quota
            result = self.db.execute("""UPDATE jobs SET status='submitting',error='',transfer_bytes=?,updated=?
                WHERE id=? AND status='preparing'""", (size, time.time(), job_id))
            if result.rowcount != 1:
                raise ValueError('任务状态变化，无法提交转存')
            self.db.execute("""INSERT INTO daily_transfer_usage(day,used_bytes) VALUES (?,?)
                ON CONFLICT(day) DO UPDATE SET used_bytes=used_bytes+excluded.used_bytes""", (quota['day'], size))
        return None

    def save_cloud_token(self, value, new_session=False):
        # Retired-file cleanup uses the account identifier to guard against account changes.
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)', ('cloud_token', json.dumps(value)))
            if new_session or not self.get('cloud_cache_owner'):
                self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                                ('cloud_cache_owner', json.dumps(secrets.token_hex(16))))

    def rows(self, sql, params=()):
        return [dict(x) for x in self.db.execute(sql, params).fetchall()]

    def execute(self, sql, params=()):
        result = self.db.execute(sql, params)
        self.db.commit()
        return result

    def organizer_calls(self, provider, profile_id, run_id, page):
        filters = []
        values = []
        for column, value in (('provider', provider), ('profile_id', profile_id), ('run_id', run_id)):
            if value is not None:
                filters.append('c.' + column + '=?')
                values.append(value)
        where = ' WHERE ' + ' AND '.join(filters) if filters else ''
        total = self.rows('SELECT COUNT(*) AS n FROM organizer_lookup_calls c' + where, values)[0]['n']
        page = min(page, max(1, (total + 19) // 20))
        items = self.rows('''SELECT c.id,c.profile_id,c.run_id,c.preview,c.provider,c.operation,c.filename,
            c.started,c.state,c.http_status,c.elapsed_ms,c.credential_mask,c.strm_plan_id,
            (c.response_detail != '' OR c.request_payload != '') AS has_detail,
            p.name AS profile_name FROM organizer_lookup_calls c
            LEFT JOIN organizer_profiles p ON p.id=c.profile_id''' + where + ' ORDER BY c.id DESC LIMIT 20 OFFSET ?',
                          (*values, (page - 1) * 20))
        return {'items':items, 'page':page, 'total':total}

    def tmdb_calls(self, *, profile_id=None, strm_plan_id=None, before=None):
        if strm_plan_id is None:
            where = """profile_id=? AND strm_plan_id IS NULL
                AND (run_id IS NOT NULL OR preview=1 OR credential_mask!='')"""
            params = (profile_id,)
        else:
            where, params = 'strm_plan_id=?', (strm_plan_id,)
        if before is not None:
            where += ' AND id<?'
            params += (before,)
        items = self.rows(f'''SELECT id,run_id,preview,operation,filename,started,state,http_status,elapsed_ms,credential_mask
            FROM organizer_lookup_calls WHERE provider='tmdb' AND {where} ORDER BY id DESC LIMIT 21''', params)
        return {'items': items[:20], 'before': before, 'next_before': items[19]['id'] if len(items) > 20 else None}

    def organizer_call_detail(self, call_id):
        rows = self.rows('''SELECT c.*,p.name AS profile_name FROM organizer_lookup_calls c
            LEFT JOIN organizer_profiles p ON p.id=c.profile_id WHERE c.id=?''', (call_id,))
        if not rows:
            raise ValueError('调用记录不存在')
        return rows[0]

    def remember_name(self, alias_key, raw_alias, media_type, tmdb_id, title, en_title='', year=None, source_kind='ai',
                      *, original_title=''):
        if not alias_key or len(alias_key) < 2 or media_type not in ('movie', 'tv') or not tmdb_id or not title:
            return
        now = time.time()
        with self.db:
            before = self.rows('SELECT * FROM organizer_name_memory WHERE alias_key=? AND media_type=?',
                               (alias_key, media_type))
            changed = self.db.execute(
                '''INSERT INTO organizer_name_memory
                   (alias_key, raw_alias, media_type, tmdb_id, title, en_title, year, source_kind, hits, created, updated,
                    version, original_title)
                   VALUES (?,?,?,?,?,?,?,?,0,?,?,?,?)
                   ON CONFLICT(alias_key, media_type) DO UPDATE SET
                     raw_alias=excluded.raw_alias, tmdb_id=excluded.tmdb_id, title=excluded.title,
                     en_title=CASE WHEN excluded.en_title!='' OR organizer_name_memory.tmdb_id!=excluded.tmdb_id
                                   THEN excluded.en_title ELSE organizer_name_memory.en_title END,
                     original_title=CASE WHEN excluded.original_title!='' OR organizer_name_memory.tmdb_id!=excluded.tmdb_id
                                         THEN excluded.original_title ELSE organizer_name_memory.original_title END,
                     year=CASE WHEN organizer_name_memory.tmdb_id!=excluded.tmdb_id THEN excluded.year
                               ELSE COALESCE(excluded.year, organizer_name_memory.year) END,
                     hits=CASE WHEN organizer_name_memory.tmdb_id!=excluded.tmdb_id THEN 0
                               ELSE organizer_name_memory.hits END,
                     source_kind=excluded.source_kind, updated=excluded.updated,
                     version=CASE WHEN organizer_name_memory.tmdb_id!=excluded.tmdb_id THEN excluded.version
                                  ELSE organizer_name_memory.version END
                   WHERE organizer_name_memory.source_kind!='manual' RETURNING *''',
                (alias_key, raw_alias, media_type, tmdb_id, title, en_title or '', year, source_kind, now, now,
                 secrets.token_hex(16), original_title or ''),
            ).fetchone()
            if changed and (not before or before[0]['tmdb_id'] != tmdb_id):
                self.record_name_memory_revision(changed['id'], 'learned', before[0] if before else None,
                                                 dict(changed), now)

    def save_name_memory(self, alias_key, raw_alias, work, *, memory_id=None, expected_version=None):
        now = time.time()
        version = secrets.token_hex(16)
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
        keys = [k for k in dict.fromkeys(alias_keys) if k and len(k) >= 2]
        if not keys:
            return None
        placeholders = ','.join('?' for _ in keys)
        filters, params = [], []
        if kind_hint in ('movie', 'tv'):
            filters.append('media_type=?')
            params.append(kind_hint)
        if manual_only:
            filters.append("source_kind='manual'")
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
        if manual_only:
            return None
        # Fuzzy RAG recall for slight obfuscation / suffix variations (only for keys >= 3 chars)
        long_keys = [k for k in keys if len(k) >= 3]
        if not long_keys:
            return None
        candidates = self.rows(query + (' WHERE ' + ' AND '.join(filters) if filters else ''), params)
        scored = []
        for row in candidates:
            best = max(self._bigram_similarity(k, row['alias_key']) for k in long_keys)
            if best >= 0.78:
                scored.append((best, row))
        if not scored:
            return None
        scored.sort(key=lambda pair: pair[0], reverse=True)
        top_score, top_row = scored[0]
        close_targets = {(r['media_type'], r['tmdb_id']) for s, r in scored if top_score - s <= 0.08}
        if len(close_targets) != 1:
            return None
        return {**top_row, 'match_mode': 'fuzzy', 'score': round(top_score, 3)}

    @staticmethod
    def _rag_similarity(a, b):
        base = Store._bigram_similarity(a, b)
        if not a or not b or min(len(a), len(b)) < 2:
            return base
        sa, sb = set(a), set(b)
        char_dice = (2.0 * len(sa & sb)) / (len(sa) + len(sb))
        return max(base, char_dice * 0.85)

    def retrieve_name_hints(self, alias_keys, kind_hint=None, limit=3, min_score=0.35):
        """Retrieve top-K similar verified alias memories as RAG context for AI prompts."""
        keys = [k for k in dict.fromkeys(alias_keys) if k and len(k) >= 2]
        if not keys:
            return []
        candidates = self.rows('SELECT * FROM organizer_name_memory ORDER BY hits DESC, updated DESC')
        scored = []
        for row in candidates:
            best = max(self._rag_similarity(k, row['alias_key']) for k in keys)
            if kind_hint in ('movie', 'tv') and row['media_type'] == kind_hint:
                best += 0.03
            if best >= min_score:
                scored.append((best, row))
        if not scored:
            return []
        scored.sort(key=lambda pair: (pair[0], pair[1]['hits']), reverse=True)
        hints = []
        seen_works = set()
        for _, row in scored:
            work = (row['media_type'], row['tmdb_id'])
            if work in seen_works:
                continue
            seen_works.add(work)
            hints.append({
                'raw_alias': row['raw_alias'],
                'title': row['title'],
                'en_title': row['en_title'],
                'year': row['year'],
                'media_type': row['media_type'],
            })
            if len(hints) >= limit:
                break
        return hints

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
        return {'items': items, 'page': page, 'total': total}

    def delete_name_memory(self, memory_id):
        with self.db:
            before = self.name_memory(memory_id)
            self.db.execute('DELETE FROM organizer_name_memory WHERE id=?', (memory_id,))
            self.record_name_memory_revision(memory_id, 'deleted', before, None, time.time())

    def update_job(self, job_id, **fields):
        allowed = {'status', 'attempts', 'next_at', 'remote_task', 'error', 'code', 'resource_name',
                   'completed_at', 'cleanup_enabled', 'cleanup_folder', 'cleanup_name', 'cleanup_manifest',
                   'cleanup_state', 'cleanup_task', 'cleanup_error', 'cleanup_next', 'cleanup_plan', 'cleanup_targets',
                   'cleanup_completed_at', 'quota_wait'}
        if not fields.keys() <= allowed:
            raise ValueError('Invalid job fields')
        fields['updated'] = time.time()
        self.execute('UPDATE jobs SET ' + ','.join(f'{k}=?' for k in fields) + ' WHERE id=?', (*fields.values(), job_id))

    def actionable_jobs(self):
        return self.rows("""SELECT id,status FROM jobs WHERE status IN ('failed','uncertain')
            AND cleanup_state NOT IN ('pending','deleting','submitted','uncertain') ORDER BY id""")

    def cleanup_progress(self, current_id=None):
        fields = 'id,resource_name,share_id,cleanup_state,cleanup_completed_at,completed_at,created,cleanup_next'
        # shortcut: legacy rows lack cleanup times; keep the updated fallback until they are retired.
        last = self.rows(f"""SELECT {fields} FROM jobs WHERE status='success' AND cleanup_state='done'
            ORDER BY cleanup_completed_at IS NOT NULL DESC,cleanup_completed_at DESC,updated DESC,id DESC LIMIT 1""")
        current = self.rows(f"""SELECT {fields} FROM jobs WHERE id=? AND status='success'
            AND cleanup_state IN ('pending','deleting','submitted')""", (current_id,)) if current_id is not None else []
        active = bool(current)
        if not current:
            current = self.rows(f"""SELECT {fields} FROM jobs WHERE status='success' AND cleanup_state IN ('deleting','submitted')
                ORDER BY cleanup_state='deleting' DESC,COALESCE(completed_at,created),id LIMIT 1""")
        now = time.time()
        pending = self.rows(f"""SELECT {fields},MAX(COALESCE(completed_at,created)+?,cleanup_next) AS available_at
            FROM jobs WHERE status='success' AND cleanup_enabled=1 AND cleanup_state='pending' AND id!=?
            ORDER BY MAX(available_at,?),COALESCE(completed_at,created),id LIMIT 1""",
            (self.get('cleanup_minutes',60)*60,current[0]['id'] if current else -1,now))
        if last:
            last[0]['phase'] = 'done' if last[0]['cleanup_completed_at'] is not None else 'legacy_done'
        if current:
            state = current[0]['cleanup_state']
            current[0]['phase'] = 'checking' if state=='pending' else 'polling' if active and state=='submitted' else state
        if pending:
            job = pending[0]
            job['phase'] = ('paused' if not self.get('auto_cleanup',False) else
                            'backoff' if job['cleanup_next']>now and job['cleanup_next']==job['available_at'] else
                            'waiting' if job['available_at']>now else 'queued')
        return {'last':last[0] if last else None,'current':current[0] if current else None,'next':pending[0] if pending else None}

    def discard_jobs(self, ids):
        selected = set(ids) & {job['id'] for job in self.actionable_jobs()}
        now = time.time()
        # Keep shares and receipts, and recheck eligibility immediately before updating.
        with self.db:
            self.db.executemany("UPDATE jobs SET status='discarded',updated=? WHERE id=?",
                                [(now, jid) for jid in selected])
        return len(selected)

    def retry_jobs(self, ids, confirm_uncertain=False, code=''):
        ids = set(ids)
        selected = {job['id']: job['status'] for job in self.actionable_jobs() if job['id'] in ids}
        if not confirm_uncertain and 'uncertain' in selected.values():
            raise ValueError('请先核对云盘，确认结果待核对的任务均尚未转存')
        now = time.time()
        with self.db:
            self.db.executemany("""UPDATE jobs SET status='queued',attempts=0,next_at=0,
                remote_task=NULL,error='',code=CASE WHEN ?='' THEN code ELSE ? END,updated=? WHERE id=?""",
                [(code, code, now, jid) for jid in selected])
        return len(selected)

    def enqueue(self, link, source, message_id, resource_name=''):
        default = self.get('target', {'id': '', 'name': '/'})
        target_id = source['target_id'] if source['target_id'] is not None else default['id']
        target_name = source['target_name'] if source['target_id'] is not None else default['name']
        now = time.time()
        result = self.execute('''INSERT OR IGNORE INTO jobs
          (share_id,url,code,source_id,message_id,target_id,target_name,created,updated,resource_name,cleanup_enabled)
          VALUES (?,?,?,?,?,?,?,?,?,?,?)''',
          (link['share_id'], link['url'], link['code'], source['id'], message_id, target_id, target_name, now, now, resource_name,
           bool(self.get('auto_cleanup', False))))
        if result.rowcount:
            return result.lastrowid
        self.execute('''INSERT OR IGNORE INTO duplicate_shares(job_id,source_id,message_id,created,title)
            SELECT id,?,?,?,? FROM jobs WHERE share_id=?
            AND NOT (source_id=? AND message_id=? AND ?!=0)''',
            (source['id'], message_id or None, now, resource_name, link['share_id'],
             source['id'], message_id, message_id))
        return None

    def save_sources(self, sources):
        ids = [source['id'] for source in sources]
        if len(ids) != len(set(ids)):
            raise ValueError('监听来源重复')
        known = {row['id'] for row in self.rows('SELECT id FROM sources')}
        if not set(ids) <= known:
            raise ValueError('聊天列表已变化，请重新获取')
        now = int(time.time())
        with self.db:
            for source in sources:
                target = source.get('target')
                self.db.execute('''UPDATE sources SET
                  enabled_at=CASE WHEN enabled=0 AND ?=1 THEN ? ELSE enabled_at END,
                  enabled=?,target_id=?,target_name=? WHERE id=?''',
                  (source['enabled'], now, source['enabled'], target['id'] if target else None,
                   target['name'] if target else None, source['id']))

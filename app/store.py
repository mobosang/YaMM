import hashlib
import json
import secrets
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from posixpath import dirname

from .name_memory import NameMemory
from .om_cache import fingerprint_sha1


BYTES_PER_GB = 1_000_000_000
DEFAULT_DAILY_TRANSFER_LIMIT_GB = 1_000
DEFAULT_GUANGYA_MOUNT = '/光鸭云盘'
TRANSFER_DAY_TIMEZONE = timezone(timedelta(hours=8))


@dataclass(frozen=True)
class _StrmRecords:
    """STRM writes on the connection and schema selected by Store. The caller owns the transaction."""
    db: sqlite3.Connection
    schema: str

    def _update(self, values, where, params):
        assignments = ','.join(k + '=?' for k in values)
        return self.db.execute(f'UPDATE {self.schema}.strm_items SET {assignments} WHERE {where}',
                               (*values.values(), *params)).rowcount

    def update(self, plan_id, source, values):
        self._update(values, 'plan_id=? AND source=?', (plan_id, source))

    def update_playback(self, item, values) -> bool:
        """A playback export must still own the exact item seen before writing the sidecar."""
        if self.schema != 'main' and not self.db.in_transaction:
            raise sqlite3.OperationalError('Expected an active OM transaction')
        where = """plan_id=? AND source=? AND state='done'
            AND fingerprint=? AND om_hash=? AND updated=? AND artifacts=?"""
        params = (item['plan_id'], item['source'], item['fingerprint'], item['om_hash'],
                  item['updated'], item['artifacts'])
        return self._update(values, where, params) == 1

    def insert_event(self, plan_id, run_id, created, state, source='', output='', message=''):
        self.db.execute(f'''INSERT INTO {self.schema}.strm_events(plan_id,run_id,created,state,source,output,message)
            VALUES (?,?,?,?,?,?,?)''', (plan_id, run_id, created, state, source, output, message))


class Store(NameMemory):
    def __init__(self, directory):
        Path(directory).mkdir(parents=True, exist_ok=True)
        self.path = (Path(directory) / 'state.sqlite3').resolve()
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.strm_records = _StrmRecords(self.db, 'main')
        self.db.executescript('''
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=5000;
        CREATE TABLE IF NOT EXISTS duplicate_shares (
          id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
          message_id INTEGER, created REAL NOT NULL, title TEXT NOT NULL,
          UNIQUE(job_id,source_id,message_id));
        CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS simulcast_copies (
          name TEXT PRIMARY KEY, owner TEXT NOT NULL, original TEXT NOT NULL, source TEXT NOT NULL,
          fingerprint TEXT NOT NULL, om_hash TEXT NOT NULL, gcid TEXT NOT NULL, directory TEXT NOT NULL DEFAULT '',
          replica TEXT NOT NULL DEFAULT '', state TEXT NOT NULL, cleanup_at REAL NOT NULL,
          copy_task TEXT NOT NULL DEFAULT '');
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
        CREATE TABLE IF NOT EXISTS guangya_directory_sizes (
            owner TEXT NOT NULL, endpoint TEXT NOT NULL, path TEXT NOT NULL, entries INTEGER NOT NULL,
            PRIMARY KEY(owner,endpoint,path)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS organizer_directory_index (
          profile_id INTEGER NOT NULL, path TEXT NOT NULL, scope TEXT NOT NULL,
          directory_id TEXT NOT NULL, modified TEXT NOT NULL, videos TEXT NOT NULL,
          PRIMARY KEY(profile_id,path)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS organizer_directory_rechecks (
          profile_id INTEGER NOT NULL, scope TEXT NOT NULL, path TEXT NOT NULL, directory_id TEXT NOT NULL,
          attempts INTEGER NOT NULL, retry_at REAL NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(profile_id,scope,path)) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS organizer_directory_due
          ON organizer_directory_rechecks(profile_id,scope,retry_at);
        CREATE TABLE IF NOT EXISTS organizer_index_generations (
          generation INTEGER PRIMARY KEY AUTOINCREMENT,
          profile_id INTEGER NOT NULL, scope TEXT NOT NULL, root_id TEXT NOT NULL,
          subtree TEXT NOT NULL, parent_id TEXT NOT NULL, config_digest TEXT NOT NULL,
          listing_digest TEXT NOT NULL, cursor INTEGER NOT NULL DEFAULT 0,
          status TEXT NOT NULL CHECK(status IN ('building','complete','partial')),
          updated REAL NOT NULL);
        CREATE UNIQUE INDEX IF NOT EXISTS organizer_published_folder
          ON organizer_index_generations(profile_id,scope,subtree) WHERE status!='building';
        CREATE INDEX IF NOT EXISTS organizer_index_folder
          ON organizer_index_generations(profile_id,scope,subtree,parent_id);
        CREATE TABLE IF NOT EXISTS organizer_index_entries (
          profile_id INTEGER NOT NULL, scope TEXT NOT NULL, generation INTEGER NOT NULL,
          file_id TEXT NOT NULL, parent_id TEXT NOT NULL, path TEXT NOT NULL, name TEXT NOT NULL,
          kind TEXT NOT NULL, size INTEGER NOT NULL, modified TEXT NOT NULL, read_only INTEGER NOT NULL,
          hash_type INTEGER, sha1 TEXT, ambiguous INTEGER NOT NULL, preview TEXT NOT NULL DEFAULT '',
          PRIMARY KEY(profile_id,scope,generation,file_id)) WITHOUT ROWID;
        -- Listings are published by generation and matched by file ID. Both
        -- lookups and retirement use the primary key, including its prefix.
        DROP INDEX IF EXISTS organizer_index_parent;
        DROP INDEX IF EXISTS organizer_index_fingerprint;
        CREATE VIEW IF NOT EXISTS organizer_index_ready AS
          SELECT e.*,g.root_id,g.subtree,g.config_digest FROM organizer_index_entries e
          JOIN organizer_index_generations g USING(profile_id,scope,generation)
          WHERE g.status='complete';
        CREATE TRIGGER IF NOT EXISTS organizer_drop_generation AFTER DELETE ON organizer_index_generations
        BEGIN
          DELETE FROM organizer_index_entries WHERE profile_id=OLD.profile_id
            AND scope=OLD.scope AND generation=OLD.generation;
        END;
        CREATE TABLE IF NOT EXISTS organizer_changes (
          profile_id INTEGER NOT NULL, path TEXT NOT NULL, reason TEXT NOT NULL, revision TEXT NOT NULL,
          first_at REAL, updated REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
          retry_at REAL NOT NULL DEFAULT 0, PRIMARY KEY(profile_id,path));
        CREATE TABLE IF NOT EXISTS organizer_batches (
          run_id INTEGER PRIMARY KEY, profile_id INTEGER NOT NULL, changes TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS organizer_trigger_state (
          profile_id INTEGER PRIMARY KEY, baseline TEXT, scope TEXT, retry_at REAL NOT NULL DEFAULT 0,
          maintenance_at REAL NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS organizer_transfer_hints (job_id INTEGER PRIMARY KEY, names TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS organizer_transfer_sources (
          profile_id INTEGER NOT NULL, path TEXT NOT NULL, job_id INTEGER NOT NULL, PRIMARY KEY(profile_id,path));
        CREATE INDEX IF NOT EXISTS organizer_transfer_job ON organizer_transfer_sources(job_id);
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
        CREATE TABLE IF NOT EXISTS strm_push_inbox (
          id INTEGER PRIMARY KEY, plan_id INTEGER NOT NULL, epoch TEXT NOT NULL, path TEXT NOT NULL,
          new_path TEXT NOT NULL, directory INTEGER NOT NULL);
        CREATE INDEX IF NOT EXISTS strm_inbox_plan ON strm_push_inbox(plan_id);
        CREATE TABLE IF NOT EXISTS strm_push_pending (
          plan_id INTEGER NOT NULL, path TEXT NOT NULL, due REAL NOT NULL, revision INTEGER NOT NULL,
          PRIMARY KEY(plan_id,path)) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS strm_push_ready ON strm_push_pending(plan_id,due,path);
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
          started REAL NOT NULL, finished REAL, bytes INTEGER, media_kind TEXT NOT NULL DEFAULT '', plan_id INTEGER);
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
        if 'copy_task' not in {row[1] for row in self.db.execute('PRAGMA table_info(simulcast_copies)')}:
            self.db.execute("ALTER TABLE simulcast_copies ADD COLUMN copy_task TEXT NOT NULL DEFAULT ''")
        file_columns = {row[1] for row in self.db.execute('PRAGMA table_info(organizer_files)')}
        if 'profile_id' not in file_columns:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN profile_id INTEGER NOT NULL DEFAULT 1')
        if 'review_action' not in file_columns:
            self.db.execute("ALTER TABLE organizer_files ADD COLUMN review_action TEXT NOT NULL DEFAULT ''")
        if 'retry_count' not in file_columns:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0')
        if 'retry_at' not in file_columns:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN retry_at REAL NOT NULL DEFAULT 0')
        if 'depends_on_id' not in file_columns:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN depends_on_id INTEGER')
        if 'plan_generation' not in file_columns:
            self.db.execute('ALTER TABLE organizer_files ADD COLUMN plan_generation INTEGER')
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_dependencies
            ON organizer_files(profile_id,scope,depends_on_id) WHERE depends_on_id IS NOT NULL""")
        memory_columns = {row[1] for row in self.db.execute('PRAGMA table_info(organizer_name_memory)')}
        for column, definition in {'original_title': "TEXT NOT NULL DEFAULT ''", 'confirmed_at': 'REAL',
                                   'version': "TEXT NOT NULL DEFAULT ''"}.items():
            if column not in memory_columns:
                self.db.execute(f'ALTER TABLE organizer_name_memory ADD COLUMN {column} {definition}')
        self.init_name_memory()
        if 'local_progress' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_trigger_state)')}:
            self.db.execute("ALTER TABLE organizer_trigger_state ADD COLUMN local_progress TEXT NOT NULL DEFAULT ''")
        if 'preview' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_index_entries)')}:
            self.db.execute("ALTER TABLE organizer_index_entries ADD COLUMN preview TEXT NOT NULL DEFAULT ''")
        if 'cd2_metadata_bytes' not in {row[1] for row in self.db.execute('PRAGMA table_info(organizer_runs)')}:
            self.db.execute('ALTER TABLE organizer_runs ADD COLUMN cd2_metadata_bytes INTEGER')
        strm_run_columns = {row[1] for row in self.db.execute('PRAGMA table_info(strm_runs)')}
        for name in ('om_hits', 'probe_unknown'):
            if name not in strm_run_columns:
                self.db.execute(f'ALTER TABLE strm_runs ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0')
        self.db.execute('CREATE INDEX IF NOT EXISTS strm_run_probe_period ON strm_runs(finished) WHERE probe_bytes>0 OR probe_unknown>0')
        self.db.execute("""CREATE INDEX IF NOT EXISTS strm_link_repairs ON strm_items(updated)
            WHERE state='done' AND probe_status='link_error'""")
        strm_columns = {row[1] for row in self.db.execute('PRAGMA table_info(strm_items)')}
        for name, definition in (('review_key', "TEXT NOT NULL DEFAULT ''"),
                                 ('review_attempts', 'INTEGER NOT NULL DEFAULT 0'),
                                 ('review_due', 'REAL')):
            if name not in strm_columns:
                self.db.execute(f'ALTER TABLE strm_items ADD COLUMN {name} {definition}')
        if 'review_key' not in strm_columns:
            # Revisit only old image failures in active push plans. Keep any
            # existing handoff, earlier retry and its event revision intact.
            self.db.execute("""INSERT OR IGNORE INTO strm_push_pending(plan_id,path,due,revision)
                SELECT i.plan_id,i.source,?,random() FROM strm_items i JOIN strm_plans p ON p.id=i.plan_id
                WHERE i.state='review' AND i.message IN ('TMDB 返回的图片格式不符合预期','获取 TMDB 图片失败或超时')
                AND CASE WHEN json_valid(p.settings) THEN json_extract(p.settings,'$.mode')='push'
                     AND instr(i.source,json_extract(p.settings,'$.source')||'/')=1 END""", (time.time(),))
        self.db.execute("""CREATE INDEX IF NOT EXISTS strm_generation_retries ON strm_items(plan_id,source,review_due)
                         WHERE state='review' AND review_due IS NOT NULL""")
        for name in ('om_hash', 'om_status', 'notice_path', 'subtitle_state'):
            if name not in strm_columns:
                default = "'{}'" if name == 'subtitle_state' else "''"
                self.db.execute(f"ALTER TABLE strm_items ADD COLUMN {name} TEXT NOT NULL DEFAULT {default}")
        self.db.execute("""CREATE INDEX IF NOT EXISTS strm_items_om_hash ON strm_items(om_hash)
            WHERE state='done' AND om_hash IS NOT NULL AND om_hash!=''""")
        if 'media_kind' not in {row[1] for row in self.db.execute('PRAGMA table_info(strm_onemedia_reads)')}:
            self.db.execute("ALTER TABLE strm_onemedia_reads ADD COLUMN media_kind TEXT NOT NULL DEFAULT ''")
        if 'plan_id' not in {row[1] for row in self.db.execute('PRAGMA table_info(strm_onemedia_reads)')}:
            self.db.execute('ALTER TABLE strm_onemedia_reads ADD COLUMN plan_id INTEGER')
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
        self.db.execute("""CREATE INDEX IF NOT EXISTS directory_empty_pending
            ON directory_clears(organizer_run_id,created) WHERE state='organizer_empty'""")
        self.db.execute('CREATE INDEX IF NOT EXISTS directory_part_ids ON directory_clear_parts(ids)')
        self.db.execute('CREATE INDEX IF NOT EXISTS organizer_profile_history ON organizer_files(profile_id,updated DESC,id DESC)')
        self.db.execute('CREATE INDEX IF NOT EXISTS organizer_profile_file ON organizer_files(profile_id,source,file_id)')
        self.db.execute('CREATE INDEX IF NOT EXISTS organizer_profile_state_source ON organizer_files(profile_id,state,source)')
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_waiting_scope
            ON organizer_files(profile_id,scope,state,source,updated,retry_at,depends_on_id) WHERE state='waiting'""")
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_open_receipts ON organizer_files(profile_id,id)
            WHERE state IN ('moving','uncertain')""")
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_open_reviews ON organizer_files(profile_id,updated DESC,id DESC)
            WHERE state IN ('review','uncertain')""")
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_review_history ON organizer_files(profile_id,updated DESC,id DESC)
            WHERE state IN ('review','uncertain') OR review_action<>''""")
        self.db.execute("CREATE INDEX IF NOT EXISTS organizer_archive_lookup ON organizer_files(destination,profile_id,file_id,size,id DESC) WHERE state='done'")
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_archive_id ON organizer_files(profile_id,file_id,size)
                         WHERE state='done'""")
        self.db.execute("""CREATE INDEX IF NOT EXISTS organizer_active_rename ON organizer_files(profile_id,file_id,size)
                         WHERE state IN ('moving','planned')""")
        self.db.execute("""CREATE INDEX IF NOT EXISTS strm_review_links ON strm_items(plan_id,source)
                         WHERE state='review' AND probe_status='link_error'""")
        self.db.execute("CREATE INDEX IF NOT EXISTS strm_done_counts ON strm_items(plan_id,updated) WHERE state='done'")
        self.db.execute("CREATE INDEX IF NOT EXISTS strm_audit_recent ON strm_items(updated DESC,source,plan_id) WHERE state!='removed'")
        self.db.execute("CREATE INDEX IF NOT EXISTS strm_read_source ON strm_onemedia_reads(source,run_id)")
        if 'probe_due' not in {row[1] for row in self.db.execute('PRAGMA table_info(strm_items)')}:
            self.db.execute('ALTER TABLE strm_items ADD COLUMN probe_due REAL')
        self.db.execute("""CREATE INDEX IF NOT EXISTS strm_probe_queue ON strm_items(probe_due,plan_id)
                         WHERE probe_due IS NOT NULL AND state='done'""")
        self.db.execute("""CREATE TRIGGER IF NOT EXISTS strm_cancel_probes AFTER UPDATE OF settings ON strm_plans
            WHEN json_extract(OLD.settings,'$.source','$.output','$.mode','$.profile_id','$.mount','$.probe')
              IS NOT json_extract(NEW.settings,'$.source','$.output','$.mode','$.profile_id','$.mount','$.probe')
            BEGIN
                UPDATE strm_items SET probe_key='',probe_due=NULL,probe_status='',probe_result='',probe_bytes=NULL,
                    notice_status=CASE WHEN notice_status='等待媒体信息' THEN '配置已变化，已取消' ELSE notice_status END
                WHERE plan_id=OLD.id AND state='done' AND probe_due IS NOT NULL;
            END""")
        if 'push_epoch' not in {r[1] for r in self.db.execute('PRAGMA table_info(strm_plans)')}:
            self.db.execute("ALTER TABLE strm_plans ADD COLUMN push_epoch TEXT NOT NULL DEFAULT ''")
        self.db.execute("UPDATE strm_plans SET push_epoch=hex(randomblob(16)) WHERE push_epoch=''")
        self.db.executescript("""
            CREATE TRIGGER IF NOT EXISTS organizer_forget_transfer AFTER DELETE ON jobs
              BEGIN DELETE FROM organizer_transfer_hints WHERE job_id=OLD.id; END;
            CREATE TRIGGER IF NOT EXISTS organizer_forget_transfer_source AFTER DELETE ON jobs
              BEGIN DELETE FROM organizer_transfer_sources WHERE job_id=OLD.id; END;
            CREATE INDEX IF NOT EXISTS organizer_due_work ON organizer_files(profile_id,retry_at)
              WHERE retry_at>0 OR review_action<>'' OR state IN ('moving','planned','uncertain');
            CREATE TRIGGER IF NOT EXISTS strm_plan_insert AFTER INSERT ON strm_plans BEGIN
                UPDATE strm_plans SET push_epoch=hex(randomblob(16)) WHERE id=NEW.id;
            END;
            CREATE TRIGGER IF NOT EXISTS strm_plan_remove AFTER DELETE ON strm_plans BEGIN
                DELETE FROM strm_push_inbox WHERE plan_id=OLD.id;
                DELETE FROM strm_push_pending WHERE plan_id=OLD.id;
            END;
            CREATE TRIGGER IF NOT EXISTS strm_plan_rebind AFTER UPDATE OF settings ON strm_plans
            WHEN json_extract(OLD.settings,'$.source','$.mode','$.profile_id','$.output')
              IS NOT json_extract(NEW.settings,'$.source','$.mode','$.profile_id','$.output') BEGIN
                UPDATE strm_plans SET push_epoch=hex(randomblob(16)) WHERE id=NEW.id;
                DELETE FROM strm_push_inbox WHERE plan_id=OLD.id;
                DELETE FROM strm_push_pending WHERE plan_id=OLD.id;
            END;
        """)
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
            'transfer_owner': "TEXT NOT NULL DEFAULT ''",
            'last_retry_version': 'REAL',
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
        if 'transfer_owner' not in columns and self.get('cloud_cache_owner'):
            self.db.execute("""UPDATE jobs SET transfer_owner=? WHERE transfer_owner=''
                AND status NOT IN ('success','discarded')""", (self.get('cloud_cache_owner'),))
        self.db.commit()
        # Refresh planner estimates at startup, outside the request/scan loop.
        self.db.execute('PRAGMA analysis_limit=1000')
        self.db.execute('PRAGMA optimize=0x10002')
        self.db.execute('PRAGMA analysis_limit=0')

    def partial_strm_media(self):
        """Recover only known incomplete, managed sidecars during the OM schema upgrade."""
        rows = self.db.execute('''SELECT om_hash,fingerprint,artifacts FROM strm_items
            WHERE probe_status='ready' AND om_hash!=''
            AND CASE WHEN json_valid(probe_result)
                     THEN json_extract(probe_result,'$.metadataIncomplete')=1 END''')
        for row in rows:
            try:
                typ, sha = json.loads(row['om_hash'])
                _, size, _ = json.loads(row['fingerprint'])
                owned = json.loads(row['artifacts'])
            except (ValueError, TypeError):
                continue
            sha = fingerprint_sha1(typ, sha.strip() if isinstance(sha, str) else None, size)
            if not sha or not isinstance(owned, dict):
                continue
            for name, digest in owned.items():
                if name.endswith('-mediainfo.json') and isinstance(digest, str):
                    yield typ, sha, size, digest

    @contextmanager
    def attached_to(self, db):
        """Expose the STRM tables to one synchronous OM transaction."""
        if self.db.in_transaction or db.in_transaction:
            raise sqlite3.OperationalError('Cannot attach STRM state during another transaction')
        records = _StrmRecords(db, 'yamm_state')
        db.execute(f'ATTACH DATABASE ? AS {records.schema}', (str(self.path),))
        try:
            yield records
        finally:
            db.execute(f'DETACH DATABASE {records.schema}')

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
            result = self.db.execute("""UPDATE jobs SET status='submitting',error='',transfer_bytes=?,
                updated=MAX(?,COALESCE(last_retry_version+0.000001,0))
                WHERE id=? AND status='preparing'""", (size, time.time(), job_id))
            if result.rowcount != 1:
                raise ValueError('任务状态变化，无法提交转存')
            self.db.execute("""INSERT INTO daily_transfer_usage(day,used_bytes) VALUES (?,?)
                ON CONFLICT(day) DO UPDATE SET used_bytes=used_bytes+excluded.used_bytes""", (quota['day'], size))
        return None

    def save_cloud_token(self, value, new_session=False):
        # Only a provider-issued, exact subject match can carry bindings across QR sessions.
        with self.db:
            previous = (self.get('cloud_token') or {}).get('sub')
            subject = value.get('sub')
            same = isinstance(previous, str) and bool(previous.strip()) and previous == previous.strip() and previous == subject
            if not new_session and previous:
                if 'sub' not in value:
                    value = {**value, 'sub': previous}
                elif not same:
                    return False
            owner = self.get('cloud_cache_owner')
            self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)', ('cloud_token', json.dumps(value)))
            self.db.execute("DELETE FROM settings WHERE key IN ('cloud_login_expired','cloud_alert_sent')")
            if not owner or (new_session and not same):
                owner = secrets.token_hex(16)
                self.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                                ('cloud_cache_owner', json.dumps(owner)))
                # Jobs accepted before the first login bind once, never on a later switch.
                self.db.execute("UPDATE jobs SET transfer_owner=? WHERE transfer_owner='' AND status='queued'", (owner,))
        return True

    def transfer_title(self, profile_id, path, root):
        """Only use a successful receipt for this exact file or an ancestor inside this profile."""
        if not root or not path.startswith(root + '/'):
            return ''
        paths = []
        while path.startswith(root + '/'):
            paths.append(path)
            path = dirname(path)
        row = self.db.execute(f"""SELECT j.resource_name FROM organizer_transfer_sources s
            JOIN jobs j ON j.id=s.job_id AND j.status='success'
            WHERE s.profile_id=? AND s.path IN ({','.join('?' for _ in paths)})
            ORDER BY length(s.path) DESC LIMIT 1""", (profile_id, *paths)).fetchone()
        return row[0].strip()[:240] if row else ''

    def forget_organizer_directory(self, profile_id, scope, path, directory_id):
        # A delayed receipt must not erase a replacement folder at the same path.
        if directory_id:
            params = (profile_id, scope, path, directory_id)
            with self.db:
                self.db.execute("""DELETE FROM organizer_directory_index
                    WHERE profile_id=? AND scope=? AND path=? AND directory_id=?""", params)
                self.db.execute("""DELETE FROM organizer_index_generations
                    WHERE profile_id=? AND scope=? AND subtree=? AND parent_id=?""", params)

    def organizer_history_candidates(self, scope, profile_id, candidates):
        """Match complete fingerprints without masking open work on the same file ID."""
        return self.db.execute("""SELECT f.source,f.file_id,f.size,f.modified,f.state,f.destination,f.message,f.plan='' AS no_plan
            FROM json_each(?) AS item CROSS JOIN organizer_files AS f
            WHERE f.scope=? AND f.profile_id=? AND f.source=json_extract(item.value,'$[0]')
              AND f.file_id=json_extract(item.value,'$[1]') AND f.size=json_extract(item.value,'$[2]')
              AND f.modified=json_extract(item.value,'$[3]') AND f.review_action=''
              AND f.state IN ('review','skipped','retired','done')
              AND NOT EXISTS (SELECT 1 FROM organizer_files p WHERE p.scope=f.scope AND p.source=f.source
                  AND p.file_id=f.file_id AND p.state IN ('moving','uncertain','planned','waiting'))""",
            (json.dumps(candidates, ensure_ascii=False), scope, profile_id))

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

    def update_job(self, job_id, **fields):
        with self.db:
            self.write_job(job_id, **fields)

    def write_job(self, job_id, **fields):
        """Update a transfer inside the caller's transaction."""
        allowed = {'status', 'attempts', 'next_at', 'remote_task', 'error', 'code', 'resource_name',
                   'completed_at', 'cleanup_enabled', 'cleanup_folder', 'cleanup_name', 'cleanup_manifest',
                   'cleanup_state', 'cleanup_task', 'cleanup_error', 'cleanup_next', 'cleanup_plan', 'cleanup_targets',
                   'cleanup_completed_at', 'quota_wait'}
        if not fields.keys() <= allowed:
            raise ValueError('Invalid job fields')
        # The existing public updated field identifies a single-job confirmation.
        # Keep it past the consumed version even on a repeated or regressing clock.
        changes = [f'{k}=?' for k in fields]
        changes.append('updated=MAX(?,COALESCE(last_retry_version+0.000001,0))')
        self.db.execute('UPDATE jobs SET ' + ','.join(changes) + ' WHERE id=?', (*fields.values(), time.time(), job_id))

    def actionable_jobs(self, *, versioned=False):
        fields = 'id,status,updated,last_retry_version' if versioned else 'id,status'
        return self.rows(f"""SELECT {fields} FROM jobs WHERE status IN ('failed','uncertain')
            AND cleanup_state NOT IN ('pending','deleting','submitted','uncertain') ORDER BY id""")

    @staticmethod
    def retry_tag(jobs):
        if len(jobs) == 1:
            job = jobs[0]
            updated = job['updated']
            return f'"{job["id"]}@{int(updated) if updated.is_integer() else updated}"'
        snapshot = [(j['id'], j['status'], j['updated']) for j in jobs]
        return '"' + hashlib.sha256(json.dumps(snapshot).encode()).hexdigest() + '"'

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

    def retry_jobs(self, ids, confirm_uncertain=False, code='', *, expected=None):
        ids = set(ids)
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            selected = [job for job in self.actionable_jobs(versioned=True) if job['id'] in ids]
            uncertain = [job for job in selected if job['status'] == 'uncertain']
            if uncertain and not confirm_uncertain:
                raise ValueError('请先核对云盘，确认结果待核对的任务均尚未转存')
            # Legacy clients may only confirm the first attempt. Subsequent attempts
            # require a fresh snapshot, even if the job has returned to uncertain.
            if ((expected is not None and expected != self.retry_tag(selected))
                    or (expected is None and confirm_uncertain and any(j['last_retry_version'] is not None for j in selected))):
                raise ValueError('转存状态已变化，请刷新后重新核对并确认本次重试')
            now = time.time()
            self.db.executemany("""UPDATE jobs SET status='queued',attempts=0,next_at=0,last_retry_version=updated,
                remote_task=NULL,error='',code=CASE WHEN ?='' THEN code ELSE ? END,updated=? WHERE id=?""",
                [(code, code, now, job['id']) for job in selected])
        return len(selected)

    def enqueue(self, link, source, message_id, resource_name=''):
        default = self.get('target', {'id': '', 'name': '/'})
        target_id = source['target_id'] if source['target_id'] is not None else default['id']
        target_name = source['target_name'] if source['target_id'] is not None else default['name']
        now = time.time()
        result = self.execute('''INSERT OR IGNORE INTO jobs
          (share_id,url,code,source_id,message_id,target_id,target_name,created,updated,resource_name,cleanup_enabled,transfer_owner)
          VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
          (link['share_id'], link['url'], link['code'], source['id'], message_id, target_id, target_name, now, now, resource_name,
           bool(self.get('auto_cleanup', False)), self.get('cloud_cache_owner') or ''))
        if result.rowcount:
            return result.lastrowid
        if message_id and link['code']:
            # Only the originating post can correct an unsubmitted queued link.
            self.execute("""UPDATE jobs SET code=?,updated=? WHERE share_id=? AND source_id=? AND message_id=?
                         AND status='queued' AND attempts=0 AND COALESCE(remote_task,'')='' AND code<>?""",
                         (link['code'], now, link['share_id'], source['id'], message_id, link['code']))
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

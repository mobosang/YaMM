"""Read only local MediaTidy sidecars and CD2 directory metadata. Never open a STRM target."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat

from .om_cache import fingerprint_sha1
from .om_media import MAX_BYTES, convert_shenyi, unique_object

SUFFIX = '-mediainfo.json'
MOUNT = re.compile(r'/115open(?:\([0-9]{1,20}\))?/.+')
PREFIX = '/CloudNAS/CloudDrive'


class Unmatched(ValueError):
    """Missing or ambiguous local CD2 metadata. Never resolve by a cloud call."""


@contextmanager
def readonly(path):
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=.2)) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA trusted_schema=OFF')
        yield db


def stamp(info):
    return f'{info.st_dev}:{info.st_ino}:{info.st_size}:{info.st_mtime_ns}'


def safe_relative(name):
    return (name.endswith('.strm') and '\\' not in name and '\0' not in name
            and ':' not in name and all(p not in ('', '.', '..') for p in name.split('/')))


def read_local(root, name, limit):
    # Restrict every component, including the final file, to the local export tree.
    path = root.resolve(strict=True) / name
    if path.resolve(strict=True) != path:
        raise ValueError('link in export tree')
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= limit or info.st_nlink != 1:
        raise ValueError('invalid local file')
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_BINARY', 0) | getattr(os, 'O_NONBLOCK', 0)
    with os.fdopen(os.open(path, flags), 'rb') as handle:
        if stamp(os.fstat(handle.fileno())) != stamp(info):
            raise Unmatched
        data = handle.read(limit + 1)
    if len(data) != info.st_size:
        raise Unmatched
    return data, info


@dataclass(frozen=True)
class Source:
    root: Path
    cd2: Path
    tidy: Path
    backfill: bool = False

    @classmethod
    def environment(cls):
        if os.getenv('YAMM_SHENYI_SYNC') != '1':
            return None
        return cls.mounted(os.getenv('YAMM_SHENYI_BACKFILL') == '1')

    @classmethod
    def mounted(cls, backfill=False):
        base = Path('/import/shenyi')
        return cls(base / 'strm', base / 'cd2/dir_cache.sqlite', base / 'tidy/mediatidy.db', backfill)

    def tidy_available(self):
        return self.tidy.is_file() and os.access(self.tidy, os.R_OK)

    def availability(self):
        return dict(strm=self.root.is_dir() and os.access(self.root, os.R_OK | os.X_OK),
                    cd2=self.cd2.is_file() and os.access(self.cd2, os.R_OK),
                    tidy=self.tidy_available())

    def events(self, cursor):
        with readonly(self.tidy) as db:
            top = db.execute('SELECT coalesce(max(id),0) FROM strm_assistant_organize_pool_items').fetchone()[0]
            if cursor is None:
                return top, []
            rows = db.execute('''SELECT id,dest_path,status FROM strm_assistant_organize_pool_items
                WHERE id>? ORDER BY id LIMIT 128''', (cursor if cursor <= top else 0,)).fetchall()
        paths = []
        for event_id, path, status in rows:
            if path.startswith('/app/strm/') and status not in ('failed', 'skipped'):
                rel = path.removeprefix('/app/strm/')
                if safe_relative(rel):
                    paths.append((rel, event_id if status != 'done' else 0))
        return rows[-1][0] if rows else top, paths

    def pages(self, since):
        # Yield bounded pages even when a tree contains no usable sidecars.
        incomplete = False

        def fail(error):
            nonlocal incomplete
            incomplete = True

        batch = []
        count = 0
        for folder, _, files in os.walk(self.root, onerror=fail, followlinks=False):
            for name in files:
                if name.endswith(SUFFIX):
                    path = Path(folder) / name
                    try:
                        info = path.lstat()
                    except FileNotFoundError:
                        continue
                    except OSError:
                        incomplete = True
                        continue
                    if stat.S_ISREG(info.st_mode) and info.st_mtime_ns >= since:
                        rel = path.relative_to(self.root).as_posix().removesuffix(SUFFIX) + '.strm'
                        if safe_relative(rel):
                            batch.append((rel, stamp(info), info.st_mtime_ns))
                count += 1
                if count >= 256:
                    yield batch
                    batch, count = [], 0
        if batch:
            yield batch
        if incomplete:
            raise OSError('incomplete export scan')

    @staticmethod
    def target(pointer):
        path = pointer.decode('utf-8-sig').strip().removeprefix(PREFIX)
        if not MOUNT.fullmatch(path) or any(c in path for c in '\r\n\0\\') or any(
                p in ('', '.', '..') for p in path.split('/')[1:]):
            raise ValueError('not an exact 115 pointer')
        return PurePosixPath(path)

    @staticmethod
    def fingerprint(rows, size):
        if len(rows) != 1 or rows[0][:3] != ('115open', 4, size):
            raise Unmatched
        hashes = json.loads(rows[0][3] or '{}', object_pairs_hook=unique_object)
        digest = fingerprint_sha1(2, hashes.get('Sha1') if isinstance(hashes, dict) else None, size)
        if not digest:
            raise Unmatched
        return 2, digest, size

    def candidates(self, jobs):
        """One read-only snapshot, at most two rows per exact path to detect ambiguity."""
        results = [None] * len(jobs)
        ready, params = {}, []
        for i, (rel, event_id) in enumerate(jobs):
            try:
                target, size, data, pointer_stamp, info = self._export(rel, event_id)
                ready[i] = size, data, pointer_stamp, info
                params.extend((i, str(target.parent), target.name))
            except (ValueError, RecursionError, OverflowError, OSError, sqlite3.Error) as exc:
                results[i] = exc.with_traceback(None)
        if not ready:
            return results
        query = '''SELECT * FROM (SELECT ?,f.api_name,f.file_type,f.size,f.file_hash
            FROM cached_item c CROSS JOIN files f ON f.parent_id=c.id
            WHERE c.path=? COLLATE BINARY AND f.name=? COLLATE BINARY LIMIT 2)'''
        matches = {i: [] for i in ready}
        with readonly(self.cd2) as index:
            for row in index.execute(' UNION ALL '.join([query] * len(ready)), params):
                matches[row[0]].append(row[1:])
        for i, (size, data, pointer_stamp, info) in ready.items():
            try:
                fp = self.fingerprint(matches[i], size)
                self.check_export(jobs[i][0], pointer_stamp, stamp(info))
                results[i] = fp, data, stamp(info), info.st_mtime_ns, pointer_stamp
            except (ValueError, RecursionError, OverflowError, OSError) as exc:
                results[i] = exc.with_traceback(None)
        return results

    def candidate(self, rel, event_id=0):
        result = self.candidates([(rel, event_id)])[0]
        if isinstance(result, Exception):
            raise result
        return result[:4]

    def check_export(self, rel, pointer_stamp, version):
        sidecar = rel.removesuffix('.strm') + SUFFIX
        if stamp((self.root / rel).lstat()) != pointer_stamp or stamp((self.root / sidecar).lstat()) != version:
            raise Unmatched

    def _export(self, rel, event_id):
        if not safe_relative(rel):
            raise ValueError('unsafe pointer')
        if event_id:
            with readonly(self.tidy) as db:
                row = db.execute('''SELECT status FROM strm_assistant_organize_pool_items
                    WHERE id=? AND dest_path=?''', (event_id, '/app/strm/' + rel)).fetchone()
            if not row or row[0] != 'done':
                raise Unmatched
        sidecar = rel.removesuffix('.strm') + SUFFIX
        pointer, pinfo = read_local(self.root, rel, 16384)
        raw, info = read_local(self.root, sidecar, MAX_BYTES)
        if info.st_mtime_ns < pinfo.st_mtime_ns:
            raise Unmatched
        records = json.loads(raw.decode('utf-8-sig'), object_pairs_hook=unique_object)
        if not isinstance(records, list) or len(records) != 1 or not isinstance(records[0], dict):
            raise ValueError('invalid sidecar')
        src = records[0].get('MediaSourceInfo')
        if (not isinstance(src, dict) or src.get('IsRemote') is not True
                or src.get('metadataIncomplete') or records[0].get('metadataIncomplete')):
            raise ValueError('not a MediaTidy remote export')
        size = src.get('Size')
        data = convert_shenyi(raw, size)
        return self.target(pointer), size, data, stamp(pinfo), info

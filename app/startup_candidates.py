"""Build a local, fixed-window queue. Playback history only determines order."""
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
from pathlib import Path, PurePosixPath
import sqlite3

from .playback import episode_parts
from .playback_ranges import HEAD, content_key
from .strm_metadata import MEDIA_SUFFIXES

WINDOW = 48 * 3600  # Existing jobs and clients which did not specify a scope.
WINDOWS = {'1d': 86400, '7d': 7 * 86400, '30d': 30 * 86400, 'all': None, '48h': WINDOW}
RECENT = 30 * 86400
PRIORITIES = ('最近播放', '追剧下一集', '正在追的剧集', '近期取链', '新近入库')


@dataclass(frozen=True)
class Candidate:
    plan: int
    profile: int
    path: str
    fingerprint: str
    optical: str
    entered: float = 0
    show: str = ''
    aliases: tuple = ()

    @property
    def key(self):
        return content_key(json.loads(self.optical), json.loads(self.fingerprint)[1])


def media_paths(plan, index, path, notice):
    relative = PurePosixPath(path).relative_to(plan['source']).with_suffix('.strm')
    root = (plan.get('emby_root') or '').rstrip('/')
    aliases = [str(PurePosixPath(root) / relative)] if root else []
    folder = PurePosixPath(notice)
    if not folder.parts or folder.is_absolute() or not relative.is_relative_to(folder):
        return '', tuple(aliases)
    base = plan.get('nova_series_index') or index
    if base:
        target = root + '/' + str(folder)
        for name in (folder.name, 'series-' + hashlib.sha256(target.encode()).hexdigest()):
            aliases.append(str(PurePosixPath(base) / name / relative.relative_to(folder)))
    return str(folder), tuple(aliases)


def window_start(until, scope):
    duration = WINDOWS[scope]
    return until - duration if duration is not None else None


def candidates(state_path, om_index, plans, mount, index, until, scope='48h'):
    # Use the organizer's actual completed move, never a metadata refresh or
    # an STRM timestamp alone. Read through independent, read-only WAL handles.
    since = window_start(until, scope)
    items = []
    with closing(sqlite3.connect(Path(state_path).as_uri() + '?mode=ro', uri=True)) as db:
        db.execute('ATTACH DATABASE ? AS om', (Path(om_index).as_uri() + '?mode=ro',))
        for plan_id, plan in plans.items():
            root = plan['source'].rstrip('/') + '/'
            if not root.startswith(mount.rstrip('/') + '/') or not plan.get('probe'):
                continue
            rows = db.execute("""
                SELECT i.source,i.fingerprint,i.om_hash,f.updated,i.notice_path
                FROM organizer_files AS f JOIN strm_items AS i
                    ON i.plan_id=? AND i.source=f.destination AND i.state='done'
                JOIN om.om_entries AS o ON o.sha1=json_extract(i.om_hash,'$[1]')
                    AND o.hash_type=json_extract(i.om_hash,'$[0]') AND o.size=f.size
                WHERE f.profile_id=? AND f.state='done' AND f.updated BETWEEN ? AND ?
                  AND json_valid(i.om_hash) AND json_valid(i.fingerprint)
                  AND f.file_id=json_extract(i.fingerprint,'$[0]')
                  AND f.size=json_extract(i.fingerprint,'$[1]') AND f.size>?
                """, (plan_id, plan['profile_id'], since if since is not None else 0, until, HEAD))
            for path, fingerprint, optical, entered, notice in rows:
                if (not path.startswith(root) or PurePosixPath(path).suffix.lower() not in MEDIA_SUFFIXES
                        or any(p in ('', '.', '..') for p in path[1:].split('/'))):
                    continue
                show, aliases = media_paths(plan, index, path, notice)
                item = Candidate(plan_id, plan['profile_id'], path, fingerprint, optical, entered, show, aliases)
                if item.key:
                    items.append(item)
    return items


def recent_links(cache, now):
    if not cache:
        return {}
    with cache.connection() as db:
        return dict(db.execute("""SELECT path,max(created) FROM link_attempts
            WHERE created>=? AND prefetch=0 AND result IN ('hit','fetch','refresh','pass')
            GROUP BY path""", (now-RECENT,)))


def collect_history(rows, played, next_up, now, *, upcoming=False):
    for row in rows:
        path = row.get('Path')
        if not isinstance(path, str) or not path.endswith('.strm'):
            continue
        if upcoming:
            next_up.add(path)
            continue
        try:
            date = row['UserData']['LastPlayedDate']
            timestamp = datetime.fromisoformat(date.replace('Z', '+00:00')).timestamp()
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            continue
        if now-RECENT <= timestamp <= now+60:
            played[path] = max(timestamp, played.get(path, 0))


def ranked(items, played, next_up, links):
    """Prefer specific plays and NextUp. A link alone can just be a detail view."""
    series = {}
    signals = {}
    for item in items:
        seen = max((played.get(a, 0) for a in item.aliases), default=0)
        upcoming = any(a in next_up for a in item.aliases)
        signals[item] = seen, upcoming
        if item.show and (seen or upcoming):
            key = item.plan, item.show
            series[key] = max(series.get(key, 0), seen or item.entered)

    # A current season can contain no previously played episode in this window.
    # Relate earlier episodes by the actual show directory, not the title alone.
    watched = {}
    for path, t in played.items():
        folder = PurePosixPath(path).parent
        if episode_parts(path) and folder.name.casefold().startswith('season '):
            watched[folder.parent] = max(watched.get(folder.parent, 0), t)

    def priority(item):
        seen, upcoming = signals[item]
        if seen:
            return 0, -seen
        if upcoming:
            return 1, -item.entered
        follow = series.get((item.plan, item.show), 0)
        if item.show and episode_parts(item.path):
            follow = max([follow] + [watched.get(PurePosixPath(p).parent.parent, 0) for p in item.aliases])
        if follow:
            return 2, -follow
        if item.path in links:
            return 3, -links[item.path]
        return 4, -item.entered

    unique = set()
    for item in sorted(items, key=lambda i: (*priority(i), -i.entered, i.path)):
        if item.key not in unique:
            unique.add(item.key)
            yield item, priority(item)[0]

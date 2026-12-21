"""Corroborate a 115 export locally. Never follow pointers or serialize source metadata."""
import json
from pathlib import PurePosixPath
import re
import unicodedata
from xml.etree import ElementTree as ET

from .om_media import unique_object
from .shenyi_source import read_local, readonly, safe_relative, stamp, Unmatched

TAG = re.compile(r'\[tmdbid-(\d+)\]|\{tmdb-(\d+)\}', re.I)
EP = re.compile(r'(?<![a-z0-9])S(\d+)E(\d+)(?![a-z0-9]|\s*[-~+&]\s*(?:E?\d+(?!\w)|S\d))', re.I)


def _nfo(root, name):
    try:
        raw, _ = read_local(root, str(name), 2 << 20)
    except FileNotFoundError:
        return None
    text = raw.decode('utf-8-sig')
    if '<!DOCTYPE' in text or '<!ENTITY' in text or '\0' in text:
        raise ValueError('unsafe XML')
    try:
        return ET.fromstring(text)
    except ET.ParseError as exc:
        raise ValueError('invalid NFO') from exc


def _check_show(node, kind, tid):
    if node is None:
        return False
    ids = {int(x.text or '') for x in node if x.tag == 'tmdbid' or
           (x.tag == 'uniqueid' and x.get('type', '').lower() == 'tmdb')}
    if node.tag != kind or ids != {tid}:
        raise ValueError('conflicting NFO')
    return True


def _history(db, path, kind, tid, season, episode):
    # Each MediaTidy mount has a different key prefix. Use the file_key
    # index for exact matches, never a LIKE on a basename.
    keys = [prefix + path for prefix in _prefixes(db)]
    matched = False
    for key in keys:
        for dest, k, t, s, e, end in db.execute("""SELECT dest_path,media_type,tmdb_id,season,episode,episode_end
                FROM organize_records WHERE file_key=? AND status='done'""", (key,)):
            if not dest or not dest.endswith(path):
                continue
            if ((k, t) != (kind, tid) or end not in (None, 0, -1, episode)
                    or (kind == 'tv' and (s, e) != (season, episode))
                    or (kind == 'movie' and any(x not in (None, 0, -1) for x in (s, e)))):
                raise ValueError('conflicting history')
            matched = True
    return matched


def _prefixes(db):
    # Jump between key ranges instead of scanning the full history for each file.
    low = 'cloud:'
    for _ in range(64):
        row = db.execute("SELECT file_key FROM organize_records WHERE file_key>=? AND file_key<'cloud;' "
                         "ORDER BY file_key LIMIT 1", (low,)).fetchone()
        if not row:
            return
        parts = row[0].split(':', 4)
        if len(parts) != 5:
            raise ValueError('invalid history key')
        prefix = ':'.join(parts[:4])
        yield prefix + ':'
        low = prefix + ';'
    raise ValueError('too many mounts')


def resolve(source, rel, pointer_stamp):
    if not safe_relative(rel):
        raise ValueError('unsafe pointer')
    pointer, info = read_local(source.root, rel, 16384)
    if stamp(info) != pointer_stamp:
        raise Unmatched
    target = source.target(pointer)
    path = '/' + '/'.join(target.parts[2:])
    file = PurePosixPath(rel)
    tags = list(TAG.finditer(str(file.parent)))
    if len(tags) != 1 or not path.startswith('/media/'):
        return None
    tid = int(tags[0][1] or tags[0][2])
    if not 0 < tid < 2**31 or len(set(file.parts) & {'电影', '电视剧'}) != 1:
        return None
    kind = 'tv' if '电视剧' in file.parts else 'movie'
    season = episode = None
    item = _nfo(source.root, file.with_suffix('.nfo'))
    if kind == 'tv':
        matches = EP.findall(file.stem)
        if len(matches) != 1 or len(re.findall(r'S\d+E\d+', file.stem, re.I)) != 1:
            return None
        season, episode = map(int, matches[0])
        if not (0 <= season < 2**31 and 0 < episode < 2**31):
            return None
        season_dir = re.fullmatch(r'Season\s+(\d+)', file.parent.name, re.I)
        if season_dir and int(season_dir[1]) != season:
            raise ValueError('conflicting season directory')
        show_dir = file.parent.parent if season_dir else file.parent
        show = _nfo(source.root, show_dir / 'tvshow.nfo')
        evidence = _check_show(show, 'tvshow', tid) and item is not None
        if item is not None and (item.tag != 'episodedetails' or any(
                len(item.findall(tag)) != 1 or int(item.findtext(tag) or '') != number
                for tag, number in [('season', season), ('episode', episode)])):
            raise ValueError('conflicting episode')
    else:
        evidence = _check_show(item, 'movie', tid)
    with readonly(source.tidy) as db:
        db.execute('BEGIN')
        if not _history(db, path, kind, tid, season, episode) and not evidence:
            return None
        rows = db.execute("""SELECT detail_json FROM tmdb_cache WHERE media_type=? AND tmdb_id=?
            AND length(detail_json)<=2097152 LIMIT 2""", (kind, tid)).fetchall()
        if len(rows) != 1:
            return None
        data = json.loads(rows[0][0] or '{}', object_pairs_hook=unique_object)
    if not isinstance(data, dict) or type(data.get('id')) is not int or data['id'] != tid:
        return None
    title = data.get('title' if kind == 'movie' else 'name')
    if (not isinstance(title, str) or not title.strip() or len(title.encode()) > 1024
            or re.search(r'[:：]//|[/\\<>]', title) or any(unicodedata.category(ch) == 'Cc' for ch in title)):
        return None
    return dict(title=title.strip(), identity=dict(media_type=kind, tmdb_id=tid, season=season,
                                                   episodes=[] if episode is None else [episode]))


def recheck(source, rel, candidate, hint):
    """A lookup may have waited for rate limits. Validate again before publishing."""
    current = source.candidates([(rel, 0)])[0]
    if isinstance(current, Exception):
        raise current
    if current != candidate or resolve(source, rel, current[-1]) != hint:
        raise Unmatched
    source.check_export(rel, current[-1], current[2])

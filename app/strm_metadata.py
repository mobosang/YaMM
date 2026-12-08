import asyncio
import json
import math
import os
import re
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET

import httpx

from .cd2 import DriveError
from .organizer_lookup import LookupError, TMDB
from .organizer_rules import Review, TMDB_TAG, parse_name


MIB = 1024 * 1024
MEDIA_SUFFIXES = {'.mkv', '.mp4', '.m4v', '.mov', '.webm'}
PROBE_DLL = Path(os.environ.get('ONEMEDIA_DLL', '/opt/onemedia/probe/OneMediaProbe.dll'))
DOTNET = os.environ.get('ONEMEDIA_DOTNET', '/opt/onemedia/dotnet/dotnet')
CDN_SUFFIXES = ('guangyacdn.com', 'guangyapan.com', '115cdn.com', '115.com', '115cdn.net', 'anxia.com')
MEDIA_HEADERS = {'user-agent', 'referer', 'origin', 'cookie'}


class Probe:
    def __init__(self):
        self._process = None
        self._lock = asyncio.Lock()

    @staticmethod
    def available():
        return PROBE_DLL.is_file() and Path(DOTNET).is_file()

    async def close(self):
        process = self._process
        self._process = None
        if process is None:
            return
        try:
            if process.stdin and not process.stdin.is_closing():
                process.stdin.close()
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=2)
                except TimeoutError:
                    process.kill()
                    await process.wait()
        except ProcessLookupError:
            pass

    async def _ensure_worker(self):
        if self._process is not None and self._process.returncode is None:
            return self._process
        self._process = await asyncio.create_subprocess_exec(
            DOTNET, str(PROBE_DLL), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL)
        return self._process

    @staticmethod
    def request(link, size, budget):
        url = urlsplit(link.directUrl)
        host = url.hostname or ''
        if (url.scheme != 'https' or url.username or url.password or url.fragment or url.port not in (None, 443)
                or not any(host == domain or host.endswith('.' + domain) for domain in CDN_SUFFIXES)):
            raise ValueError('CD2 未返回受支持的光鸭或 115 HTTPS 直链')
        headers = {k.lower(): v for k, v in link.additionalHeaders.items()
                   if k.lower() in MEDIA_HEADERS and '\r' not in v and '\n' not in v}
        if link.userAgent and '\r' not in link.userAgent and '\n' not in link.userAgent:
            headers.setdefault('user-agent', link.userAgent)
        return {'Url': link.directUrl, 'Size': size, 'Budget': budget, 'Headers': headers}

    async def read(self, drive, entry, limit):
        if PurePosixPath(entry.path).suffix.lower() not in MEDIA_SUFFIXES or entry.size <= 0:
            return {'state': 'unsupported', 'bytes': 0}
        if not self.available():
            return {'state': 'unavailable', 'bytes': 0}
        try:
            link = await drive.download_link(entry.path)
            payload = self.request(link, entry.size, limit * MIB)
        except (DriveError, ValueError):
            return {'state': 'link_error', 'bytes': 0}
        async with self._lock:
            try:
                process = await self._ensure_worker()
            except OSError:
                return {'state': 'unavailable', 'bytes': 0}
            try:
                process.stdin.write((json.dumps(payload, separators=(',', ':')) + '\n').encode())
                await asyncio.wait_for(process.stdin.drain(), timeout=5)
                stdout = await asyncio.wait_for(process.stdout.readline(), timeout=32)
                if not stdout:
                    raise ValueError('probe worker exited')
                result = json.loads(stdout)
                if (not isinstance(result, dict) or type(result.get('bytes')) is not int
                        or not 0 <= result['bytes'] <= payload['Budget']
                        or result.get('state') not in ('ok', 'failed', 'timeout', 'limit')):
                    raise ValueError
                return result
            except (json.JSONDecodeError, ValueError, OSError):
                await self.close()
                return {'state': 'failed', 'bytes': None}
            except (TimeoutError, asyncio.CancelledError) as error:
                await self.close()
                if isinstance(error, asyncio.CancelledError):
                    raise
                return {'state': 'timeout', 'bytes': None}


CHANNEL_LAYOUTS = {1: 'mono', 2: 'stereo', 3: '2.1', 6: '5.1', 7: '6.1', 8: '7.1'}


def _aspect_ratio(width, height):
    if not (isinstance(width, int) and isinstance(height, int) and width > 0 and height > 0):
        return None
    divisor = math.gcd(width, height)
    return f'{width // divisor}:{height // divisor}'


def _display_title(stream):
    kind = stream['Type']
    codec = stream['Codec'].upper()
    if kind == 'Video':
        height = stream.get('Height')
        res = f'{height}p' if height else ''
        bits = f"{stream['BitDepth']}bit" if stream.get('BitDepth') else ''
        return ' '.join(part for part in (res, codec, bits) if part)
    if kind == 'Audio':
        parts = [codec]
        if stream.get('ChannelLayout'):
            parts.append(stream['ChannelLayout'])
        if stream.get('Language'):
            parts.append(stream['Language'])
        return ' '.join(parts)
    return ' '.join(part for part in (codec, stream.get('Language')) if part)


def mediainfo(result, size):
    ticks = result.get('ticks')
    formats = {'mkv': 'matroska', 'matroska': 'matroska', 'webm': 'matroska,webm',
               'mp4': 'mov,mp4,m4a,3gp,3g2,mj2', 'mov': 'mov,mp4,m4a,3gp,3g2,mj2',
               'quicktime': 'mov,mp4,m4a,3gp,3g2,mj2'}
    raw = result.get('container')
    if isinstance(raw, dict):
        raw = raw.get('Name')
    if not isinstance(raw, str) or type(ticks) is not int or ticks <= 0:
        return None
    container = formats.get(raw.lower(), raw.lower())
    streams = []
    seen_default = set()
    for index, row in enumerate(result.get('tracks') or []):
        kind = row.get('type')
        codec = row.get('codec', '').lower()
        if kind not in ('Video', 'Audio', 'Subtitle') or not codec or codec in ('unknown', 'none'):
            continue
        stream = {'Index': index, 'Type': kind, 'Codec': codec, 'Protocol': 'File', 'IsExternal': False}
        for dest, source in (('Width', 'width'), ('Height', 'height'), ('Channels', 'channels'),
                             ('SampleRate', 'sampleRate'), ('BitDepth', 'bitDepth'),
                             ('RealFrameRate', 'fps'), ('AverageFrameRate', 'fps')):
            v = row.get(source)
            if type(v) in (int, float) and math.isfinite(v) and v > 0:
                stream[dest] = v
        if kind == 'Video' and stream.get('Width') and stream.get('Height'):
            ratio = _aspect_ratio(stream['Width'], stream['Height'])
            if ratio:
                stream['AspectRatio'] = ratio
        if kind == 'Audio' and stream.get('Channels') in CHANNEL_LAYOUTS:
            stream['ChannelLayout'] = CHANNEL_LAYOUTS[stream['Channels']]
        if row.get('language'):
            stream['Language'] = row['language']
        if row.get('profile'):
            stream['Profile'] = row['profile']
        if kind in ('Video', 'Audio') and kind not in seen_default:
            stream['IsDefault'] = True
            seen_default.add(kind)
        title = _display_title(stream)
        if title:
            stream['DisplayTitle'] = title
        streams.append(stream)
    if not any(s['Type'] == 'Video' and s.get('Width') and s.get('Height') for s in streams):
        return None
    source = {'Protocol': 'File', 'Type': 'Default', 'Container': container, 'Size': size, 'IsRemote': False,
              'RunTimeTicks': ticks, 'MediaStreams': streams, 'Bitrate': min(2_147_483_647, size * 80_000_000 // ticks)}
    return json.dumps([{'MediaSourceInfo': source, 'Chapters': []}], ensure_ascii=False).encode()


def add_tag(node, tag, value, **attributes):
    if value is not None and value != '':
        # XML 1.0 does not allow ASCII control characters other than tab and newlines.
        ET.SubElement(node, tag, attributes).text = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', '', str(value))


def nfo(kind, info, show=None):
    node = ET.Element(kind)
    title = info.get('title') or info.get('name')
    date = info.get('release_date') or info.get('first_air_date') or info.get('air_date')
    for tag, value in (('title', title), ('originaltitle', info.get('original_title') or info.get('original_name')),
                       ('plot', info.get('overview')), ('premiered', date), ('rating', info.get('vote_average')),
                       ('year', date[:4] if date else None), ('tmdbid', info.get('id'))):
        add_tag(node, tag, value)
    add_tag(node, 'uniqueid', info.get('id'), type='tmdb', default='true')
    imdb = (info.get('external_ids') or {}).get('imdb_id') or info.get('imdb_id')
    add_tag(node, 'imdbid', imdb)
    add_tag(node, 'uniqueid', imdb, type='imdb')
    if show is not None:
        add_tag(node, 'showtitle', show.get('name'))
        add_tag(node, 'season', info.get('season_number'))
        add_tag(node, 'episode', info.get('episode_number'))
    for genre in info.get('genres', []):
        add_tag(node, 'genre', genre.get('name'))
    for country in info.get('production_countries', []):
        add_tag(node, 'country', country.get('name'))
    credits = info.get('credits') or {}
    for person in credits.get('cast', [])[:20]:
        if person.get('name'):
            actor = ET.SubElement(node, 'actor')
            add_tag(actor, 'name', person['name'])
            add_tag(actor, 'role', person.get('character'))
    for person in credits.get('crew', []):
        if person.get('job') == 'Director':
            add_tag(node, 'director', person.get('name'))
    return ET.tostring(node, encoding='utf-8', xml_declaration=True)


@dataclass(frozen=True)
class Catalog:
    tmdb: int
    season: int | None
    episodes: tuple[int, ...]
    artwork_dir: PurePosixPath

    @property
    def kind(self):
        return 'tv' if self.episodes else 'movie'

    @property
    def key(self):
        return json.dumps([self.kind, self.tmdb, self.season, self.episodes], separators=(',', ':'))

    def locations(self, rel):
        result = {'nfo': str(rel.with_suffix('.nfo')),
                  'mediainfo': str(rel.with_name(rel.stem + '-mediainfo.json')),
                  'poster': str(self.artwork_dir / 'poster.jpg'),
                  'fanart': str(self.artwork_dir / 'fanart.jpg'),
                  'logo': str(self.artwork_dir / 'clearlogo.png')}
        if self.episodes:
            result.update(tvshow=str(self.artwork_dir / 'tvshow.nfo'), still=str(rel.with_name(rel.stem + '-thumb.jpg')))
        return result


class StrmMetadata:
    def __init__(self, http, config, store, profile_id, *, pool=None, plan_id=None):
        self.http = http
        self.tmdb = TMDB(http, config, None, store=store, profile_id=profile_id, pool=pool, strm_plan_id=plan_id)

    @staticmethod
    def identify(rel, recorded_id, source_root):
        clues = parse_name(rel.stem, rel.parent.name)
        tags = [(i, int(tag)) for i, segment in enumerate(rel.parts) for tag in TMDB_TAG.findall(segment)]
        candidates = {tag for _, tag in tags}
        candidates.update(int(tag) for tag in TMDB_TAG.findall(source_root))
        if recorded_id:
            candidates.add(recorded_id)
        if len(candidates) != 1:
            raise Review('归档文件的 TMDB 编号缺失或不一致')
        fid = candidates.pop()
        is_episode = bool(clues.episodes)
        if not is_episode and any(part in ('电视剧', '电视节目', 'TV Shows') for part in rel.parts[:-1]):
            raise Review('剧集文件缺少可核对的季集号')
        artwork_dir = rel.parent
        if is_episode:
            folder_tags = [level for level, _ in tags if level < len(rel.parts) - 1]
            if folder_tags:
                artwork_dir = PurePosixPath(*rel.parts[:folder_tags[-1] + 1])
            elif re.match(r'^Season\s*\d+$', rel.parent.name, re.I):
                artwork_dir = rel.parent.parent
        return Catalog(fid, clues.season, clues.episodes, artwork_dir)

    async def describe(self, rel, catalog):
        detail = await self.tmdb.request(f'/{catalog.kind}/{catalog.tmdb}', rel.name, expected_id=catalog.tmdb,
                                         append_to_response='images,credits,external_ids',
                                         include_image_language='zh,en,null')
        if not detail or not (detail.get('title') or detail.get('name')):
            raise Review('未在 TMDB 核实作品')
        artwork = {
            'poster': ('w780', detail.get('poster_path'), 'jpeg'),
            'fanart': ('w1280', detail.get('backdrop_path'), 'jpeg'),
        }
        logos = (detail.get('images') or {}).get('logos') or []
        png_logo = next((logo['file_path'] for logo in logos if str(logo.get('file_path')).endswith('.png')), None)
        artwork['logo'] = ('w500', png_logo, 'png')
        if not catalog.episodes:
            return nfo('movie', detail), None, artwork
        season = await self.tmdb.request(f'/tv/{catalog.tmdb}/season/{catalog.season}', rel.name)
        episodes = {row.get('episode_number'): row for row in (season or {}).get('episodes', [])}
        if not set(catalog.episodes) <= episodes.keys():
            raise Review('未在 TMDB 核实季集')
        episode = episodes[catalog.episodes[0]]
        if type(episode.get('id')) is not int or episode.get('season_number') != catalog.season:
            raise Review('TMDB 返回的剧集编号或季号无法核对')
        artwork['still'] = ('w780', episode.get('still_path'), 'jpeg')
        return nfo('episodedetails', episode, detail), nfo('tvshow', detail), artwork

    async def image(self, width, path, format_name):
        if not isinstance(path, str) or not re.fullmatch(r'/[a-zA-Z0-9_-]+\.(?:jpg|jpeg|png)', path):
            return None
        try:
            async with self.http.stream('GET', 'https://image.tmdb.org/t/p/' + width + path) as response:
                if response.status_code == 404:
                    return None
                if not response.is_success:
                    raise LookupError(f'TMDB 图片请求失败（HTTP {response.status_code}）')
                content = bytearray()
                async for part in response.aiter_bytes():
                    content.extend(part)
                    if len(content) > 8 * MIB:
                        raise LookupError('TMDB 图片大小超限')
        except httpx.HTTPError:
            raise LookupError('获取 TMDB 图片失败或超时') from None
        signature = b'\xff\xd8\xff' if format_name == 'jpeg' else b'\x89PNG\r\n\x1a\n'
        if not content.startswith(signature):
            raise LookupError('TMDB 返回的图片格式不符合预期')
        return bytes(content)

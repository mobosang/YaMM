import asyncio
from contextlib import contextmanager
import json
import re
import time
from dataclasses import dataclass, replace
from posixpath import basename, dirname, splitext

import httpx

from .organizer_rules import Clues, Review, TMDB_TAG, category_field, name_key


AI_TIMEOUT_REVIEW = 'AI 识别超时，待核对'


class LookupError(Exception):
    pass


@dataclass
class LookupResult:
    state: str = 'failed'
    http_status: int | None = None


class TMDB:
    def __init__(self, http, config, rules, *, store=None, profile_id=1, run_id=None, preview=False):
        self.http, self.config, self.rules = http, config, rules
        self.cache = {}
        self.store = store
        self.profile_id, self.run_id, self.preview = profile_id, run_id, preview

    @contextmanager
    def log_call(self, provider, operation, filename):
        result = LookupResult()
        call_id = None
        if self.store is not None:
            call_id = self.store.execute('''INSERT INTO organizer_lookup_calls
                (profile_id,run_id,preview,provider,operation,filename,started) VALUES (?,?,?,?,?,?,?)''',
                                         (self.profile_id, self.run_id, self.preview, provider, operation,
                                          filename, time.time())).lastrowid
        start = time.monotonic()
        try:
            yield result
        except asyncio.CancelledError:
            result.state = 'interrupted'
            raise
        finally:
            if call_id is not None:
                self.store.execute('UPDATE organizer_lookup_calls SET state=?,http_status=?,elapsed_ms=? WHERE id=?',
                                   (result.state, result.http_status, round((time.monotonic() - start) * 1000), call_id))

    async def request(self, path, filename='', *, expected_id=None, **parameters):
        token = self.config['tmdb_token']
        headers = {}
        if re.fullmatch(r'[a-fA-F0-9]{32}', token):
            parameters['api_key'] = token
        else:
            headers['Authorization'] = 'Bearer ' + token
        parameters['language'] = 'zh-CN'
        key = path, tuple(parameters.items())
        if key in self.cache:
            return self.cache[key]
        with self.log_call('tmdb', path, filename) as result:
            try:
                response = await self.http.get('https://api.themoviedb.org/3' + path, params=parameters, headers=headers)
                result.http_status = response.status_code
                if response.status_code == 404:
                    result.state = 'no_result'
                    return None
                if not response.is_success:
                    result.state = 'http_error'
                    raise LookupError(f'TMDB 请求失败（HTTP {response.status_code}）')
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError
            except httpx.HTTPError as error:
                result.state = 'timeout' if isinstance(error, httpx.TimeoutException) else 'network_error'
                raise LookupError('连接 TMDB 失败或超时') from None
            except ValueError:
                result.state = 'invalid_response'
                raise LookupError('TMDB 返回格式无法识别') from None
            if expected_id is not None and data.get('id') != expected_id:
                result.state = 'invalid_response'
                raise LookupError('TMDB 详情编号与请求不一致')
            result.state = 'no_result' if path.startswith('/search/') and not data.get('results') else 'success'
        self.cache[key] = data
        return data

    @staticmethod
    def names(item, kind):
        fields = ('title', 'original_title') if kind == 'movie' else ('name', 'original_name')
        return {name_key(item[k]) for k in fields if isinstance(item.get(k), str) and item[k]}

    @staticmethod
    def year(item, kind):
        date = item.get('release_date' if kind == 'movie' else 'first_air_date') or ''
        return int(date[:4]) if isinstance(date, str) and date[:4].isdigit() else None

    async def match(self, clues, filename=''):
        kinds = [clues.kind] if clues.kind else ['movie', 'tv']
        if clues.tmdb:
            results = []
            for kind in kinds:
                data = await self.detail(kind, clues.tmdb, filename)
                if data:
                    results.append((kind, clues.tmdb, data))
            if len(results) == 1:
                return results[0][:2]
            confirmed = [(kind, fid) for kind, fid, data in results
                         if name_key(clues.title) in self.names(data, kind)
                         and (clues.year is None or clues.year == self.year(data, kind))]
            if len(confirmed) == 1:
                return confirmed[0]
            raise Review('标注的 TMDB 编号无法唯一核实媒体类型')

        if not name_key(clues.title):
            raise Review('文件名和目录未提供明确的作品名')
        matches = set()
        for kind in kinds:
            year_field = 'year' if kind == 'movie' else 'first_air_date_year'
            args = {year_field: clues.year} if clues.year is not None else {}
            data = await self.request('/search/' + kind, filename, query=clues.title, **args)
            if not data:
                continue
            for item in data.get('results', []):
                fid = item.get('id')
                if (type(fid) is int and (kind, fid) not in self.rules.blacklist
                        and name_key(clues.title) in self.names(item, kind)
                        and (clues.year is None or clues.year == self.year(item, kind))):
                    matches.add((kind, fid))
        if len(matches) != 1:
            raise Review('TMDB 暂无唯一的同名同年匹配' if clues.year else 'TMDB 暂无唯一的同名匹配')
        return matches.pop()

    async def detail(self, kind, fid, filename=''):
        if (kind, fid) in self.rules.blacklist:
            return None
        fields = {category_field(key) for _, fields in self.rules.categories[kind] for key, _ in fields}
        extra = []
        if fields & {'include_keywords', 'keyword_ids'}:
            extra.append('keywords')
        if fields & {'series_actors', 'series_directors'}:
            extra.append('credits')
        parameters = {'append_to_response': ','.join(extra)} if extra else {}
        return await self.request(f'/{kind}/{fid}', filename, expected_id=fid, **parameters)

    async def recognize(self, file):
        source = file.path
        parent = basename(dirname(source))
        ancestor = basename(dirname(dirname(source)))
        stem = splitext(file.name)[0]
        clues = self.rules.name_rules(stem, parent)
        ancestor_ids = {int(value) for value in TMDB_TAG.findall(ancestor)}
        if clues.tmdb:
            ancestor_ids.add(clues.tmdb)
        if len(ancestor_ids) > 1:
            raise Review('作品目录和文件给出了不同的 TMDB 编号')
        if ancestor_ids:
            clues = replace(clues, tmdb=next(iter(ancestor_ids)))
        if not clues.title:
            clues = replace(clues, title=self.rules.name_rules(ancestor).title)
        try:
            kind, fid = await self.match(clues, file.name)
        except Review:
            if not self.config.get('ai_url') or clues.tmdb:
                raise
            suggested = await self.ai(file.name, parent, ancestor, '补全片名线索')
            clues = replace(suggested, season=clues.season if clues.episodes else suggested.season,
                            episodes=clues.episodes or suggested.episodes)
            if clues.episodes:
                clues = replace(clues, kind='tv')
            kind, fid = await self.match(clues, file.name)

        clues = replace(clues, kind=kind, tmdb=fid)
        if kind == 'tv':
            if not clues.episodes or clues.season is None:
                if self.config.get('ai_url'):
                    proposed = await self.ai(file.name, parent, ancestor, '补全季集线索')
                    clues = replace(clues, season=proposed.season, episodes=proposed.episodes)
                if not clues.episodes or clues.season is None:
                    raise Review('已核实剧名，季集尚未识别')
            clues = self.rules.remap(clues)
            fid = clues.tmdb
            season = await self.request(f'/tv/{fid}/season/{clues.season}', file.name)
            if not season or not set(clues.episodes) <= {e.get('episode_number') for e in season.get('episodes', [])}:
                raise Review('季集在 TMDB 上未能核实')
        elif clues.episodes:
            raise Review('文件名包含季集，但识别成了电影')

        detail = await self.detail(kind, fid, file.name)
        if not detail:
            raise Review('作品在 TMDB 上不可用或命中识别黑名单')
        override = self.rules.overrides.get((kind, fid), {})
        title_key = 'title' if kind == 'movie' else 'name'
        original_key = 'original_title' if kind == 'movie' else 'original_name'
        title = override.get('title') or detail.get(title_key)
        year = override.get('year') or self.year(detail, kind)
        if not isinstance(title, str) or not title.strip() or not year:
            raise Review('TMDB 详情缺少正式名称或年份')
        allowed = ('genres', 'keywords', 'original_language', 'origin_country', 'production_countries', 'status')
        media = {**detail, **{k: override[k] for k in allowed if k in override},
                 'title': title, 'original_title': override.get('original_title') or detail.get(original_key) or title,
                 'year': year, 'id': fid}
        return clues, media

    async def ai(self, filename, parent, ancestor, operation='文件名辅助识别'):
        config = self.config
        prompt = ('根据影视文件名和目录名提取作品标题与季集。仅返回 JSON，字段为 '
                  'title（作品名）、year（年份整数或 null）、media_type（movie 或 tv）、'
                  'season（季号整数或 null）、episodes（集号整数列表）。无法确定的值留空，禁止猜测 TMDB 编号。')
        headers = {'Authorization': 'Bearer ' + config['ai_token']} if config.get('ai_token') else {}
        content = json.dumps({'filename': filename, 'directory': parent, 'parent': ancestor}, ensure_ascii=False)
        with self.log_call('ai', operation, filename) as result:
            try:
                response = await self.http.post(config['ai_url'], headers=headers, json={
                    'model': config['ai_model'], 'temperature': 0,
                    'messages': [{'role': 'system', 'content': prompt}, {'role': 'user', 'content': content}],
                })
                result.http_status = response.status_code
                if not response.is_success:
                    result.state = 'http_error'
                    raise LookupError(f'AI 文件名识别失败（HTTP {response.status_code}）')
                answer = response.json()['choices'][0]['message']['content'].strip()
                data = json.loads(re.sub(r'^\x60{3}(?:json)?\s*|\s*\x60{3}$', '', answer))
                title, kind = data['title'].strip(), data['media_type']
                year, season, episodes = data.get('year'), data.get('season'), data.get('episodes') or []
                if (not title or len(title) > 255 or kind not in ('movie', 'tv') or not isinstance(episodes, list)
                        or (year is not None and (type(year) is not int or not 1888 <= year <= 2049))
                        or (season is not None and (type(season) is not int or not 0 <= season <= 999))
                        or any(type(ep) is not int or not 1 <= ep <= 9999 for ep in episodes)
                        or (episodes and episodes != list(range(episodes[0], episodes[-1]+1)))):
                    raise ValueError
            except httpx.TimeoutException:
                result.state = 'timeout'
                raise Review(AI_TIMEOUT_REVIEW) from None
            except httpx.HTTPError:
                result.state = 'network_error'
                raise LookupError('连接 AI 识别服务失败或超时') from None
            except (AttributeError, IndexError, KeyError, TypeError, ValueError):
                result.state = 'invalid_response'
                raise Review('AI 未提供可核实的文件名识别结果') from None
            result.state = 'success'
        return Clues(title, year, kind, None, season, tuple(episodes))

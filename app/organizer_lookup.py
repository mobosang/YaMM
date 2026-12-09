import asyncio
from contextlib import contextmanager
import json
import re
import time
from dataclasses import dataclass, replace
from email.utils import parsedate_to_datetime
from posixpath import basename, dirname, splitext
from time import monotonic

import httpx

from .organizer_rules import Clues, Review, SEASON, TMDB_TAG, category_field, name_key, parse_name


AI_TIMEOUT_REVIEW = 'AI 识别超时，待核对'
MAX_CALL_DETAIL_CHARS = 16000
MOVIE_DIRECTORY_NAMES = {'电影', 'movie', 'movies', 'movie电影', 'movies电影', '电影movie', '电影movies'}
TV_DIRECTORY_NAMES = {'电视剧', '剧集', 'tv', 'tvshow', 'tvshows', 'tvseries', 'tvdrama', 'tvdramas',
                      'tv电视剧', 'tvdrama电视剧', 'tvseries电视剧'}


def _truncate_detail(value, limit=MAX_CALL_DETAIL_CHARS):
    if value is None:
        return ''
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, indent=2)
    return text if len(text) <= limit else text[:limit] + '\n…（已截断）'


def _summarize_tmdb_response(path, data):
    if not isinstance(data, dict):
        return _truncate_detail(data)
    if path.startswith('/search/'):
        results = data.get('results') or []
        summary = {
            'total_results': data.get('total_results', len(results)),
            'results': [{
                'id': item.get('id'),
                'title': item.get('title') or item.get('name') or '',
                'original_title': item.get('original_title') or item.get('original_name') or '',
                'date': item.get('release_date') or item.get('first_air_date') or '',
            } for item in results[:10] if isinstance(item, dict)],
        }
        return _truncate_detail(summary)
    summary = {k: data[k] for k in ('id', 'title', 'name', 'original_title', 'original_name',
                                    'release_date', 'first_air_date', 'number_of_seasons', 'season_number')
               if k in data}
    if isinstance(data.get('episodes'), list):
        summary['episodes_count'] = len(data['episodes'])
        summary['episode_numbers'] = [ep.get('episode_number') for ep in data['episodes'][:50] if isinstance(ep, dict)]
    return _truncate_detail(summary or data)


class LookupError(Exception):
    pass


@dataclass
class LookupResult:
    state: str = 'failed'
    http_status: int | None = None
    request_payload: str = ''
    response_detail: str = ''


class TMDBRequestPool:
    def __init__(self):
        self.next_credential = 0
        self.limited_until = 0.0
        self.rejected_until = {}

    async def acquire(self, tokens):
        while (delay := self.limited_until - monotonic()) > 0:
            await asyncio.sleep(delay)
        now = monotonic()
        self.rejected_until = {token: until for token, until in self.rejected_until.items() if until > now}
        for offset in range(len(tokens)):
            index = (self.next_credential + offset) % len(tokens)
            token = tokens[index]
            if token not in self.rejected_until:
                self.next_credential = (index + 1) % len(tokens)
                return token
        raise LookupError('TMDB 凭据暂不可用，请检查配置')

    def reject(self, token):
        self.rejected_until[token] = monotonic() + 60

    def back_off(self, retry_after):
        try:
            delay = int(retry_after)
        except (TypeError, ValueError):
            try:
                delay = parsedate_to_datetime(retry_after or '').timestamp() - time.time()
            except (TypeError, ValueError, OSError, OverflowError):
                delay = 5
        # The server may limit the account or network, so all credentials share the pause.
        self.limited_until = max(self.limited_until, monotonic() + max(1, delay))


class TMDB:
    def __init__(self, http, config, rules, *, store=None, profile_id=1, run_id=None, preview=False, pool=None,
                 strm_plan_id=None):
        self.http, self.config, self.rules = http, config, rules
        self.pool = pool if pool is not None else TMDBRequestPool()
        self.cache = {}
        self.series_cache = {}
        self.ai_folder_cache = {}
        self.evidence_cache = {}
        self.store = store
        self.profile_id, self.run_id, self.preview = profile_id, run_id, preview
        self.strm_plan_id = strm_plan_id

    def ai_providers(self):
        providers = []
        raw = self.config.get('ai_providers')
        if isinstance(raw, list) and raw:
            for idx, item in enumerate(raw, 1):
                if isinstance(item, dict) and item.get('url') and item.get('model'):
                    providers.append({
                        'name': item.get('name') or f'AI #{idx}',
                        'url': item['url'],
                        'model': item['model'],
                        'token': item.get('token') or '',
                    })
        if not providers and self.config.get('ai_url') and self.config.get('ai_model'):
            providers.append({
                'name': 'AI #1',
                'url': self.config['ai_url'],
                'model': self.config['ai_model'],
                'token': self.config.get('ai_token') or '',
            })
        return providers

    def has_ai(self):
        return bool(self.ai_providers())

    def ai_timeout(self):
        raw = self.config.get('ai_timeout')
        if isinstance(raw, int) and not isinstance(raw, bool):
            return max(5, min(300, raw))
        return 30

    @contextmanager
    def log_call(self, provider, operation, filename, *, credential_mask=''):
        result = LookupResult()
        call_id = None
        if self.store is not None:
            call_id = self.store.execute('''INSERT INTO organizer_lookup_calls
                (profile_id,run_id,preview,provider,operation,filename,started,credential_mask,strm_plan_id)
                VALUES (?,?,?,?,?,?,?,?,?)''',
                                         (self.profile_id, self.run_id, self.preview, provider, operation,
                                          filename, time.time(), credential_mask, self.strm_plan_id)).lastrowid
        start = time.monotonic()
        try:
            yield result
        except asyncio.CancelledError:
            result.state = 'interrupted'
            raise
        finally:
            if call_id is not None:
                self.store.execute(
                    'UPDATE organizer_lookup_calls SET state=?,http_status=?,elapsed_ms=?,request_payload=?,response_detail=? WHERE id=?',
                    (result.state, result.http_status, round((time.monotonic() - start) * 1000),
                     _truncate_detail(result.request_payload), _truncate_detail(result.response_detail), call_id),
                )

    async def request(self, path, filename='', *, expected_id=None, language='zh-CN', **parameters):
        parameters.pop('api_key', None)
        parameters['language'] = language
        key = path, tuple(parameters.items())
        if key in self.cache:
            return self.cache[key]
        tokens = tuple(item['token'] for item in self.config.get('tmdb_credentials') or () if item.get('token'))
        if not tokens and self.config.get('tmdb_token'):
            tokens = (self.config['tmdb_token'],)
        if not tokens:
            raise LookupError('请先配置 TMDB 凭据')
        retry = True
        for _ in range(len(tokens) + 1):
            token = await self.pool.acquire(tokens)
            params, headers = dict(parameters), {}
            if re.fullmatch(r'[a-fA-F0-9]{32}', token):
                params['api_key'] = token
            else:
                headers['Authorization'] = 'Bearer ' + token
            mask = f'{token[:4]}…{token[-4:]}' if len(token) > 8 else '••••'
            with self.log_call('tmdb', path, filename, credential_mask=mask) as result:
                result.request_payload = _truncate_detail({'path': path, 'params': parameters})
                try:
                    response = await self.http.get('https://api.themoviedb.org/3' + path, params=params, headers=headers)
                except httpx.HTTPError as error:
                    result.state = 'timeout' if isinstance(error, httpx.TimeoutException) else 'network_error'
                    result.response_detail = type(error).__name__
                    if not retry:
                        raise LookupError('连接 TMDB 失败或超时') from None
                else:
                    result.http_status = response.status_code
                    if response.status_code == 404:
                        result.state, result.response_detail = 'no_result', 'HTTP 404 Not Found'
                        self.cache[key] = None
                        return None
                    if response.status_code == 429:
                        result.state, result.response_detail = 'rate_limited', 'HTTP 429 Too Many Requests'
                        self.pool.back_off(response.headers.get('Retry-After'))
                        if retry:
                            retry = False
                            continue
                        raise LookupError('TMDB 请求限流，请稍后重试')
                    if not response.is_success:
                        result.state = 'http_error'
                        result.response_detail = _truncate_detail(response.text.replace(token, '〈已隐藏〉'))
                        if response.status_code == 401 and len(tokens) > 1:
                            self.pool.reject(token)
                            continue
                        raise LookupError(f'TMDB 请求失败（HTTP {response.status_code}）')
                    try:
                        data = response.json()
                        if not isinstance(data, dict):
                            raise ValueError
                    except ValueError:
                        result.state = 'invalid_response'
                        result.response_detail = _truncate_detail(response.text.replace(token, '〈已隐藏〉'))
                        raise LookupError('TMDB 返回格式无法识别') from None
                    result.response_detail = _summarize_tmdb_response(path, data).replace(token, '〈已隐藏〉')
                    if expected_id is not None and data.get('id') != expected_id:
                        result.state = 'invalid_response'
                        raise LookupError('TMDB 详情编号与请求不一致')
                    result.state = 'no_result' if path.startswith('/search/') and not data.get('results') else 'success'
                    self.cache[key] = data
                    return data
            retry = False
            await asyncio.sleep(0.5)
        raise LookupError('TMDB 凭据暂不可用，请检查配置')

    @staticmethod
    def names(item, kind):
        fields = ('title', 'original_title') if kind == 'movie' else ('name', 'original_name')
        return {name_key(item[k]) for k in fields if isinstance(item.get(k), str) and item[k]}

    @staticmethod
    def year(item, kind):
        date = item.get('release_date' if kind == 'movie' else 'first_air_date') or ''
        return int(date[:4]) if isinstance(date, str) and date[:4].isdigit() else None

    @staticmethod
    def directory_type(clues, source_path):
        if clues.kind or not source_path:
            return '', ()
        folders = dirname(source_path).split('/')
        directory_names = {name_key(folder) for folder in folders}
        movie = bool(directory_names & MOVIE_DIRECTORY_NAMES)
        tv = bool(directory_names & TV_DIRECTORY_NAMES) or any(
            SEASON.fullmatch(TMDB_TAG.sub('', folder).strip()) for folder in folders
        )
        if movie == tv or (movie and (clues.episodes or clues.season is not None)):
            return '', ()
        kind = 'movie' if movie else 'tv'
        hints = [clues]
        for folder in folders[-2:]:
            if str(clues.tmdb) not in TMDB_TAG.findall(folder):
                continue
            try:
                tagged = parse_name(folder)
            except Review:
                return '', ()
            if clues.year is not None and tagged.year is not None and clues.year != tagged.year:
                return '', ()
            if kind == 'movie' and (tagged.kind or tagged.season is not None):
                return '', ()
            hints.append(tagged)
        return kind, hints

    def matches_title_and_year(self, data, kind, hints):
        year = self.year(data, kind)
        names = self.names(data, kind) - {''}
        return year is not None and any(
            hint.year == year and any(name_key(title) in names for title in (hint.title, hint.en_title) if title)
            for hint in hints
        )

    async def match(self, clues, filename='', *, source_path=''):
        preferred_kind, directory_hints = self.directory_type(clues, source_path)
        kinds = [clues.kind] if clues.kind else ['movie', 'tv']
        if preferred_kind == 'tv':
            kinds.reverse()
        query_keys = []
        queries = []
        for raw_title in (clues.title, getattr(clues, 'en_title', '')):
            key = name_key(raw_title)
            if key and key not in query_keys:
                query_keys.append(key)
                queries.append(raw_title)

        if clues.tmdb:
            results = []
            for kind in kinds:
                data = await self.detail(kind, clues.tmdb, filename)
                if data:
                    if kind == preferred_kind and self.matches_title_and_year(data, kind, directory_hints):
                        return kind, clues.tmdb
                    results.append((kind, clues.tmdb, data))
            if len(results) == 1:
                return results[0][:2]
            confirmed = [(kind, fid) for kind, fid, data in results
                         if any(k in self.names(data, kind) for k in query_keys)
                         and (clues.year is None or clues.year == self.year(data, kind))]
            if len(confirmed) == 1:
                return confirmed[0]
            if clues.year is not None:
                by_year = [(kind, fid) for kind, fid, data in results if clues.year == self.year(data, kind)]
                if len(by_year) == 1:
                    return by_year[0]
            if len(results) > 1 and self.has_ai():
                picked = await self.ai_disambiguate(filename, clues, results)
                if picked is not None:
                    return picked
            raise Review('标注的 TMDB 编号无法唯一核实媒体类型')

        if not query_keys:
            raise Review('文件名和目录未提供明确的作品名')

        scored = {}
        candidate_items = {}
        fuzzy_items = {}

        async def search_and_score(use_year):
            for kind in kinds:
                year_field = 'year' if kind == 'movie' else 'first_air_date_year'
                args = {year_field: clues.year} if (use_year and clues.year is not None) else {}
                for query in queries:
                    data = await self.request('/search/' + kind, filename, query=query, **args)
                    if not data:
                        continue
                    for item in data.get('results', []):
                        fid = item.get('id')
                        if type(fid) is not int or (kind, fid) in self.rules.blacklist:
                            continue
                        item_year = self.year(item, kind)
                        if (clues.year is None or item_year is None or abs(item_year - clues.year) <= 1) and (kind, fid) not in fuzzy_items:
                            fuzzy_items[(kind, fid)] = item
                        item_names = self.names(item, kind)
                        matched_keys = [k for k in query_keys if k in item_names]
                        if not matched_keys:
                            continue
                        score = 100
                        if len(matched_keys) >= 2:
                            score += 50
                        if clues.year is not None:
                            if item_year == clues.year:
                                score += 40
                            elif not use_year and item_year is not None and abs(item_year - clues.year) == 1:
                                score += 15
                            else:
                                continue
                        prev = scored.get((kind, fid), -1)
                        if score > prev:
                            scored[(kind, fid)] = score
                            candidate_items[(kind, fid)] = item
                if kind == preferred_kind and len(candidate_items) == 1:
                    item = next(iter(candidate_items.values()))
                    if self.matches_title_and_year(item, kind, directory_hints):
                        return

        await search_and_score(use_year=True)
        if not scored and clues.year is not None:
            await search_and_score(use_year=False)

        if not scored:
            if fuzzy_items and self.has_ai():
                top = [(k, fid, item) for (k, fid), item in list(fuzzy_items.items())[:6]]
                picked = await self.ai_disambiguate(filename, clues, top)
                if picked is not None:
                    return picked
            raise Review('TMDB 暂无唯一的同名同年匹配' if clues.year else 'TMDB 暂无唯一的同名匹配')
        ranked = sorted(scored.items(), key=lambda pair: pair[1], reverse=True)
        if len(ranked) == 1 or ranked[0][1] - ranked[1][1] >= 30:
            return ranked[0][0]
        if self.has_ai():
            top = [(k, fid, candidate_items[(k, fid)]) for (k, fid), _ in ranked[:6]]
            picked = await self.ai_disambiguate(filename, clues, top)
            if picked is not None:
                return picked
        raise Review('TMDB 暂无唯一的同名同年匹配' if clues.year else 'TMDB 暂无唯一的同名匹配')

    async def detail(self, kind, fid, filename='', *, language='zh-CN'):
        if (kind, fid) in self.rules.blacklist:
            return None
        fields = {category_field(key) for _, fields in self.rules.categories[kind] for key, _ in fields}
        extra = []
        if language == 'zh-CN':
            if fields & {'include_keywords', 'keyword_ids'}:
                extra.append('keywords')
            if fields & {'series_actors', 'series_directors'}:
                extra.append('credits')
        parameters = {'append_to_response': ','.join(extra)} if extra else {}
        return await self.request(f'/{kind}/{fid}', filename, expected_id=fid, language=language, **parameters)

    async def english_title(self, kind, fid, filename=''):
        """Fetch TMDB en-US title for Guangya 166 name-rejection fallback."""
        if kind not in ('movie', 'tv') or not fid or not self.config.get('tmdb_token'):
            return ''
        data = await self.request(f'/{kind}/{fid}', filename, expected_id=fid, language='en-US')
        if not data:
            return ''
        title = data.get('title' if kind == 'movie' else 'name') or ''
        return title.strip() if isinstance(title, str) else ''

    def invalidate_evidence(self, series_folder):
        self.evidence_cache.pop(series_folder, None)

    def record_confirmed_evidence(self, series_folder, record_id, source, kind, tmdb_id):
        if not series_folder or series_folder.count('/') < 3 or type(tmdb_id) is not int or tmdb_id <= 0:
            return
        cached = self.evidence_cache.get(series_folder)
        if cached is not None:
            sig, parsed = cached
            if not any(item[0] == record_id for item in parsed):
                parsed.append((record_id, source, kind, tmdb_id))
                max_id, count = sig
                self.evidence_cache[series_folder] = ((max(max_id, record_id), count + 1), parsed)

    def sibling_series_evidence(self, series_folder, current_source):
        """Find unanimous confirmed TV TMDB ID from sibling records in the same profile & show subfolder."""
        if self.store is None or series_folder.count('/') < 3:
            return None
        prefix = series_folder.rstrip('/') + '/'
        upper = prefix[:-1] + '0'  # '/' is ASCII 47, '0' is ASCII 48; enables index range scan
        sig_row = self.store.rows(
            """SELECT COALESCE(MAX(id), 0) AS max_id, COUNT(*) AS cnt FROM organizer_files
               WHERE profile_id=? AND state IN ('done','retired') AND source>=? AND source<?""",
            (self.profile_id, prefix, upper),
        )[0]
        sig = (sig_row['max_id'], sig_row['cnt'])
        cached = self.evidence_cache.get(series_folder)
        if cached is None or cached[0] != sig:
            rows = self.store.rows(
                """SELECT id, source, destination, plan FROM organizer_files
                   WHERE profile_id=? AND state IN ('done','retired') AND plan!=''
                     AND source>=? AND source<?
                   ORDER BY id""",
                (self.profile_id, prefix, upper),
            )
            parsed = []
            for row in rows:
                try:
                    plan = json.loads(row['plan'])
                except (ValueError, TypeError):
                    continue
                tmdb_id = plan.get('tmdb')
                if type(tmdb_id) is not int or tmdb_id <= 0:
                    continue
                kind = plan.get('kind')
                if not kind:
                    dest_parent = basename(dirname(row['destination'] or ''))
                    kind = 'tv' if SEASON.fullmatch(dest_parent) else 'movie'
                parsed.append((row['id'], row['source'], kind, tmdb_id))
            self.evidence_cache[series_folder] = (sig, parsed)
        else:
            parsed = cached[1]
        tmdb_ids = set()
        evidence_ids = []
        for row_id, row_source, kind, tmdb_id in parsed:
            if row_source == current_source:
                continue
            if kind != 'tv':
                # Mixed movie/TV batch in the same folder: do not reuse.
                return None
            tmdb_ids.add(tmdb_id)
            evidence_ids.append(row_id)
        if len(tmdb_ids) != 1:
            return None
        return {'tmdb': tmdb_ids.pop(), 'records': evidence_ids}

    async def recognize(self, file):
        source = file.path
        parent_dir = dirname(source)
        parent = basename(parent_dir)
        ancestor_dir = dirname(parent_dir)
        ancestor = basename(ancestor_dir)
        stem = splitext(file.name)[0]
        clues = self.rules.name_rules(stem, parent, ancestor)
        raw_title = clues.title or ''
        raw_title_key = name_key(raw_title)
        is_season_folder = bool(SEASON.fullmatch(TMDB_TAG.sub('', parent).strip()))
        series_folder = ancestor_dir if is_season_folder else parent_dir
        # Only use folder-level series cache for nested show folders (not the top-level inbox).
        can_cache_series = series_folder.count('/') >= 3
        folder_alias_raw = TMDB_TAG.sub('', basename(series_folder)).strip() if can_cache_series else ''
        folder_alias_key = name_key(folder_alias_raw)
        folder_driven_file = can_cache_series and bool(folder_alias_key) and (raw_title_key == folder_alias_key or not raw_title_key)
        reused_evidence = None
        memory_hit = None
        used_ai = False
        verified_season = False
        cached_series = self.series_cache.get(series_folder) if (can_cache_series and clues.episodes and not clues.tmdb) else None
        if cached_series and (not raw_title_key or raw_title_key in cached_series['names']):
            kind, fid = 'tv', cached_series['tmdb']
            ev = self.sibling_series_evidence(series_folder, source)
            if ev and ev['tmdb'] == fid:
                reused_evidence = {'records': ev['records'], 'tmdb': fid,
                                   'season': clues.season if clues.season is not None else 1,
                                   'episodes': list(clues.episodes)}
        else:
            try:
                kind, fid = await self.match(clues, file.name, source_path=source)
            except Review:
                if clues.tmdb:
                    raise
                # 1. Before calling AI, try reusing unanimous confirmed sibling TV TMDB ID in the same show folder.
                evidence = self.sibling_series_evidence(series_folder, source) if (can_cache_series and clues.episodes) else None
                if evidence is not None:
                    candidate = replace(
                        clues, kind='tv', tmdb=evidence['tmdb'],
                        season=clues.season if clues.season is not None else 1,
                    )
                    remapped = self.rules.remap(candidate)
                    season_data = await self.request(f'/tv/{remapped.tmdb}/season/{remapped.season}', file.name)
                    if season_data and set(remapped.episodes) <= {e.get('episode_number') for e in season_data.get('episodes', [])}:
                        clues = remapped
                        kind, fid = 'tv', remapped.tmdb
                        verified_season = True
                        reused_evidence = {
                            'records': evidence['records'],
                            'tmdb': fid,
                            'season': clues.season,
                            'episodes': list(clues.episodes),
                        }
                # 2. Persistent RAG / alias memory recall (cross-scan, cross-folder, survives restarts).
                if reused_evidence is None and self.store is not None:
                    kind_hint = 'tv' if clues.episodes else clues.kind
                    recalled = self.store.recall_name_memory([raw_title_key, folder_alias_key], kind_hint=kind_hint)
                    if recalled is not None:
                        if recalled['media_type'] == 'tv' and clues.episodes:
                            candidate = replace(
                                clues, kind='tv', tmdb=recalled['tmdb_id'],
                                season=clues.season if clues.season is not None else 1,
                            )
                            remapped = self.rules.remap(candidate)
                            season_data = await self.request(f'/tv/{remapped.tmdb}/season/{remapped.season}', file.name)
                            if season_data and set(remapped.episodes) <= {e.get('episode_number') for e in season_data.get('episodes', [])}:
                                clues = remapped
                                kind, fid = 'tv', remapped.tmdb
                                verified_season = True
                                memory_hit = recalled
                                if not self.preview:
                                    self.store.touch_name_memory(recalled['id'])
                        elif recalled['media_type'] == 'movie' and not clues.episodes:
                            kind, fid = 'movie', recalled['tmdb_id']
                            memory_hit = recalled
                            if not self.preview:
                                self.store.touch_name_memory(recalled['id'])
                # 3. Same-scan folder-level AI decode cache (prevents 01..05.mkv in same folder from repeating AI).
                if reused_evidence is None and memory_hit is None:
                    if not self.has_ai():
                        raise
                    ai_cache_key = (series_folder, parent, ancestor) if folder_driven_file else None
                    if ai_cache_key is not None and ai_cache_key in self.ai_folder_cache:
                        suggested = self.ai_folder_cache[ai_cache_key]
                    else:
                        rag_hints = self.store.retrieve_name_hints(
                            [raw_title_key, folder_alias_key],
                            kind_hint='tv' if clues.episodes else clues.kind,
                            limit=3,
                        ) if self.store is not None else []
                        suggested = await self.ai(file.name, parent, ancestor, '补全片名线索', memory_hints=rag_hints)
                        used_ai = True
                        if ai_cache_key is not None:
                            self.ai_folder_cache[ai_cache_key] = suggested
                    clues = replace(suggested, season=clues.season if clues.episodes else suggested.season,
                                    episodes=clues.episodes or suggested.episodes)
                    if clues.episodes:
                        clues = replace(clues, kind='tv')
                    kind, fid = await self.match(clues, file.name, source_path=source)

        clues = replace(clues, kind=kind, tmdb=fid)
        if kind == 'tv' and not verified_season:
            if not clues.episodes or clues.season is None:
                if self.has_ai():
                    proposed = await self.ai(file.name, parent, ancestor, '补全季集线索')
                    clues = replace(clues, season=proposed.season, episodes=proposed.episodes)
                if not clues.episodes or clues.season is None:
                    raise Review('已核实剧名，季集尚未识别')
            clues = self.rules.remap(clues)
            fid = clues.tmdb
            season = await self.request(f'/tv/{fid}/season/{clues.season}', file.name)
            if not season or not set(clues.episodes) <= {e.get('episode_number') for e in season.get('episodes', [])}:
                raise Review('季集在 TMDB 上未能核实')
        elif kind != 'tv' and clues.episodes:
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
        if reused_evidence is not None:
            media['reused_evidence'] = reused_evidence
        if memory_hit is not None:
            media['memory_hit'] = {
                'id': memory_hit['id'], 'raw_alias': memory_hit['raw_alias'],
                'title': memory_hit['title'], 'tmdb': memory_hit['tmdb_id'], 'mode': memory_hit['match_mode'],
            }
        if self.store is not None and not self.preview:
            canonical_key = name_key(title)
            en_title = getattr(clues, 'en_title', '') or ''
            source_tag = 'ai' if used_ai else 'verified'
            if raw_title_key and raw_title_key != canonical_key and (used_ai or reused_evidence is not None):
                self.store.remember_name(raw_title_key, raw_title, kind, fid, title, en_title, year, source_tag)
            if folder_alias_key and folder_alias_key != canonical_key and (used_ai or reused_evidence is not None):
                self.store.remember_name(folder_alias_key, folder_alias_raw, kind, fid, title, en_title, year, source_tag)
        if kind == 'tv' and can_cache_series:
            known_names = self.names(detail, 'tv') | {name_key(title), name_key(clues.title), raw_title_key}
            if getattr(clues, 'en_title', ''):
                known_names.add(name_key(clues.en_title))
            known_names.discard('')
            self.series_cache[series_folder] = {'tmdb': fid, 'names': known_names}
        return clues, media

    async def ai(self, filename, parent, ancestor, operation='文件名辅助识别', *, memory_hints=()):
        providers = self.ai_providers()
        if not providers:
            raise Review('尚未配置可用的 AI 识别服务')
        prompt = (
            '你是专业的影视与国漫媒体库命名识别助手。请根据给定的文件名、父目录和上层目录，还原并提取准确的影视作品信息。\n'
            '规则：\n'
            '1. 忽略字幕组/发布组前缀、分辨率(4K/2160p/1080p)、编码、HDR/杜比、音轨、双语/中字、流媒体平台等技术噪声。\n'
            '2. 主动破解中文网盘常见的防和谐混淆写法，绝对不要把乱码、偏旁、符号或 Emoji 原样留在 title 里：\n'
            '   - 去掉开头的单个大写拼音首字母分类前缀（可能带空格也可能紧贴片名，如 "B 不为..."、"C倉..."、"DDA..." 开头首字母）；\n'
            '   - 破解偏旁拆字、繁简同音字、拼音夹杂、符号/Emoji 谐音表意替换，并结合集数规模（如 EP98、S02E50 多为长篇国漫/热播剧）推断真实正式片名：\n'
            '     * 示例1："B 不为亻知的🥁🔟（2026）" + "10 4K.mkv" → title="不为人知的故事", year=2026, media_type="tv", season=1, episodes=[10]\n'
            '     * 示例2："C倉○🤮" + "EP98.4K.mp4"（倉→沧, ○圆→元, 🤮吐→图）→ title="沧元图", media_type="tv", season=1, episodes=[98]\n'
            '     * 示例3："DDA🐷崽" + "S02E50.4K.mp4"（D前缀, DA→大, 🐷猪→主, 崽→宰）→ title="大主宰", media_type="tv", season=2, episodes=[50]\n'
            '     * 示例4："D鬥锣DA🦌2"（D前缀, 鬥锣→斗罗, DA→大, 🦌鹿→陆）→ title="斗罗大陆2 绝世唐门", media_type="tv"\n'
            '   - 去掉更新集数 Emoji 标记（如 🔟、1️⃣0️⃣、更至10、全24集），不要把它们当成片名的一部分；\n'
            '   - 将缩写、俗称或港台译名还原为 TMDB 官方简体中文正式片名填入 title，英文/原语言片名填入 en_title（无则留空字符串）。\n'
            '3. 区分电影续集（如“流浪地球2”是 movie）与剧集分季（如“第二季”是 tv 且 season=2）；SP/OVA/OAD 归入 season=0。\n'
            '4. 若文件位于作品目录下且文件名仅为纯数字集号（如 "10 4K.mkv"、"01.mkv"）或仅有集号（如 "EP98.4K.mp4"），判定为 media_type="tv"，未明确标注季号时默认 season=1。\n'
            '5. 若输入包含 memory_hints（历史已通过 TMDB 核实的还原参考），仅当当前文件名或目录明显是其中某条的变体或同一作品时直接采用其正式片名，否则忽略并独立判断。\n'
            '6. 仅返回严格 JSON，不要包含 Markdown 代码块或任何解释文字。字段固定为：'
            'title（字符串）、en_title（字符串）、year（4位年份整数或 null）、media_type（movie 或 tv）、'
            'season（季号整数或 null）、episodes（连续集号整数列表，电影为空列表 []）。禁止猜测 TMDB 编号。'
        )
        input_payload = {'filename': filename, 'directory': parent, 'parent': ancestor}
        if memory_hints:
            input_payload['memory_hints'] = list(memory_hints)
        content = json.dumps(input_payload, ensure_ascii=False)
        last_error = None
        for index, provider in enumerate(providers, 1):
            op_label = operation if len(providers) == 1 else f'{operation}（第{index}级 {provider["name"]}）'
            headers = {'Authorization': 'Bearer ' + provider['token']} if provider['token'] else {}
            with self.log_call('ai', op_label, filename) as result:
                result.request_payload = _truncate_detail({
                    'model': provider['model'],
                    'timeout_seconds': self.ai_timeout(),
                    'input': input_payload,
                })
                try:
                    response = await self.http.post(provider['url'], headers=headers, timeout=self.ai_timeout(), json={
                        'model': provider['model'], 'temperature': 0,
                        'messages': [{'role': 'system', 'content': prompt}, {'role': 'user', 'content': content}],
                    })
                    result.http_status = response.status_code
                    if not response.is_success:
                        result.state = 'http_error'
                        result.response_detail = _truncate_detail(response.text)
                        last_error = LookupError(f'AI 文件名识别失败（HTTP {response.status_code}）')
                        continue
                    body = response.json()
                    msg = body['choices'][0]['message']
                    answer = msg['content'].strip()
                    reasoning = (msg.get('reasoning_content') or msg.get('reasoning') or '').strip() if isinstance(msg, dict) else ''
                    result.response_detail = _truncate_detail(
                        {'content': answer, 'reasoning': reasoning} if reasoning else answer
                    )
                    data = json.loads(re.sub(r'^\x60{3}(?:json)?\s*|\s*\x60{3}$', '', answer))
                    title, kind = data['title'].strip(), data['media_type']
                    en_title = (data.get('en_title') or '').strip() if isinstance(data.get('en_title'), str) else ''
                    year, season, episodes = data.get('year'), data.get('season'), data.get('episodes') or []
                    if (not title or len(title) > 255 or len(en_title) > 255 or kind not in ('movie', 'tv')
                            or not isinstance(episodes, list)
                            or (year is not None and (type(year) is not int or not 1888 <= year <= 2049))
                            or (season is not None and (type(season) is not int or not 0 <= season <= 999))
                            or any(type(ep) is not int or not 1 <= ep <= 9999 for ep in episodes)
                            or (episodes and episodes != list(range(episodes[0], episodes[-1]+1)))):
                        raise ValueError
                    if kind == 'tv' and episodes and season is None:
                        season = 1
                except httpx.TimeoutException:
                    result.state = 'timeout'
                    result.response_detail = f'请求超时（超过 {self.ai_timeout()} 秒）'
                    last_error = Review(AI_TIMEOUT_REVIEW)
                    continue
                except httpx.HTTPError as error:
                    result.state = 'network_error'
                    result.response_detail = str(error) or type(error).__name__
                    last_error = LookupError('连接 AI 识别服务失败或超时')
                    continue
                except (AttributeError, IndexError, KeyError, TypeError, ValueError):
                    result.state = 'invalid_response'
                    if not result.response_detail:
                        result.response_detail = _truncate_detail(response.text if 'response' in locals() else '返回格式异常')
                    last_error = Review('AI 未提供可核实的文件名识别结果')
                    continue
                result.state = 'success'
            return Clues(title, year, kind, None, season, tuple(episodes), en_title)
        raise last_error or Review('AI 未提供可核实的文件名识别结果')

    async def ai_disambiguate(self, filename, clues, candidates):
        """Ask AI to verify/pick one TMDB candidate; only failover to next AI if previous service is unavailable."""
        providers = self.ai_providers()
        if not providers:
            return None
        allowed = {(kind, fid) for kind, fid, _ in candidates}
        choices = [{
            'media_type': kind,
            'id': fid,
            'title': item.get('title' if kind == 'movie' else 'name') or '',
            'original_title': item.get('original_title' if kind == 'movie' else 'original_name') or '',
            'year': self.year(item, kind),
            'overview': (item.get('overview') or '')[:120],
        } for kind, fid, item in candidates]
        prompt = (
            '你是影视媒体库核验与消歧助手。TMDB 搜索返回了候选列表（可能是跨语种译名/音译差异导致的单条近似候选，也可能是多个同名候选）。'
            '请结合文件名与已提取线索，判断 candidates 中是否存在唯一匹配的作品（需核对中/英/日/韩译名或音译、年份与电影/剧集类型）。'
            '仅返回严格 JSON：{"media_type": "movie" 或 "tv" 或 null, "id": 候选整数id 或 null}。'
            '若无法确认匹配，两者都返回 null，严禁编造不在列表中的 id。'
        )
        payload = {
            'filename': filename,
            'clues': {'title': clues.title, 'en_title': getattr(clues, 'en_title', ''),
                      'year': clues.year, 'kind': clues.kind, 'season': clues.season, 'episodes': list(clues.episodes)},
            'candidates': choices,
        }
        user_content = json.dumps(payload, ensure_ascii=False)
        for index, provider in enumerate(providers, 1):
            op_label = 'TMDB 多候选消歧' if len(providers) == 1 else f'TMDB 多候选消歧（第{index}级 {provider["name"]}）'
            headers = {'Authorization': 'Bearer ' + provider['token']} if provider['token'] else {}
            with self.log_call('ai', op_label, filename) as result:
                result.request_payload = _truncate_detail({
                    'model': provider['model'],
                    'timeout_seconds': self.ai_timeout(),
                    'input': payload,
                })
                try:
                    response = await self.http.post(provider['url'], headers=headers, timeout=self.ai_timeout(), json={
                        'model': provider['model'], 'temperature': 0,
                        'messages': [{'role': 'system', 'content': prompt}, {'role': 'user', 'content': user_content}],
                    })
                    result.http_status = response.status_code
                    if not response.is_success:
                        result.state = 'http_error'
                        result.response_detail = _truncate_detail(response.text)
                        continue
                    body = response.json()
                    msg = body['choices'][0]['message']
                    answer = msg['content'].strip()
                    reasoning = (msg.get('reasoning_content') or msg.get('reasoning') or '').strip() if isinstance(msg, dict) else ''
                    result.response_detail = _truncate_detail(
                        {'content': answer, 'reasoning': reasoning} if reasoning else answer
                    )
                    data = json.loads(re.sub(r'^\x60{3}(?:json)?\s*|\s*\x60{3}$', '', answer))
                    if not isinstance(data, dict) or 'media_type' not in data or 'id' not in data:
                        raise ValueError
                except httpx.TimeoutException:
                    result.state = 'timeout'
                    result.response_detail = f'请求超时（超过 {self.ai_timeout()} 秒）'
                    continue
                except httpx.HTTPError as error:
                    result.state = 'network_error'
                    result.response_detail = str(error) or type(error).__name__
                    continue
                except (AttributeError, IndexError, KeyError, TypeError, ValueError):
                    result.state = 'invalid_response'
                    if not result.response_detail:
                        result.response_detail = _truncate_detail(response.text if 'response' in locals() else '返回格式异常')
                    continue
                picked = (data.get('media_type'), data.get('id'))
                if picked in allowed:
                    result.state = 'success'
                    return picked
                # Service is healthy and explicitly returned uncertain/unmatched: do NOT failover.
                result.state = 'no_result'
                return None
        return None

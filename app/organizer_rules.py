import math
import re
import unicodedata
from dataclasses import dataclass, replace
from posixpath import basename, dirname, splitext

import yaml

from .cd2 import path_segment


RULE_URLS = tuple('https://raw.githubusercontent.com/MuRongYun8/-/refs/heads/master/' + name for name in (
    'full_rules.yaml', 'naming-rules.yaml', 'quality-rules.yaml', 'tmdb_override',
))
RULE_FAMILIES = {
    'mr', 'mp', 'groups', 'streaming', 'region', 'naming', 'quality', 'tmdb_override', 'tmdb_blacklist',
}
RULE_SIZE = 512_000
TMDB_TAG = re.compile(r'[\[{](?:tmdbid|tmdb)[-=: ]+(\d+)[\]}]', re.I)
YEAR = re.compile(r'(?<!\w)(18[8-9]\d|19\d\d|20[0-4]\d)(?!\w)')
GLUED_CJK_YEAR = re.compile(r'(?<=[\u4e00-\u9fff])(19\d\d|20[0-4]\d)(?!\d)')
SEASON_EPISODE = re.compile(
    r'(?<![a-z0-9])S(\d{1,3})[ ._-]*E(\d{1,4})(?:[ ._]*(?:E|[-~]E?)(\d{1,4}))?(?!\d)', re.I)
X_EPISODE = re.compile(
    r'(?<![a-z0-9])(\d{1,2})x(\d{1,4})(?:[-~](\d{1,4}))?(?![a-z0-9])', re.I)
CN_DIGITS = {'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9, '十': 10}
SEASON = re.compile(r'(?:\bSeason[ ._-]*|\bS)(\d{1,3})(?!\d)|第\s*(\d{1,3}|[一二两三四五六七八九十]{1,3})\s*季', re.I)
CN_SEASON_GLUED_EP = re.compile(r'第\s*(\d{1,2}|[一二两三四五六七八九十]{1,3})\s*季\s*(\d{1,3})(?!\d)')
BILIBILI_EPISODE = re.compile(r'^\d{1,4}\s*[-_]\s*第\s*(\d{1,4})\s*[话話集期]')
SEQUEL_DASH_EP = re.compile(r'^([\u4e00-\u9fff]{2,12})([1-9])\s*[-_]\s*(\d{2,3})(?!\d)')
SEASON_RANGE = re.compile(r'(?:第|S)?\s*\d{1,3}\s*[-~至到]\s*(?:S)?\d{1,3}\s*季', re.I)
SEASON_QUALITY = re.compile(r'(?:[ ._-]+(?:[248]K|\d{3,4}p|UHD|HDR|SDR|DV|HEVC|10bit))+$', re.I)
WRAPPER_DIR = re.compile(r'^(?:合并电影版|电影版|正片|全集|高画质|中画质|低画质|原盘|4K|2160p|1080p|国语|粤语|双语)$', re.I)
EDITION = re.compile(r'花絮|先导片|先导PV|前瞻PV|纯享版|彩蛋|直播回放|陪看|加更版|衍生版|幕后特辑|番外篇|'
                     r'(?:第?[0-9一二三四五六七八九十百]+[期集话話]|(?:EP|E)\d+)[(【\[]?[上中下](?:半|部|篇|集|期|[)】\]]|$|[0-9])', re.I)
EPISODE = re.compile(r'第\s*(\d{1,4})(?:\s*[-~到至]\s*(\d{1,4}))?\s*[集话話]|(?<![a-z0-9])(?:EP|E)[ ._-]*(\d{1,4})(?:[-~](?:EP|E)?(\d{1,4}))?(?!\d)', re.I)
FANSUB_EPISODE = re.compile(r'(?:\s+-\s+|\[\s*)(\d{1,4})(?:v\d)?(?:\s*\]|\s+(?=\[|\(|\d{3,4}[pi]|4K|WEB|BDRip|BD|HD|END|完|$)|\s*$)', re.I)
LEADING_NUMERIC_EP = re.compile(r'^(\d{1,4})(?:v\d)?(?:\s*$|[\s._-]+(?:\d{3,4}[pi]|4K|UHD|WEB|Blu|BD|HDR|DV|DoVi|HEVC|H\.?26[45]|AAC|DDP|FLAC|高码|国语|中字))', re.I)
SPECIAL_EPISODE = re.compile(r'(?<![a-z0-9])(?:SP|OVA|OAD)[ ._-]*(\d{1,3})?(?![a-z0-9])', re.I)
SPECIAL_LABEL = re.compile(r'番[\s._·-]*外|特[\s._·-]*[别別][\s._·-]*篇')
NUMBERED_RELEASE = re.compile(
    r'(?P<number>[0-9]{1,3})(?:\s+(?P<caption>[^\s~\[\]][^~\[\]]*?))?'
    r'(?P<separator>~)?\s*(?P<tags>\[[^\]]+\](?:\s*\[[^\]]+\])*)')
EPISODE_DATE = re.compile(r'\[\d{4}[.-]\d{2}[.-]\d{2}\]')
EXTRA_TITLE = re.compile(r'片头|片尾|预告|番外|花絮|特典|特辑|特别篇|剧场版|\b(?:NC)?(?:OP|ED|PV|MV)\d*\b', re.I)
LEADING_TAGS = re.compile(r'^(?:\s*(?:\[[^\]]{1,64}\]|【[^】]{1,64}】))+\s*')
INLINE_TECH_BRACKETS = re.compile(r'[\[【][^\]】]*(?:杜比|视界|全景声|国语|粤语|配音|字幕|中字|双字|简繁|内封|内嵌|4K|2160p|1080p|HDR|SDR|DV|无台标|高码|修复|完整|未删减)[^\]】]*[\]】]', re.I)
LEADING_QUALITY_PIPE = re.compile(r'^(?:[248]K|\d{3,4}p|UHD|HD)(?:\s+(?:DV|DoVi|SDR|HDR10\+?|HDR|杜比视界|高码))*\s*[｜|]\s*', re.I)
LEADING_DECOR = re.compile(r'^[\u2600-\u27bf\U0001f000-\U0001ffff\ufe0f\s]+')
LEADING_INDEX_PREFIX = re.compile(r'^(?:\d{1,3}\.|[A-Z]\s+)(?=[\u4e00-\u9fff])')
CJK_DOT_OBFUSCATION = re.compile(r'(?:[\u4e00-\u9fff][.·]){2,}[\u4e00-\u9fff]')
TRAILING_GROUP = re.compile(r'-[A-Za-z0-9@._]{2,24}$')

_RUNTIME_TUNING: dict[str, re.Pattern | None] = {
    'noise_brackets': None,
    'wrapper_dirs': None,
    'edition_keywords': None,
}


def _compile_keyword_list(raw: str, *, fullmatch: bool = False, brackets: bool = False) -> re.Pattern | None:
    parts = [p.strip() for p in re.split(r'[,，\n|]+', raw or '') if p.strip()]
    if not parts:
        return None
    escaped = '|'.join(re.escape(p) for p in parts[:100])
    if brackets:
        return re.compile(rf'[\[【][^\]】]*(?:{escaped})[^\]】]*[\]】]', re.I)
    if fullmatch:
        return re.compile(rf'^(?:{escaped})$', re.I)
    return re.compile(rf'(?:{escaped})', re.I)


def set_runtime_tuning(config: dict | None):
    """Hot-reload extra noise tags, wrapper dirs, and edition keywords from SQLite settings."""
    cfg = config or {}
    _RUNTIME_TUNING['noise_brackets'] = _compile_keyword_list(str(cfg.get('extra_noise_tags') or ''), brackets=True)
    _RUNTIME_TUNING['wrapper_dirs'] = _compile_keyword_list(str(cfg.get('extra_wrapper_dirs') or ''), fullmatch=True)
    _RUNTIME_TUNING['edition_keywords'] = _compile_keyword_list(str(cfg.get('extra_edition_keywords') or ''))
RELEASE = re.compile(
    r'(?:^|[ ._\[(\-])(?:\d{3,4}[pi]|4K|UHD|WEB[ ._-]*DL|WEBRip|Blu[ ._-]*Ray|BDRip|Remux|HEVC|AV1|[Hx]\.26[456]|'
    r'HDR10\+?|\bHDR\b|DoVi|Dolby[ ._-]*Vision|Atmos|DDP\d?|DTS(?:[ ._-]*HD)?|TrueHD|AAC\d?|FLAC|10bit|8bit|'
    r'60fps|120fps|HQ|Baha|NF|AMZN|DSNP|ATVP|HMAX|CR|Viu|MyVideo|'
    r'国粤双语|国语|粤语|双语|多音轨|中字|简繁|内封|内嵌|特效字幕|高码|帧享|杜比视界|杜比全景声|蓝光原盘|原盘|高分迷你剧集|'
    r'导演剪辑版|加长版|未删减版?|完整版|合集|全\d+集|完结)\b', re.I)
CJK_CHAR = re.compile(r'[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]')
BILINGUAL_SPLIT = re.compile(r'^(.+?[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af][\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af\d：:·！!？?]*)\s+([A-Za-z][A-Za-z0-9\'&,:\- ]{3,})$')
TEMPLATE = re.compile(r'\{\{\s*([A-Za-z]\w*)\s*\}\}')


class Review(Exception):
    """A file needs a decision before the organizer can move it."""


@dataclass(frozen=True)
class Clues:
    title: str = ''
    year: int | None = None
    kind: str = ''
    tmdb: int | None = None
    season: int | None = None
    episodes: tuple[int, ...] = ()
    en_title: str = ''
    alternatives: tuple[str, ...] = ()
    uncertain: bool = False


def name_key(value):
    return ''.join(c for c in unicodedata.normalize('NFKC', value).casefold() if c.isalnum())


def episode_range(start, end):
    if not 1 <= start <= end <= 9999:
        raise Review('集号范围不明确')
    return tuple(range(start, end + 1))


def _parse_season_num(raw):
    if raw is None:
        return None
    if raw.isdigit():
        return int(raw)
    if raw in CN_DIGITS:
        return CN_DIGITS[raw]
    if len(raw) == 2 and raw[0] == '十' and raw[1] in CN_DIGITS:
        return 10 + CN_DIGITS[raw[1]]
    if len(raw) == 2 and raw[1] == '十' and raw[0] in CN_DIGITS:
        return CN_DIGITS[raw[0]] * 10
    if len(raw) == 3 and raw[1] == '十' and raw[0] in CN_DIGITS and raw[2] in CN_DIGITS:
        return CN_DIGITS[raw[0]] * 10 + CN_DIGITS[raw[2]]
    return None


def _season_from(text):
    match = SEASON.search(text or '')
    return _parse_season_num(match[1] or match[2]) if match else None


def _is_wrapper_dir(label: str) -> bool:
    extra = _RUNTIME_TUNING.get('wrapper_dirs')
    return bool(WRAPPER_DIR.fullmatch(label) or (extra and extra.fullmatch(label)))


def series_directory(path, root=''):
    """Peel off structural wrappers such as 1-6季/S01 4K/合并电影版, never a named show."""
    folder = dirname(path)
    while folder and folder != root and folder != '/':
        label = SEASON_QUALITY.sub('', TMDB_TAG.sub('', basename(folder)).strip()).strip()
        if not (SEASON.fullmatch(label) or SEASON_RANGE.fullmatch(label) or _is_wrapper_dir(label)):
            break
        folder = dirname(folder)
    return folder


def needs_edition_review(stem):
    # Punctuation is frequently inserted into labels such as 直.播.回.放.
    label = re.sub(r'[\s._~·-]+', '', unicodedata.normalize('NFKC', stem))
    label = re.sub(r'[\[【](?:4K|8K|HEVC|HDR|\d{3,4}p).*$', '', label, flags=re.I)
    extra = _RUNTIME_TUNING.get('edition_keywords')
    return bool(EDITION.search(label) or (extra and extra.search(label)))


def unmapped_special(stem):
    """A release's sort number is not an episode number, including in a numbered folder."""
    stem = unicodedata.normalize('NFKC', stem)
    marker = SPECIAL_LABEL.search(stem)
    if not marker:
        return False
    # An explicit special number has its own season. An explicit episode
    # *before* the label makes it a caption, e.g. 第49话 兔年特别篇.
    numbered = SEASON_EPISODE.search(stem) or X_EPISODE.search(stem)
    if numbered and (int(numbered[1]) == 0 or numbered.start() < marker.start()):
        return False
    sp = SPECIAL_EPISODE.search(stem)
    if sp and sp[1]:
        return False
    prefix = stem[:marker.start()]
    return not (EPISODE.search(prefix) or BILIBILI_EPISODE.match(prefix) or CN_SEASON_GLUED_EP.search(prefix))


def check_special(stem):
    if unmapped_special(stem):
        raise Review('番外或特别篇缺少明确季集，保留原文件，不能用排序号代替正片集号')


def release_season(title):
    """A transfer season is only a hint for an otherwise unlabelled episode."""
    if SEASON_RANGE.search(title):
        return None
    seasons = {_season_from(m[0]) for m in SEASON.finditer(title)}
    return seasons.pop() if len(seasons) == 1 else None


def _split_bilingual(title):
    """Split CJK primary title and trailing English/Latin title (MoviePilot MetaInfo style)."""
    match = BILINGUAL_SPLIT.match(title.strip())
    if not match:
        return title.strip(), ''
    cn_part, en_part = match[1].strip(' ._-'), match[2].strip(' ._-')
    # Avoid splitting short technical acronyms or titles without meaningful English words.
    if len(en_part) < 4 or CJK_CHAR.search(en_part):
        return title.strip(), ''
    return cn_part, en_part


def _deobfuscate_title(text):
    """Strip catalog prefixes, quality pipes, inline tech brackets, emojis, and single-char CJK dot obfuscation."""
    s = LEADING_DECOR.sub('', text)
    s = LEADING_QUALITY_PIPE.sub('', s)
    stripped = LEADING_TAGS.sub('', s).strip(' ._-')
    # Only drop leading 【...】/[...] if meaningful non-release title text remains; otherwise unwrap brackets.
    if stripped and not RELEASE.match(stripped) and not re.match(r'^(?:蓝光原盘|原盘|REMUX|4K|2160p|1080p|HDR|SDR|DV)', stripped, re.I):
        s = stripped
    else:
        s = re.sub(r'^[\s\[【]+|[\]】]+', ' ', s).strip(' ._-')
    s = INLINE_TECH_BRACKETS.sub(' ', s)
    extra_noise = _RUNTIME_TUNING.get('noise_brackets')
    if extra_noise:
        s = extra_noise.sub(' ', s)
    s = LEADING_DECOR.sub('', s)
    s = LEADING_INDEX_PREFIX.sub('', s)
    s = CJK_DOT_OBFUSCATION.sub(lambda m: m.group(0).replace('.', '').replace('·', ''), s)
    return s.strip(' ._-')


def _extract_title_year(raw):
    cleaned = TMDB_TAG.sub('', raw).strip(' ._-')
    cleaned = _deobfuscate_title(cleaned)
    cleaned = re.sub(r'(?<!\d)(?:19|20)\d{2}[-.](?:0[1-9]|1[0-2])[-.](?:0[1-9]|[12]\d|3[01])(?!\d)', '', cleaned).strip(' ._-')
    seq_ep = SEQUEL_DASH_EP.match(cleaned)
    if not seq_ep:
        cleaned = TRAILING_GROUP.sub('', cleaned).strip(' ._-')
    year_matches = [m for m in YEAR.finditer(cleaned) if m.start() > 0]
    year_match = year_matches[-1] if year_matches else None
    glued_year_match = None
    if year_match is None:
        glued_year_match = GLUED_CJK_YEAR.search(cleaned)
        year_match = glued_year_match
    sxe = SEASON_EPISODE.search(cleaned)
    xep = X_EPISODE.search(cleaned)
    bep = BILIBILI_EPISODE.match(cleaned)
    cn_sep = CN_SEASON_GLUED_EP.search(cleaned)
    ep = EPISODE.search(cleaned)
    sp = SPECIAL_EPISODE.search(cleaned)
    fep = FANSUB_EPISODE.search(cleaned) if not (sxe or xep or bep or cn_sep or seq_ep or ep or sp) else None
    rel = RELEASE.search(cleaned)
    season_in_title = SEASON.search(cleaned)
    markers = [m.start() for m in (sxe, xep, bep, cn_sep, rel, ep, sp, fep, season_in_title) if m]
    if seq_ep:
        markers.append(seq_ep.start(2))
    if year_match:
        markers.append(year_match.start())
    end = min(markers, default=len(cleaned))
    raw_title = re.sub(r'[._]+', ' ', cleaned[:end]).strip(' ()-[]【】｜|•')
    title, en_title = _split_bilingual(raw_title)
    year = int(year_match[1] if glued_year_match else year_match[0]) if year_match else None
    return title, en_title, year


def recognition_text(value):
    """Keep the original available for structural tags, aliases and filesystem use."""
    return re.sub(r'[\W_]+', ' ', unicodedata.normalize('NFKC', value)).strip()


def fansub_number(stem):
    # A bare trailing number may be part of a movie title. Require both a
    # release group and a separate quality block before interpreting it.
    group = LEADING_TAGS.match(stem)
    if not group or not INLINE_TECH_BRACKETS.search(stem, group.end()):
        return None
    clean = _deobfuscate_title(stem)
    match = re.fullmatch(r'(.+?)_([0-9]{2,3})(?:v\d)?', clean, re.I)
    if not match or not recognition_text(match[1]) or EXTRA_TITLE.search(clean):
        return None
    number = int(match[2])
    if number in (0, 264, 265, 480, 720):
        return None
    return match[1], number


def parse_name(stem, parent='', ancestor=''):
    stem = unicodedata.normalize('NFKC', stem)
    parent = unicodedata.normalize('NFKC', parent)
    ancestor = unicodedata.normalize('NFKC', ancestor)
    clean = TMDB_TAG.sub('', stem).strip(' ._-')
    clean_no_prefix = _deobfuscate_title(clean)
    sxe = SEASON_EPISODE.search(clean_no_prefix)
    xep = X_EPISODE.search(clean_no_prefix) if not sxe else None
    bep = BILIBILI_EPISODE.match(clean_no_prefix) if not (sxe or xep) else None
    cn_sep = CN_SEASON_GLUED_EP.search(clean_no_prefix) if not (sxe or xep or bep) else None
    seq_ep = SEQUEL_DASH_EP.match(clean_no_prefix) if not (sxe or xep or bep or cn_sep) else None
    ep = EPISODE.search(clean_no_prefix) if not (sxe or xep or bep or cn_sep or seq_ep) else None
    sp = SPECIAL_EPISODE.search(clean_no_prefix) if not (sxe or xep or bep or cn_sep or seq_ep or ep) else None
    fep = FANSUB_EPISODE.search(clean_no_prefix) if not (sxe or xep or bep or cn_sep or seq_ep or ep or sp) else None
    nep = LEADING_NUMERIC_EP.match(clean_no_prefix) if not (sxe or xep or bep or cn_sep or seq_ep or ep or sp or fep) else None

    season = None
    episodes = ()
    alternatives = []
    if sxe:
        season, start = (int(v) for v in sxe.groups()[:2])
        episodes = episode_range(start, int(sxe[3]) if sxe[3] else start)
    elif xep:
        season, start = int(xep[1]), int(xep[2])
        episodes = episode_range(start, int(xep[3]) if xep[3] else start)
    elif bep:
        ep_num = int(bep[1])
        season = _season_from(parent) or _season_from(ancestor) or 1
        episodes = episode_range(ep_num, ep_num)
    elif cn_sep:
        season = _parse_season_num(cn_sep[1]) or 1
        ep_num = int(cn_sep[2])
        episodes = episode_range(ep_num, ep_num)
    elif seq_ep:
        season = int(seq_ep[2])
        ep_num = int(seq_ep[3])
        episodes = episode_range(ep_num, ep_num)
        alternatives.append(seq_ep[1] + seq_ep[2])
    elif ep:
        start = int(ep[1] or ep[3])
        end_ep = int(ep[2] or ep[4]) if (ep[2] or ep[4]) else start
        season = _season_from(clean_no_prefix) or _season_from(parent) or _season_from(ancestor) or 1
        episodes = episode_range(start, end_ep)
    elif sp:
        season = 0
        if sp[1]:
            episodes = (int(sp[1]),)
    elif fep:
        ep_num = int(fep[1])
        if ep_num not in (480, 720, 1080, 2160) and not (1900 <= ep_num <= 2049):
            season = _season_from(clean_no_prefix) or _season_from(parent) or _season_from(ancestor) or 1
            episodes = (ep_num,)
    elif nep:
        ep_num = int(nep[1])
        if 1 <= ep_num <= 999 and ep_num not in (480, 720):
            season = _season_from(parent) or _season_from(ancestor) or 1
            episodes = (ep_num,)

    title_stem = stem
    if not episodes and not sp:
        release = fansub_number(clean)
        if release:
            title_stem, number = release
            season = _season_from(parent) or _season_from(ancestor) or 1
            episodes = (number,)
    title, en_title, year = _extract_title_year(title_stem)
    # Preserve glued-year full title (e.g. 请回答1994 / 神奇女侠1984) as a fallback alternative.
    if title and year and GLUED_CJK_YEAR.search(clean_no_prefix):
        glued_full = f'{title}{year}'
        if glued_full not in alternatives:
            alternatives.append(glued_full)
    for folder in (parent, ancestor):
        if not folder:
            continue
        folder_clean = TMDB_TAG.sub('', folder).strip()
        if SEASON.fullmatch(folder_clean) or _is_wrapper_dir(folder_clean):
            continue
        f_title, f_en, f_year = _extract_title_year(folder)
        if not title or name_key(title).isdigit():
            title, en_title = f_title, f_en
        elif not en_title and f_en and name_key(f_title) == name_key(title):
            en_title = f_en
        if year is None and f_year is not None:
            year = f_year

    ids = {int(value) for value in TMDB_TAG.findall('/'.join(filter(None, (stem, parent, ancestor))))}
    if len(ids) > 1:
        raise Review('文件名和目录给出了不同的 TMDB 编号')
    return Clues(title, year, 'tv' if episodes else '', next(iter(ids), None), season, episodes, en_title, tuple(alternatives))


def numbered_release_clues(stem, parent, ancestor):
    """A show-folder hint only. A leading number alone can be part of a movie title."""
    match = NUMBERED_RELEASE.fullmatch(unicodedata.normalize('NFKC', stem))
    if not match or not RELEASE.match(match['tags']) or int(match['number']) in (0, 480, 720):
        return None
    if not match['separator'] and not EPISODE_DATE.search(match['tags']):
        return None
    if (YEAR.search(EPISODE_DATE.sub('', match[0])) or SEASON.search(match[0]) or EXTRA_TITLE.search(match[0])
            or _season_from(parent) == 0 or _season_from(ancestor) == 0
            or re.match(r'[-至到]\s*\d', match['caption'] or '')):
        return None
    # A release date such as [2026.03.14] belongs to the episode. Only the
    # directory can supply the show's year, including for seasons crossing January.
    return parse_name('E' + match['number'], parent, ancestor)


def decode_rules(text, allowed=RULE_FAMILIES):
    if len(text.encode('utf-8')) > RULE_SIZE:
        raise ValueError('规则文件超过 512 KB')
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError:
        raise ValueError('规则 YAML 无法解析') from None
    if not isinstance(document, dict) or not document or document.keys() - allowed:
        raise ValueError('YAML 包含无法识别的 MediaTidy 规则类型')
    if any(not isinstance(records, list) for records in document.values()):
        raise ValueError('MediaTidy 规则类型下应为列表')
    return document


CATEGORY_FIELDS = {
    'genre_ids', 'original_language', 'origin_country', 'production_countries',
    'production_companies', 'networks', 'keyword_ids', 'keywords', 'year',
    'tmdb_id', 'title', 'original_title', 'status',
    'include_keywords', 'filename_keywords', 'series_keywords', 'series_actors', 'series_directors',
    'vote_average', 'release_year', 'file_extension', 'resolution', 'hdr', 'dynamic_range', 'concert',
}

# Genre 10402 also covers dramas, musicals and biographies. A title, filename
# or an explicit TMDB performance tag must supply independent evidence.
_CONCERT_TITLE = re.compile(
    r'演唱[会會]|音[乐樂][会會节節]|巡回演出|巡迴演出|巡演|[现現][场場]演出|'
    r'(?<![a-z0-9])(?:concerts?|(?:world|arena|stadium|eras)[ ._-]+tour|'
    r'live[ ._-]+(?:at|in|from|performance)|music[ ._-]+festival)(?![a-z0-9])', re.I)
_CONCERT_TAGS = frozenset({
    'concert', 'concert film', 'live concert', 'rock concert', 'live performance',
    'live music', 'world tour', 'music festival', 'concert tour', 'stage performance',
})


def concert_evidence(media, filename, keywords):
    titles = (media['title'], media['original_title'], basename(filename))
    return (any(_CONCERT_TITLE.search(unicodedata.normalize('NFKC', title or '')) for title in titles)
            or any(str(tag).strip().casefold() in _CONCERT_TAGS for tag in keywords))


def category_field(key):
    return key.lstrip('?!-').rstrip('?')


def category_rules(text):
    if not text.strip():
        return {'movie': [('电影', [])], 'tv': [('电视剧', [])]}
    if len(text.encode('utf-8')) > RULE_SIZE:
        raise ValueError('分类规则超过 512 KB')
    loader = yaml.SafeLoader(text)
    try:
        node = loader.get_single_node()
        if not isinstance(node, yaml.MappingNode):
            raise ValueError('分类 YAML 须为 movie / tv 目录规则')
        result = {'movie': [], 'tv': []}
        for kind_node, tree in node.value:
            kind = loader.construct_object(kind_node)
            if kind not in result or not isinstance(tree, yaml.MappingNode):
                raise ValueError('分类 YAML 须为 movie / tv 目录规则')
            for path_node, fields in tree.value:
                path = loader.construct_object(path_node)
                if not isinstance(path, str):
                    raise ValueError('分类目录应为文字路径')
                for part in path.split('/'):
                    path_segment(part)
                if isinstance(fields, yaml.MappingNode):
                    conditions = [(str(loader.construct_object(k)), loader.construct_object(v, deep=True))
                                  for k, v in fields.value]
                elif loader.construct_object(fields, deep=True) is None:
                    conditions = []
                else:
                    raise ValueError('分类规则条件须为映射或空值')
                for key, tokens in conditions:
                    if category_field(key) not in CATEGORY_FIELDS or not isinstance(tokens, (str, int, float, list)):
                        raise ValueError(f'当前无法处理分类条件 {key}')
                    if category_field(key) == 'concert' and not isinstance(tokens, bool):
                        raise ValueError('concert 分类条件须为 true 或 false')
                result[kind].append((path, conditions))
        return result
    except yaml.YAMLError:
        raise ValueError('分类 YAML 无法解析') from None
    finally:
        loader.dispose()


def meets(actual, wanted, contains=False):
    tokens = wanted if isinstance(wanted, list) else str(wanted).replace('，', ',').split(',')
    present = {str(value).strip().casefold() for value in actual}
    include = set()
    require = set()
    exclude = set()
    for raw in tokens:
        token = str(raw).strip().casefold()
        if token.startswith(('-', '!')):
            exclude.add(token[1:])
        elif token.startswith(('+', '&')):
            require.add(token[1:])
        elif token:
            include.add(token)
    def matches(term):
        return any(term in value for value in present) if contains else term in present

    return not any(map(matches, exclude)) and all(map(matches, require)) and (not include or any(map(matches, include)))


def in_ranges(actual, wanted):
    if not actual or not isinstance(actual[0], (int, float)):
        return False
    intervals = wanted if isinstance(wanted, list) else str(wanted).replace('，', ',').split(',')
    for interval in intervals:
        start, separator, end = str(interval).strip().partition('-')
        try:
            lower = float(start) if start else -math.inf
            upper = float(end) if end else math.inf if separator else lower
        except ValueError:
            continue
        if lower <= actual[0] <= upper:
            return True
    return False


def safe_name(value):
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', ' ', str(value))
    name = ' '.join(name.split()).strip(' .')
    path_segment(name)
    if len(name.encode('utf-8')) > 255:
        raise Review('命名规则生成的名称过长')
    return name


def filename_quality(filename, rules):
    stem, extension = splitext(filename)
    value = unicodedata.normalize('NFKC', stem)

    def label(choices):
        return next((name for pattern, name in choices
                     if re.search(r'(?<![a-z0-9])(?:' + pattern + r')(?![a-z0-9])', value, re.I)), '')

    resolution = label([(r'4320p|8K', '4320p'), (r'2160p|4K', '2160p')] +
                       [(r, r) for r in ('1080p', '1080i', '720p', '576p', '480p', '360p')])
    source = label([(r'UHD[ ._-]*Blu[ ._-]*Ray', 'UHD BluRay'), (r'Blu[ ._-]*Ray|BDRip', 'BluRay'),
                    (r'WEB[ ._-]*DL', 'WEB-DL'), (r'WEB[ ._-]*Rip', 'WEBRip'), (r'WEB', 'WEB')] +
                   [(r, r) for r in ('HDTV', 'DVDRip', 'DVD', 'SDTV', 'CAM')])
    if label([(r'Remux', 'Remux')]):
        source = 'Remux+' + (source if source in ('UHD BluRay', 'BluRay') else 'BD')
    video = label([(r'(?:[Hx][ ._-]*)?265|HEVC', 'H.265'), (r'(?:[Hx][ ._-]*)?264|AVC', 'H.264'),
                   (r'AV1', 'AV1'), (r'VP9', 'VP9'), (r'MPEG[ ._-]*2', 'MPEG-2'),
                   (r'MPEG[ ._-]*4', 'MPEG-4'), ('Xvid', 'Xvid'), ('DivX', 'DivX')])
    audio = label([
        (r'DTS[ :._-]*X', 'DTS:X'), (r'(?:Dolby[ ._-]*)?TrueHD.{0,32}?Atmos', 'TrueHD Dolby Atmos'),
        (r'DTS[ ._-]*HD[ ._-]*MA', 'DTS-HD MA'), (r'TrueHD', 'Dolby TrueHD'),
        (r'DTS[ ._-]*HD', 'DTS-HD'), (r'(?:DDP|E[ ._-]*AC[ ._-]*3|Dolby[ ._-]*Digital[ ._-]*Plus)(?:[257]\.[01])?.{0,20}?Atmos', 'Dolby Digital Plus Atmos'),
        (r'DDP(?:[257]\.[01])?|E[ ._-]*AC[ ._-]*3|Dolby[ ._-]*Digital[ ._-]*Plus', 'Dolby Digital Plus'),
        (r'DTS', 'DTS'), (r'AC[ ._-]*3|DD(?:[257]\.[01])?|Dolby[ ._-]*Digital', 'Dolby Digital'),
    ] + [(r, r) for r in ('FLAC', 'Opus', 'AAC', 'MP3', 'PCM')])
    hdr = label([(rf'(?:DV|DoVi|Dolby[ ._-]*Vision)[ ._-]*P(?:rofile[ ._-]*)?{p}', f'Dolby Vision P{p}') for p in (7, 8, 5)] +
                [(r'Dolby[ ._-]*Vision|DoVi|DV', 'Dolby Vision'), (r'HDR10\+|HDR10Plus', 'HDR10+')] +
                [(r, r) for r in ('HDR10', 'HLG', 'HDR', 'SDR')])
    depth = label([(rf'{d}[ ._-]*bit', f'{d}-bit') for d in (12, 10, 8)])
    rate = re.search(r'(?<!\d)(\d{2,3}(?:\.\d+)?)\s*fps\b', value, re.I)
    channels = re.search(r'(?<!\d)([257]\.[01])(?!\d)', value)
    return {
        'resolution': resolution, 'source': source, 'video_codec': video, 'audio_codec': audio,
        'hdr': hdr, 'color_depth': depth, 'frame_rate': rate[0] if rate else '', 'file_extension': extension[1:].lower(),
        'videoFormat': resolution, 'videoCodec': video, 'audioCodec': audio, 'dynamicRange': hdr,
        'audioProfile': 'Atmos' if 'Atmos' in audio else '',
        'colorDepth': depth, 'frameRate': rate[0] if rate else '', 'audioChannels': channels[1] if channels else '',
        'edition': label([(r'Director.?s[ ._-]*Cut', "Director's Cut"), (r'Extended', 'Extended'),
                          (r'Theatrical', 'Theatrical'), (r'Unrated', 'Unrated'), (r'IMAX', 'IMAX')]),
        'releaseGroup': rules.labels(value, 'groups'), 'streamingService': rules.labels(value, 'streaming'),
        'region': rules.labels(value, 'region'),
    }


@dataclass(frozen=True)
class Quality:
    accepted: bool
    score: float | None
    reason: str


class Rules:
    def __init__(self, remote, local, categories):
        self.data = {}
        for text in [*remote, local]:
            if text:
                self.data.update(decode_rules(text))
        self.categories = category_rules(categories)
        try:
            self.regex = [(re.compile(rule['pattern']), rule) for rule in self.data.get('mr', [])]
            self.naming = {rule['id']: rule for rule in self.data.get('naming', [])}
            self.quality = {rule['id']: rule for rule in self.data.get('quality', [])}
            self.overrides = {(r['media_type'], int(r['tmdb_id'])): r for r in self.data.get('tmdb_override', [])}
            self.blacklist = {(r['media_type'], int(r['tmdb_id'])) for r in self.data.get('tmdb_blacklist', [])}
            for family in ('mp', 'groups', 'streaming', 'region'):
                for rule in self.data.get(family, []):
                    if family == 'mp':
                        if not isinstance(rule['tmdb'], int) or any(not isinstance(rule[k]['season'], int)
                            or len(rule[k]['ep']) != 2 or not all(isinstance(n, int) for n in rule[k]['ep'])
                            for k in ('from', 'to')):
                            raise ValueError('季集映射格式无效')
                    elif not isinstance(rule, (dict, str)):
                        raise ValueError('标签字典格式无效')
        except (TypeError, AttributeError, KeyError, re.error):
            raise ValueError('MediaTidy 规则条目格式不正确') from None

    def name_rules(self, stem, parent='', ancestor=''):
        binding = {}
        for pattern, rule in self.regex:
            match = pattern.search(stem)
            if not match:
                continue
            if rule.get('bind'):
                for key, raw in rule['bind'].items():
                    if isinstance(raw, str) and re.fullmatch(r'\$\d+', raw):
                        index = int(raw[1:])
                        raw = match[index] if index <= len(match.groups()) else None
                    if raw is None:
                        continue
                    value = raw if key == 'media' else int(raw)
                    if key in binding and binding[key] != value:
                        raise Review('多条识别规则给出了不同的归档身份')
                    binding[key] = value
            if 'replace' in rule or rule.get('action') == 'remove':
                def substitution(match):
                    return re.sub(r'\$\{?(\d+)\}?', lambda ref: match[int(ref[1])] or ''
                                  if int(ref[1]) <= len(match.groups()) else '', rule.get('replace', ''))
                stem = pattern.sub(substitution, stem)
        clues = parse_name(stem, parent, ancestor)
        if clues.tmdb and binding.get('tmdb') and binding['tmdb'] != clues.tmdb:
            raise Review('文件标注的 TMDB 编号与固定识别规则冲突')
        return replace(clues, tmdb=binding.get('tmdb', clues.tmdb), kind=binding.get('media', clues.kind),
                       season=binding.get('season', clues.season),
                       episodes=(binding['episode'],) if 'episode' in binding else clues.episodes)

    def remap(self, clues):
        def mapped(number):
            matches = []
            for rule in self.data.get('mp', []):
                start, dest = rule['from'], rule['to']
                if rule['tmdb'] == clues.tmdb and start['season'] == clues.season and start['ep'][0] <= number <= start['ep'][1]:
                    matches.append((rule.get('to_tmdb', clues.tmdb), dest['season'], dest['ep'][0] + number - start['ep'][0]))
            if len(set(matches)) > 1:
                raise Review('同一集命中了冲突的季集映射')
            return matches[0] if matches else (clues.tmdb, clues.season, number)

        targets = [mapped(episode) for episode in clues.episodes]
        if not targets:
            return clues
        tmdb, season = targets[0][:2]
        episodes = tuple(row[2] for row in targets)
        if any(row[:2] != (tmdb, season) for row in targets) or episodes != tuple(range(episodes[0], episodes[-1]+1)):
            raise Review('连集映射后跨越不同作品、季或不连续集号')
        return replace(clues, tmdb=tmdb, season=season, episodes=episodes)

    def labels(self, name, family):
        for rule in self.data.get(family, []):
            label = rule if isinstance(rule, str) else rule['name']
            keywords = [rule] if isinstance(rule, str) else rule['keywords']
            if any(re.search(r'(?<![a-zA-Z0-9])' + re.escape(str(word)) + r'(?![a-zA-Z0-9])', name, re.I)
                   for word in keywords):
                return label
        return ''

    def category(self, kind, media, filename='', facts=None):
        facts = facts or {}
        keywords = media.get('keywords') or {}
        if isinstance(keywords, dict):
            keywords = keywords.get('keywords', keywords.get('results', []))
        credits = media.get('credits') or {}
        series = (media.get('belongs_to_collection') or {}).get('name') if kind == 'movie' else media.get('name')
        data = {
            'genre_ids': [g['id'] for g in (media.get('genres') or [])],
            'keyword_ids': [g['id'] for g in keywords if isinstance(g, dict) and 'id' in g],
            'include_keywords': [g.get('name', '') if isinstance(g, dict) else g for g in keywords],
            'keywords': [media['title']], 'filename_keywords': [filename],
            'series_keywords': [series] if series else [],
            'series_actors': [person.get('name', '') for person in (credits.get('cast') or [])],
            'series_directors': [person.get('name', '') for person in (credits.get('crew') or []) if person.get('job') == 'Director'],
            'original_language': [media.get('original_language', '')],
            'origin_country': media.get('origin_country') or [],
            'production_countries': [x['iso_3166_1'] for x in (media.get('production_countries') or [])],
            'production_companies': [v for x in (media.get('production_companies') or []) for v in (x.get('id'), x.get('name'))],
            'networks': [v for x in (media.get('networks') or []) for v in (x.get('id'), x.get('name'))],
            'year': [media['year']], 'release_year': [media['year']], 'vote_average': [media.get('vote_average')],
            'file_extension': [facts.get('file_extension', '')], 'resolution': [facts.get('resolution', '')],
            'hdr': [facts.get('hdr', '')], 'dynamic_range': [facts.get('hdr', '')],
            'tmdb_id': [media['id']], 'title': [media['title']],
            'original_title': [media['original_title']], 'status': [media.get('status', '')],
        }
        for path, fields in self.categories[kind]:
            required, optional, series_checks = [], [], []
            for key, value in fields:
                field = category_field(key)
                if field == 'concert':
                    if field not in data:
                        data[field] = concert_evidence(media, filename, data['include_keywords'])
                    match = data[field] == value
                elif field in ('year', 'release_year', 'vote_average'):
                    match = in_ranges(data[field], value)
                else:
                    substring = field in ('keywords', 'filename_keywords') or field.startswith('series_')
                    match = meets(data[field], value, contains=substring)
                checked = match != key.lstrip('?').startswith(('!', '-'))
                if field.startswith('series_'):
                    series_checks.append(checked)
                elif key.startswith('?') or key.endswith('?'):
                    optional.append(checked)
                else:
                    required.append(checked)
            if all(required) and (not optional or any(optional)) and (required or optional or not series_checks or any(series_checks)):
                return path
        raise Review('TMDB 资料未命中分类模板')

    def destination(self, rule_id, kind, media, clues, filename, facts, rename=False):
        if rule_id not in self.naming:
            raise Review('请选择已同步的 MediaTidy 命名规则')
        rule = self.naming[rule_id][kind]
        season = clues.season
        episode = clues.episodes[0] if clues.episodes else None
        season_ep = f'S{season:02d}E{episode:02d}' if season is not None and episode is not None else ''
        if len(clues.episodes) > 1:
            season_ep += f'-E{clues.episodes[-1]:02d}'
        values = dict(facts, title=media['title'], originalTitle=media['original_title'], tmdbid=media['id'],
                      year=media['year'], mediaType=kind, fileExt=splitext(filename)[1][1:],
                      season=season if season is not None else '', episode=episode if episode is not None else '',
                      season02=f'{season:02d}' if season is not None else '',
                      episode02=f'{episode:02d}' if episode is not None else '', seasonEpisode=season_ep)
        if values.get('source', '').startswith('Remux+'):
            source = values['source'].removeprefix('Remux+')
            values['source'] = 'BluRay Remux' if source == 'BD' else source + ' Remux'
        if values.get('audioCodec') in ('TrueHD Dolby Atmos', 'DTS-HD MA') and values.get('audioChannels'):
            values['audioCodec'] += ' ' + values['audioChannels']

        def render(template):
            if any(key.startswith('probe') for key in TEMPLATE.findall(template)):
                raise Review('命名规则需要视频探测字段')
            return safe_name(TEMPLATE.sub(lambda m: re.sub(r'[\\/:]', ' ', str(values.get(m[1], ''))), template))

        folders = '/'.join(render(part) for part in rule['folder'].split('/'))
        category = self.category(kind, media, filename, facts)
        return category + '/' + folders, render(rule['file']) if rename else filename, category

    def quality_rule(self, rule_id):
        rule = self.quality.get(rule_id)
        if not rule:
            raise Review('请选择已同步的 MediaTidy 评分规则')
        return rule

    @staticmethod
    def version(rule, facts):
        version = rule.get('version') or {}
        if not version.get('enabled'):
            return ()
        slots = version.get('slots', [])
        if slots:
            for index, slot in enumerate(slots):
                if all(facts.get(k) and meets([facts[k]], test) for k, test in slot['match'].items()):
                    return (index,)
            if version.get('unmatched', 'best') == 'skip':
                return None
            return (-1,)
        dimensions = version.get('dimensions') or []
        if any(not facts.get(key) for key in dimensions):
            raise Review('版本规则要求的分辨率或动态范围未知')
        return tuple(facts[key] for key in dimensions)

    @staticmethod
    def eligible(rule, facts):
        excluded = rule.get('exclude') or {}
        fields = {'resolutions': 'resolution', 'codecs': 'video_codec', 'hdr_types': 'hdr'}
        if any(values and key not in fields for key, values in excluded.items()):
            raise Review('这条评分规则含需要进一步核对的排除条件')
        return not any(facts.get(field) in (excluded.get(key) or []) for key, field in fields.items())

    @classmethod
    def compare(cls, rule, candidate, resident):
        if rule.get('source_extract_metadata') or rule.get('dest_extract_metadata'):
            raise Review('所选 MediaTidy 评分规则需要源或目标媒体探测')
        for key, spec in rule.get('scoring', {}).items():
            if spec.get('enabled') and (key in ('bitrate', 'video_bitrate', 'subtitle')
                    or any(spec.get(a) is not None for a in ('required', 'min_tracks', 'max_tracks', 'preferred_tracks'))
                    or any(isinstance(x, dict) and 'value' not in x for x in (spec.get('priority') or []))):
                raise Review(f'评分维度 {key} 需要轨道或码率信息')
        new_ok, old_ok = cls.eligible(rule, candidate), cls.eligible(rule, resident)
        if not new_ok or not old_ok:
            accepted = new_ok and not old_ok
            return Quality(accepted, None, '新版本通过排除规则' if accepted else '新版本未通过排除规则')

        points = [0.0, 0.0]
        compared = 0
        for field, spec in rule.get('scoring', {}).items():
            if not spec.get('enabled'):
                continue
            weight = float(spec.get('weight', 0))
            priorities = spec.get('priority') or []
            if field == 'file_size':
                values = [10 * min(1, math.log1p(f['file_size'] / 1_000_000_000) / math.log1p(50))
                          if f.get('file_size') else None for f in (candidate, resident)]
            else:
                steps = {}
                for index, item in enumerate(priorities):
                    value = item['value'] if isinstance(item, dict) else item
                    score = float(item['score']) if isinstance(item, dict) else 10 - 9 * index / max(1, len(priorities)-1)
                    steps[str(value).casefold()] = score
                fallback = 'Unknown' if field == 'source' else ''
                values = [steps.get(str(f.get(field) or fallback).casefold()) for f in (candidate, resident)]
            if None in values and spec.get('unknown_policy', 'ignore') != 'zero':
                continue
            compared += 1
            for index, score in enumerate(values):
                points[index] += weight * (score if score is not None else 0)
        if not compared:
            raise Review('当前文件名缺少可比较的评分字段')
        delta = round(points[0] - points[1], 6)
        minimum = float(rule.get('min_score_diff', 0.1))
        accepted = delta > 0 and delta >= minimum
        return Quality(accepted, delta, f'新 {points[0]:.2f} / 旧 {points[1]:.2f} · 最低分差 {minimum:g}')

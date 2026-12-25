"""Transient AI failures defer recognition, never a cloud operation."""
import hashlib
import re
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from posixpath import dirname, splitext

from .name_memory import memory_key, usable_alias
from .organizer_rules import EPISODE, SEASON_EPISODE, Review, parse_name


AI_TIMEOUT_REVIEW = 'AI 识别超时，待核对'
AI_LIMIT_REVIEW = 'AI 限流（HTTP 429），等待自动补核'
AI_OFFLINE_REVIEW = 'AI 服务暂不可用，等待自动补核'
AI_REASONS = (AI_TIMEOUT_REVIEW, AI_LIMIT_REVIEW, AI_OFFLINE_REVIEW)
AI_REVIEW_SQL = """state='review' AND plan='' AND cursor=0 AND destination=''
    AND depends_on_id IS NULL AND review_action IN ('','reprocess') AND message IN (?,?,?)"""
RETRY_SECONDS = 60


def retry_delay(value):
    """Accept seconds or an HTTP date, with a bounded fallback for invalid headers."""
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        try:
            seconds = parsedate_to_datetime(value or '').timestamp() - time.time()
        except (TypeError, ValueError, OSError, OverflowError):
            seconds = 0
    return max(RETRY_SECONDS, min(seconds, 86400))


def queue_due_reviews(store, profile_id, scope, now, *, limit=256, legacy=False):
    """Return only unsubmitted records to ordinary discovery, never a saved move."""
    deadline = 'retry_at>0'
    args = (profile_id, scope, *AI_REASONS, now)
    if legacy:
        # Before timed retries only the timeout state existed. Ignore manual actions.
        deadline = "(retry_at>0 OR (message=? AND review_action=''))"
        args += (AI_TIMEOUT_REVIEW,)
    with store.db as db:
        return db.execute(f"""UPDATE organizer_files
            SET state='waiting',retry_at=?,updated=?
            WHERE id IN (SELECT id FROM organizer_files
                WHERE profile_id=? AND scope=? AND {AI_REVIEW_SQL}
                  AND retry_at<=? AND {deadline}
                ORDER BY retry_at,id LIMIT ?) RETURNING id,source""",
            (now, now, *args, limit)).fetchall()


def request_options(model, *, disambiguate, simple=False):
    options = {'max_tokens': 128 if disambiguate else 768}
    if simple:
        return options
    family = model.rsplit('/', 1)[-1].casefold()
    if family.startswith('qwen'):
        options['chat_template_kwargs'] = {'enable_thinking': False}
    elif re.match(r'glm-(?:4\.[567]|5)', family):
        options['thinking'] = {'type': 'disabled'}
    return options


def release_family(folder):
    """Only fold copy suffixes on an explicit episode-range release, never a year."""
    if re.search(r'(?i)\bEP?\d{1,4}[-~]\d{1,4}\b', folder.rsplit('/', 1)[-1]):
        return re.sub(r'\([1-9]\d{0,2}\)$', '', folder)
    return folder


def series_key(filename, payload):
    """Share failures only for named episodes. Never infer an identity from a failure."""
    relative = payload.get('relative_path')
    if not relative:
        return None
    if hint := payload.get('pack_episode'):
        return dirname(relative), memory_key(hint['title']), hint['year'], hint['season']
    try:
        parsed = parse_name(splitext(filename)[0])
    except Review:
        return None
    title = memory_key(parsed.title or '')
    if not parsed.episodes or not usable_alias(title):
        return None
    return release_family(dirname(relative)), title, parsed.year, parsed.season


def release_title_key(path, clues, resource):
    """Mask just one explicit episode number. Keep the exact folder, year and release tags."""
    if (not clues.season or len(clues.episodes) != 1 or clues.tmdb or clues.uncertain
            or not usable_alias(memory_key(clues.title))):
        return None
    folder, name = path.rsplit('/', 1)
    match = SEASON_EPISODE.search(name) or EPISODE.search(name)
    if not match:
        return None
    group = 2 if match.re is SEASON_EPISODE else (1 if match[1] else 3)
    if match[group+1] or int(match[group]) != clues.episodes[0]:
        return None
    return (folder, name[:match.start(group)], name[match.end(group):],
            clues.title, clues.year, clues.season, resource)


@dataclass(frozen=True)
class AIHold:
    reason: str
    until: float


class AIUnavailable(Review):
    def __init__(self, hold):
        super().__init__(hold.reason)
        self.until = hold.until


class AIBackoff:
    """A rate limit is per credential and model. A single slow title is not an outage."""

    def __init__(self):
        self.blocked = {}
        self.failures = {}
        self.simple = set()

    @staticmethod
    def key(provider):
        token = hashlib.sha256(provider['token'].encode()).digest()
        return provider['url'], provider['model'], token

    def cooling(self, key):
        hold = self.blocked.get(key)
        if hold and hold.until > time.time():
            return hold
        self.blocked.pop(key, None)
        return None

    def failed(self, key, reason, retry_after=None):
        delay = retry_delay(retry_after)
        now = time.time()
        hold = AIHold(reason, now + delay)
        previous = self.failures.get(key)
        self.failures[key] = now
        if reason == AI_LIMIT_REVIEW or (previous is not None and previous > now - 300):
            current = self.cooling(key)
            if current and current.until >= hold.until:
                return current
            self.blocked[key] = hold
        return hold

    def healthy(self, key):
        # An earlier in-flight success cannot cancel a newer 429.
        self.failures.pop(key, None)

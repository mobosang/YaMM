"""Conservative source-only classification. No probe, network or archive reads."""
import re
from posixpath import basename, dirname, splitext

from .organizer_rules import unmapped_special

_MUSIC = re.compile(r'(?<![a-z])(?:music[ ._-]*videos?|mvs?)(?![a-z])|音乐录影带|音乐视频', re.I)
_EXTRA = re.compile(r'(?:花絮|预告片|幕后花絮|trailers?|featurettes?|behind the scenes)', re.I)
_CLIP = re.compile(r'(?<![a-z0-9])(?:official[ ._-]+(?:music[ ._-]+)?video|mv|bugs!|melon|performance video)(?![a-z0-9])', re.I)
_MASTER = re.compile(r'\((?:Bugs!|Melon|Master)\s+(?:1080p|2160p|4K)\)$', re.I)
_PROTECTED = re.compile(r'tmdb|imdb|演唱会|演唱會|音乐会|音樂會|纪录片|正片|剧场版|特别篇|第\s*\d+\s*[季集话期]|'
                        r'concert|documentary|full[ ._-]*(?:movie|live)|season[ ._-]*\d|s\d{1,3}[ ._-]*e\d|'
                        r'(?<![a-z])(?:ep?|sp)\s*\d+|(?<!\d)(?:19|20)\d{2}(?!\d)|(?<!\d)\d{1,2}x\d{2}(?!\d)', re.I)


def clip_kind(entry, source, duration):
    """Require independent folder and filename evidence; ambiguous files stay on the normal path."""
    if not entry.path.startswith(source + '/') or entry.read_only or not entry.id or not entry.modified:
        return
    folder = dirname(entry.path)[len(source) + 1:]
    name = splitext(entry.name)[0]
    master = (re.search(r'music[ ._-]+videos?', basename(folder), re.I) and _MASTER.search(name))
    if (not 0 < entry.size <= (4 if master else 1) * 1024**3 or _PROTECTED.search(folder + '/' + name)
            or unmapped_special(name)):
        return
    if _MUSIC.search(folder) and re.search(r'\S\s+-\s+\S', name) and (master or _CLIP.search(name)):
        kind = '音乐 MV'
    elif _EXTRA.fullmatch(basename(folder)) and re.search(r'(?:预告片|幕后花絮|花絮|official[ ._-]+trailer|featurette)(?:[ ._-]*\d+)?$', name, re.I):
        kind = '花絮或预告片'
    else:
        return
    seconds = duration(entry)
    if seconds is None or 0 < seconds <= 900:
        return kind

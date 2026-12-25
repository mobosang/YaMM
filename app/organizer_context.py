"""Read-only evidence from a single source listing. Never refresh the drive."""
from collections import Counter, defaultdict
from heapq import nsmallest
from os.path import commonprefix
from posixpath import basename, dirname, splitext
import re
from statistics import median

from .organizer_rules import EXTRA_TITLE, RELEASE, SEASON, SEASON_EPISODE, TMDB_TAG, recognition_text

BARE = re.compile(r'(.+?)[ ._-]+([0-9]{2,4})$')
PACK_RANGE = re.compile(r'(.+?[^\d ._-])[ ._]*([0-9]{2,3})[-~至到]([0-9]{2,3})')


def bare_number(name):
    stem = splitext(name)[0]
    match = BARE.fullmatch(stem)
    if not match or EXTRA_TITLE.search(stem) or TMDB_TAG.search(stem):
        return None
    number = int(match[2])
    if not 1 <= number <= 999 or number in (264, 265, 480, 720):
        return None
    return match[1].casefold(), number


def distribution(values):
    return dict(count=len(values), minimum=min(values), median=median(values), maximum=max(values))


def shape(name):
    text = recognition_text(splitext(name)[0]).casefold()
    return re.sub(r'[0-9]+', '#', text), tuple(map(int, re.findall(r'[0-9]{1,8}', text)))


class Listing:
    def __init__(self):
        self.files = {}
        self.groups = defaultdict(list)
        self.numbers = defaultdict(Counter)
        self.anchors = defaultdict(dict)
        self.history = defaultdict(dict)
        self.history_rows = None
        self.history_offset = 0
        self.stats = self.durations = None

    def add(self, file):
        if file.name in self.files:
            return
        self.files[file.name] = file
        pattern, values = shape(file.name)
        self.groups[pattern].append((file.name, values))
        bare = bare_number(file.name)
        if bare:
            self.numbers[bare[0]][bare[1]] += 1
        self.stats = self.durations = None

    def ranged_episode(self, file):
        """A title glued to digits needs both a matching pack range and adjacent releases."""
        parent = basename(dirname(file.path))
        pack = PACK_RANGE.fullmatch(parent)
        if not pack or file.name not in self.files or EXTRA_TITLE.search(file.name) or SEASON.search(parent):
            return None
        title, first, last = pack.groups()
        if not file.name.startswith(title) or len(first) != len(last):
            return None
        stem = splitext(file.name)[0]
        digits = stem[len(title):len(title) + len(first)]
        suffix = stem[len(title) + len(first):]
        if (not digits.isascii() or not digits.isdigit() or len(digits) != len(first)
                or (suffix and not RELEASE.match(suffix)) or SEASON.search(stem)):
            return None
        start, number, end = int(first), int(digits), int(last)
        if not 1 <= start <= number <= end or number in (264, 265, 480, 720):
            return None
        # Look up neighbours by exact name, preserving the entire suffix (including resolution
        # and source). A single sequel, a hole or an unrelated version cannot supply evidence.
        tail = file.name[len(title) + len(first):]
        for left in range(max(start, number - 2), min(number, end - 2) + 1):
            if all(f'{title}{n:0{len(first)}d}{tail}' in self.files for n in range(left, left + 3)):
                return title, number
        return None

    def samples(self, file):
        pattern, values = shape(file.name)
        matches = self.groups.get(pattern, ())
        # Bound the sort to the nearest four even for large anime folders.

        def distance(pair):
            return sum(abs(a-b) for a, b in zip(values, pair[1]))

        near = nsmallest(4, (p for p in matches if p[0] != file.name), key=distance)
        names = [p[0] for p in near]
        for name in self.files:
            if len(names) == 4:
                break
            if name != file.name and name not in names:
                names.append(name)
        return names

    def summary(self, duration):
        if self.stats is None:
            sizes = [f.size for f in self.files.values() if f.size > 0]
            prefix = commonprefix(list(self.files))[:96]
            self.stats = dict(video_count=len(self.files), common_prefix=prefix,
                              varying_examples=[name[len(prefix):][:64] for name in list(self.files)[:3]])
            if sizes:
                self.stats['size_bytes'] = distribution(sizes)
            numbers = set()
            for name in self.files:
                explicit = SEASON_EPISODE.search(name)
                bare = bare_number(name)
                if explicit:
                    numbers.add(int(explicit[2]))
                elif bare:
                    numbers.add(bare[1])
                else:
                    fansub = re.search(r'_([0-9]{2,3}) +\[', name)
                    if fansub:
                        numbers.add(int(fansub[1]))
            if numbers:
                self.stats['possible_episode_numbers'] = dict(
                    first=min(numbers), last=max(numbers), distinct=len(numbers),
                    gaps=max(numbers)-min(numbers)+1-len(numbers))
        if duration and self.durations is None:
            files = list(self.files.values())
            samples = [files[i * len(files) // 8] for i in range(8)] if len(files) > 8 else files
            values = [seconds for item in samples if (seconds := duration(item))]
            self.durations = distribution(values) if values else {}
        return {**self.stats, **({'duration_seconds': self.durations} if self.durations else {})}

    def refresh_history(self, folder, rows):
        # The evidence cache appends commits or replaces the entire snapshot.
        if self.history_rows is not rows:
            self.history.clear()
            self.history_rows, self.history_offset = rows, 0
        for _, path, _, fid, destination in rows[self.history_offset:]:
            if dirname(path) != folder:
                continue
            ep = SEASON_EPISODE.search(basename(destination))
            if ep:
                self.confirm(basename(path), fid, int(ep[1]), () if ep[3] else (int(ep[2]),), history=True)
        self.history_offset = len(rows)

    def confirm(self, name, tmdb, season, episodes, *, history=False):
        bare = bare_number(name)
        if not bare:
            return
        prefix, number = bare
        anchors = (self.history if history else self.anchors)[prefix]
        identity = (tmdb, season) if season and episodes == (number,) else None
        if anchors.get(number, identity) != identity:
            identity = None
        anchors[number] = identity

    def infer(self, file):
        bare = bare_number(file.name)
        if not bare or file.name not in self.files:
            return None
        prefix, number = bare
        numbers = self.numbers[prefix]
        anchors = self.anchors.get(prefix, {})
        prior = self.history.get(prefix, {})
        if len(anchors.keys() | prior.keys()) < 2 or numbers[number] != 1:
            return None
        identities = set(anchors.values()) | set(prior.values())
        if len(identities) != 1 or None in identities:
            return None
        # Require two independent confirmations in this contiguous run.
        found = 0
        for step in (-1, 1):
            pos = number + step
            while numbers[pos] == 1 or (pos not in numbers and pos in prior):
                if pos in anchors or pos in prior:
                    found += 1
                    if found >= 2:
                        return (*next(iter(identities)), number)
                pos += step
        return None

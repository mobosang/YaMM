"""Bounded recognition groups and virtual archive slots. No drive operations here."""
import asyncio
from collections import defaultdict
from dataclasses import dataclass, replace
from posixpath import basename, dirname, splitext
from typing import TYPE_CHECKING

from ..organizer_discovery import video
from ..organizer_rules import Review, name_key, series_directory
from .index import INDEX_BATCH

if TYPE_CHECKING:
    from ..organizer import ReadyMove


def _episode_clue(entry, rules):
    """A grouping hint only. Final identity always comes from recognize()."""
    if not hasattr(rules, 'name_rules'):
        return None
    parent = dirname(entry.path)
    try:
        clue = rules.name_rules(splitext(entry.name)[0], basename(parent), basename(dirname(parent)))
    except (Review, ValueError):
        return None
    if (clue.kind in ('', 'tv') and not clue.uncertain and clue.season and
            len(clue.episodes) == 1 and clue.episodes[0] > 0):
        return clue


def episode_hint(entry, rules):
    clue = _episode_clue(entry, rules)
    if clue and (title := name_key(clue.title)):
        return dirname(entry.path), title, clue.year, clue.season, clue.episodes


async def cluster_versions(entries, rules, check):
    """Place separated releases together before the bounded queue splits a large listing."""
    groups = {}
    for pos, entry in enumerate(entries):
        if pos and pos % INDEX_BATCH == 0:
            await asyncio.sleep(0)
            check()
        key = episode_hint(entry, rules) if video(entry) else None
        groups.setdefault(key or pos, []).append(entry)
    return [e for group in groups.values() for e in group]


def split_pack(items, rules):
    """Carry the last episode over a microbatch boundary. A huge group still makes progress."""
    if len(items) < INDEX_BATCH:
        return items, []
    key = episode_hint(items[-1].entry, rules)
    if not key:
        return items, []
    end = len(items) - 1
    while end and episode_hint(items[end - 1].entry, rules) == key:
        end -= 1
    return (items[:end], items[end:]) if end else (items, [])


def recognition_order(items, rules, source, counts):
    """Resolve a tagged sibling first. Never assign its ID or episode to another file."""
    groups = defaultdict(list)
    for pos, item in enumerate(items):
        entry = item.entry
        folder = series_directory(entry.path, source)
        if folder == source or folder.count('/') < 3:
            continue
        clue = _episode_clue(entry, rules)
        if clue and (title := name_key(clue.title)):
            groups[folder, title, clue.year, clue.season].append((pos, clue))
    ordered = list(items)
    for group in groups.values():
        if len(group) < 2:
            continue
        ids = {c.tmdb for _, c in group if c.tmdb}
        if len(ids) > 1:
            continue
        counts['local_series'] += 1
        # Move only a trusted anchor forward. Preserve original order for ties,
        # same-episode versions, and untagged or ambiguous packs.
        if ids:
            anchor = next(i for i, (_, c) in enumerate(group) if c.tmdb)
            if anchor and all(c.episodes != group[anchor][1].episodes for _, c in group[:anchor]):
                for i in range(anchor, 0, -1):
                    ordered[group[i][0]] = items[group[i - 1][0]]
                ordered[group[0][0]] = items[group[anchor][0]]
    return ordered


@dataclass(frozen=True)
class Election:
    winner: 'ReadyMove'
    remaining: tuple['ReadyMove', ...]
    generation: int


class VirtualArchive:
    """Only rank comparable incoming versions in the same real wash slot."""

    def __init__(self, context, index, scoring):
        self.config = context.config
        self.rules = context.rules
        self.counts = context.state.index_counts
        self.index = index
        self.scoring = scoring

    @staticmethod
    def _identity(move):
        candidate = move.identified
        if (not candidate or move.record['review_action'] or not getattr(candidate, 'relative', '')
                or candidate.duplicate_paths or candidate.local_winner):
            return None
        clues = candidate.clues
        if not clues.tmdb or clues.uncertain:
            return None
        if clues.kind == 'tv':
            if not clues.season or len(clues.episodes) != 1 or clues.episodes[0] <= 0:
                return None
        elif clues.kind != 'movie' or clues.episodes:
            return None
        return (candidate.relative, clues.kind, clues.tmdb, clues.season, tuple(clues.episodes))

    def _elect(self, versions, rule):
        # Keep the configured delta, exclusions and original order for ties.
        best = versions[0]
        for candidate in versions[1:]:
            if self.rules.compare(rule, candidate[1], best[1]).accepted:
                best = candidate
        return Election(best[0], tuple(v[0] for v in versions if v is not best), best[2])

    def _duplicate_slot(self, move):
        """A hint may yield to a different episode. Never infer deletion rights here."""
        item = move.identified
        if (not self.config['wash'] or not item or not item.duplicate_paths or item.local_winner
                or move.record['review_action'] or move.record['cursor'] or move.record['plan']):
            return None
        source = _episode_clue(move.entry, self.rules)
        if not source:
            return None
        slot = source.season, source.episodes
        for path in item.duplicate_paths:
            resident = _episode_clue(replace(move.entry, path=path), self.rules)
            if not resident or (resident.season, resident.episodes) != slot:
                return None
        return slot

    def write_order(self, moves, *, lookahead=False):
        """Prioritize independent TV landings within the same complete source listing.

        Hashes, landing names and ambiguous hints remain ordering barriers.
        Native versions of one episode keep their original relative order.
        """
        ordered, groups, hints, used = [], {}, [], set()
        slots = defaultdict(set)
        editions = defaultdict(int)
        generation = None

        def flush(*, defer=False):
            if groups and hints:
                first = next(iter(groups.values()))
                first[0] = replace(first[0], mixed_pack=True)
            for group in groups.values():
                ordered.extend(group)
            if not defer:
                ordered.extend(hints)
                hints.clear()
            groups.clear()
            slots.clear()
            editions.clear()
            used.clear()

        for move in moves:
            identity = self._identity(move)
            landing = identity is not None and identity[1] == 'tv'
            slot = identity[3:] if landing else self._duplicate_slot(move)
            current = self.index.generation(move.entry) if slot else None
            if not current or current != generation:
                flush()
                generation = current
            if not current:
                ordered.append(move)
                continue
            typ, sha = move.entry.optical_hash
            # Hints have no recognized TMDB ID. A matching season and episode
            # is enough to prevent overtaking, even for a different title.
            keys = {('id', move.entry.id),
                    ('sha', typ, sha.strip().lower(), move.entry.size),
                    ('stem', splitext(move.entry.name)[0].casefold())}
            if landing:
                folder, _, tmdb, season, _ = identity
                target = self.config['archive'] + '/' + folder
                keys.update(('path', (target + '/' + name).casefold())
                            for name in (move.entry.name, move.identified.final_name))
            else:
                tmdb = None
                keys.update(('path', path.casefold()) for path in move.identified.duplicate_paths)
            owners = slots[slot]
            # A01 B01 A02 B02 -> A01 A02 B01 B02. Only move an independent
            # episode forward, never a competing version of the same slot.
            # All candidates still re-plan against the current target.
            sibling = (landing and tmdb in owners and self.config.get('guangya_native')
                       and editions[folder, tmdb, slot] and not move.record.get('depends_on_id'))
            if used & keys or (owners and (not landing or None in owners or (tmdb in owners and not sibling))):
                flush()
                ordered.append(move)
                continue
            owners.add(tmdb)
            used.update(keys)
            if landing:
                edition = editions[folder, tmdb, slot]
                editions[folder, tmdb, slot] += 1
                if edition:
                    self.counts['native_edition_grouped'] += 1
                groups.setdefault((folder, tmdb, season, edition), []).append(
                    replace(move, write_generation=current, edition=edition))
            else:
                hints.append(move)
        # Only a mixed tail can yield to the next already queued microbatch.
        flush(defer=bool(lookahead and groups and hints))
        return ordered, hints

    def plan(self, moves):
        if not self.config['wash']:
            return moves, []
        by_work = defaultdict(list)
        reserved = {}
        conflicts = set()
        for move in moves:
            identity = self._identity(move)
            if identity:
                by_work[identity].append(move)
            # An ineligible release can still occupy the same destination.
            item = move.identified
            if item and getattr(item, 'relative', '') and getattr(item, 'final_name', ''):
                key = (item.relative.casefold(), item.final_name.casefold())
                owner = reserved.setdefault(key, identity)
                if owner != identity:
                    conflicts.update(work for work in (owner, identity) if work is not None)
        self.counts['local_name_conflicts'] += len(conflicts)

        assigned = {}
        for identity, work in by_work.items():
            if len(work) < 2 or identity in conflicts:
                continue
            slots = defaultdict(list)
            try:
                rule = self.rules.quality_rule(self.config['quality'])
                for move in work:
                    generation = self.index.generation(move.entry)
                    if generation is None:
                        break
                    facts = self.scoring(move.entry, move.identified.facts)
                    if not self.rules.eligible(rule, facts):
                        break
                    slot = self.rules.version(rule, facts)
                    if slot is None:
                        break
                    slots[slot].append((move, facts, generation))
                else:
                    # Distinct HDR/SDR slots stay independent. Preserve occupancy
                    # order so the live max_versions policy remains authoritative.
                    elections = [self._elect(v, rule) for v in slots.values() if len(v) > 1]
                    for election in elections:
                        for member in (election.winner, *election.remaining):
                            assigned[member.record['id']] = election
            except (Review, ValueError):
                continue  # Missing evidence or unsupported scoring needs a live decision.

        first, contested, seen = [], [], set()
        for move in moves:
            group = assigned.get(move.record['id'])
            if group:
                key = group.winner.record['id']
                if key in seen:
                    continue
                seen.add(key)
                move = group.winner
                contested.append(group)
            first.append(move)
        return first, contested

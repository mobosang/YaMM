"""Manual duplicate detection and safe cleanup for archived cloud media."""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import suppress
from pathlib import Path, PurePosixPath

from .cloud import CloudError

log = logging.getLogger(__name__)


def _parse_json(raw, default):
    if not raw:
        return default
    try:
        val = json.loads(raw)
    except (TypeError, ValueError):
        return default
    return val if isinstance(val, type(default)) else default


def _parse_om_hash(raw):
    arr = _parse_json(raw, [])
    if (
        len(arr) == 2
        and isinstance(arr[0], int)
        and arr[0] in (2, 3)
        and isinstance(arr[1], str)
        and len(arr[1]) == 40
    ):
        return arr[0], arr[1].lower()
    return None


def _parse_fingerprint(raw):
    arr = _parse_json(raw, [])
    if len(arr) >= 2 and isinstance(arr[0], str) and arr[0] and isinstance(arr[1], int) and arr[1] > 0:
        mtime = arr[2] if len(arr) >= 3 and isinstance(arr[2], str) else ''
        return arr[0], arr[1], mtime
    return None


def _load_plans(db):
    plans = {}
    for row in db.execute('SELECT id, settings FROM strm_plans'):
        cfg = _parse_json(row['settings'], {})
        plans[row['id']] = {
            'name': str(cfg.get('name') or f'方案 #{row["id"]}'),
            'source': str(cfg.get('source') or '').rstrip('/'),
            'output': str(cfg.get('output') or ''),
        }
    return plans


def _keep_rank(item):
    """Higher tuple = better candidate to keep."""
    name = item['name']
    stem = PurePosixPath(name).stem
    clean_stem = not stem.endswith(' ') and not stem.endswith(' -')
    return (
        1 if item['has_strm'] else 0,
        1 if clean_stem else 0,
        len(name),
        item['mtime'] or '',
        item['source'],
    )


def scan_duplicates(store, *, page: int = 1, page_size: int = 20, q: str = '', scope: str = 'all'):
    db = store.db
    plans = _load_plans(db)
    indexed_files = db.execute(
        "SELECT COUNT(*) FROM strm_items WHERE state='done' AND om_hash != ''"
    ).fetchone()[0]
    rows = db.execute(
        """SELECT plan_id, source, fingerprint, artifacts, om_hash, updated
           FROM strm_items
           WHERE state = 'done'
             AND om_hash IS NOT NULL
             AND om_hash != ''
             AND om_hash IN (
               SELECT om_hash FROM strm_items
               WHERE state = 'done' AND om_hash IS NOT NULL AND om_hash != ''
               GROUP BY om_hash HAVING COUNT(*) > 1
             )"""
    ).fetchall()

    grouped: dict[tuple[int, str, int], list[dict]] = {}
    for row in rows:
        parsed_hash = _parse_om_hash(row['om_hash'])
        parsed_fp = _parse_fingerprint(row['fingerprint'])
        if not parsed_hash or not parsed_fp:
            continue
        hash_type, sha1 = parsed_hash
        file_id, size, mtime = parsed_fp
        source = str(row['source'] or '')
        if not source:
            continue
        artifacts = _parse_json(row['artifacts'], {})
        strm_paths = sorted(k for k in artifacts.keys() if isinstance(k, str) and k.lower().endswith('.strm'))
        p = PurePosixPath(source)
        plan_info = plans.get(row['plan_id'], {'name': f'方案 #{row["plan_id"]}', 'source': '', 'output': ''})
        grouped.setdefault((hash_type, sha1, size), []).append({
            'plan_id': row['plan_id'],
            'plan_name': plan_info['name'],
            'source': source,
            'dir': str(p.parent),
            'name': p.name,
            'file_id': file_id,
            'size': size,
            'mtime': mtime,
            'has_strm': bool(strm_paths),
            'strm_paths': strm_paths,
        })

    all_groups = []
    same_dir_groups = 0
    cross_dir_groups = 0
    total_extra_files = 0
    reclaimable_bytes = 0

    for (hash_type, sha1, size), items in grouped.items():
        if len(items) < 2:
            continue
        # Mark best candidate to keep
        best_idx = max(range(len(items)), key=lambda i: _keep_rank(items[i]))
        ordered = []
        for idx, it in enumerate(items):
            ordered.append({**it, 'recommended_keep': idx == best_idx})
        # Put recommended_keep first, then by source
        ordered.sort(key=lambda x: (0 if x['recommended_keep'] else 1, x['source']))
        dirs = {it['dir'] for it in ordered}
        same_dir = len(dirs) == 1
        if same_dir:
            same_dir_groups += 1
        else:
            cross_dir_groups += 1
        extra = len(ordered) - 1
        group_reclaim = extra * size
        total_extra_files += extra
        reclaimable_bytes += group_reclaim
        all_groups.append({
            'key': f'{hash_type}:{sha1}:{size}',
            'hash_type': hash_type,
            'sha1': sha1,
            'size': size,
            'same_dir': same_dir,
            'reclaimable_bytes': group_reclaim,
            'items': ordered,
        })

    # Largest space savings first
    all_groups.sort(key=lambda g: (-g['reclaimable_bytes'], -g['size'], g['sha1']))

    needle = q.strip().lower()
    filtered = []
    for g in all_groups:
        if scope == 'same_dir' and not g['same_dir']:
            continue
        if scope == 'cross_dir' and g['same_dir']:
            continue
        if needle:
            if needle not in g['sha1'] and not any(needle in it['source'].lower() for it in g['items']):
                continue
        filtered.append(g)

    page_size = max(1, min(int(page_size), 200))
    total_filtered = len(filtered)
    pages = max(1, (total_filtered + page_size - 1) // page_size)
    page = max(1, min(int(page), pages))
    start = (page - 1) * page_size

    return {
        'summary': {
            'indexed_files': indexed_files,
            'total_groups': len(all_groups),
            'total_extra_files': total_extra_files,
            'reclaimable_bytes': reclaimable_bytes,
            'same_dir_groups': same_dir_groups,
            'cross_dir_groups': cross_dir_groups,
        },
        'filtered_groups': total_filtered,
        'page': page,
        'pages': pages,
        'page_size': page_size,
        'groups': filtered[start:start + page_size],
    }


def _safe_unlink_strm(base_dir: Path, rel_paths: list[str]) -> int:
    removed = 0
    try:
        resolved_base = base_dir.resolve()
    except OSError:
        return 0
    for rel in rel_paths:
        if not rel or not rel.lower().endswith('.strm'):
            continue
        candidate = base_dir / rel.lstrip('/')
        try:
            resolved = candidate.resolve()
            if not resolved.is_relative_to(resolved_base):
                continue
            if resolved.is_file():
                resolved.unlink()
                removed += 1
        except OSError as err:
            log.warning('Failed to remove STRM %s: %s', candidate, err)
    return removed


async def delete_duplicates(store, cloud, strm, requested_items: list[dict]):
    if not requested_items:
        raise ValueError('请先勾选需要清理的重复文件')
    if len(requested_items) > 1000:
        raise ValueError('单次最多清理 1000 个文件，请分批操作')

    db = store.db
    plans = _load_plans(db)

    # Deduplicate requested (plan_id, source)
    unique_keys = []
    seen = set()
    for item in requested_items:
        key = (int(item['plan_id']), str(item['source']))
        if key not in seen:
            seen.add(key)
            unique_keys.append(key)

    resolved = []
    errors = []
    by_group: dict[tuple[int, str, int], list[dict]] = {}

    for plan_id, source in unique_keys:
        row = db.execute(
            "SELECT plan_id, source, fingerprint, artifacts, om_hash FROM strm_items WHERE plan_id=? AND source=? AND state='done'",
            (plan_id, source),
        ).fetchone()
        if not row:
            errors.append(f'记录已不存在：{PurePosixPath(source).name}')
            continue
        parsed_hash = _parse_om_hash(row['om_hash'])
        parsed_fp = _parse_fingerprint(row['fingerprint'])
        if not parsed_hash or not parsed_fp:
            errors.append(f'缺少有效指纹，已跳过：{PurePosixPath(source).name}')
            continue
        hash_type, sha1 = parsed_hash
        file_id, size, _ = parsed_fp
        artifacts = _parse_json(row['artifacts'], {})
        strm_paths = [k for k in artifacts.keys() if isinstance(k, str) and k.lower().endswith('.strm')]
        # Also infer expected .strm relative path in case artifacts was empty
        plan_info = plans.get(plan_id) or {}
        src_root = plan_info.get('source', '')
        if src_root and source.startswith(src_root + '/'):
            rel_video = source[len(src_root) + 1:]
            inferred_strm = str(PurePosixPath(rel_video).with_suffix('.strm'))
            if inferred_strm not in strm_paths:
                strm_paths.append(inferred_strm)
        entry = {
            'plan_id': plan_id,
            'source': source,
            'file_id': file_id,
            'hash_type': hash_type,
            'sha1': sha1,
            'size': size,
            'strm_paths': strm_paths,
            'output': plan_info.get('output', ''),
        }
        by_group.setdefault((hash_type, sha1, size), []).append(entry)

    # Hard safety guard: never delete ALL copies of any (hash_type, sha1, size) group
    for (hash_type, sha1, size), group_reqs in by_group.items():
        om_hash_json = json.dumps([hash_type, sha1])
        # Match both compact and spaced JSON formatting in strm_items.om_hash
        existing_rows = db.execute(
            "SELECT fingerprint FROM strm_items WHERE state='done' AND (om_hash=? OR om_hash=?)",
            (om_hash_json, json.dumps([hash_type, sha1], separators=(',', ':'))),
        ).fetchall()
        existing_count = sum(
            1 for r in existing_rows
            if (fp := _parse_fingerprint(r['fingerprint'])) and fp[1] == size
        )
        if len(group_reqs) >= existing_count:
            errors.append(f'安全保护：SHA-1 {sha1[:10]}… 至少须保留 1 份，已跳过该组')
            continue
        resolved.extend(group_reqs)

    deleted = 0
    strm_removed = 0
    reclaimed_bytes = 0
    task_ids = []

    # Process in chunks of 50 fileIds to Guangya native recycle bin
    for idx, i in enumerate(range(0, len(resolved), 50)):
        if idx > 0:
            await asyncio.sleep(0.3)
        chunk = resolved[i:i + 50]
        file_ids = [item['file_id'] for item in chunk]
        try:
            async with cloud.operation_lock:
                task_id = await cloud.delete_cleanup_targets(file_ids)
            task_ids.append(task_id)
        except CloudError as err:
            errors.append(f'移入光鸭回收站失败：{err}')
            continue

        # Remove local STRM files and clear strm_items rows so they cannot be double-deleted
        with db:
            for item in chunk:
                db.execute(
                    'DELETE FROM strm_items WHERE plan_id=? AND source=?',
                    (item['plan_id'], item['source']),
                )
                deleted += 1
                reclaimed_bytes += item['size']
                if item['output'] and strm is not None:
                    with suppress(ValueError, OSError):
                        base = strm.output_path(item['output'])
                        strm_removed += _safe_unlink_strm(base, item['strm_paths'])

    return {
        'deleted': deleted,
        'strm_removed': strm_removed,
        'reclaimed_bytes': reclaimed_bytes,
        'task_ids': task_ids,
        'errors': errors,
    }


async def clean_recommended_duplicates(store, cloud, strm, *, scope: str = 'all', q: str = '', limit: int = 500):
    limit = max(1, min(int(limit), 1000))
    # Scan all matching groups by grabbing up to 200 groups per slice until we collect `limit` extra items
    extras: list[dict] = []
    page = 1
    while len(extras) < limit:
        batch = scan_duplicates(store, page=page, page_size=200, q=q, scope=scope)
        groups = batch['groups']
        if not groups:
            break
        for g in groups:
            for item in g['items']:
                if not item['recommended_keep']:
                    extras.append({'plan_id': item['plan_id'], 'source': item['source']})
                    if len(extras) >= limit:
                        break
            if len(extras) >= limit:
                break
        if page >= batch['pages']:
            break
        page += 1
    if not extras:
        return {'deleted': 0, 'strm_removed': 0, 'reclaimed_bytes': 0, 'task_ids': [], 'errors': []}
    return await delete_duplicates(store, cloud, strm, extras)

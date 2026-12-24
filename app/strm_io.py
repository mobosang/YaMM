"""Private Go file operations. The scanner owns CD2 checks and publication."""
import asyncio
import base64
import hashlib
import json
import logging
import re
import stat
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

import httpx

from .om_cache import BlobRef
from .organizer_lookup import LookupError

log = logging.getLogger(__name__)
BATCH_SIZE = 64


@dataclass(frozen=True)
class PreparedFile:
    path: Path
    digest: str


def available(client):
    return getattr(client, 'strm_files_enabled', False) and client.active


async def _request(client, **params):
    try:
        reply = await asyncio.to_thread(client.post, '/control/strm/files', params, timeout=25)
    except (httpx.HTTPError, RuntimeError, OSError):
        raise LookupError('Go 文件服务暂不可用') from None
    except ValueError as error:
        raise LookupError(str(error)) from None
    if not isinstance(reply, dict):
        raise LookupError('Go 文件服务回执无效')
    return reply


async def verify_existing(client, store, plan_id, config, root, entries):
    """Return only positive checks. Never turn a failed check into an overwrite."""
    if len(entries) < 4 or not available(client):
        return {}
    sources = [entry.path for entry in entries]
    rows = store.rows(f"""SELECT source,artifacts FROM strm_items WHERE plan_id=? AND state='done'
                        AND source IN ({','.join('?' for _ in sources)})""", (plan_id, *sources))
    if len(rows) < 4:
        return {}
    checks = []
    for row in rows:
        rel = PurePosixPath(row['source'][len(config['source']) + 1:])
        checks.append(dict(pointer=str(rel.with_suffix('.strm')), target=config['mount'] + '/' + str(rel) + '\n',
                           artifacts=list(json.loads(row['artifacts']))))
    try:
        valid = (await _request(client, root=str(root), checks=checks)).get('valid')
    except LookupError:
        log.warning('STRM batch validation unavailable, checking files individually')
        return {}
    if not isinstance(valid, list) or len(valid) != len(rows):
        return {}
    return {row['source']: row['artifacts'] for row, ok in zip(rows, valid) if ok is True}


async def prepare(client, directory, assets, images, blobs):
    """Write one resource into a private, disposable directory on the output mount."""
    files = {role: {'image': path, 'optional': True} for role, path in images.items()}
    for role, data in assets.items():
        files[role] = ({'blob': data.digest} if isinstance(data, BlobRef)
                       else {'data': base64.b64encode(data).decode('ascii')})
    reply = await _request(client, root=str(directory.parent), stage=directory.name,
                           blob_root=str(blobs.absolute()) if blobs else '', files=files)
    digests = reply.get('digests')
    if not isinstance(digests, dict) or digests.keys() != files.keys():
        raise LookupError('Go 临时文件回执不完整')
    prepared = {}
    for role, digest in digests.items():
        if role in images and digest == '':  # Invalid TMDB path/signature or HTTP 404.
            continue
        if (not isinstance(digest, str) or not re.fullmatch('[0-9a-f]{64}', digest)
                or digest != files[role].get('blob', digest)):
            raise LookupError('Go 临时文件校验码无效')
        path = directory / role
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or not info.st_size:
            raise LookupError('Go 临时文件不可用')
        if role == 'pointer' and digest != hashlib.sha256(assets[role]).hexdigest():
            raise LookupError('Go 临时 STRM 内容不匹配')
        prepared[role] = PreparedFile(path, digest)
    return prepared

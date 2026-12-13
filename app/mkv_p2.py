"""Verify a complete, local MKV. Never follows a link or opens a CDN connection."""
from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import io
import mmap
import os
import re
from threading import Lock

from .attachment_layout import (ATTACHMENTS, CLUSTER, HEAD, MIB, describe_attachment,
                                elements, inspect_layout, segment, vint)


@dataclass
class Analysis:
    info: dict
    prefix: bytes | None = None
    # Raw media stays local. Only info may enter the OM catalogue.
    cluster: bytes = b''
    cues: bytes = b''


def require(condition):
    if not condition:
        raise ValueError('unsupported layout')


def fingerprints(data):
    raw, pieces = hashlib.sha1(), hashlib.sha1()
    for pos in range(0, len(data), 2*MIB):
        block = data[pos:pos+2*MIB]
        raw.update(block)
        pieces.update(hashlib.sha1(block).digest())
    return {2: raw.hexdigest(), 3: pieces.hexdigest()}


# Font names and coverage are properties of a font. Never share the selection
# of a font from one film with another, even with identical attachment sets.
_faces = OrderedDict()
_lock = Lock()


def font_face(data, attachment):
    from fontTools.ttLib import TTFont
    digest = attachment['sha256']
    with _lock:
        if digest in _faces:
            _faces.move_to_end(digest)
            return _faces[digest]
    a, size = attachment['dataOffset'], attachment['size']
    require(0 < size <= 48*MIB and data[a:a+4] in (b'\x00\x01\x00\x00', b'OTTO', b'true'))
    with TTFont(io.BytesIO(data[a:a+size]), lazy=True) as font:
        names = frozenset(n.toUnicode().strip().casefold() for n in font['name'].names
                          if n.nameID in (1, 4, 6, 16))
        # Legacy fonts may have no Unicode map. Their names still participate
        # in ambiguity checks, but they can never prove glyph coverage.
        table = font.getBestCmap() or {}
        require(names and len(table) <= 131072)
        chars = frozenset(k for k, glyph in table.items() if glyph != '.notdef')
    with _lock:
        _faces[digest] = names, chars
        if len(_faces) > 16:
            _faces.popitem(last=False)
    return names, chars


def styles_for(data, a, b):
    require(0 < b-a <= MIB)
    lines = data[a:b].decode('utf-8-sig').splitlines()
    styles = {}
    section = ''
    formatted = False
    for line in lines:
        line = line.strip()
        require('\0' not in line)
        if line.startswith('['):
            section = line.lower()
            formatted = False
            require(section not in ('[fonts]', '[graphics]', '[v4 styles]', '[v4++ styles]'))
        elif section == '[v4+ styles]' and line.startswith('Format:'):
            require([s.strip() for s in line[7:].split(',')[:2]] == ['Name', 'Fontname'])
            formatted = True
        elif section == '[v4+ styles]' and line.startswith('Style:'):
            require(formatted)
            name, family, _ = line[6:].split(',', 2)
            name = name.strip()
            require(name and name not in styles and family.strip())
            styles[name] = family.strip()
        elif section == '[v4+ styles]':
            require(not line or line.startswith(';'))
        elif section == '[events]':
            require(not line or line.startswith(('Format:', ';')))
    require(styles)
    return styles


def track_styles(data, a, b):
    subtitles = {}
    tracks = set()
    video = False
    for tag, _, i, j in elements(data, a, b):
        if tag != 0xae:
            continue
        fields = {}
        for k, _, s, t in elements(data, i, j):
            require(k != 0x7446)  # AttachmentLink
            if k in (0xd7, 0x83, 0x86, 0x63a2, 0x6d80):
                require(k not in fields)
                fields[k] = (s, t)
        def number(k):
            p, q = fields[k]
            require(0 < q-p <= 8)
            return int.from_bytes(data[p:q], 'big')
        n, kind = number(0xd7), number(0x83)
        require(n and n not in tracks and kind in (1, 2, 17))
        tracks.add(n)
        if kind == 1:
            video = True
        if kind == 17:
            s, t = fields[0x86]
            require(data[s:t] == b'S_TEXT/ASS' and 0x6d80 not in fields)
            subtitles[n] = styles_for(data, *fields[0x63a2])
    require(video and subtitles)
    return tracks, subtitles


def requirements(line, styles, used):
    packet = line.decode('utf-8').split(',', 8)
    require(len(packet) == 9 and b'\0' not in line)
    initial = styles[packet[2]]
    family = initial
    for bit in re.split(r'(\{[^{}]*\})', packet[-1]):
        if bit.startswith('{') and bit.endswith('}'):
            ops = bit[1:-1].split('\\')
            require(not ops[0])
            for op in ops[1:]:
                if op.startswith('fn'):
                    family = op[2:].strip()
                    require(family)
                elif op.startswith('r'):
                    family = styles[op[1:]] if op[1:] else initial
                else:
                    # Reject transformations, vector drawings, encoding or unknown overrides.
                    require(re.fullmatch(r'(?:an[1-9]|pos\([\d., -]+\)|fad\([\d, ]+\)|[bius]\d+|'
                                         r'(?:fs|bord|shad)[\d.]+|[1-4]?[ca]&H[0-9a-fA-F]+&?)', op))
            continue
        require('{' not in bit and '}' not in bit)
        text = bit.replace('\\N','').replace('\\n','').replace('\\h',' ')
        if text.strip():
            used.setdefault(family.casefold(), set()).update(map(ord, text))
            require(len(used) <= 64)


def inspect_cluster(data, start, end, tracks, subtitles, used):
    for tag, _, a, b in elements(data, start, end):
        if tag == 0xa0:
            blocks = []
            for k, _, s, t in elements(data, a, b):
                require(k not in (0xa4, 0x75a1))  # CodecState, BlockAdditions
                if k == 0xa1:
                    blocks.append((s, t))
            require(len(blocks) == 1)
            a, b = blocks[0]
        elif tag != 0xa3:
            require(tag != 0xaf)
            continue
        num, s = vint(data, a)
        require(num in tracks and s+3 <= b)
        if num in subtitles:
            require(not data[s+2] & 6 and b-s < MIB)
            requirements(data[s+3:b], subtitles[num], used)


def size4(value):
    require(0 <= value < (1<<28)-1)
    return (value | (1<<28)).to_bytes(4, 'big')


def build(data, info):
    used, files, seen, uids = {}, [], set(), set()
    tracks = subtitles = None
    first = None
    for tag, offset, a, b in elements(data, segment(data, len(data)), len(data)):
        require(tag not in (0xbf, 0x18538067))  # Segment-wide CRC or linked content
        if tag in (0x1654ae6b, ATTACHMENTS):
            require(tag not in seen and first is None)
            seen.add(tag)
        if tag == 0x1654ae6b:
            tracks, subtitles = track_styles(data, a, b)
        elif tag == ATTACHMENTS:
            require(offset == info['attachmentOffset'] and b == info['attachmentEnd'])
            for k, x, i, j in elements(data, a, b):
                require(k == 0x61a7 and len(files) < 64)
                item = describe_attachment(data, x, i, j)
                require(item['uid'] not in uids and int(item['uid']) > 0)
                uids.add(item['uid'])
                fields = [t for t, _, _, _ in elements(data, i, j)]
                require(all(fields.count(t) == 1 for t in (0x466e, 0x4660, 0x465c, 0x46ae)))
                require(item['name'].lower().endswith(('.ttf','.otf')))
                files.append(item)
            info['attachments'] = files
        elif tag == 0x1254c367:
            require(b-a < 8*MIB and b'\x63\xc6' not in data[a:b])
        elif tag == CLUSTER:
            require(tracks and files)
            if first is None:
                first = offset
                require(first == info['attachmentEnd'])
                info['clusterOffset'] = first
            inspect_cluster(data, a, b, tracks, subtitles, used)
        elif tag == 0x1c53bb6b and first and first + MIB <= offset and len(data)-offset <= 2*MIB:
            # Only the start of a top-level Cues element is a valid tail.
            info.setdefault('cuesOffset', offset)
    require(first and used)
    faces = [font_face(data, f) for f in files]
    keep = set()
    for name, chars in used.items():
        hits = [i for i, (names, _) in enumerate(faces) if name in names]
        require(len(hits) == 1 and chars.issubset(faces[hits[0]][1]))
        keep.add(hits[0])
    info.update(requiredFonts=[f['name'] for i, f in enumerate(files) if i in keep],
                skippedRanges=[[f['offset'], f['end']] for i, f in enumerate(files) if i not in keep])
    off = info['attachmentOffset']
    length = sum(files[i]['end'] - files[i]['offset'] for i in keep)
    savings = first - off - length - 13
    if savings < 2*MIB or off+length+13 > 2*MIB:
        info.update(state='original', reason='low_gain' if savings < 2*MIB else 'large_prefix')
        return None
    # The first byte of Attachments and every byte from the first Cluster onward
    # stay at the original offsets, including SeekHead, Cues and chapter targets.
    body = b''.join(data[f['offset']:f['end']] for i,f in enumerate(files) if i in keep)
    prefix = data[:off] + b'\x19\x41\xa4\x69' + size4(length) + body + b'\xec' + size4(first-off-length-13)
    info.update(state='ready', reason='verified', savedBytes=first-len(prefix), prefixBytes=len(prefix))
    return prefix


def verify(data):
    info = inspect_layout(data[:HEAD], len(data))
    if info.get('attachmentBytes', 0) < 2*MIB:
        return Analysis(info)
    try:
        prefix = build(data, info)
        if prefix is not None and 'cuesOffset' in info:
            first = info['clusterOffset']
            return Analysis(info, prefix, data[first:first+MIB], data[info['cuesOffset']:])
    except Exception:
        # Untrusted font tables, packet syntax, unusual layouts or missing
        # codecs must never interrupt metadata extraction or alter playback.
        info.update(state='unverified', reason='dependencies')
        prefix = None
    return Analysis(info, prefix)


def analyze_file(path, cache, optical_hash):
    """Explicit offline proof for a full local copy. No filename or title matching."""
    with path.open('rb') as fp, mmap.mmap(fp.fileno(), 0, access=mmap.ACCESS_READ) as data:
        before = os.fstat(fp.fileno())
        hashes = fingerprints(data)
        if optical_hash[0] not in hashes or hashes[optical_hash[0]] != optical_hash[1]:
            raise ValueError('文件指纹不匹配')
        result = verify(data)
        after = os.fstat(fp.fileno())
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError('分析期间文件已发生变化')
        stored = cache.record_analysis(optical_hash, len(data), result)
        if not stored:
            raise ValueError('本机未保存分析结果')
        return stored


if __name__ == '__main__':
    import argparse
    import json
    from pathlib import Path
    from .playback_ranges import PlaybackRanges
    parser = argparse.ArgumentParser(description='核验已有本地 MKV，按内容指纹保存本机 P2 方案')
    parser.add_argument('--database', type=Path, required=True)
    parser.add_argument('--hash-type', type=int, required=True, choices=(2, 3))
    parser.add_argument('--sha1', required=True, help='本地 OM 记录中的 SHA-1')
    parser.add_argument('file', type=Path)
    args = parser.parse_args()
    store = PlaybackRanges(args.database)
    print(json.dumps(analyze_file(args.file, store, (args.hash_type, args.sha1.lower())), ensure_ascii=False))

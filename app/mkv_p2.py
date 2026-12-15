"""Verify a complete, local MKV. Never follows a link or opens a CDN connection."""
from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import io
import mmap
import os
import re
from threading import Lock

from .attachment_layout import (ATTACHED_FILE, ATTACHMENTS, CLUSTER, CLUSTER_ID, CUES,
                                CUES_ID, HEAD, MIB, SEGMENT, SPAN_LIMIT, VOID, LayoutInfo,
                                describe_attachment, elements, inspect_layout, segment, vint)

TRACKS = 0x1654AE6B
TRACK_ENTRY = 0xAE
TRACK_NUMBER = 0xD7
TRACK_TYPE = 0x83
CODEC_ID = 0x86
CODEC_PRIVATE = 0x63A2
CONTENT_ENCODINGS = 0x6D80
CONTENT_ENCODING = 0x6240
ENCODING_DEFAULTS = {0x5031: 0, 0x5032: 1, 0x5033: 0}  # order, scope, type
CONTENT_COMPRESSION = 0x5034
CONTENT_COMP_ALGO = 0x4254
ATTACHMENT_LINK = 0x7446
BLOCK_GROUP = 0xA0
BLOCK = 0xA1
SIMPLE_BLOCK = 0xA3
CODEC_STATE = 0xA4
BLOCK_ADDITIONS = 0x75A1
ENCRYPTED_BLOCK = 0xAF
CRC32 = 0xBF
TAGS = 0x1254C367
TAG_ATTACHMENT_UID = 0x63C6


@dataclass
class Analysis:
    info: LayoutInfo
    prefix: bytes | None = None
    # Raw media stays local. Only info may enter the OM catalogue.
    cluster: bytes = b''
    cues: bytes = b''

    def without_bytes(self):
        """Keep independent observations only. A P2 plan is unusable without its bytes."""
        if self.prefix is not None or self.cluster or self.cues:
            return None
        return Analysis(deepcopy(self.info))

    def playback_windows(self, size):
        """Reserve the verified first media block and Cues together, or neither."""
        first = self.info.get('clusterOffset')
        tail = size - len(self.cues)
        if (self.prefix is None or type(first) is not int or first < 0
                or len(self.cluster) != MIB or not self.cluster.startswith(CLUSTER_ID)
                or not self.cues.startswith(CUES_ID) or MIB + len(self.cues) > SPAN_LIMIT
                or tail != self.info.get('cuesOffset') or tail < first + MIB):
            return ()
        return ((first, self.cluster), (tail, self.cues))


def require(condition):
    if not condition:
        raise ValueError('unsupported layout')


def fingerprints(data, kind=None):
    """Probe and offline verification need only the hash provided by the drive."""
    hashes = {}
    if kind in (None, 2):
        hashes[2] = hashlib.sha1(data).hexdigest()
    if kind in (None, 3):
        pieces = hashlib.sha1()
        with memoryview(data) as view:
            for pos in range(0, len(data), 2*MIB):
                pieces.update(hashlib.sha1(view[pos:pos+2*MIB]).digest())
        hashes[3] = pieces.hexdigest()
    return hashes


def matches_fingerprint(data, optical_hash):
    if not optical_hash:
        return False
    kind, digest = optical_hash
    return kind in (2, 3) and fingerprints(data, kind)[kind] == digest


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


def _title_comment(line):
    # Only an inert, standard ASS title comment at t=0, never a dialogue.
    return re.fullmatch(r'Comment: *0,0:00:00\.00,0:00:00\.00,[^,]+,[^,]*,0+,0+,0+,,[^{}\\]*', line)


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
            if line.startswith('Format:'):
                formatted = [s.strip() for s in line[7:].split(',')] == [
                    'Layer', 'Start', 'End', 'Style', 'Name', 'MarginL', 'MarginR', 'MarginV', 'Effect', 'Text']
            else:
                require(not line or line.startswith(';') or (formatted and _title_comment(line)))
    require(styles)
    return styles


def _read_uint(data, start, end):
    require(0 < end-start <= 8)
    return int.from_bytes(data[start:end], 'big')


def _single_child(data, bounds, expected):
    children = elements(data, *bounds)
    tag, _, start, end = next(children)
    require(tag == expected and next(children, None) is None)
    return start, end


def _check_bitmap_track(data, fields):
    # PGS carries rendered bitmaps. Its packets and compression are kept verbatim.
    require(CODEC_PRIVATE not in fields)
    if CONTENT_ENCODINGS in fields:
        encoding = _single_child(data, fields[CONTENT_ENCODINGS], CONTENT_ENCODING)
        compression = None
        seen = set()
        for tag, _, start, end in elements(data, *encoding):
            require(tag not in seen)
            seen.add(tag)
            if tag == CONTENT_COMPRESSION:
                compression = (start, end)
            else:
                require(tag in ENCODING_DEFAULTS and _read_uint(data, start, end) == ENCODING_DEFAULTS[tag])
        require(compression is not None)
        if compression[0] != compression[1]:  # Matroska defaults to zlib (0).
            algorithm = _single_child(data, compression, CONTENT_COMP_ALGO)
            require(_read_uint(data, *algorithm) == 0)


def track_styles(data, start, end):
    subtitles = {}
    tracks = set()
    video = False
    for tag, _, entry_start, entry_end in elements(data, start, end):
        if tag != TRACK_ENTRY:
            continue
        fields = {}
        for field, _, begin, limit in elements(data, entry_start, entry_end):
            require(field != ATTACHMENT_LINK)
            if field in (TRACK_NUMBER, TRACK_TYPE, CODEC_ID, CODEC_PRIVATE, CONTENT_ENCODINGS):
                require(field not in fields)
                fields[field] = (begin, limit)
        number = _read_uint(data, *fields[TRACK_NUMBER])
        kind = _read_uint(data, *fields[TRACK_TYPE])
        require(number and number not in tracks and kind in (1, 2, 17))
        tracks.add(number)
        if kind == 1:
            video = True
        if kind == 17:
            begin, limit = fields[CODEC_ID]
            codec = data[begin:limit]
            if codec == b'S_HDMV/PGS':
                _check_bitmap_track(data, fields)
                continue
            require(codec == b'S_TEXT/ASS' and CONTENT_ENCODINGS not in fields)
            subtitles[number] = styles_for(data, *fields[CODEC_PRIVATE])
    require(video and subtitles)
    return tracks, subtitles


def collect_glyphs(line, styles, used):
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
    for tag, _, block_start, block_end in elements(data, start, end):
        if tag == BLOCK_GROUP:
            blocks = []
            for field, _, child_start, child_end in elements(data, block_start, block_end):
                require(field not in (CODEC_STATE, BLOCK_ADDITIONS))
                if field == BLOCK:
                    blocks.append((child_start, child_end))
            require(len(blocks) == 1)
            block_start, block_end = blocks[0]
        elif tag != SIMPLE_BLOCK:
            require(tag != ENCRYPTED_BLOCK)
            continue
        track, header = vint(data, block_start)
        require(track in tracks and header+3 <= block_end)
        if track in subtitles:
            require(not data[header+2] & 6 and block_end-header < MIB)
            collect_glyphs(data[header+3:block_end], subtitles[track], used)


def encode_ebml_size4(value):
    require(0 <= value < (1<<28)-1)
    return (value | (1<<28)).to_bytes(4, 'big')


def void_header(padding):
    return bytes([VOID]) + encode_ebml_size4(padding)


def _inspect_segment(data, info: LayoutInfo):
    used, files, seen, uids = {}, [], set(), set()
    tracks = subtitles = None
    first = None
    for tag, offset, a, b in elements(data, segment(data, len(data)), len(data)):
        require(tag not in (CRC32, SEGMENT))  # Segment-wide CRC or linked content
        if tag in (TRACKS, ATTACHMENTS):
            require(tag not in seen and first is None)
            seen.add(tag)
        if tag == TRACKS:
            tracks, subtitles = track_styles(data, a, b)
        elif tag == ATTACHMENTS:
            require(offset == info['attachmentOffset'] and b == info['attachmentEnd'])
            for field, position, start, end in elements(data, a, b):
                require(field == ATTACHED_FILE and len(files) < 64)
                item = describe_attachment(data, position, start, end, strict=True)
                require(item['uid'] not in uids and int(item['uid']) > 0)
                uids.add(item['uid'])
                require(item['name'].lower().endswith(('.ttf','.otf')))
                files.append(item)
            info['attachments'] = files
        elif tag == TAGS:
            require(b-a < 8*MIB and TAG_ATTACHMENT_UID.to_bytes(2, 'big') not in data[a:b])
        elif tag == CLUSTER:
            require(tracks and files)
            if first is None:
                first = offset
                require(first == info['attachmentEnd'])
                info['clusterOffset'] = first
            inspect_cluster(data, a, b, tracks, subtitles, used)
        elif tag == CUES and first and first + MIB <= offset and len(data)-offset <= 2*MIB:
            # Only the start of a top-level Cues element is a valid tail.
            info.setdefault('cuesOffset', offset)
    require(first and used)
    return first, files, used


def _required_font_indices(data, files, used):
    faces = [font_face(data, f) for f in files]
    keep = set()
    for name, chars in used.items():
        hits = [i for i, (names, _) in enumerate(faces) if name in names]
        require(len(hits) == 1 and chars.issubset(faces[hits[0]][1]))
        keep.add(hits[0])
    return keep


def build(data, info: LayoutInfo):
    first, files, used = _inspect_segment(data, info)
    keep = _required_font_indices(data, files, used)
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
    prefix = data[:off] + ATTACHMENTS.to_bytes(4, 'big') + encode_ebml_size4(length) + body + void_header(savings)
    info.update(state='ready', reason='verified', savedBytes=first-len(prefix), prefixBytes=len(prefix))
    return prefix


def verify(data):
    # The bound is on the element start. A complete local copy can supply
    # the remaining four ID bytes and up to eight size bytes at that boundary.
    info = inspect_layout(data[:HEAD+12], len(data))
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
        if not matches_fingerprint(data, optical_hash):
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

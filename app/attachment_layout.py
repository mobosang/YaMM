"""Bounded, offline layout observations. Offsets are never permission to change bytes."""
import hashlib
from typing import Literal, Required, TypedDict

MIB = 1 << 20
HEAD = 256 << 10
SPAN_LIMIT = HEAD + 2*MIB
MAX_SPANS = 128
TAIL = 16*MIB
LARGE_ATTACHMENT = 8*MIB
ATTACHMENTS = 0x1941A469
ATTACHED_FILE = 0x61A7
FILE_NAME = 0x466E
FILE_MIME = 0x4660
FILE_DATA = 0x465C
FILE_UID = 0x46AE
ATTACHMENT_FIELDS = {FILE_NAME, FILE_MIME, FILE_DATA, FILE_UID}
CLUSTER = 0x1F43B675
CUES = 0x1C53BB6B
SEGMENT = 0x18538067
EBML = 0x1A45DFA3
DOC_TYPE = 0x4282
VOID = 0xEC
CLUSTER_ID = CLUSTER.to_bytes(4, 'big')
CUES_ID = CUES.to_bytes(4, 'big')
EBML_ID = EBML.to_bytes(4, 'big')

LayoutState = Literal['ready', 'original', 'unverified']
LayoutReason = Literal[
    'verified', 'other_format', 'partial_header', 'no_front', 'small', 'dependencies',
    'fingerprint', 'low_gain', 'large_prefix', 'capacity', 'evicted',
]


class LayoutInfo(TypedDict, total=False):
    """JSON fields shared by a partial observation and a fully verified local MKV."""
    format: Required[str]
    state: Required[LayoutState]
    reason: Required[LayoutReason]
    attachmentOffset: int
    attachmentBytes: int
    attachmentEnd: int
    clusterOffset: int
    cuesOffset: int
    attachments: list[dict]
    requiredFonts: list[str]
    skippedRanges: list[list[int]]
    savedBytes: int
    prefixBytes: int


def vint(data, start, *, identifier=False):
    if start >= len(data) or not data[start]:
        raise ValueError('invalid EBML integer')
    width = 9 - data[start].bit_length()
    end = start + width
    if end > len(data) or (identifier and width > 4):
        raise ValueError('short EBML integer')
    raw = int.from_bytes(data[start:end], 'big')
    if identifier:
        return raw, end
    mask = (1 << (7*width)) - 1
    return (-1 if raw & mask == mask else raw & mask), end


def elements(data, pos, limit):
    """Use declared boundaries, even when only the header of a large element is present."""
    while pos < limit:
        tag, offset = vint(data, pos, identifier=True)
        length, start = vint(data, offset)
        if length < 0 and tag != SEGMENT:
            raise ValueError('unbounded child')
        end = limit if length < 0 else start + length
        if not start <= end <= limit:
            raise ValueError('element outside parent')
        yield tag, pos, start, end
        pos = end


def ebml_type(data, size):
    roots = elements(data, 0, size)
    first, _, begin, end = next(roots)
    if first != EBML or end > min(len(data), HEAD):
        raise ValueError('not EBML')
    doc, = [data[a:b] for t, _, a, b in elements(data, begin, end) if t == DOC_TYPE]
    return doc, roots


def segment(data, size):
    doc, roots = ebml_type(data, size)
    if doc != b'matroska':
        raise ValueError('not Matroska')
    return segment_start(roots, size)


def segment_start(roots, size):
    for tag, _, a, b in roots:
        if tag == SEGMENT and b == size:
            return a
        if tag != VOID:
            break
    raise ValueError('invalid Segment')


def describe_attachment(data, offset, start, end, *, strict=False):
    item = dict(offset=offset, end=end)
    seen = set()
    for tag, _, a, b in elements(data, start, end):
        if strict and tag in ATTACHMENT_FIELDS:
            if tag in seen:
                raise ValueError('duplicate attachment field')
            seen.add(tag)
        if tag == FILE_DATA:
            item.update(dataOffset=a, size=b-a)
            if b <= len(data):
                item['sha256'] = hashlib.sha256(memoryview(data)[a:b]).hexdigest()
        elif b-a <= 1024 and b <= len(data):
            if tag in (FILE_NAME, FILE_MIME):
                item['name' if tag == FILE_NAME else 'mime'] = data[a:b].rstrip(b'\0').decode('utf-8')
            elif tag == FILE_UID and b-a <= 8:
                item['uid'] = str(int.from_bytes(data[a:b], 'big'))
        if b > len(data):
            break
    if strict and seen != ATTACHMENT_FIELDS:
        raise ValueError('missing attachment field')
    return item


def inspect_layout(head, size, hint=None) -> LayoutInfo:
    """No reads, no guessed Cluster offsets. Incomplete dependencies remain unverified."""
    info = LayoutInfo(format='other', state='original', reason='other_format')
    if head[4:8] == b'ftyp':
        info['format'] = 'ISO BMFF'
        return info
    if head[:4] == b'RIFF' and head[8:12] == b'AVI ':
        info['format'] = 'AVI'
        return info
    if len(head) > 376 and head[0] == head[188] == head[376] == 0x47:
        info['format'] = 'MPEG-TS'
        return info
    if not head.startswith(EBML_ID):
        return info
    info.update(format='EBML', state='unverified', reason='partial_header')
    try:
        doc, roots = ebml_type(head, size)
        if doc == b'webm':
            return dict(format='WebM', state='original', reason='other_format')
        if doc != b'matroska':
            return info
        info['format'] = 'MKV'
        for step, (tag, off, a, b) in enumerate(elements(head, segment_start(roots, size), size)):
            if step >= 256 or off > HEAD:
                break
            if tag == CLUSTER:
                info.update(clusterOffset=off, state='original', reason='no_front')
                return info
            if tag != ATTACHMENTS:
                continue
            if not 0 < b-a or b > size-5:
                break
            info.update(attachmentOffset=off, attachmentBytes=b-a, attachmentEnd=b, attachments=[])
            if hint and hint.get('attachmentEnd') == b and hint.get('clusterOffset') is not None:
                info['clusterOffset'] = hint['clusterOffset']
            if b-a < 2*MIB:
                info.update(state='original', reason='small')
            else:
                info['reason'] = 'dependencies'
            for field, offset, start, end in elements(head, a, b):
                if field == ATTACHED_FILE and len(info['attachments']) < 64:
                    info['attachments'].append(describe_attachment(head, offset, start, end))
                if end > len(head):
                    break
            if head.startswith(CLUSTER_ID, b):
                info['clusterOffset'] = b
            return info
    except (ValueError, StopIteration):
        pass
    if info['format'] == 'MKV' and 'attachmentBytes' not in info and hint and hint.get('attachmentBytes'):
        info.update({k: hint[k] for k in ('attachmentOffset', 'attachmentBytes', 'attachmentEnd',
                                         'clusterOffset') if k in hint})
        info['reason'] = 'dependencies'
    return info


def prefix_of(spans):
    head = bytearray()
    for offset, data, _ in spans:
        if offset != len(head) or len(head) >= HEAD:
            break
        head.extend(data[:HEAD-len(head)])
    return bytes(head)

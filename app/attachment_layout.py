"""Bounded, offline layout observations. Offsets are never permission to change bytes."""
import hashlib

MIB = 1 << 20
HEAD = 256 << 10
ATTACHMENTS = 0x1941A469
CLUSTER = 0x1F43B675
SEGMENT = 0x18538067
EBML = 0x1A45DFA3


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
    doc, = [data[a:b] for t, _, a, b in elements(data, begin, end) if t == 0x4282]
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
        if tag != 0xec:
            break
    raise ValueError('invalid Segment')


def describe_attachment(data, offset, start, end):
    item = dict(offset=offset, end=end)
    for tag, _, a, b in elements(data, start, end):
        if tag == 0x465c:
            item.update(dataOffset=a, size=b-a)
            if b <= len(data):
                item['sha256'] = hashlib.sha256(memoryview(data)[a:b]).hexdigest()
        elif b-a <= 1024 and b <= len(data):
            if tag in (0x466e, 0x4660):
                item['name' if tag == 0x466e else 'mime'] = data[a:b].rstrip(b'\0').decode('utf-8')
            elif tag == 0x46ae and b-a <= 8:
                item['uid'] = str(int.from_bytes(data[a:b], 'big'))
        if b > len(data):
            break
    return item


def inspect_layout(head, size, hint=None):
    """No reads, no guessed Cluster offsets. Incomplete dependencies remain unverified."""
    info = dict(format='other', state='original', reason='other_format')
    if head[4:8] == b'ftyp':
        info['format'] = 'ISO BMFF'
        return info
    if head[:4] == b'RIFF' and head[8:12] == b'AVI ':
        info['format'] = 'AVI'
        return info
    if len(head) > 376 and head[0] == head[188] == head[376] == 0x47:
        info['format'] = 'MPEG-TS'
        return info
    if head[:4] != b'\x1a\x45\xdf\xa3':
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
            if step >= 256:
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
            for t, x, i, j in elements(head, a, b):
                if t == 0x61a7 and len(info['attachments']) < 64:
                    info['attachments'].append(describe_attachment(head, x, i, j))
                if j > len(head):
                    break
            if head[b:b+4] == b'\x1f\x43\xb6\x75':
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

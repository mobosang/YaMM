import asyncio
import base64
import hashlib
import json
import logging
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET

import httpx

from .cd2 import DriveError, cd2_read_lane, wait_guangya_send
from .attachment_layout import (CLUSTER_ID, HEAD, LARGE_ATTACHMENT, MAX_SPANS, MIB,
                                SPAN_LIMIT, TAIL, inspect_layout, prefix_of)
from .mkv_p2 import Analysis, matches_fingerprint, verify
from .om_cache import identity_key, mkv_layout
from .organizer_lookup import LookupError, TMDB
from .organizer_rules import Review, TMDB_TAG, parse_name
from .playback_ranges import ByteSpan, span_etag


MEDIA_SUFFIXES = {'.mkv', '.mp4', '.m4v', '.mov', '.webm'}
PROBE_DLL = Path(os.environ.get('ONEMEDIA_DLL', '/opt/onemedia/probe/OneMediaProbe.dll'))
DOTNET = os.environ.get('ONEMEDIA_DOTNET', '/opt/onemedia/dotnet/dotnet')
CDN_SUFFIXES = ('guangyacdn.com', 'guangyapan.com', '115cdn.com', '115.com', '115cdn.net', 'anxia.com')
MEDIA_HEADERS = {'user-agent', 'referer', 'origin', 'cookie'}
HEAD_TAIL_WINDOW = 64 * 1024


def _extract_contiguous_window(spans, start, length):
    """Assemble an exact [start, start+length) byte window from one or more adjacent/overlapping spans."""
    end = start + length
    buf = bytearray(length)
    covered = []
    for span in spans or ():
        offset, data = span[0], span[1]
        lo = max(start, offset)
        hi = min(end, offset + len(data))
        if lo < hi:
            buf[lo - start:hi - start] = data[lo - offset:hi - offset]
            covered.append((lo, hi))
    if not covered:
        return None
    covered.sort()
    cur_lo, cur_hi = covered[0]
    if cur_lo != start:
        return None
    for lo, hi in covered[1:]:
        if lo > cur_hi:
            return None
        if hi > cur_hi:
            cur_hi = hi
    return bytes(buf) if cur_hi == end else None


def compute_head_tail_hash(spans, size, complete=None):
    """Compute SHA-256 of head 64 KiB + tail 64 KiB from already-read bytes (zero extra I/O)."""
    if type(size) is not int or size <= 0:
        return None
    need = min(HEAD_TAIL_WINDOW, size)
    if complete is not None and len(complete) == size:
        return hashlib.sha256(complete[:need] + complete[size - need:]).hexdigest()
    head = _extract_contiguous_window(spans, 0, need)
    if head is None:
        return None
    tail = _extract_contiguous_window(spans, size - need, need)
    if tail is None:
        return None
    return hashlib.sha256(head + tail).hexdigest()


def guangya_source(drive, path):
    uses_guangya = getattr(drive, 'uses_guangya', None)
    return uses_guangya is not None and uses_guangya(path)


def complete_probe(data, optical_hash, etag, hint):
    """Choose windows after verification. No extra remote reads or duplicate range packets."""
    if not matches_fingerprint(data, optical_hash):
        return Analysis(dict(format='MKV', state='original', reason='fingerprint')), []
    proof = verify(data)
    windows = proof.playback_windows(len(data))
    if windows:
        # record_analysis fills these two ranges under the same per-file budget.
        head = min(HEAD, SPAN_LIMIT - sum(len(block) for _, block in windows))
        return proof, [ByteSpan(0, data[:head], etag)] if head else []

    # With a continuous copy, anchor the suffix at EOF. The 16 MiB threshold
    # only bounds eligible sparse reads and the optional middle window.
    size = len(data)
    ranges = [ByteSpan(0, data[:HEAD], etag)]
    remaining = SPAN_LIMIT - HEAD
    tail_floor = max(HEAD, size - TAIL)
    info = proof.info
    first = info.get('clusterOffset')
    if first is None and hint and hint.get('attachmentEnd') == info.get('attachmentEnd'):
        first = hint.get('clusterOffset')
    if (info.get('attachmentBytes', 0) >= LARGE_ATTACHMENT and first is not None
            and HEAD <= first < tail_floor and data.startswith(CLUSTER_ID, first)):
        # Even when font verification failed, a top-level Cues may be known.
        # Never trim it just to fit the optional Cluster prefix.
        index_bytes = size - info.get('cuesOffset', size)
        length = min(HEAD, tail_floor - first, remaining - index_bytes)
        if length >= len(CLUSTER_ID):
            info['clusterOffset'] = first
            ranges.append(ByteSpan(first, data[first:first+length], etag))
            remaining -= length
    tail = max(tail_floor, size - remaining)
    ranges.append(ByteSpan(tail, data[tail:], etag))
    return proof, ranges


@dataclass
class ProbeResult:
    """Only metadata is serializable. The spans and P2 analysis stay local."""
    metadata: dict
    spans: tuple[ByteSpan, ...] = field(default=(), repr=False)
    analysis: Analysis | None = field(default=None, repr=False)
    head_tail_hash: str | None = field(default=None, repr=False)


class ProbeLinkFailure(Exception):
    """A fixed diagnostic code, never a signed URL or raw RPC message."""


class Probe:
    def __init__(self):
        self.native_link = None
        self._process = None
        self._lock = asyncio.Lock()

    @staticmethod
    def available():
        return PROBE_DLL.is_file() and Path(DOTNET).is_file()

    async def close(self):
        process = self._process
        self._process = None
        if process is None:
            return
        try:
            if process.stdin and not process.stdin.is_closing():
                process.stdin.close()
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=2)
                except TimeoutError:
                    process.kill()
                    await process.wait()
        except ProcessLookupError:
            pass

    async def _ensure_worker(self):
        if self._process is not None and self._process.returncode is None:
            return self._process
        self._process = await asyncio.create_subprocess_exec(
            DOTNET, str(PROBE_DLL), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, limit=2*MIB)
        return self._process

    @staticmethod
    def request(link, size, budget):
        url = urlsplit(link.directUrl)
        host = url.hostname or ''
        if (url.scheme != 'https' or url.username or url.password or url.fragment or url.port not in (None, 443)
                or not any(host == domain or host.endswith('.' + domain) for domain in CDN_SUFFIXES)):
            raise ValueError('CD2 未返回受支持的光鸭或 115 HTTPS 直链')
        headers = {k.lower(): v for k, v in link.additionalHeaders.items()
                   if k.lower() in MEDIA_HEADERS and '\r' not in v and '\n' not in v}
        if link.userAgent and '\r' not in link.userAgent and '\n' not in link.userAgent:
            headers.setdefault('user-agent', link.userAgent)
        return {'Url': link.directUrl, 'Size': size, 'Budget': budget, 'Headers': headers}

    @staticmethod
    async def _receive(process, payload, optical_hash=None, *, resolve=None, background=False, seeded=0) -> ProbeResult:
        ranges, exported = [], 0
        # The worker can return original bytes supplied locally as well as
        # downloaded bytes. Only the latter are charged to the network budget.
        available = payload['Budget'] + seeded
        complete = None
        complete_etag = None
        while True:
            result = json.loads(await process.stdout.readline())
            if not isinstance(result, dict):
                raise ValueError
            packet = result.get('packet')
            if packet == 'link' and resolve is not None:
                request = await resolve()
                resolve = None
                process.stdin.write(json.dumps(request, separators=(',', ':')).encode() + b'\n')
                await process.stdin.drain()
            elif packet == 'slot' and payload['Pace']:
                if background:
                    await wait_guangya_send('prefetch')
                else:
                    await wait_guangya_send()
                process.stdin.write(b'ok\n')
                await process.stdin.drain()
            elif packet == 'complete' and payload.get('AnalyzeLayout') and payload['ExportRanges']:
                length = result.get('length')
                if (complete is not None or type(length) is not int or length != payload['Size']
                        or not 2*MIB <= length <= min(available, 128*MIB)):
                    raise ValueError
                complete = await process.stdout.readexactly(length)
                complete_etag = result.get('etag')
            elif packet == 'range' and (payload['ExportRanges'] or payload.get('AnalyzeLayout')):
                offset, length = result.get('start'), result.get('length')
                if (type(offset) is not int or type(length) is not int or offset < 0 or length <= 0
                        or offset + length > payload['Size'] or len(ranges) >= MAX_SPANS
                        or exported + length > min(available, SPAN_LIMIT)):
                    raise ValueError
                ranges.append(ByteSpan(offset, await process.stdout.readexactly(length), result.get('etag')))
                exported += length
            else:
                if (packet is not None or '_startup' in result or '_analysis' in result
                        or type(result.get('bytes')) is not int
                        or not 0 <= result['bytes'] <= payload['Budget'] or exported > result['bytes'] + seeded
                        or result.get('state') not in ('ok', 'failed', 'timeout', 'limit')):
                    raise ValueError
                probe = ProbeResult(result)
                if (ranges or complete is not None) and result['state'] == 'ok':
                    if payload.get('AnalyzeLayout'):
                        hint = mkv_layout(result.get('mkvLayout'), payload['Size'])
                        if complete is not None:
                            # Failed partial reads also cost bytes. Only the
                            # verified snapshot must cover the file exactly.
                            if result['bytes'] + seeded < len(complete):
                                raise ValueError
                            # Older workers sent the validator on the redundant ranges.
                            tag = complete_etag or (ranges[0][2] if ranges else None)
                            proof, ranges = await asyncio.to_thread(complete_probe, complete, optical_hash, tag, hint)
                            if proof.info['reason'] == 'fingerprint':
                                # Neither the tracks nor the bytes belong to this content key.
                                # Fail before a concurrent reader can reuse the result.
                                return ProbeResult({'state': 'failed', 'errorKind': 'changed',
                                                    'bytes': result['bytes']}, analysis=proof)
                        else:
                            proof = Analysis(inspect_layout(prefix_of(ranges), payload['Size'], hint))
                        probe.analysis = proof
                        info = proof.info
                        # Chapters can be indexed before Attachments. Fill gaps
                        # from the actual prefix without repeating a CDN read.
                        if info.get('attachmentBytes'):
                            result['mkvLayout'] = {k: info[k] for k in (
                                'attachmentOffset', 'attachmentBytes', 'attachmentEnd', 'clusterOffset') if k in info}
                    if ranges and payload['ExportRanges']:
                        probe.spans = tuple(ranges)
                    probe.head_tail_hash = compute_head_tail_hash(ranges, payload['Size'], complete)
                return probe

    @staticmethod
    def _encode(payload, spans):
        request = dict(payload)
        if spans:
            tag = span_etag(spans, for_probe=True)
            if tag is None:
                raise ValueError('Invalid or conflicting probe validators')
            request['Seed'] = [{'Start': offset, 'Data': base64.b64encode(data).decode('ascii')}
                               for offset, data, _ in spans]
            request['SeedTag'] = tag or None
        return (json.dumps(request, separators=(',', ':')) + '\n').encode()

    @staticmethod
    def _restore_seed_tags(ranges, seeds):
        # The worker reports one response-wide validator. If a returned window
        # includes local bytes without one, it cannot authorize a CDN range.
        untagged = [(pos, pos + len(data)) for pos, data, tag in seeds if not tag]
        if not untagged:
            return ranges
        return [ByteSpan(pos, data, '' if any(lo < pos + len(data) and pos < hi for lo, hi in untagged) else tag)
                for pos, data, tag in ranges]

    async def resolve_link(self, drive, entry, budget):
        from .guangya_reader import NativeArchiveReader
        if isinstance(drive, NativeArchiveReader):
            try:
                return self.request(await drive.download_entry(entry), entry.size, budget)
            except (DriveError, ValueError):
                raise ProbeLinkFailure('guangya_native_link') from None
        gy = guangya_source(drive, entry.path)
        if gy and self.native_link:
            try:
                native = await self.native_link(drive, entry)
                if native:
                    return self.request(native, entry.size, budget)
            except ValueError:
                logging.getLogger(__name__).warning('OneMedia rejected native link, trying CD2')
        try:
            if gy:
                with cd2_read_lane('prefetch'):
                    link = await drive.download_link(entry.path)
            else:
                link = await drive.download_link(entry.path)
            if not link.directUrl:
                raise ProbeLinkFailure('cd2_empty_url')
            return self.request(link, entry.size, budget)
        except DriveError as exc:
            code = exc.grpc_code if re.fullmatch('[A-Z_]{1,32}', exc.grpc_code or '') else 'RPC'
            raise ProbeLinkFailure('cd2_' + code.lower()) from None
        except ValueError:
            raise ProbeLinkFailure('cd2_invalid_url') from None

    @staticmethod
    def link_failure(error):
        logging.getLogger(__name__).warning('OneMedia link failed (%s)', error)
        return ProbeResult({'state': 'link_error', 'bytes': 0, 'errorKind': str(error)})

    async def read(self, drive, entry, limit, *, spans=(), background=False, export_ranges=False) -> ProbeResult:
        if PurePosixPath(entry.path).suffix.lower() not in MEDIA_SUFFIXES or entry.size <= 0:
            return ProbeResult({'state': 'unsupported', 'bytes': 0})
        if not self.available():
            return ProbeResult({'state': 'unavailable', 'bytes': 0})
        async def resolve():
            return await self.resolve_link(drive, entry, limit * MIB)

        try:
            gy = guangya_source(drive, entry.path)
            if spans and gy and entry.optical_hash:
                # Do not sign a URL unless the worker actually encounters a gap.
                payload = dict(Url=None, Headers={}, Size=entry.size, Budget=limit * MIB)
            else:
                spans = ()
                payload = await resolve()
                host = urlsplit(payload['Url']).hostname or ''
                gy = gy or host in CDN_SUFFIXES[:2] or host.endswith(('.guangyacdn.com', '.guangyapan.com'))
            payload.update(Pace=gy, ExportRanges=bool(gy and export_ranges and entry.optical_hash),
                           AnalyzeLayout=True)
        except ProbeLinkFailure as error:
            return self.link_failure(error)
        async with self._lock:
            try:
                process = await self._ensure_worker()
            except OSError:
                return ProbeResult({'state': 'unavailable', 'bytes': 0})
            try:
                packet = await asyncio.to_thread(self._encode, payload, spans) if spans else self._encode(payload, ())
                process.stdin.write(packet)
                await asyncio.wait_for(process.stdin.drain(), timeout=5)
                result = await asyncio.wait_for(self._receive(
                    process, payload, entry.optical_hash, resolve=resolve if spans else None,
                    background=background, seeded=sum(len(data) for _, data, _ in spans)), timeout=32)
                if spans and result.spans:
                    result.spans = tuple(self._restore_seed_tags(result.spans, spans))
                return result
            except ProbeLinkFailure as error:
                await self.close()
                return self.link_failure(error)
            except (ValueError, OSError, EOFError, DriveError):
                await self.close()
                return ProbeResult({'state': 'failed', 'bytes': None})
            except (TimeoutError, asyncio.CancelledError) as error:
                await self.close()
                if isinstance(error, asyncio.CancelledError):
                    raise
                return ProbeResult({'state': 'timeout', 'bytes': None})


CHANNEL_LAYOUTS = {1: 'mono', 2: 'stereo', 3: '2.1', 6: '5.1', 7: '6.1', 8: '7.1'}

CODEC_TAG_MAP = {
    'a_truehd': 'truehd', 'mlpa': 'truehd',
    'a_mlp': 'mlp',
    'a_dts': 'dts', 'dtsc': 'dts', 'dtsh': 'dts', 'dtsl': 'dts', 'dtse': 'dts', 'dtsx': 'dts',
    'a_ac3': 'ac3', 'ac-3': 'ac3',
    'a_eac3': 'eac3', 'ec-3': 'eac3',
    'a_flac': 'flac', 'flac': 'flac',
    'a_opus': 'opus', 'opus': 'opus',
    'a_aac': 'aac', 'mp4a': 'aac',
    'a_vorbis': 'vorbis',
    'a_alac': 'alac', 'alac': 'alac',
    'a_mpeg/l3': 'mp3', 'a_mpeg/l2': 'mp2',
    's_hdmv/pgs': 'pgssub',
    's_hdmv/textst': 'hdmv_text_subtitle',
    's_text/ass': 'ass', 's_ass': 'ass',
    's_text/ssa': 'ssa', 's_ssa': 'ssa',
    's_text/utf8': 'subrip',
    's_text/webvtt': 'webvtt',
    's_vobsub': 'dvdsub',
    's_dvbsub': 'dvbsub',
    'tx3g': 'mov_text',
    'v_mpegh/iso/hevc': 'hevc', 'hvc1': 'hevc', 'hev1': 'hevc',
    'v_mpeg4/iso/avc': 'h264', 'avc1': 'h264', 'avc3': 'h264',
    'v_av1': 'av1', 'av01': 'av1',
    'v_vp9': 'vp9', 'vp09': 'vp9',
    'v_vp8': 'vp8', 'vp08': 'vp8',
    'v_mpeg2': 'mpeg2video',
}

COLOR_PRIMARIES = {
    1: 'bt709', 4: 'bt470m', 5: 'bt470bg', 6: 'smpte170m', 7: 'smpte240m',
    8: 'film', 9: 'bt2020', 10: 'smpte428', 11: 'smpte431', 12: 'smpte432',
}
COLOR_TRANSFER = {
    1: 'bt709', 4: 'gamma22', 5: 'gamma28', 6: 'smpte170m', 7: 'smpte240m', 8: 'linear',
    13: 'iec61966-2-1', 14: 'bt2020-10', 15: 'bt2020-12', 16: 'smpte2084', 17: 'smpte428', 18: 'arib-std-b67',
}
COLOR_MATRIX = {
    0: 'rgb', 1: 'bt709', 4: 'fcc', 5: 'bt470bg', 6: 'smpte170m', 7: 'smpte240m',
    8: 'ycgco', 9: 'bt2020nc', 10: 'bt2020c', 11: 'smpte2085', 14: 'ictcp',
}
CHROMA_BASE = {'Yuv420': 'yuv420p', 'Yuv422': 'yuv422p', 'Yuv444': 'yuv444p', 'Monochrome': 'gray'}


def _resolve_codec(raw_codec, codec_tag):
    codec = str(raw_codec or '').strip().lower()
    if codec and codec not in ('unknown', 'none'):
        return codec
    tag = str(codec_tag or '').strip().lower()
    if not tag:
        return ''
    if tag in CODEC_TAG_MAP:
        return CODEC_TAG_MAP[tag]
    if tag.startswith('a_aac/'):
        return 'aac'
    if tag.startswith('a_pcm/'):
        return 'pcm'
    if tag.startswith('a_dts/'):
        return 'dts'
    return ''


def _pixel_format(chroma, bit_depth):
    base = CHROMA_BASE.get(str(chroma or ''))
    if not base:
        return None
    if isinstance(bit_depth, int) and bit_depth > 8:
        return f'{base}{bit_depth}le'
    return base


def _aspect_ratio(width, height, sar_w=None, sar_h=None):
    if not (isinstance(width, int) and isinstance(height, int) and width > 0 and height > 0):
        return None
    if isinstance(sar_w, int) and isinstance(sar_h, int) and sar_w > 0 and sar_h > 0:
        width *= sar_w
        height *= sar_h
    divisor = math.gcd(width, height)
    return f'{width // divisor}:{height // divisor}'


def _display_title(stream):
    kind = stream['Type']
    codec = stream['Codec'].upper()
    if kind == 'Video':
        height = stream.get('Height')
        res = f'{height}p' if height else ''
        vrange = stream.get('VideoRangeType')
        hdr = vrange if vrange and vrange != 'SDR' else ''
        bits = f"{stream['BitDepth']}bit" if stream.get('BitDepth') else ''
        return ' '.join(part for part in (res, codec, hdr, bits) if part)
    if kind == 'Audio':
        parts = [codec]
        if stream.get('ChannelLayout'):
            parts.append(stream['ChannelLayout'])
        if stream.get('Language'):
            parts.append(stream['Language'])
        return ' '.join(parts)
    return ' '.join(part for part in (codec, stream.get('Language')) if part)


def mediainfo(result, size):
    ticks = result.get('ticks')
    formats = {'mkv': 'matroska', 'matroska': 'matroska', 'webm': 'matroska,webm',
               'mp4': 'mov,mp4,m4a,3gp,3g2,mj2', 'mov': 'mov,mp4,m4a,3gp,3g2,mj2',
               'quicktime': 'mov,mp4,m4a,3gp,3g2,mj2'}
    raw = result.get('container')
    if isinstance(raw, dict):
        raw = raw.get('Name')
    if not isinstance(raw, str) or type(ticks) is not int or ticks <= 0:
        return None
    container = formats.get(raw.lower(), raw.lower())
    streams = []
    explicit_default = set()
    for index, row in enumerate(result.get('tracks') or []):
        if row.get('isChapterTrack') is True:
            continue
        kind = row.get('type')
        codec_tag = row.get('codecTag')
        codec = _resolve_codec(row.get('codec'), codec_tag)
        if kind not in ('Video', 'Audio', 'Subtitle') or not codec:
            continue
        stream = {'Index': index, 'Type': kind, 'Codec': codec, 'Protocol': 'File', 'IsExternal': False}
        if isinstance(codec_tag, str) and codec_tag.strip():
            stream['CodecTag'] = codec_tag.strip()
        if isinstance(row.get('title'), str) and row['title'].strip():
            stream['Title'] = row['title'].strip()
        for dest, source in (('Width', 'width'), ('Height', 'height'), ('Channels', 'channels'),
                             ('SampleRate', 'sampleRate'), ('BitDepth', 'bitDepth'),
                             ('BitRate', 'bitRate'), ('RealFrameRate', 'fps'), ('AverageFrameRate', 'fps')):
            v = row.get(source)
            if type(v) in (int, float) and math.isfinite(v) and v > 0:
                stream[dest] = v
        level = row.get('level')
        if type(level) in (int, float) and math.isfinite(level) and level >= 0:
            stream['Level'] = level
        if kind == 'Video':
            if stream.get('Width') and stream.get('Height'):
                ratio = _aspect_ratio(stream['Width'], stream['Height'], row.get('sarWidth'), row.get('sarHeight'))
                if ratio:
                    stream['AspectRatio'] = ratio
            pix_fmt = _pixel_format(row.get('chroma'), stream.get('BitDepth'))
            if pix_fmt:
                stream['PixelFormat'] = pix_fmt
            if isinstance(row.get('isInterlaced'), bool):
                stream['IsInterlaced'] = row['isInterlaced']
            color = row.get('color')
            if isinstance(color, dict):
                primaries = COLOR_PRIMARIES.get(color.get('primaries'))
                transfer = COLOR_TRANSFER.get(color.get('transfer'))
                matrix = COLOR_MATRIX.get(color.get('matrix'))
                if primaries:
                    stream['ColorPrimaries'] = primaries
                if transfer:
                    stream['ColorTransfer'] = transfer
                if matrix:
                    stream['ColorSpace'] = matrix
                if isinstance(color.get('fullRange'), bool):
                    stream['ColorRange'] = 'pc' if color['fullRange'] else 'tv'
                if transfer == 'smpte2084':
                    stream['VideoRange'] = 'HDR'
                    stream['VideoRangeType'] = 'HDR10'
                elif transfer == 'arib-std-b67':
                    stream['VideoRange'] = 'HDR'
                    stream['VideoRangeType'] = 'HLG'
                elif primaries or transfer or matrix:
                    stream['VideoRange'] = 'SDR'
                    stream['VideoRangeType'] = 'SDR'
        if kind == 'Audio' and stream.get('Channels') in CHANNEL_LAYOUTS:
            stream['ChannelLayout'] = CHANNEL_LAYOUTS[stream['Channels']]
        if row.get('language'):
            stream['Language'] = row['language']
        if row.get('profile'):
            stream['Profile'] = row['profile']
        if row.get('isDefault') is True:
            stream['IsDefault'] = True
            explicit_default.add(kind)
        if row.get('isForced') is True:
            stream['IsForced'] = True
        if row.get('isHearingImpaired') is True:
            stream['IsHearingImpaired'] = True
        title = _display_title(stream)
        if title:
            stream['DisplayTitle'] = title
        streams.append(stream)
    for kind in ('Video', 'Audio'):
        if kind not in explicit_default:
            for stream in streams:
                if stream['Type'] == kind:
                    stream['IsDefault'] = True
                    break
    if not any(s['Type'] == 'Video' and s.get('Width') and s.get('Height') for s in streams):
        return None
    chapters = []
    for idx, ch in enumerate(result.get('chapters') or [], 1):
        start = ch.get('startTicks') if isinstance(ch, dict) else None
        if type(start) is int and start >= 0:
            name = str(ch.get('title') or '').strip() or f'Chapter {idx}'
            chapters.append({'StartPositionTicks': start, 'Name': name})
    source = {'Protocol': 'File', 'Type': 'Default', 'Container': container, 'Size': size, 'IsRemote': False,
              'RunTimeTicks': ticks, 'MediaStreams': streams, 'Bitrate': min(2_147_483_647, size * 80_000_000 // ticks)}
    return json.dumps([{'MediaSourceInfo': source, 'Chapters': chapters}], ensure_ascii=False).encode()


def add_tag(node, tag, value, **attributes):
    if value is not None and value != '':
        # XML 1.0 does not allow ASCII control characters other than tab and newlines.
        ET.SubElement(node, tag, attributes).text = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f]', '', str(value))


def nfo(kind, info, show=None):
    node = ET.Element(kind)
    title = info.get('title') or info.get('name')
    date = info.get('release_date') or info.get('first_air_date') or info.get('air_date')
    for tag, value in (('title', title), ('originaltitle', info.get('original_title') or info.get('original_name')),
                       ('plot', info.get('overview')), ('premiered', date), ('rating', info.get('vote_average')),
                       ('year', date[:4] if date else None), ('tmdbid', info.get('id'))):
        add_tag(node, tag, value)
    add_tag(node, 'uniqueid', info.get('id'), type='tmdb', default='true')
    imdb = (info.get('external_ids') or {}).get('imdb_id') or info.get('imdb_id')
    add_tag(node, 'imdbid', imdb)
    add_tag(node, 'uniqueid', imdb, type='imdb')
    if show is not None:
        add_tag(node, 'showtitle', show.get('name'))
        add_tag(node, 'season', info.get('season_number'))
        add_tag(node, 'episode', info.get('episode_number'))
    for genre in info.get('genres', []):
        add_tag(node, 'genre', genre.get('name'))
    for country in info.get('production_countries', []):
        add_tag(node, 'country', country.get('name'))
    credits = info.get('credits') or {}
    for person in credits.get('cast', [])[:20]:
        if person.get('name'):
            actor = ET.SubElement(node, 'actor')
            add_tag(actor, 'name', person['name'])
            add_tag(actor, 'role', person.get('character'))
    for person in credits.get('crew', []):
        if person.get('job') == 'Director':
            add_tag(node, 'director', person.get('name'))
    return ET.tostring(node, encoding='utf-8', xml_declaration=True)


@dataclass(frozen=True)
class Catalog:
    tmdb: int
    season: int | None
    episodes: tuple[int, ...]
    artwork_dir: PurePosixPath

    @property
    def kind(self):
        return 'tv' if self.episodes else 'movie'

    @property
    def key(self):
        return identity_key(self.kind, self.tmdb, self.season, self.episodes)

    def locations(self, rel):
        result = {'nfo': str(rel.with_suffix('.nfo')),
                  'mediainfo': str(rel.with_name(rel.stem + '-mediainfo.json')),
                  'poster': str(self.artwork_dir / 'poster.jpg'),
                  'fanart': str(self.artwork_dir / 'fanart.jpg'),
                  'logo': str(self.artwork_dir / 'clearlogo.png')}
        if self.episodes:
            result.update(tvshow=str(self.artwork_dir / 'tvshow.nfo'), still=str(rel.with_name(rel.stem + '-thumb.jpg')))
        return result


class StrmMetadata:
    def __init__(self, http, config, store, profile_id, *, pool=None, plan_id=None):
        self.http = http
        self.tmdb = TMDB(http, config, None, store=store, profile_id=profile_id, pool=pool, strm_plan_id=plan_id)

    @staticmethod
    def identify(rel, recorded_id, source_root):
        clues = parse_name(rel.stem, rel.parent.name)
        tags = [(i, int(tag)) for i, segment in enumerate(rel.parts) for tag in TMDB_TAG.findall(segment)]
        candidates = {tag for _, tag in tags}
        candidates.update(int(tag) for tag in TMDB_TAG.findall(source_root))
        if recorded_id:
            candidates.add(recorded_id)
        if len(candidates) != 1:
            raise Review('归档文件的 TMDB 编号缺失或不一致')
        fid = candidates.pop()
        is_episode = bool(clues.episodes)
        if not is_episode and any(part in ('电视剧', '电视节目', 'TV Shows') for part in rel.parts[:-1]):
            raise Review('剧集文件缺少可核对的季集号')
        artwork_dir = rel.parent
        if is_episode:
            folder_tags = [level for level, _ in tags if level < len(rel.parts) - 1]
            if folder_tags:
                artwork_dir = PurePosixPath(*rel.parts[:folder_tags[-1] + 1])
            elif re.match(r'^Season\s*\d+$', rel.parent.name, re.I):
                artwork_dir = rel.parent.parent
        return Catalog(fid, clues.season, clues.episodes, artwork_dir)

    async def describe(self, rel, catalog):
        detail = await self.tmdb.request(f'/{catalog.kind}/{catalog.tmdb}', rel.name, expected_id=catalog.tmdb,
                                         append_to_response='images,credits,external_ids',
                                         include_image_language='zh,en,null')
        if not detail or not (detail.get('title') or detail.get('name')):
            raise Review('未在 TMDB 核实作品')
        artwork = {
            'poster': ('w780', detail.get('poster_path'), 'jpeg'),
            'fanart': ('w1280', detail.get('backdrop_path'), 'jpeg'),
        }
        logos = (detail.get('images') or {}).get('logos') or []
        png_logo = next((logo['file_path'] for logo in logos if str(logo.get('file_path')).endswith('.png')), None)
        artwork['logo'] = ('w500', png_logo, 'png')
        if not catalog.episodes:
            return nfo('movie', detail), None, artwork
        season = await self.tmdb.request(f'/tv/{catalog.tmdb}/season/{catalog.season}', rel.name)
        episodes = {row.get('episode_number'): row for row in (season or {}).get('episodes', [])}
        if not set(catalog.episodes) <= episodes.keys():
            raise Review('未在 TMDB 核实季集')
        episode = episodes[catalog.episodes[0]]
        if type(episode.get('id')) is not int or episode.get('season_number') != catalog.season:
            raise Review('TMDB 返回的剧集编号或季号无法核对')
        artwork['still'] = ('w780', episode.get('still_path'), 'jpeg')
        return nfo('episodedetails', episode, detail), nfo('tvshow', detail), artwork

    async def image(self, width, path, format_name):
        if not isinstance(path, str) or not re.fullmatch(r'/[a-zA-Z0-9_-]+\.(?:jpg|jpeg|png)', path):
            return None
        try:
            async with self.http.stream('GET', 'https://image.tmdb.org/t/p/' + width + path) as response:
                if response.status_code == 404:
                    return None
                if not response.is_success:
                    raise LookupError(f'TMDB 图片请求失败（HTTP {response.status_code}）')
                content = bytearray()
                async for part in response.aiter_bytes():
                    content.extend(part)
                    if len(content) > 8 * MIB:
                        raise LookupError('TMDB 图片大小超限')
        except httpx.HTTPError:
            raise LookupError('获取 TMDB 图片失败或超时') from None
        signature = b'\xff\xd8\xff' if format_name == 'jpeg' else b'\x89PNG\r\n\x1a\n'
        if not content.startswith(signature):
            # Reject the image without blocking the NFO and playback pointer.
            return None
        return bytes(content)

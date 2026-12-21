"""File-level media only. Never derive a catalog identity from a sidecar."""
import hashlib
import json
import math
import time

SCHEMA = """CREATE TABLE IF NOT EXISTS om_media_cache (
    hash_type INTEGER NOT NULL CHECK(hash_type IN (2,3)), sha1 TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size>0), media_digest TEXT NOT NULL,
    source TEXT NOT NULL, schema_version INTEGER NOT NULL,
    verified_at REAL NOT NULL, media BLOB NOT NULL,
    PRIMARY KEY(hash_type,sha1,size)
) WITHOUT ROWID"""
MAX_BYTES = 8 << 20
TEXT = frozenset('Type Codec Protocol CodecTag Title Language Profile DisplayTitle AspectRatio PixelFormat '
                 'ColorPrimaries ColorTransfer ColorSpace ColorRange VideoRange VideoRangeType ChannelLayout'.split())
NUMBERS = frozenset('Width Height Channels SampleRate BitDepth BitRate RealFrameRate AverageFrameRate Level'.split())
FLAGS = frozenset('IsExternal IsInterlaced IsDefault IsForced IsHearingImpaired'.split())
HDR = {'hdr10': 'HDR10', 'hdr10plus': 'HDR10Plus', 'hyperloggamma': 'HLG', 'dolbyvision': 'DolbyVision'}


def require(condition):
    if not condition:
        raise ValueError('Invalid or mismatched media information')


def unique_object(pairs):
    require(len({k.lower() for k, _ in pairs}) == len(pairs))
    return dict(pairs)


def integer(value, minimum=0):
    require(type(value) is int and minimum <= value < 2**63)
    return value


def text(value):
    require(isinstance(value, str) and value.strip() and '://' not in value and '\x00' not in value)
    return value


def convert_shenyi(raw: bytes, size: int) -> bytes:
    """Project one local MediaTidy record onto OM's portable asset whitelist."""
    require(isinstance(raw, bytes) and 0 < len(raw) <= MAX_BYTES)
    try:
        records = json.loads(raw.decode('utf-8-sig'), object_pairs_hook=unique_object)
        require(isinstance(records, list) and len(records) == 1)
        record = records[0]
        src = record['MediaSourceInfo']
        require(src['Protocol'] == 'File' and src['Type'] == 'Default')
        require(integer(src['Size'], 1) == integer(size, 1))
        duration = integer(src['RunTimeTicks'], 1)
        require(isinstance(src['MediaStreams'], list))
        require(record.get('Chapters') is None or isinstance(record['Chapters'], list))
        streams, chapters, indices = [], [], set()
        video = False
        for track in src['MediaStreams']:
            require(track.get('IsExternal') is None or type(track['IsExternal']) is bool)
            if track.get('IsExternal') or track['Type'] in ('Attachment', 'EmbeddedImage'):
                continue
            require(track['Type'] in ('Video', 'Audio', 'Subtitle') and track['Protocol'] == 'File')
            index = integer(track['Index'])
            require(index not in indices)
            indices.add(index)
            stream = {'Index': index, 'Codec': text(track['Codec'])}
            for key, value in track.items():
                if value is None:
                    continue
                if key in TEXT and value != '':
                    stream[key] = text(value)
                elif key in NUMBERS:
                    require(type(value) in (float, int) and math.isfinite(value))
                    stream[key] = value
                elif key in FLAGS:
                    require(type(value) is bool)
                    stream[key] = value
            if track['Type'] == 'Video':
                video |= stream.get('Width', 0) > 0 and stream.get('Height', 0) > 0
                kind = HDR.get(str(track.get('ExtendedVideoType')).lower())
                if kind and not stream.get('VideoRangeType'):
                    stream['VideoRangeType'] = kind
            streams.append(stream)
        require(video)
        for chapter in record.get('Chapters') or []:
            ticks = integer(chapter['StartPositionTicks'])
            require(ticks <= duration)
            chapters.append(dict(StartPositionTicks=ticks, Name=text(chapter['Name'])))
        media = dict(Protocol='File', Type='Default', IsRemote=False, Container=text(src['Container']),
                     Size=size, RunTimeTicks=duration, Bitrate=0 if src.get('Bitrate') is None else integer(src['Bitrate']),
                     MediaStreams=streams)
        data = json.dumps([dict(MediaSourceInfo=media, Chapters=chapters)], ensure_ascii=False,
                          sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
        require(len(data) <= MAX_BYTES)
        return data
    except (KeyError, TypeError, AttributeError, RecursionError, OverflowError) as exc:
        raise ValueError('Malformed media information') from exc


def read(db, fingerprint):
    row = db.execute("""SELECT media_digest,media FROM om_media_cache
        WHERE hash_type=? AND sha1=? AND size=? AND schema_version=1""", fingerprint).fetchone()
    if row and hashlib.sha256(row[1]).hexdigest() == row[0]:
        return row[1]
    return None


def insert(db, fingerprint, data):
    digest = hashlib.sha256(data).hexdigest()
    with db:
        db.execute("""INSERT INTO om_media_cache
            (hash_type,sha1,size,media_digest,source,schema_version,verified_at,media)
            VALUES(?,?,?,?,'shenyi',1,?,?) ON CONFLICT(hash_type,sha1,size) DO NOTHING""",
                   (*fingerprint, digest, time.time(), data))
        return read(db, fingerprint) == data

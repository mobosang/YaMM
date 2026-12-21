import json
from pathlib import Path
import tempfile
import unittest

from app.om_cache import OMCache
from app.om_media import convert_shenyi

FP = (2, 'a' * 40, 9000)
KEY = (*FP, '["movie",18289,null,[]]')


def sample():
    return [dict(MediaSourceInfo=dict(
        Protocol='File', Type='Default', Container='mkv', Size=9000, RunTimeTicks=100000000,
        Path='/private', RequiredHttpHeaders={'Token': 'secret'}, IsRemote=True,
        MediaStreams=[
            dict(Index=0, Type='Video', Protocol='File', Codec='hevc', Width=1920, Height=1080,
                 ExtendedVideoType='Hdr10', Path='/private'),
            dict(Index=1, Type='Attachment'),
            dict(Index=2, Type='Audio', Protocol='File', Codec='aac', Channels=6, IsDefault=True),
            dict(Index=3, Type='Subtitle', Protocol='File', Codec='ass', Language='chi', IsForced=True),
            dict(Index=4, Type='Subtitle', IsExternal=True, Path='/private')]),
        Chapters=[dict(StartPositionTicks=0, Name='start', ImagePath='/private')])]


def encoded(value):
    return json.dumps(value).encode()


class MediaTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cache = OMCache(Path(tmp.name))
        self.addCleanup(self.cache.close)
        self.raw = encoded(sample())
        self.data = convert_shenyi(self.raw, FP[2])

    def test_nullable_fields_preserve_strict_types(self):
        value = sample()
        src = value[0]['MediaSourceInfo']
        track = src['MediaStreams'][0]
        src['Bitrate'] = track['IsExternal'] = None
        self.assertEqual(convert_shenyi(encoded(value), 9000), self.data)
        for obj, field, invalid in [(track, 'IsExternal', 0), (src, 'Bitrate', False)]:
            obj[field] = invalid
            with self.assertRaises(ValueError):
                convert_shenyi(encoded(value), 9000)
            obj[field] = None

    def test_whitelist_and_idempotence(self):
        self.assertNotIn(b'private', self.data)
        self.assertNotIn(b'secret', self.data)
        src = json.loads(self.data)[0]['MediaSourceInfo']
        self.assertFalse(src['IsRemote'])
        tracks = src['MediaStreams']
        self.assertEqual([s['Index'] for s in tracks], [0, 2, 3])
        self.assertEqual(tracks[0]['VideoRangeType'], 'HDR10')
        self.assertTrue(tracks[2]['IsForced'])
        self.assertEqual(convert_shenyi(self.data, 9000), self.data)

    def test_no_identity_no_cross_provider_or_size_and_immutable(self):
        c = self.cache
        self.assertTrue(c.import_shenyi(2, FP[1].upper(), 9000, self.raw))
        self.assertTrue(c.import_shenyi(*FP, self.raw))
        self.assertFalse(c.import_shenyi(*FP, self.raw.replace(b'hevc', b'h264')))
        self.assertIsNone(c.lookup_resource(*FP))
        self.assertIsNone(c.lookup_mediainfo(3, FP[1], 9000))
        self.assertIsNone(c.lookup_mediainfo(2, FP[1], 9001))
        self.assertTrue(c.import_shenyi(3, FP[1], 9000, self.raw.replace(b'hevc', b'h264')))
        self.assertEqual(c.lookup_mediainfo(*FP), self.data)
        self.assertIn(b'h264', c.lookup_mediainfo(3, FP[1], 9000))
        c.db.execute("UPDATE om_media_cache SET media=x'00'")
        self.assertIsNone(c.lookup_mediainfo(*FP))

    def test_onemedia_priority_both_orders_and_partial(self):
        c = self.cache
        assets = dict(nfo=b'<movie><title>X</title></movie>', mediainfo=b'original')
        c.put(KEY, 'movie.strm', assets, incomplete=True)
        self.assertTrue(c.import_shenyi(*FP, self.raw))
        self.assertEqual(c.playback_media(KEY)[1:], (self.data, False))
        self.assertTrue(c.manifest(KEY).incomplete)
        c.put(KEY, 'movie.strm', assets, incomplete=False)
        self.assertFalse(c.import_shenyi(*FP, self.raw))
        self.assertEqual(c.playback_media(KEY)[1:], (b'original', False))
        self.assertEqual(c.lookup_mediainfo(*FP), b'original')

    def test_reject_bad_records(self):
        for raw in [b'[]', encoded(sample()*2), self.raw.replace(b'9000', b'9999'),
                    self.raw.replace(b'"Index": 2', b'"Index": 0'),
                    self.raw.replace(b'"Size":', b'"size": 9000, "Size":'),
                    self.raw.replace(b'hevc', b'https://bad')]:
            with self.assertRaises(ValueError):
                self.cache.import_shenyi(*FP, raw)
        for typ in (10, 0, True):
            with self.assertRaises(ValueError):
                self.cache.import_shenyi(typ, FP[1], 9000, self.raw)
        self.assertIsNone(self.cache.lookup_mediainfo(*FP))

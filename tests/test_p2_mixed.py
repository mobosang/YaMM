"""Isolated P2 dependency checks. No drive, CDN, or service access."""
import unittest
import zlib

from app.mkv_p2 import TRACKS, elements, segment, verify
from test_p2 import el, movie


def mixed(data, codec=b'S_HDMV/PGS', encoding=b'', extra=b'', only=False):
    tag, pos, start, end = next(elements(data, segment(data, len(data)), len(data)))
    assert tag == TRACKS
    tracks = data[start:end]
    if only:
        tracks = data[start:next(elements(data, start, end))[3]]
    entry = el('d7', b'\x03') + el('83', b'\x11') + el('86', codec)
    if encoding:
        entry += el('6d80', encoding)
    packet = b'\x16\x00\x00'
    block = el('a3', b'\x83\0\0\x80' + (zlib.compress(packet) if encoding else packet))
    return (data[:pos] + el('1654ae6b', tracks + el('ae', entry + extra)) +
            data[end:] + el('1f43b675', block))


class P2MixedTests(unittest.TestCase):
    def test_bitmap_track_does_not_change_kept_fonts(self):
        for enc in (b'', bytes.fromhex('624083503480'), el('6240', el('5034', el('4254', b'\0')))):
            with self.subTest(enc=enc):
                data = mixed(movie(), encoding=enc)
                analysis = verify(data)
                self.assertIsNotNone(analysis.prefix)
                self.assertEqual(analysis.info['requiredFonts'], ['Used.ttf'])
                offset = analysis.info['attachmentOffset']
                self.assertEqual(data[:offset], analysis.prefix[:offset])
                self.assertEqual(analysis.info['clusterOffset'], analysis.info['attachmentEnd'])

    def test_explicit_pgs_defaults_only(self):
        defaults = el('5031', b'\0') + el('5032', b'\1') + el('5033', b'\0')
        for extra in (b'', el('5032', b'\1'), el('5035')):
            data = mixed(movie(), encoding=el('6240', defaults + extra + el('5034')))
            self.assertEqual(verify(data).prefix is not None, not extra)
        data = mixed(movie(), encoding=el('6240', el('5032', b'\2') + el('5034')))
        self.assertIsNone(verify(data).prefix)

    def test_unknown_encrypted_linked_and_bitmap_only_fall_back(self):
        for options in (dict(codec=b'S_TEXT/UTF8'), dict(only=True),
                        dict(extra=el('7446',b'\1')), dict(extra=el('63a2',b'opaque')),
                        dict(encoding=el('6240',el('5035'))),
                        dict(encoding=el('6240',el('5034',el('4254',b'\3')))),
                        dict(encoding=bytes.fromhex('624083503480')*2)):
            with self.subTest(options=options):
                self.assertIsNone(verify(mixed(movie(), **options)).prefix)

    def test_bitmap_track_never_masks_late_font_change(self):
        for line in (b'B', b'{\\fnOther}A', b'{\\t(\\fnOther)}A'):
            late = el('1f43b675',el('a3',b'\x82\0\0\x001,0,Main,,0,0,0,,' + line))
            self.assertIsNone(verify(mixed(movie(extra=late))).prefix)

    def test_only_non_rendered_zero_duration_comments(self):
        def with_event(event):
            # Rebuild CodecPrivate and its enclosing elements.
            data = movie()
            _, pos, start, end = next(elements(data, segment(data, len(data)), len(data)))
            _, _, _, split = next(elements(data,start,end))
            _, _, sub, stop = list(elements(data,start,end))[1]
            private = next((off,a,b) for t,off,a,b in elements(data,sub,stop) if t==0x63a2)
            off,a,b = private
            header = data[a:b] + b'Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n'
            sub = el('ae',data[sub:off]+el('63a2',header+event))
            return data[:pos]+el('1654ae6b',data[start:split]+sub)+data[end:]
        comment = b'Comment: 0,0:00:00.00,0:00:00.00,Main,,0,0,0,,Title'
        self.assertIsNotNone(verify(with_event(comment)).prefix)
        for unsafe in (comment.replace(b'Comment:', b'Dialogue:'), comment.replace(b'.00,Main',b'.01,Main'),
                       comment+b'\nDialogue: invalid', comment.replace(b',Main',b'')):
            self.assertIsNone(verify(with_event(unsafe)).prefix)

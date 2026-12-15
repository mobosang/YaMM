"""MP4 sync sample to byte-offset lookup."""
import bisect
import struct


def boxes(data):
    i = 0
    while i < len(data):
        n, name = struct.unpack_from(">I4s", data, i)
        if n < 8 or n > len(data) - i:
            raise ValueError()
        yield name, memoryview(data)[i + 8 : i + n]
        i += n


def u(data, i):
    return struct.unpack_from(">I", data, i)[0]


def samples(table, fmt):
    if u(table, 4) > 250000:
        raise ValueError()
    if u(table, 4) * struct.calcsize(fmt) != len(table) - 8:
        raise ValueError()
    return list(struct.iter_unpack(fmt, table[8:]))


def mp4(row):
    return row[0][4:8] == b"ftyp"


def index_bytes(head, tail):
    for block in (tail, head):
        i = block.find(b"moov")
        if i >= 4:
            length = u(block, i - 4)
            if 8 < length <= len(block) - i + 4:
                return block[i - 4 : i - 4 + length]
    raise ValueError("incomplete moov")


def keys(tail):
    moov = dict(boxes(tail))[b"moov"]
    for name, track in boxes(moov):
        if name != b"trak":
            continue
        md = dict(boxes(dict(boxes(track))[b"mdia"]))
        if md[b"hdlr"][8:12] != b"vide":
            continue
        hd = md[b"mdhd"]
        scale = u(hd, 12 if hd[0] == 0 else 20)
        st = dict(boxes(dict(boxes(md[b"minf"]))[b"stbl"]))
        sync = {x - 1 for (x,) in samples(st[b"stss"], ">I")}
        timing = iter(samples(st[b"stts"], ">II"))
        counts = samples(st[b"stsc"], ">III")
        if (b"stco" in st) == (b"co64" in st):
            raise ValueError("ambiguous or missing chunk offsets")
        offsets = samples(st[b"co64"], ">Q") if b"co64" in st else samples(st[b"stco"], ">I")
        sizes = st[b"stsz"]
        if u(sizes, 8) > 500000:
            raise ValueError()
        out = []
        idx = sample = ts = left = 0
        for chunk, (pos,) in enumerate(offsets, 1):
            if idx + 1 < len(counts) and chunk == counts[idx + 1][0]:
                idx += 1
            count = counts[idx][1]
            if sample + count > u(sizes, 8):
                raise ValueError()
            for _ in range(count):
                if not left:
                    left, step = next(timing)
                if sample in sync:
                    out.append((ts / scale, pos))
                pos += u(sizes, 4) or u(sizes, 12 + sample * 4)
                sample += 1
                ts += step
                left -= 1
        if sample != u(sizes, 8) or len(out) != len(sync):
            raise ValueError()
        return out
    raise ValueError()


def predicted(tail, stamp):
    pts = keys(tail)
    ix = bisect.bisect_right(pts, (stamp / 10000000, float("inf"))) - 1
    if ix < 0:
        return
    return pts[ix][1]

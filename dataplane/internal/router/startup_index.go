package router

import (
	"encoding/binary"
	"math/bits"
)

// StartupIndex shares the player's exact tail layout and download budget with
// the idle worker. The caller supplies a prefix, never a remote URL.
func StartupIndex(head []byte, total int64) int64 {
	if len(head) != startupHead {
		return 0
	}
	offset := tailIndex(head, total)
	if offset > 0 && total-offset <= startupIndex {
		return offset
	}
	return 0
}

// Only use offsets described by the container. Never search for byte patterns
// inside encoded frames. Unknown layouts stay on the normal redirect path.
func tailIndex(head []byte, total int64) int64 {
	if len(head) < 8 || total <= int64(len(head)) {
		return 0
	}
	var idx int64
	switch {
	case string(head[4:8]) == "ftyp":
		for pos := int64(0); pos <= int64(len(head))-8; {
			atom := head[pos:]
			size := int64(binary.BigEndian.Uint32(atom))
			if size == 1 {
				if len(atom) < 16 {
					return 0
				}
				size = int64(binary.BigEndian.Uint64(atom[8:]))
				if size < 16 {
					return 0
				}
			}
			if size < 8 || size > total-pos || string(atom[4:8]) == "moov" {
				return 0
			}
			pos += size
			if string(atom[4:8]) == "mdat" {
				idx = pos
				break
			}
		}
	case binary.BigEndian.Uint32(head) == 0x1a45dfa3:
		segment, base := element(head, 0x18538067)
		seekHead, _ := element(segment, 0x114d9b74)
		for len(seekHead) > 0 {
			seek, n := element(seekHead, 0x4dbb)
			if n == 0 {
				break
			}
			id, _ := element(seek, 0x53ab)
			if len(id) == 4 && binary.BigEndian.Uint32(id) == 0x1c53bb6b {
				offset, _ := element(seek, 0x53ac)
				if len(offset) == 0 || len(offset) > 8 {
					return 0
				}
				for _, v := range offset {
					idx = idx<<8 | int64(v)
				}
				if idx <= 0 || idx > total-int64(base) {
					return 0
				}
				idx += int64(base)
				break
			}
			seekHead = seekHead[n+len(seek):]
		}
	}
	if idx < int64(len(head)) || idx >= total || total-idx > 16<<20 {
		return 0
	}
	return idx
}

// Read EBML siblings using their declared sizes, including a segment larger
// than the buffered prefix. Return the payload and its offset within data.
func element(data []byte, wanted uint32) ([]byte, int) {
	for pos := 0; pos < len(data); {
		n := bits.LeadingZeros8(data[pos]) + 1
		if n > 4 || pos+n >= len(data) {
			break
		}
		var id uint32
		for _, v := range data[pos : pos+n] {
			id = id<<8 | uint32(v)
		}
		pos += n
		n = bits.LeadingZeros8(data[pos]) + 1
		if n > 8 || pos+n > len(data) {
			break
		}
		size := int64(data[pos] & (0xff >> n))
		for _, v := range data[pos+1 : pos+n] {
			size = size<<8 | int64(v)
		}
		pos += n
		count := int(min(size, int64(len(data)-pos)))
		if id == wanted {
			return data[pos : pos+count], pos
		}
		pos += count
	}
	return nil, 0
}

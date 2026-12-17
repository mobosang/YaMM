package router

import (
	"encoding/binary"
	"math/bits"
)

const (
	ebmlHeaderID    = 0x1a45dfa3
	ebmlVoidID      = 0xec
	mkvSegment      = 0x18538067
	mkvSeekHead     = 0x114d9b74
	mkvSeek         = 0x4dbb
	mkvSeekID       = 0x53ab
	mkvSeekPosition = 0x53ac
	mkvCluster      = 0x1f43b675
	mkvCues         = 0x1c53bb6b
	mkvAttachments  = 0x1941a469
)

func hasElementID32(data []byte, id uint32) bool {
	return len(data) >= 4 && binary.BigEndian.Uint32(data) == id
}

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
	case hasElementID32(head, ebmlHeaderID):
		segment, base := element(head, mkvSegment)
		seekHead, _ := element(segment, mkvSeekHead)
		idx = seekOffset(seekHead, mkvCues, base, int64(len(head)), total)
	}
	if idx < int64(len(head)) || idx >= total || total-idx > 16<<20 {
		return 0
	}
	return idx
}

// Ignore bad positions when the next Seek entry is still safely delimited.
func seekOffset(table []byte, wanted uint32, base int, lower, limit int64) int64 {
	for len(table) > 0 {
		id, n, size := ebmlHeader(table)
		if n == 0 || size < 0 || size > int64(len(table)-n) {
			return 0
		}
		entry := table[n : n+int(size)]
		table = table[n+int(size):]
		if id != mkvSeek {
			continue
		}
		target, _ := element(entry, mkvSeekID)
		if len(target) != 4 || !hasElementID32(target, wanted) {
			continue
		}
		offset, _ := element(entry, mkvSeekPosition)
		if len(offset) == 0 || len(offset) > 8 {
			continue
		}
		var pos int64
		for _, v := range offset {
			pos = pos<<8 | int64(v)
		}
		if pos > 0 && pos >= lower-int64(base) && pos < limit-int64(base) {
			return pos + int64(base)
		}
	}
	return 0
}

// Decode the declared length separately from the available bytes. A large
// Attachments element normally extends well beyond the cached prefix.
func ebmlHeader(data []byte) (id uint32, length int, size int64) {
	if len(data) < 2 {
		return 0, 0, 0
	}
	n := bits.LeadingZeros8(data[0]) + 1
	if n > 4 || n >= len(data) {
		return 0, 0, 0
	}
	for _, v := range data[:n] {
		id = id<<8 | uint32(v)
	}
	width := bits.LeadingZeros8(data[n]) + 1
	if width > 8 || n+width > len(data) {
		return 0, 0, 0
	}
	size = int64(data[n] & (0xff >> width))
	for _, v := range data[n+1 : n+width] {
		size = size<<8 | int64(v)
	}
	if size == (int64(1)<<(7*width))-1 {
		size = -1 // Unknown size is legal for Segment, never for Attachments.
	}
	return id, n + width, size
}

// Read EBML siblings using their declared sizes, including a segment larger
// than the buffered prefix. Return the payload and its offset within data.
func element(data []byte, wanted uint32) ([]byte, int) {
	for pos := 0; pos < len(data); {
		id, n, size := ebmlHeader(data[pos:])
		if n == 0 {
			break
		}
		pos += n
		count := len(data) - pos
		if size >= 0 && size < int64(count) {
			count = int(size)
		}
		if id == wanted {
			return data[pos : pos+count], pos
		}
		pos += count
	}
	return nil, 0
}

const largeAttachment = 8 << 20

type attachmentRegion struct {
	size, end int64
}

// Only inspect actual Segment children before the first Cluster. Neither a
// matching byte sequence in codec data nor an untrusted SeekHead is enough.
func leadingAttachments(head []byte, total int64) attachmentRegion {
	if len(head) < 8 || !hasElementID32(head, ebmlHeaderID) {
		return attachmentRegion{}
	}
	inside := false
	limit := total
	for pos, steps := 0, 0; pos < len(head) && steps < 256; steps++ {
		id, n, size := ebmlHeader(head[pos:])
		pos += n
		if n == 0 || int64(pos) > limit || size > limit-int64(pos) {
			break
		}
		if !inside && id == mkvSegment {
			inside = true
			if size >= 0 {
				limit = int64(pos) + size
			}
			continue
		}
		if size < 0 || id == mkvCluster {
			break
		}
		if inside && id == mkvAttachments && size >= largeAttachment && int64(pos)+size <= limit-5 {
			return attachmentRegion{size: size, end: int64(pos) + size}
		}
		if size > int64(len(head)-pos) {
			break
		}
		pos += int(size)
	}
	return attachmentRegion{}
}

func (b *mediaBlock) parseHead() {
	b.index = tailIndex(b.data, b.total)
	b.attachments = leadingAttachments(b.data, b.total)
}

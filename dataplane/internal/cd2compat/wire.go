package cd2compat

import (
	"encoding/binary"
	"net/url"
	"strings"
)

const (
	FrameHeaderSize = 5
	MaxMessageBytes = 64 * 1024
)

// DataFrame unpacks a single uncompressed gRPC-Web data frame (flag=0).
func DataFrame(body []byte) (msg []byte, trailer []byte, ok bool) {
	if len(body) < FrameHeaderSize {
		return nil, nil, false
	}
	flag := body[0]
	size := binary.BigEndian.Uint32(body[1:5])
	end := uint64(FrameHeaderSize) + uint64(size)
	if flag != 0 || end > uint64(len(body)) {
		return nil, nil, false
	}
	return body[FrameHeaderSize:end], body[end:], true
}

func packDataFrame(msg, trailer []byte) []byte {
	out := make([]byte, FrameHeaderSize+len(msg)+len(trailer))
	out[0] = 0
	binary.BigEndian.PutUint32(out[1:5], uint32(len(msg)))
	copy(out[FrameHeaderSize:], msg)
	copy(out[FrameHeaderSize+len(msg):], trailer)
	return out
}

// decodeVarint decodes a protobuf varint from b.
func decodeVarint(b []byte) (uint64, int) {
	var x uint64
	var s uint
	for i, c := range b {
		if i >= 10 {
			return 0, 0
		}
		if c < 0x80 {
			if i == 9 && c > 1 {
				return 0, 0
			}
			return x | uint64(c)<<s, i + 1
		}
		x |= uint64(c&0x7f) << s
		s += 7
	}
	return 0, 0
}

// consumeField returns the byte length of one protobuf wire field value given wireType.
func consumeField(b []byte, wireType uint64) int {
	switch wireType {
	case 0: // varint
		_, n := decodeVarint(b)
		return n
	case 1: // 64-bit
		if len(b) < 8 {
			return 0
		}
		return 8
	case 2: // length-delimited
		l, n := decodeVarint(b)
		if n == 0 || uint64(len(b)-n) < l {
			return 0
		}
		return n + int(l)
	case 5: // 32-bit
		if len(b) < 4 {
			return 0
		}
		return 4
	default:
		return 0
	}
}

// ArchivePath decodes GetDownloadUrlPathRequest (field 1=path, 2=preview, 4=get_direct_url)
// and returns the path when it is a direct non-preview request under one of sourceRoots.
func ArchivePath(body []byte, sourceRoots []string) string {
	msg, trailer, ok := DataFrame(body)
	if !ok || len(trailer) != 0 || len(sourceRoots) == 0 {
		return ""
	}
	var path string
	var preview, getDirectURL bool
	pos := 0
	for pos < len(msg) {
		tag, n := decodeVarint(msg[pos:])
		if n == 0 {
			return ""
		}
		pos += n
		fieldNum := tag >> 3
		wireType := tag & 7
		vlen := consumeField(msg[pos:], wireType)
		if vlen == 0 {
			return ""
		}
		valBytes := msg[pos : pos+vlen]
		pos += vlen
		switch fieldNum {
		case 1:
			if wireType == 2 {
				l, ln := decodeVarint(valBytes)
				if ln > 0 && uint64(len(valBytes)-ln) == l {
					path = string(valBytes[ln:])
				}
			}
		case 2:
			if wireType == 0 {
				v, _ := decodeVarint(valBytes)
				preview = v != 0
			}
		case 4:
			if wireType == 0 {
				v, _ := decodeVarint(valBytes)
				getDirectURL = v != 0
			}
		}
	}
	if !getDirectURL || preview || path == "" || strings.Contains(path, "\\") {
		return ""
	}
	matched := false
	for _, root := range sourceRoots {
		if strings.HasPrefix(path, root) {
			matched = true
			break
		}
	}
	if !matched {
		return ""
	}
	for _, part := range strings.Split(path[1:], "/") {
		if part == "" || part == "." || part == ".." {
			return ""
		}
	}
	return path
}

// WithoutAdvisoryAgent validates a DownloadUrlPathInfo response (field 3=directUrl, 4=userAgent, 5=additionalHeaders)
// and strips advisory userAgent (field 4) when directUrl is a clean *.guangyacdn.com HTTPS link without extra headers.
func WithoutAdvisoryAgent(body []byte) ([]byte, string) {
	msg, trailer, ok := DataFrame(body)
	if !ok {
		return body, ""
	}
	if len(trailer) > 0 {
		if len(trailer) < FrameHeaderSize {
			return body, ""
		}
		flag := trailer[0]
		tlen := binary.BigEndian.Uint32(trailer[1:5])
		if flag != 0x80 || uint64(len(trailer)) != uint64(FrameHeaderSize)+uint64(tlen) {
			return body, ""
		}
		grpcOK := false
		for _, line := range strings.Split(strings.ToLower(string(trailer[FrameHeaderSize:])), "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "grpc-status:") {
				if strings.TrimSpace(strings.TrimPrefix(line, "grpc-status:")) == "0" {
					grpcOK = true
				}
				break
			}
		}
		if !grpcOK {
			return body, ""
		}
	}

	var directURL string
	var hasUserAgent bool
	var hasAdditionalHeaders bool
	rebuilt := make([]byte, 0, len(msg))

	pos := 0
	for pos < len(msg) {
		fieldStart := pos
		tag, n := decodeVarint(msg[pos:])
		if n == 0 {
			return body, ""
		}
		pos += n
		fieldNum := tag >> 3
		wireType := tag & 7
		vlen := consumeField(msg[pos:], wireType)
		if vlen == 0 {
			return body, ""
		}
		valBytes := msg[pos : pos+vlen]
		pos += vlen
		switch fieldNum {
		case 3:
			if wireType == 2 {
				l, ln := decodeVarint(valBytes)
				if ln > 0 && uint64(len(valBytes)-ln) == l {
					directURL = string(valBytes[ln:])
				}
			}
			rebuilt = append(rebuilt, msg[fieldStart:pos]...)
		case 4:
			hasUserAgent = true
			// Strip field 4 (userAgent)
		case 5:
			hasAdditionalHeaders = true
			rebuilt = append(rebuilt, msg[fieldStart:pos]...)
		default:
			rebuilt = append(rebuilt, msg[fieldStart:pos]...)
		}
	}

	if hasAdditionalHeaders || directURL == "" {
		return body, ""
	}
	for _, r := range directURL {
		if r <= 32 || r == 127 {
			return body, ""
		}
	}
	parsed, err := url.Parse(directURL)
	if err != nil {
		return body, ""
	}
	host := parsed.Hostname()
	port := parsed.Port()
	allowed := parsed.Scheme == "https" &&
		(port == "" || port == "443") &&
		parsed.User == nil &&
		parsed.Fragment == "" &&
		strings.HasSuffix(strings.ToLower(host), ".guangyacdn.com")
	if !allowed {
		return body, ""
	}
	if !hasUserAgent {
		return body, host
	}
	return packDataFrame(rebuilt, trailer), host
}

// IsSampleProbe matches NovaEmby's 1-byte sample verification GET request.
func IsSampleProbe(rawPath, byteRange string) bool {
	if byteRange != "bytes=0-0" || !strings.HasPrefix(rawPath, "/") || strings.HasPrefix(rawPath, "//") {
		return false
	}
	parsed, err := url.Parse(rawPath)
	if err != nil {
		return false
	}
	return parsed.RawQuery != "" && parsed.Scheme == "" && parsed.Host == "" && parsed.Fragment == ""
}

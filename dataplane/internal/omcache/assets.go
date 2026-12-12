package omcache

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"strconv"
	"strings"
)

func validAsset(role string, data []byte, fp Fingerprint, id Identity) bool {
	switch role {
	case "nfo", "tvshow":
		return validNFO(role, data, id)
	case "mediainfo":
		return validMediaInfo(data, fp.Size)
	case "poster", "fanart", "still", "logo":
		format := "jpeg"
		if role == "logo" {
			format = "png"
		}
		config, kind, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil || kind != format || config.Width < 1 || config.Height < 1 ||
			config.Width > 8192 || config.Height > 8192 || config.Width*config.Height > 12_000_000 {
			return false
		}
		// Decode the complete image as well, so a truncated header is insufficient.
		reader := bytes.NewReader(data)
		_, _, err = image.Decode(reader)
		return err == nil && reader.Len() == 0
	}
	return false
}

// Accept the subset of Kodi NFO written by YaMM. In particular, reject DTDs,
// extra roots, path/URL directives and mismatched seasons or title identifiers.
// An episode's own TMDB ID differs from its series ID.
func validNFO(role string, data []byte, id Identity) bool {
	root := "movie"
	if id.Kind == "tv" {
		root = "episodedetails"
		if role == "tvshow" {
			root = "tvshow"
		}
	}
	d := xml.NewDecoder(bytes.NewReader(data))
	var stack []string
	var value strings.Builder
	var unique, tmdbID string
	seen := map[string]bool{}
	for {
		token, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return false
		}
		switch t := token.(type) {
		case xml.StartElement:
			name := t.Name.Local
			if t.Name.Space != "" || (name != "uniqueid" && len(t.Attr) > 0) {
				return false
			}
			switch len(stack) {
			case 0:
				if name != root || seen["root"] {
					return false
				}
				seen["root"] = true
			case 1:
				switch name {
				case "title", "originaltitle", "plot", "premiered", "rating", "year", "tmdbid", "imdbid", "showtitle", "season", "episode":
					if seen[name] {
						return false
					}
					seen[name] = true
				case "uniqueid":
					unique = ""
					for _, a := range t.Attr {
						if a.Name.Space != "" {
							return false
						}
						if a.Name.Local == "type" && unique == "" {
							unique = a.Value
						} else if a.Name.Local != "default" || a.Value != "true" {
							return false
						}
					}
					if unique != "imdb" && unique != "tmdb" {
						return false
					}
				case "genre", "country", "actor", "director":
				default:
					return false
				}
			case 2:
				if stack[1] != "actor" || (name != "name" && name != "role") {
					return false
				}
			default:
				return false
			}
			stack = append(stack, name)
			value.Reset()
		case xml.CharData:
			if len(stack) < 2 || stack[len(stack)-1] == "actor" {
				if len(bytes.TrimSpace(t)) != 0 {
					return false
				}
			} else {
				if value.Len()+len(t) > 128*1024 {
					return false
				}
				value.Write(t)
			}
		case xml.EndElement:
			name := t.Name.Local
			v := strings.TrimSpace(value.String())
			switch name {
			case "title":
				if v == "" {
					return false
				}
			case "season":
				if root != "episodedetails" || v != strconv.Itoa(*id.Season) {
					return false
				}
			case "episode":
				if root != "episodedetails" || v != strconv.Itoa(id.Episodes[0]) {
					return false
				}
			case "tmdbid", "uniqueid":
				if name == "tmdbid" || unique == "tmdb" {
					n, err := strconv.ParseInt(v, 10, 32)
					if err != nil || n <= 0 || root != "episodedetails" && int32(n) != id.ID {
						return false
					}
					if tmdbID != "" && tmdbID != v {
						return false
					}
					tmdbID = v
				}
			}
			stack = stack[:len(stack)-1]
		case xml.ProcInst:
			if t.Target != "xml" || seen["root"] {
				return false
			}
		default:
			return false
		}
	}
	return seen["root"] && seen["title"] && tmdbID != "" &&
		(root != "episodedetails" || seen["season"] && seen["episode"])
}

type mediaStream struct {
	Index                                                                                          *int
	Type, Codec, Protocol, CodecTag, Title, Language, Profile, DisplayTitle                        string
	AspectRatio, PixelFormat, ColorPrimaries, ColorTransfer, ColorSpace, ColorRange                string
	VideoRange, VideoRangeType, ChannelLayout                                                      string
	Width, Height, Channels, SampleRate, BitDepth, BitRate, RealFrameRate, AverageFrameRate, Level float64
	IsExternal, IsInterlaced, IsDefault, IsForced, IsHearingImpaired                               bool
}

func validMediaInfo(data []byte, size int64) bool {
	var records []struct {
		MediaSourceInfo struct {
			Protocol, Type, Container   string
			Size, RunTimeTicks, Bitrate int64
			IsRemote                    bool
			MediaStreams                []mediaStream
		}
		Chapters []struct {
			StartPositionTicks *int64
			Name               string
		}
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if !singleJSON(data) || d.Decode(&records) != nil || len(records) != 1 {
		return false
	}
	m := records[0].MediaSourceInfo
	if m.Protocol != "File" || m.Type != "Default" || m.IsRemote || m.Container == "" || m.Size != size || m.RunTimeTicks <= 0 || m.Bitrate < 0 {
		return false
	}
	video := false
	seen := map[int]bool{}
	for _, stream := range m.MediaStreams {
		if stream.Index == nil || *stream.Index < 0 || seen[*stream.Index] || stream.Codec == "" || stream.Protocol != "File" || stream.IsExternal {
			return false
		}
		seen[*stream.Index] = true
		switch stream.Type {
		case "Video":
			if stream.Width > 0 && stream.Height > 0 {
				video = true
			}
		case "Audio", "Subtitle":
		default:
			return false
		}
	}
	for _, ch := range records[0].Chapters {
		if ch.StartPositionTicks == nil || *ch.StartPositionTicks < 0 || *ch.StartPositionTicks > m.RunTimeTicks || ch.Name == "" {
			return false
		}
	}
	return video
}

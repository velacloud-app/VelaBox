package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"velabox/internal/model"
)

// ProbeResult holds normalized container, codec, stream, and chapter metadata
// extracted from a media file via pure-Go header parsing and/or optional ffprobe.
type ProbeResult struct {
	Container     string                  `json:"container,omitempty"`
	VideoCodec    string                  `json:"video_codec,omitempty"`
	Width         int                     `json:"width,omitempty"`
	Height        int                     `json:"height,omitempty"`
	HDRType       string                  `json:"hdr_type,omitempty"`
	AudioCodec    string                  `json:"audio_codec,omitempty"`
	AudioChannels int                     `json:"audio_channels,omitempty"`
	DurationMS    int64                   `json:"duration_ms,omitempty"`
	Bitrate       int64                   `json:"bitrate,omitempty"`
	Streams       []model.MediaStreamInfo `json:"streams,omitempty"`
	Chapters      []model.MediaChapter    `json:"chapters,omitempty"`
	ProbeSource   string                  `json:"probe_source,omitempty"`
}

const (
	mp4MaxBoxes     = 16384
	mp4MaxDepth     = 16
	mp4MaxReadBytes = 16 * 1024 * 1024

	mkvMaxElements   = 4096
	mkvMaxDepth      = 12
	mkvMaxSeekJumps  = 8
	mkvMaxPayloadLen = 16 * 1024 * 1024

	ffprobeTimeout = 10 * time.Second
)

// ProbeFile inspects a media file using fast pure-Go container header parsers
// (MP4/M4V/MOV and MKV/WebM) and optionally upgrades metadata with ffprobe
// when ffprobePath is configured and succeeds.
func ProbeFile(ctx context.Context, path, ffprobePath string) (*ProbeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if fi.IsDir() {
		return nil, fmt.Errorf("probe target is a directory: %s", path)
	}

	ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(path), "."))
	var res *ProbeResult

	if err := func() error {
		f, openErr := os.Open(path)
		if openErr != nil {
			return openErr
		}
		defer func() { _ = f.Close() }()

		header := make([]byte, 16)
		n, _ := io.ReadFull(f, header)
		header = header[:n]
		_, _ = f.Seek(0, io.SeekStart)

		switch {
		case isMP4Header(header) || ext == "mp4" || ext == "m4v" || ext == "mov":
			if p, pErr := ProbeMP4(f); pErr == nil && p != nil {
				res = p
			}
		case isMKVHeader(header) || ext == "mkv" || ext == "webm" || ext == "mka" || ext == "mks":
			if p, pErr := ProbeMKV(f); pErr == nil && p != nil {
				res = p
			}
		}
		return nil
	}(); err != nil {
		return nil, err
	}

	if res == nil {
		res = &ProbeResult{
			Container:   ext,
			ProbeSource: "ext",
		}
	} else if res.Container == "" {
		res.Container = ext
	}

	if ffprobePath = strings.TrimSpace(ffprobePath); ffprobePath != "" {
		if ffRes, ffErr := probeWithFFprobe(ctx, path, ffprobePath); ffErr == nil && ffRes != nil {
			mergeProbeResult(res, ffRes)
			res.ProbeSource = "ffprobe"
		}
	}

	populateProbeSummary(res, fi.Size())
	return res, nil
}

func isMP4Header(h []byte) bool {
	if len(h) < 8 {
		return false
	}
	tag := string(h[4:8])
	return tag == "ftyp" || tag == "moov" || tag == "mdat" || tag == "free" || tag == "wide"
}

func isMKVHeader(h []byte) bool {
	return len(h) >= 4 && h[0] == 0x1A && h[1] == 0x45 && h[2] == 0xDF && h[3] == 0xA3
}

func populateProbeSummary(res *ProbeResult, fileSize int64) {
	if res == nil {
		return
	}
	var bestVideo, bestAudio *model.MediaStreamInfo
	for i := range res.Streams {
		s := &res.Streams[i]
		switch s.Type {
		case "video":
			if bestVideo == nil || (s.IsDefault && !bestVideo.IsDefault) {
				bestVideo = s
			}
		case "audio":
			if bestAudio == nil || (s.IsDefault && !bestAudio.IsDefault) {
				bestAudio = s
			}
		}
	}
	if bestVideo != nil {
		if res.VideoCodec == "" {
			res.VideoCodec = bestVideo.Codec
		}
		if res.Width == 0 {
			res.Width = bestVideo.Width
		}
		if res.Height == 0 {
			res.Height = bestVideo.Height
		}
		if res.HDRType == "" {
			res.HDRType = bestVideo.HDR
		}
	}
	if bestAudio != nil {
		if res.AudioCodec == "" {
			res.AudioCodec = bestAudio.Codec
		}
		if res.AudioChannels == 0 {
			res.AudioChannels = bestAudio.Channels
		}
	}
	if res.Bitrate <= 0 && res.DurationMS > 0 && fileSize > 0 {
		// bits per second = bytes * 8 / (durationMS / 1000)
		res.Bitrate = (fileSize * 8000) / res.DurationMS
	}
	finalizeChapterEndTimes(res.Chapters, res.DurationMS)
}

func finalizeChapterEndTimes(chapters []model.MediaChapter, durationMS int64) {
	if len(chapters) == 0 {
		return
	}
	sort.SliceStable(chapters, func(i, j int) bool {
		return chapters[i].StartMS < chapters[j].StartMS
	})
	for i := range chapters {
		if chapters[i].EndMS <= chapters[i].StartMS {
			if i+1 < len(chapters) && chapters[i+1].StartMS > chapters[i].StartMS {
				chapters[i].EndMS = chapters[i+1].StartMS
			} else if durationMS > chapters[i].StartMS {
				chapters[i].EndMS = durationMS
			}
		}
	}
}

func mergeProbeResult(dst, src *ProbeResult) {
	if src.Container != "" {
		dst.Container = src.Container
	}
	if src.DurationMS > 0 {
		dst.DurationMS = src.DurationMS
	}
	if src.Bitrate > 0 {
		dst.Bitrate = src.Bitrate
	}
	if len(src.Streams) > 0 {
		dst.Streams = src.Streams
		dst.VideoCodec = ""
		dst.Width = 0
		dst.Height = 0
		dst.HDRType = ""
		dst.AudioCodec = ""
		dst.AudioChannels = 0
	}
	if src.VideoCodec != "" {
		dst.VideoCodec = src.VideoCodec
	}
	if src.Width > 0 {
		dst.Width = src.Width
	}
	if src.Height > 0 {
		dst.Height = src.Height
	}
	if src.HDRType != "" {
		dst.HDRType = src.HDRType
	}
	if src.AudioCodec != "" {
		dst.AudioCodec = src.AudioCodec
	}
	if src.AudioChannels > 0 {
		dst.AudioChannels = src.AudioChannels
	}
	if len(src.Chapters) > 0 {
		dst.Chapters = src.Chapters
	}
}

// ---------- Pure-Go MP4 / M4V / MOV (ISOBMFF) Parser ----------

type mp4Parser struct {
	rs       io.ReadSeeker
	fileSize int64
	boxes    int
	res      ProbeResult
	trackIdx int
}

type mp4Track struct {
	handler    string // video, audio, subtitle
	name       string
	language   string
	codec      string
	width      int
	height     int
	channels   int
	hdr        string
	durationMS int64
}

// ProbeMP4 parses MP4, M4V, and MOV (ISOBMFF) container headers without reading mdat payloads.
func ProbeMP4(rs io.ReadSeeker) (*ProbeResult, error) {
	if rs == nil {
		return nil, errors.New("nil reader")
	}
	fileSize, err := rs.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, fmt.Errorf("seek end: %w", err)
	}
	if fileSize < 8 {
		return nil, errors.New("file too small to be MP4")
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek start: %w", err)
	}

	p := &mp4Parser{
		rs:       rs,
		fileSize: fileSize,
		res: ProbeResult{
			Container:   "mp4",
			ProbeSource: "mp4",
		},
	}

	foundValidBox := false
	foundFtyp := false
	foundMoov := false
	pos := int64(0)
	for pos < fileSize && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, fileSize)
		if !ok {
			break
		}
		p.boxes++
		switch boxType {
		case "ftyp":
			foundValidBox = true
			foundFtyp = true
			if brand := p.readFTYPBrand(dataStart, boxEnd); brand != "" {
				p.res.Container = brand
			}
		case "moov":
			foundValidBox = true
			foundMoov = true
			// Bulk-read moov atom into memory in a single syscall when <= mp4MaxReadBytes
			// to eliminate dozens of small Seek+Read FUSE/disk syscalls during nested parsing.
			if moovLen := boxEnd - dataStart; moovLen > 0 && moovLen <= mp4MaxReadBytes {
				if moovBuf := p.readSlice(dataStart, boxEnd, mp4MaxReadBytes); len(moovBuf) > 0 {
					origRS := p.rs
					p.rs = bytes.NewReader(moovBuf)
					p.parseMoov(0, int64(len(moovBuf)), 1)
					p.rs = origRS
					break
				}
			}
			p.parseMoov(dataStart, boxEnd, 1)
		case "mdat", "free", "skip", "wide", "moof", "meta", "uuid":
			foundValidBox = true
		}
		if foundMoov && foundFtyp {
			break
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}

	if !foundValidBox {
		return nil, errors.New("no valid ISOBMFF boxes found")
	}
	populateProbeSummary(&p.res, fileSize)
	return &p.res, nil
}

func (p *mp4Parser) readBoxHeader(offset, parentEnd int64) (boxType string, dataStart, boxEnd int64, ok bool) {
	if offset < 0 || parentEnd-offset < 8 {
		return "", 0, 0, false
	}
	if _, err := p.rs.Seek(offset, io.SeekStart); err != nil {
		return "", 0, 0, false
	}
	var hdr [8]byte
	if _, err := io.ReadFull(p.rs, hdr[:]); err != nil {
		return "", 0, 0, false
	}
	size32 := binary.BigEndian.Uint32(hdr[0:4])
	boxType = string(hdr[4:8])
	headerLen := int64(8)

	switch size32 {
	case 0:
		boxEnd = parentEnd
	case 1:
		if parentEnd-offset < 16 {
			return "", 0, 0, false
		}
		var ext [8]byte
		if _, err := io.ReadFull(p.rs, ext[:]); err != nil {
			return "", 0, 0, false
		}
		large := binary.BigEndian.Uint64(ext[:])
		if large < 16 || large > uint64(math.MaxInt64) {
			return "", 0, 0, false
		}
		headerLen = 16
		if int64(large) > parentEnd-offset {
			boxEnd = parentEnd
		} else {
			boxEnd = offset + int64(large)
		}
	default:
		if size32 < 8 {
			return "", 0, 0, false
		}
		if int64(size32) > parentEnd-offset {
			boxEnd = parentEnd
		} else {
			boxEnd = offset + int64(size32)
		}
	}

	dataStart = offset + headerLen
	if dataStart > boxEnd || boxEnd <= offset {
		return "", 0, 0, false
	}
	return boxType, dataStart, boxEnd, true
}

func (p *mp4Parser) readSlice(start, end, maxLen int64) []byte {
	if start >= end || start < 0 {
		return nil
	}
	n := end - start
	if n > maxLen {
		n = maxLen
	}
	if n > mp4MaxReadBytes {
		n = mp4MaxReadBytes
	}
	if _, err := p.rs.Seek(start, io.SeekStart); err != nil {
		return nil
	}
	buf := make([]byte, n)
	readN, err := io.ReadFull(p.rs, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return buf[:readN]
}

func (p *mp4Parser) readFTYPBrand(start, end int64) string {
	buf := p.readSlice(start, end, 64)
	if len(buf) < 4 {
		return ""
	}
	major := strings.TrimSpace(string(buf[0:4]))
	switch major {
	case "qt":
		return "mov"
	case "M4V", "M4VH", "M4VP":
		return "m4v"
	default:
		return "mp4"
	}
}

func (p *mp4Parser) parseMoov(start, end int64, depth int) {
	if depth > mp4MaxDepth {
		return
	}
	pos := start
	for pos < end && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, end)
		if !ok {
			break
		}
		p.boxes++
		switch boxType {
		case "mvhd":
			if dur := p.parseMVHD(dataStart, boxEnd); dur > 0 {
				p.res.DurationMS = dur
			}
		case "trak":
			tr := &mp4Track{}
			p.parseTrak(dataStart, boxEnd, depth+1, tr)
			if tr.handler != "" {
				stream := model.MediaStreamInfo{
					Index:    p.trackIdx,
					Type:     tr.handler,
					Codec:    tr.codec,
					Language: tr.language,
					Title:    tr.name,
					Channels: tr.channels,
					Width:    tr.width,
					Height:   tr.height,
					HDR:      tr.hdr,
				}
				p.trackIdx++
				p.res.Streams = append(p.res.Streams, stream)
				if p.res.DurationMS == 0 && tr.durationMS > 0 {
					p.res.DurationMS = tr.durationMS
				}
			}
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}
}

func (p *mp4Parser) parseMVHD(start, end int64) int64 {
	buf := p.readSlice(start, end, 128)
	if len(buf) < 20 {
		return 0
	}
	version := buf[0]
	var timescale uint32
	var duration uint64
	switch version {
	case 0:
		timescale = binary.BigEndian.Uint32(buf[12:16])
		d32 := binary.BigEndian.Uint32(buf[16:20])
		if d32 == math.MaxUint32 {
			return 0
		}
		duration = uint64(d32)
	case 1:
		if len(buf) < 32 {
			return 0
		}
		timescale = binary.BigEndian.Uint32(buf[20:24])
		duration = binary.BigEndian.Uint64(buf[24:32])
		if duration == math.MaxUint64 {
			return 0
		}
	default:
		return 0
	}
	return scaleDurationToMS(duration, uint64(timescale))
}

func scaleDurationToMS(duration, timescale uint64) int64 {
	if timescale == 0 || duration == 0 {
		return 0
	}
	sec := duration / timescale
	rem := duration % timescale
	ms := sec*1000 + (rem*1000)/timescale
	if ms > uint64(math.MaxInt64) {
		return 0
	}
	return int64(ms)
}

func (p *mp4Parser) parseTrak(start, end int64, depth int, tr *mp4Track) {
	if depth > mp4MaxDepth {
		return
	}
	pos := start
	for pos < end && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, end)
		if !ok {
			break
		}
		p.boxes++
		switch boxType {
		case "tkhd":
			w, h := p.parseTKHD(dataStart, boxEnd)
			if w > 0 && h > 0 {
				tr.width = w
				tr.height = h
			}
		case "mdia":
			p.parseMdia(dataStart, boxEnd, depth+1, tr)
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}
}

func (p *mp4Parser) parseTKHD(start, end int64) (int, int) {
	buf := p.readSlice(start, end, 128)
	if len(buf) < 84 {
		return 0, 0
	}
	version := buf[0]
	var wOff, hOff int
	switch version {
	case 0:
		wOff, hOff = 76, 80
	case 1:
		if len(buf) < 96 {
			return 0, 0
		}
		wOff, hOff = 88, 92
	default:
		return 0, 0
	}
	w := int(binary.BigEndian.Uint32(buf[wOff:wOff+4]) >> 16)
	h := int(binary.BigEndian.Uint32(buf[hOff:hOff+4]) >> 16)
	return w, h
}

func (p *mp4Parser) parseMdia(start, end int64, depth int, tr *mp4Track) {
	if depth > mp4MaxDepth {
		return
	}
	pos := start
	for pos < end && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, end)
		if !ok {
			break
		}
		p.boxes++
		switch boxType {
		case "mdhd":
			lang, dur := p.parseMDHD(dataStart, boxEnd)
			if lang != "" {
				tr.language = lang
			}
			if dur > 0 {
				tr.durationMS = dur
			}
		case "hdlr":
			handler, name := p.parseHDLR(dataStart, boxEnd)
			if handler != "" {
				tr.handler = handler
			}
			if name != "" {
				tr.name = name
			}
		case "minf":
			p.parseMinf(dataStart, boxEnd, depth+1, tr)
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}
}

func (p *mp4Parser) parseMDHD(start, end int64) (string, int64) {
	buf := p.readSlice(start, end, 64)
	if len(buf) < 22 {
		return "", 0
	}
	version := buf[0]
	var timescale uint32
	var duration uint64
	var packed uint16
	switch version {
	case 0:
		timescale = binary.BigEndian.Uint32(buf[12:16])
		d32 := binary.BigEndian.Uint32(buf[16:20])
		if d32 != math.MaxUint32 {
			duration = uint64(d32)
		}
		packed = binary.BigEndian.Uint16(buf[20:22])
	case 1:
		if len(buf) < 34 {
			return "", 0
		}
		timescale = binary.BigEndian.Uint32(buf[20:24])
		d64 := binary.BigEndian.Uint64(buf[24:32])
		if d64 != math.MaxUint64 {
			duration = d64
		}
		packed = binary.BigEndian.Uint16(buf[32:34])
	default:
		return "", 0
	}
	return decodeMP4Language(packed), scaleDurationToMS(duration, uint64(timescale))
}

func decodeMP4Language(packed uint16) string {
	c1 := (packed >> 10) & 0x1F
	c2 := (packed >> 5) & 0x1F
	c3 := packed & 0x1F
	if c1 < 1 || c1 > 26 || c2 < 1 || c2 > 26 || c3 < 1 || c3 > 26 {
		return ""
	}
	lang := string([]byte{byte(c1 + 0x60), byte(c2 + 0x60), byte(c3 + 0x60)})
	if lang == "und" {
		return ""
	}
	return lang
}

func (p *mp4Parser) parseHDLR(start, end int64) (string, string) {
	buf := p.readSlice(start, end, 512)
	if len(buf) < 12 {
		return "", ""
	}
	var handler string
	switch string(buf[8:12]) {
	case "vide":
		handler = "video"
	case "soun":
		handler = "audio"
	case "sbtl", "text", "subt":
		handler = "subtitle"
	default:
		return "", ""
	}
	var name string
	if len(buf) > 24 {
		raw := buf[24:]
		if idx := bytes.IndexByte(raw, 0); idx >= 0 {
			raw = raw[:idx]
		}
		// QuickTime style Pascal string: first byte is length.
		if len(raw) > 1 && int(raw[0]) == len(raw)-1 {
			raw = raw[1:]
		}
		candidate := strings.TrimSpace(string(raw))
		switch strings.ToLower(candidate) {
		case "", "videohandler", "soundhandler", "subtitlehandler", "core media video", "core media audio":
		default:
			name = candidate
		}
	}
	return handler, name
}

func (p *mp4Parser) parseMinf(start, end int64, depth int, tr *mp4Track) {
	if depth > mp4MaxDepth {
		return
	}
	pos := start
	for pos < end && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, end)
		if !ok {
			break
		}
		p.boxes++
		if boxType == "stbl" {
			p.parseStbl(dataStart, boxEnd, depth+1, tr)
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}
}

func (p *mp4Parser) parseStbl(start, end int64, depth int, tr *mp4Track) {
	if depth > mp4MaxDepth {
		return
	}
	pos := start
	for pos < end && p.boxes < mp4MaxBoxes {
		boxType, dataStart, boxEnd, ok := p.readBoxHeader(pos, end)
		if !ok {
			break
		}
		p.boxes++
		if boxType == "stsd" {
			p.parseSTSD(dataStart, boxEnd, tr)
		}
		if boxEnd <= pos {
			break
		}
		pos = boxEnd
	}
}

func (p *mp4Parser) parseSTSD(start, end int64, tr *mp4Track) {
	buf := p.readSlice(start, end, 64*1024)
	if len(buf) < 16 {
		return
	}
	entryCount := binary.BigEndian.Uint32(buf[4:8])
	if entryCount == 0 {
		return
	}
	off := 8
	for i := uint32(0); i < entryCount && off+8 <= len(buf) && i < 16; i++ {
		eSize := int(binary.BigEndian.Uint32(buf[off : off+4]))
		fourCC := string(buf[off+4 : off+8])
		if eSize < 8 || off+eSize > len(buf) {
			// Clamp malformed entry size cleanly so we can still extract the codec FourCC.
			eSize = len(buf) - off
		}
		entryPayload := buf[off+8 : off+eSize]

		codec, hdr := mapMP4FourCC(fourCC)
		if tr.codec == "" && codec != "" {
			tr.codec = codec
		}
		if tr.hdr == "" && hdr != "" {
			tr.hdr = hdr
		}

		if tr.handler == "video" && len(entryPayload) >= 28 {
			if tr.width == 0 || tr.height == 0 {
				w := int(binary.BigEndian.Uint16(entryPayload[24:26]))
				h := int(binary.BigEndian.Uint16(entryPayload[26:28]))
				if w > 0 && h > 0 {
					tr.width = w
					tr.height = h
				}
			}
			// Scan optional VisualSampleEntry child boxes (offset 78+) for Dolby Vision / HDR colr.
			if len(entryPayload) > 78 {
				if extraHDR := scanMP4VideoSubBoxes(entryPayload[78:]); extraHDR != "" {
					if extraHDR == "DV" || tr.hdr == "" {
						tr.hdr = extraHDR
					}
				}
			}
		} else if tr.handler == "audio" && len(entryPayload) >= 18 {
			ch := int(binary.BigEndian.Uint16(entryPayload[16:18]))
			if ch > 0 && ch <= 16 && tr.channels == 0 {
				tr.channels = ch
			}
		}

		if eSize <= 0 {
			break
		}
		off += eSize
	}
}

func scanMP4VideoSubBoxes(sub []byte) string {
	var hdr string
	off := 0
	for off+8 <= len(sub) {
		sz := int(binary.BigEndian.Uint32(sub[off : off+4]))
		typ := string(sub[off+4 : off+8])
		if sz < 8 || off+sz > len(sub) {
			break
		}
		body := sub[off+8 : off+sz]
		switch typ {
		case "dvcC", "dvvC", "dvwC":
			return "DV"
		case "colr":
			// nclx: 4 bytes type + 2 primaries + 2 transfer + 2 matrix
			if len(body) >= 10 && string(body[0:4]) == "nclx" {
				transfer := binary.BigEndian.Uint16(body[6:8])
				switch transfer {
				case 16:
					if hdr == "" {
						hdr = "HDR10"
					}
				case 18:
					if hdr == "" {
						hdr = "HLG"
					}
				}
			}
		}
		off += sz
	}
	return hdr
}

func mapMP4FourCC(fourCC string) (codec, hdr string) {
	switch fourCC {
	case "avc1", "avc2", "avc3", "avc4":
		return "h264", ""
	case "hvc1", "hev1":
		return "hevc", ""
	case "dvh1", "dvhe":
		return "hevc", "DV"
	case "av01":
		return "av1", ""
	case "vp09", "vp9 ":
		return "vp9", ""
	case "vp08":
		return "vp8", ""
	case "mp4v":
		return "mpeg4", ""
	case "mp4a":
		return "aac", ""
	case "ac-3":
		return "ac3", ""
	case "ec-3":
		return "eac3", ""
	case "Opus", "opus":
		return "opus", ""
	case "fLaC", "flac":
		return "flac", ""
	case "alac":
		return "alac", ""
	case "dtsc", "dtse", "dtsh", "dtsl", "dtsx":
		return "dts", ""
	case "mlpa":
		return "truehd", ""
	case ".mp3", "mp3 ":
		return "mp3", ""
	case "tx3g", "wvtt":
		return "webvtt", ""
	default:
		trimmed := strings.ToLower(strings.TrimSpace(fourCC))
		return trimmed, ""
	}
}

// ---------- Pure-Go MKV / WebM (EBML) Parser ----------

const (
	ebmlIDHeader  uint32 = 0x1A45DFA3
	ebmlIDDocType uint32 = 0x4282

	mkvIDSegment  uint32 = 0x18538067
	mkvIDSeekHead uint32 = 0x114D9B74
	mkvIDSeek     uint32 = 0x4DBB
	mkvIDSeekID   uint32 = 0x53AB
	mkvIDSeekPos  uint32 = 0x53AC

	mkvIDInfo           uint32 = 0x1549A966
	mkvIDTimestampScale uint32 = 0x2AD7B1
	mkvIDDuration       uint32 = 0x4489

	mkvIDTracks        uint32 = 0x1654AE6B
	mkvIDTrackEntry    uint32 = 0xAE
	mkvIDTrackNumber   uint32 = 0xD7
	mkvIDTrackType     uint32 = 0x83
	mkvIDFlagDefault   uint32 = 0x88
	mkvIDFlagForced    uint32 = 0x55AA
	mkvIDCodecID       uint32 = 0x86
	mkvIDLanguage      uint32 = 0x22B59C
	mkvIDLanguageBCP47 uint32 = 0x22B59D
	mkvIDName          uint32 = 0x536E
	mkvIDVideo         uint32 = 0xE0
	mkvIDPixelWidth    uint32 = 0xB0
	mkvIDPixelHeight   uint32 = 0xBA
	mkvIDColour        uint32 = 0x55B0
	mkvIDTransferChar  uint32 = 0x55BA
	mkvIDAudio         uint32 = 0xE1
	mkvIDChannels      uint32 = 0x9F

	mkvIDChapters         uint32 = 0x1043A770
	mkvIDEditionEntry     uint32 = 0x45B9
	mkvIDChapterAtom      uint32 = 0xB6
	mkvIDChapterTimeStart uint32 = 0x91
	mkvIDChapterTimeEnd   uint32 = 0x92
	mkvIDChapterDisplay   uint32 = 0x80
	mkvIDChapString       uint32 = 0x85

	mkvIDCluster uint32 = 0x1F43B675
)

type mkvParser struct {
	rs           io.ReadSeeker
	fileSize     int64
	elements     int
	res          ProbeResult
	segmentStart int64
	segmentEnd   int64
	seenInfo     bool
	seenTracks   bool
	seenChapters bool
	seekTargets  map[uint32]int64
}

// ProbeMKV parses Matroska (MKV) and WebM (EBML) headers while skipping Cluster payloads
// immediately so multi-gigabyte files complete in milliseconds.
func ProbeMKV(rs io.ReadSeeker) (*ProbeResult, error) {
	if rs == nil {
		return nil, errors.New("nil reader")
	}
	fileSize, err := rs.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, fmt.Errorf("seek end: %w", err)
	}
	if fileSize < 8 {
		return nil, errors.New("file too small to be MKV/WebM")
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek start: %w", err)
	}

	p := &mkvParser{
		rs:       rs,
		fileSize: fileSize,
		res: ProbeResult{
			Container:   "mkv",
			ProbeSource: "mkv",
		},
		seekTargets: make(map[uint32]int64),
	}

	// Read EBML header element.
	id, dataStart, elemEnd, unknown, ok := p.readElementHeader(0, fileSize)
	if !ok || id != ebmlIDHeader || unknown {
		return nil, errors.New("missing EBML header")
	}
	p.parseEBMLHeader(dataStart, elemEnd)

	// Locate top-level Segment element.
	pos := elemEnd
	foundSegment := false
	for pos < fileSize && p.elements < mkvMaxElements {
		sid, sStart, sEnd, sUnknown, sOK := p.readElementHeader(pos, fileSize)
		if !sOK {
			break
		}
		p.elements++
		if sid == mkvIDSegment {
			foundSegment = true
			p.segmentStart = sStart
			if sUnknown || sEnd > fileSize {
				p.segmentEnd = fileSize
			} else {
				p.segmentEnd = sEnd
			}
			p.parseSegment()
			break
		}
		if sUnknown || sEnd <= pos {
			break
		}
		pos = sEnd
	}

	if !foundSegment {
		return nil, errors.New("missing Matroska Segment")
	}
	populateProbeSummary(&p.res, fileSize)
	return &p.res, nil
}

func (p *mkvParser) readElementHeader(offset, parentEnd int64) (id uint32, dataStart, elemEnd int64, unknownSize bool, ok bool) {
	if offset < 0 || offset >= parentEnd {
		return 0, 0, 0, false, false
	}
	if _, err := p.rs.Seek(offset, io.SeekStart); err != nil {
		return 0, 0, 0, false, false
	}
	// Maximum EBML header size: 4-byte ID + 8-byte size = 12 bytes.
	var buf [12]byte
	avail := parentEnd - offset
	if avail > 12 {
		avail = 12
	}
	n, err := io.ReadFull(p.rs, buf[:avail])
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return 0, 0, 0, false, false
	}
	if n < 2 {
		return 0, 0, 0, false, false
	}

	idVal, idLen, idOK := decodeEBMLID(buf[:n])
	if !idOK || idLen >= n {
		return 0, 0, 0, false, false
	}
	szVal, szLen, isUnknown, szOK := decodeEBMLSize(buf[idLen:n])
	if !szOK {
		return 0, 0, 0, false, false
	}
	dataStart = offset + int64(idLen+szLen)
	if dataStart > parentEnd {
		return 0, 0, 0, false, false
	}
	if isUnknown {
		return idVal, dataStart, parentEnd, true, true
	}
	if szVal > uint64(parentEnd-dataStart) {
		elemEnd = parentEnd
	} else {
		elemEnd = dataStart + int64(szVal)
	}
	if elemEnd < dataStart {
		return 0, 0, 0, false, false
	}
	return idVal, dataStart, elemEnd, false, true
}

func decodeEBMLID(b []byte) (uint32, int, bool) {
	if len(b) == 0 || b[0] == 0 {
		return 0, 0, false
	}
	first := b[0]
	var length int
	for mask := byte(0x80); mask != 0 && length < 4; mask >>= 1 {
		length++
		if first&mask != 0 {
			break
		}
	}
	if length == 0 || length > 4 || len(b) < length {
		return 0, 0, false
	}
	// Verify leading marker bit was actually found in top 4 bits.
	if first&(0x80>>(length-1)) == 0 {
		return 0, 0, false
	}
	var val uint32
	for i := 0; i < length; i++ {
		val = (val << 8) | uint32(b[i])
	}
	return val, length, true
}

func decodeEBMLSize(b []byte) (val uint64, length int, unknown bool, ok bool) {
	if len(b) == 0 || b[0] == 0 {
		return 0, 0, false, false
	}
	first := b[0]
	for mask := byte(0x80); mask != 0 && length < 8; mask >>= 1 {
		length++
		if first&mask != 0 {
			break
		}
	}
	if length == 0 || length > 8 || len(b) < length {
		return 0, 0, false, false
	}
	marker := byte(0x80 >> (length - 1))
	if first&marker == 0 {
		return 0, 0, false, false
	}
	val = uint64(first & (marker - 1))
	for i := 1; i < length; i++ {
		val = (val << 8) | uint64(b[i])
	}
	allOnes := (uint64(1) << (7 * uint(length))) - 1
	if val == allOnes {
		return 0, length, true, true
	}
	return val, length, false, true
}

func (p *mkvParser) readBytes(start, end int64) []byte {
	if start >= end || start < 0 {
		return nil
	}
	n := end - start
	if n > mkvMaxPayloadLen {
		return nil
	}
	if _, err := p.rs.Seek(start, io.SeekStart); err != nil {
		return nil
	}
	buf := make([]byte, n)
	readN, err := io.ReadFull(p.rs, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return buf[:readN]
}

func (p *mkvParser) parseEBMLHeader(start, end int64) {
	buf := p.readBytes(start, end)
	walkEBMLBytes(buf, 0, &p.elements, func(id uint32, body []byte) {
		if id == ebmlIDDocType {
			dt := strings.ToLower(strings.TrimRight(string(body), "\x00"))
			switch dt {
			case "webm":
				p.res.Container = "webm"
			case "matroska":
				p.res.Container = "mkv"
			}
		}
	})
}

func (p *mkvParser) parseSegment() {
	pos := p.segmentStart
	for pos < p.segmentEnd && p.elements < mkvMaxElements {
		id, dataStart, elemEnd, unknown, ok := p.readElementHeader(pos, p.segmentEnd)
		if !ok {
			break
		}
		p.elements++

		switch id {
		case mkvIDCluster:
			// Immediately stop scanning past media clusters; use SeekHead jumps below if needed.
			pos = p.segmentEnd
			continue
		case mkvIDSeekHead:
			if !unknown {
				p.parseSeekHead(p.readBytes(dataStart, elemEnd))
			}
		case mkvIDInfo:
			if !p.seenInfo && !unknown {
				p.parseInfo(p.readBytes(dataStart, elemEnd))
				p.seenInfo = true
			}
		case mkvIDTracks:
			if !p.seenTracks && !unknown {
				p.parseTracks(p.readBytes(dataStart, elemEnd))
				p.seenTracks = true
			}
		case mkvIDChapters:
			if !p.seenChapters && !unknown {
				p.parseChapters(p.readBytes(dataStart, elemEnd))
				p.seenChapters = true
			}
		}

		if p.seenInfo && p.seenTracks && p.seenChapters {
			return
		}
		if unknown || elemEnd <= pos {
			break
		}
		pos = elemEnd
	}

	// If any metadata block sits after Cluster and was indexed in SeekHead, jump directly to it.
	jumps := 0
	for _, targetID := range []uint32{mkvIDInfo, mkvIDTracks, mkvIDChapters} {
		if jumps >= mkvMaxSeekJumps {
			break
		}
		if (targetID == mkvIDInfo && p.seenInfo) ||
			(targetID == mkvIDTracks && p.seenTracks) ||
			(targetID == mkvIDChapters && p.seenChapters) {
			continue
		}
		relPos, ok := p.seekTargets[targetID]
		if !ok || relPos < 0 {
			continue
		}
		absPos := p.segmentStart + relPos
		if absPos < p.segmentStart || absPos >= p.segmentEnd {
			continue
		}
		jumps++
		id, dataStart, elemEnd, unknown, ok := p.readElementHeader(absPos, p.segmentEnd)
		if !ok || id != targetID || unknown {
			continue
		}
		switch targetID {
		case mkvIDInfo:
			p.parseInfo(p.readBytes(dataStart, elemEnd))
			p.seenInfo = true
		case mkvIDTracks:
			p.parseTracks(p.readBytes(dataStart, elemEnd))
			p.seenTracks = true
		case mkvIDChapters:
			p.parseChapters(p.readBytes(dataStart, elemEnd))
			p.seenChapters = true
		}
	}
}

func (p *mkvParser) parseSeekHead(buf []byte) {
	walkEBMLBytes(buf, 0, &p.elements, func(id uint32, body []byte) {
		if id != mkvIDSeek {
			return
		}
		var targetID uint32
		var targetPos int64 = -1
		walkEBMLBytes(body, 1, &p.elements, func(cid uint32, cbody []byte) {
			switch cid {
			case mkvIDSeekID:
				if len(cbody) >= 1 && len(cbody) <= 4 {
					var v uint32
					for _, b := range cbody {
						v = (v << 8) | uint32(b)
					}
					targetID = v
				}
			case mkvIDSeekPos:
				u := decodeEBMLUint(cbody)
				if u <= uint64(math.MaxInt64) {
					targetPos = int64(u)
				}
			}
		})
		if targetPos >= 0 && (targetID == mkvIDInfo || targetID == mkvIDTracks || targetID == mkvIDChapters) {
			if _, exists := p.seekTargets[targetID]; !exists {
				p.seekTargets[targetID] = targetPos
			}
		}
	})
}

func (p *mkvParser) parseInfo(buf []byte) {
	timestampScale := uint64(1_000_000) // default 1ms per tick
	var duration float64
	hasDuration := false

	walkEBMLBytes(buf, 0, &p.elements, func(id uint32, body []byte) {
		switch id {
		case mkvIDTimestampScale:
			if v := decodeEBMLUint(body); v > 0 {
				timestampScale = v
			}
		case mkvIDDuration:
			if d, ok := decodeEBMLFloat(body); ok && !math.IsNaN(d) && !math.IsInf(d, 0) && d > 0 {
				duration = d
				hasDuration = true
			}
		}
	})

	if hasDuration {
		ms := (duration * float64(timestampScale)) / 1e6
		if ms > 0 && ms < float64(math.MaxInt64) {
			p.res.DurationMS = int64(math.Round(ms))
		}
	}
}

func (p *mkvParser) parseTracks(buf []byte) {
	idx := 0
	walkEBMLBytes(buf, 0, &p.elements, func(id uint32, body []byte) {
		if id != mkvIDTrackEntry {
			return
		}
		var (
			trackNum  int
			hasNum    bool
			trackType uint64
			codecID   string
			lang      string
			langBCP47 string
			name      string
			isDefault bool
			isForced  bool
			width     int
			height    int
			channels  int
			hdr       string
		)
		walkEBMLBytes(body, 1, &p.elements, func(cid uint32, cbody []byte) {
			switch cid {
			case mkvIDTrackNumber:
				trackNum = int(decodeEBMLUint(cbody))
				hasNum = true
			case mkvIDTrackType:
				trackType = decodeEBMLUint(cbody)
			case mkvIDCodecID:
				codecID = strings.TrimRight(string(cbody), "\x00")
			case mkvIDLanguage:
				l := strings.TrimSpace(strings.TrimRight(string(cbody), "\x00"))
				if l != "" && !strings.EqualFold(l, "und") {
					lang = l
				}
			case mkvIDLanguageBCP47:
				l := strings.TrimSpace(strings.TrimRight(string(cbody), "\x00"))
				if l != "" && !strings.EqualFold(l, "und") {
					langBCP47 = l
				}
			case mkvIDName:
				name = strings.TrimSpace(strings.TrimRight(string(cbody), "\x00"))
			case mkvIDFlagDefault:
				isDefault = decodeEBMLUint(cbody) != 0
			case mkvIDFlagForced:
				isForced = decodeEBMLUint(cbody) != 0
			case mkvIDVideo:
				walkEBMLBytes(cbody, 2, &p.elements, func(vid uint32, vbody []byte) {
					switch vid {
					case mkvIDPixelWidth:
						width = int(decodeEBMLUint(vbody))
					case mkvIDPixelHeight:
						height = int(decodeEBMLUint(vbody))
					case mkvIDColour:
						walkEBMLBytes(vbody, 3, &p.elements, func(colID uint32, colBody []byte) {
							if colID == mkvIDTransferChar {
								switch decodeEBMLUint(colBody) {
								case 16:
									hdr = "HDR10"
								case 18:
									hdr = "HLG"
								}
							}
						})
					}
				})
			case mkvIDAudio:
				walkEBMLBytes(cbody, 2, &p.elements, func(aid uint32, abody []byte) {
					if aid == mkvIDChannels {
						channels = int(decodeEBMLUint(abody))
					}
				})
			}
		})

		var stype string
		switch trackType {
		case 1:
			stype = "video"
		case 2:
			stype = "audio"
		case 17:
			stype = "subtitle"
		default:
			return
		}
		if langBCP47 != "" {
			lang = langBCP47
		}
		streamIdx := idx
		if hasNum && trackNum > 0 {
			streamIdx = trackNum - 1
		}
		idx++
		p.res.Streams = append(p.res.Streams, model.MediaStreamInfo{
			Index:     streamIdx,
			Type:      stype,
			Codec:     mapMKVCodecID(codecID),
			Language:  lang,
			Title:     name,
			Channels:  channels,
			Width:     width,
			Height:    height,
			HDR:       hdr,
			IsDefault: isDefault,
			IsForced:  isForced,
		})
	})
}

func (p *mkvParser) parseChapters(buf []byte) {
	walkEBMLBytes(buf, 0, &p.elements, func(id uint32, body []byte) {
		if id != mkvIDEditionEntry {
			return
		}
		p.parseChapterAtoms(body, 1)
	})
}

func (p *mkvParser) parseChapterAtoms(buf []byte, depth int) {
	if depth > mkvMaxDepth {
		return
	}
	walkEBMLBytes(buf, depth, &p.elements, func(id uint32, body []byte) {
		if id != mkvIDChapterAtom {
			return
		}
		var startNS, endNS uint64
		var title string
		walkEBMLBytes(body, depth+1, &p.elements, func(cid uint32, cbody []byte) {
			switch cid {
			case mkvIDChapterTimeStart:
				startNS = decodeEBMLUint(cbody)
			case mkvIDChapterTimeEnd:
				endNS = decodeEBMLUint(cbody)
			case mkvIDChapterDisplay:
				walkEBMLBytes(cbody, depth+2, &p.elements, func(did uint32, dbody []byte) {
					if did == mkvIDChapString && title == "" {
						title = strings.TrimSpace(strings.TrimRight(string(dbody), "\x00"))
					}
				})
			case mkvIDChapterAtom:
				// Nested sub-chapters
				p.parseChapterAtoms(cbody, depth+2)
			}
		})
		p.res.Chapters = append(p.res.Chapters, model.MediaChapter{
			Title:   title,
			StartMS: int64(startNS / 1_000_000),
			EndMS:   int64(endNS / 1_000_000),
		})
	})
}

func walkEBMLBytes(buf []byte, depth int, budget *int, fn func(id uint32, body []byte)) {
	if depth > mkvMaxDepth {
		return
	}
	localCount := 0
	if budget == nil {
		budget = &localCount
	}
	off := 0
	for off < len(buf) && *budget < mkvMaxElements {
		id, idLen, idOK := decodeEBMLID(buf[off:])
		if !idOK || off+idLen >= len(buf) {
			break
		}
		sz, szLen, unknown, szOK := decodeEBMLSize(buf[off+idLen:])
		if !szOK {
			break
		}
		dataStart := off + idLen + szLen
		if dataStart > len(buf) {
			break
		}
		var dataEnd int
		if unknown || sz > uint64(len(buf)-dataStart) {
			dataEnd = len(buf)
		} else {
			dataEnd = dataStart + int(sz)
		}
		*budget++
		fn(id, buf[dataStart:dataEnd])
		if dataEnd <= off {
			break
		}
		off = dataEnd
	}
}

func decodeEBMLUint(b []byte) uint64 {
	if len(b) > 8 {
		b = b[:8]
	}
	var v uint64
	for _, x := range b {
		v = (v << 8) | uint64(x)
	}
	return v
}

func decodeEBMLFloat(b []byte) (float64, bool) {
	switch len(b) {
	case 4:
		return float64(math.Float32frombits(binary.BigEndian.Uint32(b))), true
	case 8:
		return math.Float64frombits(binary.BigEndian.Uint64(b)), true
	default:
		return 0, false
	}
}

func mapMKVCodecID(codecID string) string {
	u := strings.ToUpper(strings.TrimSpace(codecID))
	switch {
	case u == "V_MPEG4/ISO/AVC":
		return "h264"
	case u == "V_MPEGH/ISO/HEVC":
		return "hevc"
	case u == "V_AV1":
		return "av1"
	case u == "V_VP9":
		return "vp9"
	case u == "V_VP8":
		return "vp8"
	case u == "V_MPEG2":
		return "mpeg2"
	case strings.HasPrefix(u, "V_MPEG4/ISO/"):
		return "mpeg4"
	case u == "A_AAC" || strings.HasPrefix(u, "A_AAC/"):
		return "aac"
	case u == "A_AC3" || strings.HasPrefix(u, "A_AC3/"):
		return "ac3"
	case u == "A_EAC3":
		return "eac3"
	case u == "A_DTS" || strings.HasPrefix(u, "A_DTS/"):
		return "dts"
	case u == "A_TRUEHD":
		return "truehd"
	case u == "A_OPUS":
		return "opus"
	case u == "A_FLAC":
		return "flac"
	case u == "A_MPEG/L3":
		return "mp3"
	case u == "A_VORBIS":
		return "vorbis"
	case strings.HasPrefix(u, "A_PCM/"):
		return "pcm"
	case u == "S_TEXT/UTF8":
		return "srt"
	case u == "S_TEXT/ASS":
		return "ass"
	case u == "S_TEXT/SSA":
		return "ssa"
	case u == "S_TEXT/WEBVTT":
		return "webvtt"
	case u == "S_HDMV/PGS":
		return "pgs"
	case u == "S_VOBSUB":
		return "vobsub"
	default:
		return strings.ToLower(strings.TrimSpace(codecID))
	}
}

// ---------- Optional ffprobe Upgrade ----------

type ffprobeOutput struct {
	Format   ffprobeFormat    `json:"format"`
	Streams  []ffprobeStream  `json:"streams"`
	Chapters []ffprobeChapter `json:"chapters"`
}

type ffprobeFormat struct {
	FormatName string `json:"format_name"`
	Duration   string `json:"duration"`
	BitRate    string `json:"bit_rate"`
}

type ffprobeStream struct {
	Index          int                    `json:"index"`
	CodecType      string                 `json:"codec_type"`
	CodecName      string                 `json:"codec_name"`
	Width          int                    `json:"width"`
	Height         int                    `json:"height"`
	Channels       int                    `json:"channels"`
	ColorTransfer  string                 `json:"color_transfer"`
	ColorPrimaries string                 `json:"color_primaries"`
	Disposition    map[string]int         `json:"disposition"`
	Tags           map[string]string      `json:"tags"`
	SideDataList   []map[string]any       `json:"side_data_list"`
}

type ffprobeChapter struct {
	StartTime string            `json:"start_time"`
	EndTime   string            `json:"end_time"`
	Tags      map[string]string `json:"tags"`
}

func probeWithFFprobe(ctx context.Context, path, ffprobePath string) (*ProbeResult, error) {
	ffCtx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	cmd := exec.CommandContext(
		ffCtx,
		ffprobePath,
		"-v", "quiet",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		"-show_chapters",
		path,
	)
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return parseFFprobeJSON(out)
}

func parseFFprobeJSON(raw []byte) (*ProbeResult, error) {
	var ff ffprobeOutput
	if err := json.Unmarshal(raw, &ff); err != nil {
		return nil, err
	}
	res := &ProbeResult{
		ProbeSource: "ffprobe",
	}
	if ff.Format.FormatName != "" {
		res.Container = normalizeFFprobeContainer(ff.Format.FormatName)
	}
	if secs, err := strconv.ParseFloat(strings.TrimSpace(ff.Format.Duration), 64); err == nil && secs > 0 {
		res.DurationMS = int64(math.Round(secs * 1000))
	}
	if br, err := strconv.ParseInt(strings.TrimSpace(ff.Format.BitRate), 10, 64); err == nil && br > 0 {
		res.Bitrate = br
	}

	for _, s := range ff.Streams {
		if s.CodecType != "video" && s.CodecType != "audio" && s.CodecType != "subtitle" {
			continue
		}
		if s.Disposition["attached_pic"] == 1 {
			continue
		}
		lang := getTagCI(s.Tags, "language")
		if strings.EqualFold(lang, "und") {
			lang = ""
		}
		title := getTagCI(s.Tags, "title")
		codec := normalizeFFprobeCodec(s.CodecName)
		hdr := ""
		if s.CodecType == "video" {
			hdr = detectFFprobeHDR(s)
		}
		res.Streams = append(res.Streams, model.MediaStreamInfo{
			Index:     s.Index,
			Type:      s.CodecType,
			Codec:     codec,
			Language:  lang,
			Title:     title,
			Channels:  s.Channels,
			Width:     s.Width,
			Height:    s.Height,
			HDR:       hdr,
			IsDefault: s.Disposition["default"] == 1,
			IsForced:  s.Disposition["forced"] == 1,
		})
	}

	for _, ch := range ff.Chapters {
		startSec, err1 := strconv.ParseFloat(strings.TrimSpace(ch.StartTime), 64)
		endSec, err2 := strconv.ParseFloat(strings.TrimSpace(ch.EndTime), 64)
		if err1 != nil {
			continue
		}
		var endMS int64
		if err2 == nil && endSec > 0 {
			endMS = int64(math.Round(endSec * 1000))
		}
		res.Chapters = append(res.Chapters, model.MediaChapter{
			Title:   getTagCI(ch.Tags, "title"),
			StartMS: int64(math.Round(startSec * 1000)),
			EndMS:   endMS,
		})
	}
	return res, nil
}

func getTagCI(tags map[string]string, key string) string {
	for k, v := range tags {
		if strings.EqualFold(k, key) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func normalizeFFprobeContainer(name string) string {
	low := strings.ToLower(name)
	switch {
	case strings.Contains(low, "matroska"):
		return "mkv"
	case strings.Contains(low, "webm"):
		return "webm"
	case strings.Contains(low, "mp4") || strings.Contains(low, "m4a"):
		return "mp4"
	case strings.Contains(low, "mov"):
		return "mov"
	case strings.Contains(low, "mpegts"):
		return "ts"
	case strings.Contains(low, "avi"):
		return "avi"
	default:
		if idx := strings.IndexByte(low, ','); idx > 0 {
			return low[:idx]
		}
		return low
	}
}

func normalizeFFprobeCodec(codec string) string {
	switch strings.ToLower(strings.TrimSpace(codec)) {
	case "h264", "avc", "avc1":
		return "h264"
	case "hevc", "h265":
		return "hevc"
	case "subrip":
		return "srt"
	case "hdmv_pgs_subtitle":
		return "pgs"
	case "dvd_subtitle":
		return "vobsub"
	case "mov_text":
		return "webvtt"
	default:
		return strings.ToLower(strings.TrimSpace(codec))
	}
}

func detectFFprobeHDR(s ffprobeStream) string {
	hasHDR10Plus := false
	for _, sd := range s.SideDataList {
		sdType, _ := sd["side_data_type"].(string)
		low := strings.ToLower(sdType)
		if strings.Contains(low, "dovi") || strings.Contains(low, "dolby vision") {
			return "DV"
		}
		if strings.Contains(low, "hdr10+") || strings.Contains(low, "hdr dynamic metadata smpte2094") {
			hasHDR10Plus = true
		}
	}
	if hasHDR10Plus {
		return "HDR10+"
	}
	switch strings.ToLower(strings.TrimSpace(s.ColorTransfer)) {
	case "smpte2084":
		return "HDR10"
	case "arib-std-b67":
		return "HLG"
	}
	return ""
}

// ---------- Version Label / Edition Extraction ----------

var (
	reRes4K    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(2160p|4k|uhd)(?:$|[\s._\-\]\)])`)
	reRes1440  = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(1440p|2k)(?:$|[\s._\-\]\)])`)
	reRes1080  = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(1080[pi])(?:$|[\s._\-\]\)])`)
	reRes720   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(720p)(?:$|[\s._\-\]\)])`)
	reRes480   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(480p|576p)(?:$|[\s._\-\]\)])`)

	reHDRDV    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(dovi|dv|dolby[\s._-]?vision)(?:$|[\s._\-\]\)])`)
	reHDR10P   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(hdr10\+|hdr10plus)(?:$|[\s._\-\]\)])`)
	reHDR10    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(hdr10|hdr)(?:$|[\s._\-\]\)])`)
	reHDRHLG   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(hlg)(?:$|[\s._\-\]\)])`)

	reSrcRemux  = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(remux)(?:$|[\s._\-\]\)])`)
	reSrcBluRay = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(blu-?ray|bdrip|bdremux|bdmv)(?:$|[\s._\-\]\)])`)
	reSrcWebDL  = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(web-?dl)(?:$|[\s._\-\]\)])`)
	reSrcWebRip = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(webrip)(?:$|[\s._\-\]\)])`)
	reSrcHDTV   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(hdtv)(?:$|[\s._\-\]\)])`)

	editionPatterns = []struct {
		re    *regexp.Regexp
		label string
	}{
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])director'?s[\s._-]*cut(?:$|[\s._\-\]\)])|导演剪辑版`), "Director's Cut"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])extended(?:[\s._-]*(?:cut|edition))?(?:$|[\s._\-\]\)])|加长版`), "Extended"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])final[\s._-]*cut(?:$|[\s._\-\]\)])|终极剪辑版`), "Final Cut"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])theatrical(?:[\s._-]*(?:cut|edition))?(?:$|[\s._\-\]\)])|剧场版`), "Theatrical"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])unrated(?:$|[\s._\-\]\)])|未分级版`), "Unrated"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])uncut(?:$|[\s._\-\]\)])|未删减版`), "Uncut"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])imax(?:[\s._-]*enhanced)?(?:$|[\s._\-\]\)])`), "IMAX"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])remastered(?:$|[\s._\-\]\)])|修复版|重制版`), "Remastered"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])criterion(?:$|[\s._\-\]\)])`), "Criterion"},
		{regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])special[\s._-]*edition(?:$|[\s._\-\]\)])|特别版`), "Special Edition"},
		{regexp.MustCompile(`国粤双语|国粤`), "国粤双语"},
		{regexp.MustCompile(`国语配音|国配|公映国配`), "国语配音"},
		{regexp.MustCompile(`台配|台语配音`), "台配"},
		{regexp.MustCompile(`粤语配音|粤配`), "粤语配音"},
	}
)

// ExtractVersionInfo builds an Emby-style version label (e.g. "4K DV REMUX"),
// detects edition tags, and normalizes or infers HDR format from filename + probed metadata.
func ExtractVersionInfo(filePath string, width, height int, hdr string) (versionLabel, edition, inferredHDR string) {
	base := filepath.Base(filePath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))

	// 1. Resolution (probed dimensions take priority over filename).
	var res string
	switch {
	case width >= 3800 || height >= 2000:
		res = "4K"
	case width >= 2500 || height >= 1400:
		res = "1440p"
	case width >= 1800 || height >= 1000:
		res = "1080p"
	case width >= 1200 || height >= 680:
		res = "720p"
	case height >= 480:
		res = "480p"
	default:
		switch {
		case reRes4K.MatchString(stem):
			res = "4K"
		case reRes1440.MatchString(stem):
			res = "1440p"
		case reRes1080.MatchString(stem):
			res = "1080p"
		case reRes720.MatchString(stem):
			res = "720p"
		case reRes480.MatchString(stem):
			res = "480p"
		}
	}

	// 2. HDR normalization + filename inference.
	normHDR := normalizeHDRString(hdr)
	fileHDR := ""
	switch {
	case reHDRDV.MatchString(stem):
		fileHDR = "DV"
	case reHDR10P.MatchString(stem):
		fileHDR = "HDR10+"
	case reHDR10.MatchString(stem):
		fileHDR = "HDR10"
	case reHDRHLG.MatchString(stem):
		fileHDR = "HLG"
	}
	switch {
	case normHDR == "DV" || fileHDR == "DV":
		inferredHDR = "DV"
	case normHDR != "":
		inferredHDR = normHDR
	default:
		inferredHDR = fileHDR
	}

	// 3. Source.
	var source string
	switch {
	case reSrcRemux.MatchString(stem):
		source = "REMUX"
	case reSrcBluRay.MatchString(stem):
		source = "BluRay"
	case reSrcWebDL.MatchString(stem):
		source = "WEB-DL"
	case reSrcWebRip.MatchString(stem):
		source = "WEBRip"
	case reSrcHDTV.MatchString(stem):
		source = "HDTV"
	}

	// 4. Edition.
	var editions []string
	seenEd := make(map[string]bool)
	for _, ep := range editionPatterns {
		if ep.re.MatchString(stem) && !seenEd[ep.label] {
			seenEd[ep.label] = true
			editions = append(editions, ep.label)
			if len(editions) >= 2 {
				break
			}
		}
	}
	edition = strings.Join(editions, " · ")

	// 5. Assemble crisp version label.
	var parts []string
	if res != "" {
		parts = append(parts, res)
	}
	if inferredHDR != "" {
		parts = append(parts, inferredHDR)
	}
	if source != "" {
		parts = append(parts, source)
	}
	if edition != "" {
		parts = append(parts, edition)
	}
	if len(parts) == 0 {
		ext := strings.ToUpper(strings.TrimPrefix(filepath.Ext(base), "."))
		if ext != "" {
			return ext, edition, inferredHDR
		}
		return "Standard", edition, inferredHDR
	}
	return strings.Join(parts, " "), edition, inferredHDR
}

func normalizeHDRString(hdr string) string {
	u := strings.ToUpper(strings.TrimSpace(hdr))
	switch {
	case u == "":
		return ""
	case u == "DV" || u == "DOVI" || strings.Contains(u, "DOLBY"):
		return "DV"
	case strings.Contains(u, "HDR10+") || strings.Contains(u, "HDR10PLUS"):
		return "HDR10+"
	case strings.Contains(u, "HDR"):
		return "HDR10"
	case strings.Contains(u, "HLG"):
		return "HLG"
	default:
		return u
	}
}

// ---------- Chapter-based Intro / Credits Marker Detection ----------

var (
	reIntroChapter   = regexp.MustCompile(`(?i)^(?:intro(?:duction)?|opening(?:\s+(?:credits|theme|sequence))?|op(?:\s*\d+)?|main\s+titles?|title\s+sequence|片头曲?|主题曲|开场)$`)
	reCreditsChapter = regexp.MustCompile(`(?i)^(?:(?:end\s+|closing\s+)?credits|closing(?:\s+theme)?|ending(?:\s+(?:credits|theme))?|ed(?:\s*\d+)?|outro|片尾曲?|演职员表|谢幕)$`)
)

// DetectMarkersFromChapters scans media chapters and returns automatically
// identified intro and credits skip markers.
func DetectMarkersFromChapters(chapters []model.MediaChapter, durationMS int64) []model.MediaMarker {
	if len(chapters) == 0 {
		return nil
	}
	ordered := make([]model.MediaChapter, len(chapters))
	copy(ordered, chapters)
	finalizeChapterEndTimes(ordered, durationMS)

	var introMarker *model.MediaMarker
	var creditsMarker *model.MediaMarker

	for _, ch := range ordered {
		title := strings.TrimSpace(ch.Title)
		if title == "" {
			continue
		}
		endMS := ch.EndMS
		if endMS <= ch.StartMS {
			continue
		}
		segLen := endMS - ch.StartMS

		if introMarker == nil && reIntroChapter.MatchString(title) {
			// Intro must sit in the first half (when duration is known) and be <= 6 minutes.
			if (durationMS <= 0 || ch.StartMS < durationMS/2) && segLen <= 6*60*1000 {
				introMarker = &model.MediaMarker{
					Kind:    "intro",
					StartMS: ch.StartMS,
					EndMS:   endMS,
					Source:  "chapter",
				}
			}
			continue
		}

		if creditsMarker == nil && reCreditsChapter.MatchString(title) {
			// Credits must sit in the second half (when duration is known).
			if durationMS <= 0 || ch.StartMS >= durationMS/2 {
				creditsMarker = &model.MediaMarker{
					Kind:    "credits",
					StartMS: ch.StartMS,
					EndMS:   endMS,
					Source:  "chapter",
				}
			}
		}
	}

	var markers []model.MediaMarker
	if introMarker != nil {
		markers = append(markers, *introMarker)
	}
	if creditsMarker != nil {
		markers = append(markers, *creditsMarker)
	}
	return markers
}

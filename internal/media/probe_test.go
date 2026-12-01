package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"velabox/internal/model"
)

// ---------- Synthetic MP4 Builders ----------

func makeMP4Box(boxType string, payload []byte) []byte {
	size := uint32(8 + len(payload))
	buf := make([]byte, size)
	binary.BigEndian.PutUint32(buf[0:4], size)
	copy(buf[4:8], boxType)
	copy(buf[8:], payload)
	return buf
}

func makeMP4Box64(boxType string, payload []byte) []byte {
	size := uint64(16 + len(payload))
	buf := make([]byte, size)
	binary.BigEndian.PutUint32(buf[0:4], 1)
	copy(buf[4:8], boxType)
	binary.BigEndian.PutUint64(buf[8:16], size)
	copy(buf[16:], payload)
	return buf
}

func makeMP4MVHDv0(timescale, duration uint32) []byte {
	p := make([]byte, 100)
	p[0] = 0 // version 0
	binary.BigEndian.PutUint32(p[12:16], timescale)
	binary.BigEndian.PutUint32(p[16:20], duration)
	return makeMP4Box("mvhd", p)
}

func makeMP4MVHDv1(timescale uint32, duration uint64) []byte {
	p := make([]byte, 112)
	p[0] = 1 // version 1
	binary.BigEndian.PutUint32(p[20:24], timescale)
	binary.BigEndian.PutUint64(p[24:32], duration)
	return makeMP4Box("mvhd", p)
}

func makeMP4TKHDv0(width, height int) []byte {
	p := make([]byte, 84)
	p[0] = 0
	p[3] = 3 // flags
	binary.BigEndian.PutUint32(p[76:80], uint32(width)<<16)
	binary.BigEndian.PutUint32(p[80:84], uint32(height)<<16)
	return makeMP4Box("tkhd", p)
}

func encodeMP4Lang(lang string) uint16 {
	if len(lang) != 3 {
		return 0
	}
	c1 := uint16(lang[0]-0x60) & 0x1F
	c2 := uint16(lang[1]-0x60) & 0x1F
	c3 := uint16(lang[2]-0x60) & 0x1F
	return (c1 << 10) | (c2 << 5) | c3
}

func makeMP4MDHDv0(timescale, duration uint32, lang string) []byte {
	p := make([]byte, 24)
	p[0] = 0
	binary.BigEndian.PutUint32(p[12:16], timescale)
	binary.BigEndian.PutUint32(p[16:20], duration)
	binary.BigEndian.PutUint16(p[20:22], encodeMP4Lang(lang))
	return makeMP4Box("mdhd", p)
}

func makeMP4HDLR(handlerType, name string) []byte {
	p := make([]byte, 24+len(name)+1)
	copy(p[8:12], handlerType)
	copy(p[24:], name)
	return makeMP4Box("hdlr", p)
}

func makeMP4STSDVideo(fourCC string, width, height int, extraSubBox []byte) []byte {
	entryBody := make([]byte, 78+len(extraSubBox))
	binary.BigEndian.PutUint16(entryBody[24:26], uint16(width))
	binary.BigEndian.PutUint16(entryBody[26:28], uint16(height))
	copy(entryBody[78:], extraSubBox)
	sampleEntry := makeMP4Box(fourCC, entryBody)

	stsdPayload := make([]byte, 8+len(sampleEntry))
	binary.BigEndian.PutUint32(stsdPayload[4:8], 1)
	copy(stsdPayload[8:], sampleEntry)
	return makeMP4Box("stsd", stsdPayload)
}

func makeMP4STSDAudio(fourCC string, channels int) []byte {
	entryBody := make([]byte, 28)
	binary.BigEndian.PutUint16(entryBody[16:18], uint16(channels))
	sampleEntry := makeMP4Box(fourCC, entryBody)

	stsdPayload := make([]byte, 8+len(sampleEntry))
	binary.BigEndian.PutUint32(stsdPayload[4:8], 1)
	copy(stsdPayload[8:], sampleEntry)
	return makeMP4Box("stsd", stsdPayload)
}

func makeMP4STSDSubtitle(fourCC string) []byte {
	sampleEntry := makeMP4Box(fourCC, make([]byte, 16))
	stsdPayload := make([]byte, 8+len(sampleEntry))
	binary.BigEndian.PutUint32(stsdPayload[4:8], 1)
	copy(stsdPayload[8:], sampleEntry)
	return makeMP4Box("stsd", stsdPayload)
}

func concatBytes(slices ...[]byte) []byte {
	var out bytes.Buffer
	for _, s := range slices {
		out.Write(s)
	}
	return out.Bytes()
}

func TestProbeMP4_ValidWith64BitMdatAndTracks(t *testing.T) {
	// Build ftyp + 64-bit largesize mdat + moov (v1 mvhd + video HEVC DV + audio AAC + sub tx3g).
	ftyp := makeMP4Box("ftyp", []byte("isom\x00\x00\x02\x00isommp41"))
	mdat := makeMP4Box64("mdat", make([]byte, 2048))

	dvcC := makeMP4Box("dvcC", make([]byte, 24))
	videoTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(3840, 2160),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(24000, 24000*7200, "eng"),
			makeMP4HDLR("vide", "Main 4K Video"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDVideo("hvc1", 3840, 2160, dvcC))),
		)),
	))

	audioTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(0, 0),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(48000, 48000*7200, "zho"),
			makeMP4HDLR("soun", "Mandarin Surround"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDAudio("mp4a", 6))),
		)),
	))

	subTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(0, 0),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(1000, 7200*1000, "chi"),
			makeMP4HDLR("sbtl", "Simplified Chinese"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDSubtitle("tx3g"))),
		)),
	))

	moov := makeMP4Box("moov", concatBytes(
		makeMP4MVHDv1(1000, 7200*1000+500), // 2h 0m 0.5s
		videoTrack,
		audioTrack,
		subTrack,
	))

	raw := concatBytes(ftyp, mdat, moov)
	res, err := ProbeMP4(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ProbeMP4 failed: %v", err)
	}
	if res.Container != "mp4" {
		t.Errorf("Container = %q, want mp4", res.Container)
	}
	if res.DurationMS != 7200500 {
		t.Errorf("DurationMS = %d, want 7200500", res.DurationMS)
	}
	if res.VideoCodec != "hevc" || res.Width != 3840 || res.Height != 2160 || res.HDRType != "DV" {
		t.Errorf("Video summary = codec=%q %dx%d hdr=%q, want hevc 3840x2160 DV", res.VideoCodec, res.Width, res.Height, res.HDRType)
	}
	if res.AudioCodec != "aac" || res.AudioChannels != 6 {
		t.Errorf("Audio summary = codec=%q ch=%d, want aac 6", res.AudioCodec, res.AudioChannels)
	}
	if len(res.Streams) != 3 {
		t.Fatalf("len(Streams) = %d, want 3", len(res.Streams))
	}
	if res.Streams[0].Language != "eng" || res.Streams[1].Language != "zho" || res.Streams[2].Language != "chi" {
		t.Errorf("Languages = [%q, %q, %q], want [eng, zho, chi]", res.Streams[0].Language, res.Streams[1].Language, res.Streams[2].Language)
	}
	if res.Streams[2].Type != "subtitle" || res.Streams[2].Codec != "webvtt" {
		t.Errorf("Subtitle stream = %+v, want subtitle/webvtt", res.Streams[2])
	}
}

func TestProbeMP4_Version0MVHDAndMOVBrand(t *testing.T) {
	ftyp := makeMP4Box("ftyp", []byte("qt  \x00\x00\x00\x00qt  "))
	videoTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(1920, 1080),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(1000, 90000, "jpn"),
			makeMP4HDLR("vide", "VideoHandler"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDVideo("avc1", 1920, 1080, nil))),
		)),
	))
	audioTrack := makeMP4Box("trak", concatBytes(
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(48000, 48000*90, "jpn"),
			makeMP4HDLR("soun", ""),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDAudio("ec-3", 6))),
		)),
	))
	moov := makeMP4Box("moov", concatBytes(makeMP4MVHDv0(1000, 90500), videoTrack, audioTrack))
	raw := concatBytes(ftyp, moov)

	res, err := ProbeMP4(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ProbeMP4 failed: %v", err)
	}
	if res.Container != "mov" {
		t.Errorf("Container = %q, want mov", res.Container)
	}
	if res.DurationMS != 90500 {
		t.Errorf("DurationMS = %d, want 90500", res.DurationMS)
	}
	if res.VideoCodec != "h264" || res.AudioCodec != "eac3" {
		t.Errorf("Codecs = %q/%q, want h264/eac3", res.VideoCodec, res.AudioCodec)
	}
}

func TestProbeMP4_MalformedAndCorruptInputs(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"too_short", []byte{0, 0, 0, 4}},
		{"zero_size_loop_in_moov", concatBytes(
			makeMP4Box("ftyp", []byte("isom\x00\x00\x00\x00")),
			makeMP4Box("moov", []byte{0, 0, 0, 0, 't', 'r', 'a', 'k', 0, 0, 0, 1, 'm', 'v', 'h', 'd', 0, 0, 0, 0, 0, 0, 0, 5}),
		)},
		{"tiny_box_size_3", []byte{0, 0, 0, 3, 'f', 't', 'y', 'p', 0, 0, 0, 3, 'm', 'o', 'o', 'v'}},
		{"huge_64bit_size", []byte{0, 0, 0, 1, 'f', 't', 'y', 'p', 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}},
		{"truncated_moov", []byte{0, 0, 0, 200, 'm', 'o', 'o', 'v', 0, 0, 0, 50, 'm', 'v', 'h', 'd', 0, 0, 0, 0}},
		{"random_garbage", []byte("not a valid mp4 file at all 1234567890")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Must never panic or hang.
			_, _ = ProbeMP4(bytes.NewReader(tc.data))
		})
	}
}

// ---------- Synthetic MKV / WebM (EBML) Builders ----------

func encodeEBMLID(id uint32) []byte {
	switch {
	case id <= 0xFF:
		return []byte{byte(id)}
	case id <= 0xFFFF:
		return []byte{byte(id >> 8), byte(id)}
	case id <= 0xFFFFFF:
		return []byte{byte(id >> 16), byte(id >> 8), byte(id)}
	default:
		return []byte{byte(id >> 24), byte(id >> 16), byte(id >> 8), byte(id)}
	}
}

func encodeEBMLSize(n uint64) []byte {
	switch {
	case n < (1<<7)-1:
		return []byte{byte(0x80 | n)}
	case n < (1<<14)-1:
		return []byte{byte(0x40 | (n >> 8)), byte(n)}
	case n < (1<<21)-1:
		return []byte{byte(0x20 | (n >> 16)), byte(n >> 8), byte(n)}
	default:
		return []byte{byte(0x10 | (n >> 24)), byte(n >> 16), byte(n >> 8), byte(n)}
	}
}

func makeEBMLElem(id uint32, body []byte) []byte {
	return concatBytes(encodeEBMLID(id), encodeEBMLSize(uint64(len(body))), body)
}

func makeEBMLUint(id uint32, val uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], val)
	i := 0
	for i < 7 && buf[i] == 0 {
		i++
	}
	return makeEBMLElem(id, buf[i:])
}

func makeEBMLFloat64(id uint32, val float64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], math.Float64bits(val))
	return makeEBMLElem(id, buf[:])
}

func makeEBMLFloat32(id uint32, val float32) []byte {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], math.Float32bits(val))
	return makeEBMLElem(id, buf[:])
}

func makeEBMLString(id uint32, s string) []byte {
	return makeEBMLElem(id, []byte(s))
}

func TestProbeMKV_FullMetadataTracksChaptersAndClusterSkip(t *testing.T) {
	ebmlHdr := makeEBMLElem(ebmlIDHeader, makeEBMLString(ebmlIDDocType, "matroska"))

	info := makeEBMLElem(mkvIDInfo, concatBytes(
		makeEBMLUint(mkvIDTimestampScale, 1_000_000),
		makeEBMLFloat64(mkvIDDuration, 1440000.0), // 24 minutes
	))

	videoTrack := makeEBMLElem(mkvIDTrackEntry, concatBytes(
		makeEBMLUint(mkvIDTrackNumber, 1),
		makeEBMLUint(mkvIDTrackType, 1),
		makeEBMLString(mkvIDCodecID, "V_MPEGH/ISO/HEVC"),
		makeEBMLString(mkvIDLanguage, "jpn"),
		makeEBMLString(mkvIDName, "4K HDR10 Main"),
		makeEBMLUint(mkvIDFlagDefault, 1),
		makeEBMLElem(mkvIDVideo, concatBytes(
			makeEBMLUint(mkvIDPixelWidth, 3840),
			makeEBMLUint(mkvIDPixelHeight, 2160),
			makeEBMLElem(mkvIDColour, makeEBMLUint(mkvIDTransferChar, 16)),
		)),
	))

	audioTrack := makeEBMLElem(mkvIDTrackEntry, concatBytes(
		makeEBMLUint(mkvIDTrackNumber, 2),
		makeEBMLUint(mkvIDTrackType, 2),
		makeEBMLString(mkvIDCodecID, "A_TRUEHD"),
		makeEBMLString(mkvIDLanguage, "jpn"),
		makeEBMLString(mkvIDName, "TrueHD 7.1 Atmos"),
		makeEBMLUint(mkvIDFlagDefault, 1),
		makeEBMLElem(mkvIDAudio, makeEBMLUint(mkvIDChannels, 8)),
	))

	subTrack := makeEBMLElem(mkvIDTrackEntry, concatBytes(
		makeEBMLUint(mkvIDTrackNumber, 3),
		makeEBMLUint(mkvIDTrackType, 17),
		makeEBMLString(mkvIDCodecID, "S_TEXT/ASS"),
		makeEBMLString(mkvIDLanguageBCP47, "zh-Hans"),
		makeEBMLString(mkvIDName, "简体中文"),
		makeEBMLUint(mkvIDFlagForced, 1),
	))

	tracks := makeEBMLElem(mkvIDTracks, concatBytes(videoTrack, audioTrack, subTrack))

	chapters := makeEBMLElem(mkvIDChapters, makeEBMLElem(mkvIDEditionEntry, concatBytes(
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 0),
			makeEBMLUint(mkvIDChapterTimeEnd, 90_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "OP")),
		)),
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 90_000_000_000),
			makeEBMLUint(mkvIDChapterTimeEnd, 1350_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "Main Episode")),
		)),
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 1350_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "片尾")),
		)),
	)))

	// Put a large Cluster BEFORE Chapters and wire SeekHead to prove O(1) seek jump!
	cluster := makeEBMLElem(mkvIDCluster, make([]byte, 32*1024))

	// Calculate Chapters relative offset inside Segment after a fixed-size SeekHead.
	// Build a preliminary SeekHead to measure its exact length.
	makeSeekHead := func(chaptersOffset uint64) []byte {
		seekEntry := makeEBMLElem(mkvIDSeek, concatBytes(
			makeEBMLElem(mkvIDSeekID, encodeEBMLID(mkvIDChapters)),
			makeEBMLUint(mkvIDSeekPos, chaptersOffset),
		))
		return makeEBMLElem(mkvIDSeekHead, seekEntry)
	}
	shPlaceholder := makeSeekHead(0x10000) // 3-byte uint offset
	chaptersOffset := uint64(len(shPlaceholder) + len(info) + len(tracks) + len(cluster))
	seekHead := makeSeekHead(chaptersOffset)
	// Adjust if SeekHead byte length differed from placeholder.
	if len(seekHead) != len(shPlaceholder) {
		chaptersOffset = uint64(len(seekHead) + len(info) + len(tracks) + len(cluster))
		seekHead = makeSeekHead(chaptersOffset)
	}

	// Segment with unknown size (0x01FFFFFFFFFFFFFF) like real-world MKV muxers.
	segHeader := concatBytes(encodeEBMLID(mkvIDSegment), []byte{0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
	raw := concatBytes(ebmlHdr, segHeader, seekHead, info, tracks, cluster, chapters)

	res, err := ProbeMKV(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ProbeMKV failed: %v", err)
	}
	if res.Container != "mkv" {
		t.Errorf("Container = %q, want mkv", res.Container)
	}
	if res.DurationMS != 1440000 {
		t.Errorf("DurationMS = %d, want 1440000", res.DurationMS)
	}
	if res.VideoCodec != "hevc" || res.Width != 3840 || res.Height != 2160 || res.HDRType != "HDR10" {
		t.Errorf("Video = codec=%q %dx%d hdr=%q, want hevc 3840x2160 HDR10", res.VideoCodec, res.Width, res.Height, res.HDRType)
	}
	if res.AudioCodec != "truehd" || res.AudioChannels != 8 {
		t.Errorf("Audio = codec=%q ch=%d, want truehd 8", res.AudioCodec, res.AudioChannels)
	}
	if len(res.Streams) != 3 {
		t.Fatalf("len(Streams) = %d, want 3", len(res.Streams))
	}
	sub := res.Streams[2]
	if sub.Type != "subtitle" || sub.Codec != "ass" || sub.Language != "zh-Hans" || !sub.IsForced {
		t.Errorf("Subtitle stream = %+v", sub)
	}
	if len(res.Chapters) != 3 {
		t.Fatalf("len(Chapters) = %d, want 3", len(res.Chapters))
	}
	if res.Chapters[0].Title != "OP" || res.Chapters[0].StartMS != 0 || res.Chapters[0].EndMS != 90000 {
		t.Errorf("Chapter 0 = %+v", res.Chapters[0])
	}
	if res.Chapters[2].Title != "片尾" || res.Chapters[2].StartMS != 1350000 || res.Chapters[2].EndMS != 1440000 {
		t.Errorf("Chapter 2 = %+v, want EndMS inferred as 1440000", res.Chapters[2])
	}
}

func TestProbeMKV_WebMAndFloat32Duration(t *testing.T) {
	ebmlHdr := makeEBMLElem(ebmlIDHeader, makeEBMLString(ebmlIDDocType, "webm"))
	info := makeEBMLElem(mkvIDInfo, concatBytes(
		makeEBMLUint(mkvIDTimestampScale, 1_000_000),
		makeEBMLFloat32(mkvIDDuration, 60500.0),
	))
	tracks := makeEBMLElem(mkvIDTracks, concatBytes(
		makeEBMLElem(mkvIDTrackEntry, concatBytes(
			makeEBMLUint(mkvIDTrackNumber, 1),
			makeEBMLUint(mkvIDTrackType, 1),
			makeEBMLString(mkvIDCodecID, "V_VP9"),
			makeEBMLElem(mkvIDVideo, concatBytes(
				makeEBMLUint(mkvIDPixelWidth, 1920),
				makeEBMLUint(mkvIDPixelHeight, 1080),
			)),
		)),
		makeEBMLElem(mkvIDTrackEntry, concatBytes(
			makeEBMLUint(mkvIDTrackNumber, 2),
			makeEBMLUint(mkvIDTrackType, 2),
			makeEBMLString(mkvIDCodecID, "A_OPUS"),
			makeEBMLElem(mkvIDAudio, makeEBMLUint(mkvIDChannels, 2)),
		)),
	))
	seg := makeEBMLElem(mkvIDSegment, concatBytes(info, tracks))
	raw := concatBytes(ebmlHdr, seg)

	res, err := ProbeMKV(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ProbeMKV WebM failed: %v", err)
	}
	if res.Container != "webm" || res.VideoCodec != "vp9" || res.AudioCodec != "opus" || res.DurationMS != 60500 {
		t.Errorf("Unexpected WebM result: %+v", res)
	}
}

func TestProbeMKV_CorruptInputs(t *testing.T) {
	cases := [][]byte{
		nil,
		{0x1A, 0x45, 0xDF, 0xA3},
		{0x1A, 0x45, 0xDF, 0xA3, 0x00, 0x00, 0x00, 0x00},
		{0x1A, 0x45, 0xDF, 0xA3, 0x81, 0x00, 0x18, 0x53, 0x80, 0x67, 0x80},
		{0x1A, 0x45, 0xDF, 0xA3, 0x81, 0x00, 0x18, 0x53, 0x80, 0x67, 0xFF, 0x00, 0x00},
		[]byte("not ebml at all"),
	}
	for _, raw := range cases {
		_, _ = ProbeMKV(bytes.NewReader(raw))
	}
}

func TestProbeFile_FallbackAndFFprobeUpgrade(t *testing.T) {
	dir := t.TempDir()
	mp4Path := filepath.Join(dir, "sample.mp4")

	ftyp := makeMP4Box("ftyp", []byte("isom\x00\x00\x00\x00"))
	moov := makeMP4Box("moov", concatBytes(
		makeMP4MVHDv0(1000, 120000),
		makeMP4Box("trak", concatBytes(
			makeMP4TKHDv0(1920, 1080),
			makeMP4Box("mdia", concatBytes(
				makeMP4MDHDv0(1000, 120000, "eng"),
				makeMP4HDLR("vide", ""),
				makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDVideo("avc1", 1920, 1080, nil))),
			)),
		)),
	))
	if err := os.WriteFile(mp4Path, concatBytes(ftyp, moov), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Invalid ffprobePath must fall back cleanly to pure-Go MP4 probe.
	res, err := ProbeFile(context.Background(), mp4Path, "/nonexistent/ffprobe-binary")
	if err != nil {
		t.Fatalf("ProbeFile fallback failed: %v", err)
	}
	if res.ProbeSource != "mp4" || res.VideoCodec != "h264" || res.DurationMS != 120000 {
		t.Errorf("Unexpected fallback result: %+v", res)
	}

	// 2. Fake ffprobe script upgrades HDR/Dolby Vision and chapters.
	if runtime.GOOS != "windows" {
		fakeFF := filepath.Join(dir, "fake_ffprobe.sh")
		script := `#!/bin/sh
cat <<'EOF'
{
  "format": {"format_name": "mov,mp4,m4a", "duration": "125.5", "bit_rate": "18500000"},
  "streams": [
    {
      "index": 0, "codec_type": "video", "codec_name": "hevc",
      "width": 3840, "height": 2160, "color_transfer": "smpte2084",
      "disposition": {"default": 1},
      "side_data_list": [{"side_data_type": "DOVI configuration record"}]
    },
    {
      "index": 1, "codec_type": "audio", "codec_name": "eac3",
      "channels": 6, "disposition": {"default": 1},
      "tags": {"language": "zho", "title": "Mandarin"}
    }
  ],
  "chapters": [
    {"start_time": "0.0", "end_time": "60.0", "tags": {"title": "Intro"}}
  ]
}
EOF
`
		if err := os.WriteFile(fakeFF, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		upgraded, err := ProbeFile(context.Background(), mp4Path, fakeFF)
		if err != nil {
			t.Fatalf("ProbeFile with fake ffprobe failed: %v", err)
		}
		if upgraded.ProbeSource != "ffprobe" {
			t.Errorf("ProbeSource = %q, want ffprobe", upgraded.ProbeSource)
		}
		if upgraded.HDRType != "DV" || upgraded.Width != 3840 || upgraded.Bitrate != 18500000 || upgraded.AudioCodec != "eac3" {
			t.Errorf("Upgraded result mismatch: %+v", upgraded)
		}
		if len(upgraded.Chapters) != 1 || upgraded.Chapters[0].Title != "Intro" {
			t.Errorf("Upgraded chapters = %+v", upgraded.Chapters)
		}
	}
}

func TestExtractVersionInfo(t *testing.T) {
	tests := []struct {
		name        string
		path        string
		w, h        int
		hdr         string
		wantLabel   string
		wantEdition string
		wantHDR     string
	}{
		{
			name:        "4K DV REMUX",
			path:        "/media/movies/Dune.2021.2160p.UHD.BluRay.REMUX.DV.HEVC.TrueHD.mkv",
			w:           3840,
			h:           2160,
			hdr:         "HDR10",
			wantLabel:   "4K DV REMUX",
			wantEdition: "",
			wantHDR:     "DV",
		},
		{
			name:        "Director Cut BluRay",
			path:        "/media/movies/Kingdom.of.Heaven.2005.Directors.Cut.1080p.BluRay.x264.mkv",
			w:           1920,
			h:           1080,
			hdr:         "",
			wantLabel:   "1080p BluRay Director's Cut",
			wantEdition: "Director's Cut",
			wantHDR:     "",
		},
		{
			name:        "4K HDR10+ WEB-DL IMAX",
			path:        "/media/movies/Movie.2024.IMAX.2160p.WEB-DL.HDR10+.DDP5.1.mp4",
			w:           0,
			h:           0,
			hdr:         "",
			wantLabel:   "4K HDR10+ WEB-DL IMAX",
			wantEdition: "IMAX",
			wantHDR:     "HDR10+",
		},
		{
			name:        "Chinese dubbing edition",
			path:        "/media/movies/哪吒.2019.1080p.WEB-DL.国语配音.mp4",
			w:           1920,
			h:           1080,
			hdr:         "",
			wantLabel:   "1080p WEB-DL 国语配音",
			wantEdition: "国语配音",
			wantHDR:     "",
		},
		{
			name:        "Extended Remastered",
			path:        "/media/movies/LOTR.Extended.Remastered.2160p.HDR10.BluRay.mkv",
			w:           3840,
			h:           2160,
			hdr:         "",
			wantLabel:   "4K HDR10 BluRay Extended · Remastered",
			wantEdition: "Extended · Remastered",
			wantHDR:     "HDR10",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			label, ed, hdr := ExtractVersionInfo(tc.path, tc.w, tc.h, tc.hdr)
			if label != tc.wantLabel || ed != tc.wantEdition || hdr != tc.wantHDR {
				t.Errorf("ExtractVersionInfo(%q) = (%q, %q, %q), want (%q, %q, %q)",
					tc.path, label, ed, hdr, tc.wantLabel, tc.wantEdition, tc.wantHDR)
			}
		})
	}
}

func TestDetectMarkersFromChapters(t *testing.T) {
	chapters := []model.MediaChapter{
		{Title: "Prologue", StartMS: 0, EndMS: 45_000},
		{Title: "Opening", StartMS: 45_000, EndMS: 135_000},
		{Title: "Operation Dawn", StartMS: 135_000, EndMS: 800_000}, // Must NOT match "op"!
		{Title: "Editor Note", StartMS: 800_000, EndMS: 1_300_000},   // Must NOT match "ed"!
		{Title: "片尾曲", StartMS: 1_300_000, EndMS: 0},                 // EndMS inferred from durationMS
	}

	markers := DetectMarkersFromChapters(chapters, 1_420_000)
	if len(markers) != 2 {
		t.Fatalf("len(markers) = %d, want 2: %+v", len(markers), markers)
	}
	if markers[0].Kind != "intro" || markers[0].StartMS != 45_000 || markers[0].EndMS != 135_000 || markers[0].Source != "chapter" {
		t.Errorf("Intro marker = %+v", markers[0])
	}
	if markers[1].Kind != "credits" || markers[1].StartMS != 1_300_000 || markers[1].EndMS != 1_420_000 || markers[1].Source != "chapter" {
		t.Errorf("Credits marker = %+v", markers[1])
	}
}

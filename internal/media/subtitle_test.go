package media

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	xunicode "golang.org/x/text/encoding/unicode"
)

func TestDiscoverSidecarSubtitles(t *testing.T) {
	dir := t.TempDir()
	videoPath := filepath.Join(dir, "Inception.2010.2160p.mkv")
	if err := os.WriteFile(videoPath, []byte("video"), 0o644); err != nil {
		t.Fatal(err)
	}

	subsDir := filepath.Join(dir, "Subs")
	stemSubDir := filepath.Join(subsDir, "Inception.2010.2160p")
	if err := os.MkdirAll(stemSubDir, 0o755); err != nil {
		t.Fatal(err)
	}

	files := []string{
		filepath.Join(dir, "Inception.2010.2160p.zh-Hans.default.ass"),
		filepath.Join(dir, "Inception.2010.2160p.chs&eng.srt"),
		filepath.Join(dir, "Inception.2010.2160p.en.forced.srt"),
		filepath.Join(dir, "OtherMovie.2010.zh-Hans.srt"), // must be ignored
		filepath.Join(subsDir, "Inception.2010.2160p.zh-Hant.vtt"),
		filepath.Join(stemSubDir, "2_Japanese.srt"),
	}
	for _, f := range files {
		if err := os.WriteFile(f, []byte("sub"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	got := DiscoverSidecarSubtitles(videoPath)
	if len(got) != 5 {
		t.Fatalf("len(subs) = %d, want 5: %+v", len(got), got)
	}

	// Default subtitle should sort first.
	if !got[0].IsDefault || got[0].Language != "zh-Hans" || got[0].Title != "简体中文" || got[0].Format != "ass" {
		t.Errorf("got[0] = %+v, want default zh-Hans 简体中文 ass", got[0])
	}

	byFormatLang := make(map[string]bool)
	var sawDual, sawForced, sawTrad, sawJa bool
	for _, s := range got {
		if s.Source != "external" || s.StreamIndex != -1 {
			t.Errorf("Unexpected source/index: %+v", s)
		}
		if strings.Contains(s.Path, "OtherMovie") {
			t.Errorf("Unrelated subtitle matched: %+v", s)
		}
		byFormatLang[s.Format+":"+s.Language] = true
		if s.Title == "简英双语" && s.Language == "zh-Hans" {
			sawDual = true
		}
		if s.Language == "en" && s.IsForced && s.Title == "English" {
			sawForced = true
		}
		if s.Language == "zh-Hant" && s.Title == "繁体中文" {
			sawTrad = true
		}
		if s.Language == "ja" && s.Title == "日本語" {
			sawJa = true
		}
	}
	if !sawDual || !sawForced || !sawTrad || !sawJa {
		t.Errorf("Missing expected parsed subtitles: dual=%v forced=%v trad=%v ja=%v; subs=%+v",
			sawDual, sawForced, sawTrad, sawJa, got)
	}
}

func TestDecodeSubtitleBytes_Encodings(t *testing.T) {
	sampleZH := "1\n00:00:01,000 --> 00:00:03,500\n你好，欢迎来到星际穿越的世界！我们在宇宙中寻找家园。\n"
	sampleTrad := "1\n00:00:01,000 --> 00:00:03,500\n這是一個繁體中文測試字幕，我們現在開始播放電影，請問準備好了嗎？\n"

	// 1. Plain UTF-8
	text, enc := DecodeSubtitleBytes([]byte(sampleZH))
	if enc != "utf-8" || text != sampleZH {
		t.Errorf("UTF-8 decode = (%q, %q)", enc, text)
	}

	// 2. UTF-8 with BOM
	bomUTF8 := append([]byte{0xEF, 0xBB, 0xBF}, []byte(sampleZH)...)
	text, enc = DecodeSubtitleBytes(bomUTF8)
	if enc != "utf-8-bom" || text != sampleZH {
		t.Errorf("UTF-8 BOM decode = (%q, %q)", enc, text)
	}

	// 3. UTF-16 LE with BOM
	u16le, err := xunicode.UTF16(xunicode.LittleEndian, xunicode.ExpectBOM).NewEncoder().Bytes([]byte(sampleZH))
	if err != nil {
		t.Fatal(err)
	}
	text, enc = DecodeSubtitleBytes(u16le)
	if enc != "utf-16le" || text != sampleZH {
		t.Errorf("UTF-16LE decode = (%q, %q)", enc, text)
	}

	// 4. UTF-16 BE with BOM
	u16be, err := xunicode.UTF16(xunicode.BigEndian, xunicode.ExpectBOM).NewEncoder().Bytes([]byte(sampleZH))
	if err != nil {
		t.Fatal(err)
	}
	text, enc = DecodeSubtitleBytes(u16be)
	if enc != "utf-16be" || text != sampleZH {
		t.Errorf("UTF-16BE decode = (%q, %q)", enc, text)
	}

	// 5. GB18030 Simplified Chinese
	gbBytes, err := simplifiedchinese.GB18030.NewEncoder().Bytes([]byte(sampleZH))
	if err != nil {
		t.Fatal(err)
	}
	text, enc = DecodeSubtitleBytes(gbBytes)
	if enc != "gb18030" || text != sampleZH {
		t.Errorf("GB18030 decode = (%q, %q), want %q", enc, text, sampleZH)
	}

	// 6. Big5 Traditional Chinese
	big5Bytes, err := traditionalchinese.Big5.NewEncoder().Bytes([]byte(sampleTrad))
	if err != nil {
		t.Fatal(err)
	}
	text, enc = DecodeSubtitleBytes(big5Bytes)
	if enc != "big5" || text != sampleTrad {
		t.Errorf("Big5 decode = (%q, %q), want %q", enc, text, sampleTrad)
	}
}

func TestConvertToWebVTT_GB18030SRTAndOffset(t *testing.T) {
	srtUTF8 := "1\r\n00:00:00,500 --> 00:00:01,500\r\n即将被负偏移裁掉\r\n\r\n" +
		"2\r\n00:00:02,000 --> 00:00:05,250\r\n{\\an8}顶部简体中文提示\r\n第二行\r\n\r\n"

	gbSRT, err := simplifiedchinese.GB18030.NewEncoder().Bytes([]byte(srtUTF8))
	if err != nil {
		t.Fatal(err)
	}

	// Shift by -2500ms: cue 1 ends at -1000ms (dropped), cue 2 clamps start 00:00:00.000 -> 00:00:02.750.
	vtt, err := ConvertToWebVTT(gbSRT, "srt", -2500)
	if err != nil {
		t.Fatalf("ConvertToWebVTT SRT failed: %v", err)
	}
	out := string(vtt)
	if !strings.HasPrefix(out, "WEBVTT\n\n") {
		t.Errorf("Missing WEBVTT header: %q", out)
	}
	if strings.Contains(out, "即将被负偏移裁掉") {
		t.Errorf("Cue shifted below 0ms should be dropped: %s", out)
	}
	if !strings.Contains(out, "00:00:00.000 --> 00:00:02.750 line:10%") {
		t.Errorf("Expected clamped top-aligned cue timing, got:\n%s", out)
	}
	if !strings.Contains(out, "顶部简体中文提示\n第二行") {
		t.Errorf("Expected decoded Chinese lines without {\\an8}, got:\n%s", out)
	}
}

func TestConvertToWebVTT_ASSFeaturesAndDrawings(t *testing.T) {
	ass := `[Script Info]
Title: Test ASS
ScriptType: v4.00+

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
Dialogue: 0,0:00:05.00,0:00:09.50,Default,,0,0,0,,{\an8\fs28\c&HFFFFFF&}顶部标题\N第二行, 包含逗号
Dialogue: 0,0:00:10.00,0:00:12.00,Signs,,0,0,0,,{\p1\pos(100,100)}m 0 0 l 100 0 100 100 0 100{\p0}
Dialogue: 0,0:00:01.00,0:00:04.00,Default,,0,0,0,,{\fad(200,200)}开场台词\n换\h行
`
	vtt, err := ConvertToWebVTT([]byte(ass), ".ass", 500)
	if err != nil {
		t.Fatalf("ConvertToWebVTT ASS failed: %v", err)
	}
	out := string(vtt)
	if !strings.HasPrefix(out, "WEBVTT\n\n") {
		t.Fatalf("Missing WEBVTT header: %q", out)
	}
	// Vector drawing cue must be completely skipped.
	if strings.Contains(out, "m 0 0 l 100") {
		t.Errorf("ASS vector drawing was not skipped:\n%s", out)
	}
	// Override tags must be stripped.
	if strings.Contains(out, `\an8`) || strings.Contains(out, `\fad`) || strings.Contains(out, `{`) {
		t.Errorf("ASS override tags leaked into WebVTT:\n%s", out)
	}
	// Cues must be sorted by start time: 00:00:01.500 first, then 00:00:05.500.
	idxFirst := strings.Index(out, "00:00:01.500 --> 00:00:04.500")
	idxSecond := strings.Index(out, "00:00:05.500 --> 00:00:10.000 line:10%")
	if idxFirst < 0 || idxSecond < 0 || idxFirst >= idxSecond {
		t.Errorf("Unexpected ASS cue ordering/timings:\n%s", out)
	}
	if !strings.Contains(out, "顶部标题\n第二行, 包含逗号") {
		t.Errorf("ASS newline or comma handling broken:\n%s", out)
	}
	if !strings.Contains(out, "开场台词\n换\u00A0行") {
		t.Errorf("ASS \\n or \\h conversion broken:\n%s", out)
	}
}

func TestConvertToWebVTT_VTTAndUnsupported(t *testing.T) {
	vttIn := "WEBVTT\n\n00:01.000 --> 00:03.000 align:center\nHello\n"
	out, err := ConvertToWebVTT([]byte(vttIn), "vtt", 1000)
	if err != nil {
		t.Fatalf("ConvertToWebVTT VTT failed: %v", err)
	}
	if !strings.Contains(string(out), "00:00:02.000 --> 00:00:04.000 align:center\nHello") {
		t.Errorf("Unexpected shifted VTT:\n%s", string(out))
	}

	if _, err := ConvertToWebVTT([]byte{0x50, 0x47}, "sup", 0); err == nil {
		t.Error("Expected error for unsupported bitmap format .sup")
	}
}

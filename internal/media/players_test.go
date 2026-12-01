package media

import (
	"encoding/base64"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"velabox/internal/model"
)

func TestStreamTokenSigner_SignVerifyTamperExpiryAndScope(t *testing.T) {
	baseNow := time.Unix(1_750_000_000, 0)
	current := baseNow
	signer := NewStreamTokenSigner("unit-test-secret-key")
	signer.now = func() time.Time { return current }

	// 1. Valid stream token sign + verify.
	tok := signer.Sign("file-123", "prof-default", 5*time.Minute)
	if tok == "" {
		t.Fatal("Sign returned empty token")
	}
	profID, ok := signer.Verify(tok, "file-123")
	if !ok || profID != "prof-default" {
		t.Fatalf("Verify = (%q, %v), want (prof-default, true)", profID, ok)
	}

	// 2. Wrong fileID rejected.
	if _, ok := signer.Verify(tok, "file-999"); ok {
		t.Error("Verify succeeded for mismatched fileID")
	}

	// 3. Different secret rejected.
	other := NewStreamTokenSigner("another-secret")
	other.now = signer.now
	if _, ok := other.Verify(tok, "file-123"); ok {
		t.Error("Verify succeeded with different secret")
	}

	// 4. Tampered payload rejected.
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(raw), "prof-default", "prof-admin", 1)
	tamperedTok := base64.RawURLEncoding.EncodeToString([]byte(tampered))
	if _, ok := signer.Verify(tamperedTok, "file-123"); ok {
		t.Error("Verify succeeded for tampered payload")
	}

	// 5. Tampered signature rejected.
	parts := strings.Split(string(raw), "|")
	sigBytes := []byte(parts[3])
	if sigBytes[0] == 'a' {
		sigBytes[0] = 'b'
	} else {
		sigBytes[0] = 'a'
	}
	parts[3] = string(sigBytes)
	badSigTok := base64.RawURLEncoding.EncodeToString([]byte(strings.Join(parts, "|")))
	if _, ok := signer.Verify(badSigTok, "file-123"); ok {
		t.Error("Verify succeeded for tampered signature")
	}

	// 6. Scoped token round-trip and cross-domain isolation.
	artTok := signer.SignScope("artwork", "item-42", 5*time.Minute)
	if !signer.VerifyScope(artTok, "artwork", "item-42") {
		t.Error("VerifyScope failed for valid token")
	}
	if signer.VerifyScope(artTok, "m3u", "item-42") {
		t.Error("VerifyScope accepted mismatched scope")
	}
	if signer.VerifyScope(artTok, "artwork", "item-99") {
		t.Error("VerifyScope accepted mismatched id")
	}
	// Stream token MUST NOT pass VerifyScope and scope token MUST NOT pass Verify!
	if signer.VerifyScope(tok, "file-123", "prof-default") {
		t.Error("Stream token replayed as scope token!")
	}
	if _, ok := signer.Verify(artTok, "artwork"); ok {
		t.Error("Scope token replayed as stream token!")
	}

	// 7. Expiry check.
	current = baseNow.Add(5 * time.Minute)
	if _, ok := signer.Verify(tok, "file-123"); ok {
		t.Error("Expired stream token still verified")
	}
	if signer.VerifyScope(artTok, "artwork", "item-42") {
		t.Error("Expired scope token still verified")
	}

	// 8. Empty secret generates strong random ephemeral key and supports concurrent calls.
	eph := NewStreamTokenSigner("")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t1 := eph.Sign("f1", "p1", time.Minute)
			if p, valid := eph.Verify(t1, "f1"); !valid || p != "p1" {
				t.Errorf("Ephemeral concurrent verify failed: (%q, %v)", p, valid)
			}
		}()
	}
	wg.Wait()
}

func TestEvaluateBrowserPlayback_Matrix(t *testing.T) {
	cases := []struct {
		name         string
		file         model.MediaFile
		ffmpeg       bool
		wantHint     string
		wantCanRemux bool
	}{
		{
			name:         "mp4 h264 aac direct",
			file:         model.MediaFile{Container: "mp4", VideoCodec: "h264", AudioCodec: "aac"},
			ffmpeg:       false,
			wantHint:     "direct",
			wantCanRemux: false,
		},
		{
			name:         "webm vp9 opus direct",
			file:         model.MediaFile{Container: "webm", VideoCodec: "vp9", AudioCodec: "opus"},
			ffmpeg:       true,
			wantHint:     "direct",
			wantCanRemux: true,
		},
		{
			name:         "mp4 hevc aac direct with note",
			file:         model.MediaFile{Container: "mp4", VideoCodec: "hevc", AudioCodec: "aac"},
			ffmpeg:       true,
			wantHint:     "direct",
			wantCanRemux: true,
		},
		{
			name:         "mkv h264 aac with ffmpeg -> remux",
			file:         model.MediaFile{Container: "mkv", VideoCodec: "h264", AudioCodec: "aac"},
			ffmpeg:       true,
			wantHint:     "remux_recommended",
			wantCanRemux: true,
		},
		{
			name:         "mkv h264 aac without ffmpeg -> external",
			file:         model.MediaFile{Container: "mkv", VideoCodec: "h264", AudioCodec: "aac"},
			ffmpeg:       false,
			wantHint:     "external_recommended",
			wantCanRemux: false,
		},
		{
			name:         "mp4 h264 dts with ffmpeg -> remux",
			file:         model.MediaFile{Container: "mp4", VideoCodec: "h264", AudioCodec: "dts"},
			ffmpeg:       true,
			wantHint:     "remux_recommended",
			wantCanRemux: true,
		},
		{
			name:         "mp4 hevc truehd without ffmpeg -> external",
			file:         model.MediaFile{Container: "mp4", VideoCodec: "hevc", AudioCodec: "truehd"},
			ffmpeg:       false,
			wantHint:     "external_recommended",
			wantCanRemux: false,
		},
		{
			name:         "dolby vision -> external",
			file:         model.MediaFile{Container: "mp4", VideoCodec: "hevc", AudioCodec: "aac", HDRType: "DV"},
			ffmpeg:       true,
			wantHint:     "external_recommended",
			wantCanRemux: true,
		},
		{
			name:         "disc iso -> external no remux",
			file:         model.MediaFile{Container: "iso", Path: "/media/movies/Movie.iso"},
			ffmpeg:       true,
			wantHint:     "external_recommended",
			wantCanRemux: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hint, note, canRemux := EvaluateBrowserPlayback(tc.file, tc.ffmpeg)
			if hint != tc.wantHint || canRemux != tc.wantCanRemux || note == "" {
				t.Errorf("EvaluateBrowserPlayback = (%q, %q, %v), want (%q, non-empty, %v)",
					hint, note, canRemux, tc.wantHint, tc.wantCanRemux)
			}
		})
	}
}

func TestBuildExternalPlayerLinksAndM3U(t *testing.T) {
	file := model.MediaFile{
		ID:   "f1",
		Path: "/media/movies/Dune Part Two (2024)/Dune Part Two 4K DV.mkv",
	}
	links := BuildExternalPlayerLinksWithQueue(
		"https://nas.example.local:3000",
		file,
		"沙丘 2",
		615,
		"/api/media/stream/f1?token=abc",
		"/api/media/subtitles/s1.vtt?token=def",
		"/api/media/callback?item=i1",
		"/api/velaplay/queue?item_id=i1&profile_id=default&token=qt1",
	)

	if len(links) != 8 {
		t.Fatalf("len(links) = %d, want 8", len(links))
	}

	byID := make(map[string]model.MediaExternalPlayerLink, len(links))
	for _, l := range links {
		byID[l.ID] = l
	}

	// VelaPlay check (must be first recommended external player)
	if links[0].ID != "velaplay" {
		t.Fatalf("links[0].ID = %q, want velaplay", links[0].ID)
	}
	vp := byID["velaplay"]
	if !strings.HasPrefix(vp.URL, "velaplay://x-callback-url/play?") {
		t.Errorf("VelaPlay URL = %q", vp.URL)
	}
	vpu, err := url.Parse(vp.URL)
	if err != nil {
		t.Fatalf("VelaPlay URL invalid: %v", err)
	}
	vpq := vpu.Query()
	if vpq.Get("url") != "https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("VelaPlay url param = %q", vpq.Get("url"))
	}
	if vpq.Get("name") != "沙丘 2" {
		t.Errorf("VelaPlay name param = %q", vpq.Get("name"))
	}
	if vpq.Get("position") != "615" {
		t.Errorf("VelaPlay position param = %q", vpq.Get("position"))
	}
	if vpq.Get("sub") != "https://nas.example.local:3000/api/media/subtitles/s1.vtt?token=def" {
		t.Errorf("VelaPlay sub param = %q", vpq.Get("sub"))
	}
	if vpq.Get("x-success") != "https://nas.example.local:3000/api/media/callback?item=i1" {
		t.Errorf("VelaPlay x-success param = %q", vpq.Get("x-success"))
	}
	if vpq.Get("queue") != "https://nas.example.local:3000/api/velaplay/queue?item_id=i1&profile_id=default&token=qt1" {
		t.Errorf("VelaPlay queue param = %q", vpq.Get("queue"))
	}

	// Infuse check
	infuse := byID["infuse"]
	if !strings.HasPrefix(infuse.URL, "infuse://x-callback-url/play?") {
		t.Errorf("Infuse URL = %q", infuse.URL)
	}
	u, err := url.Parse(infuse.URL)
	if err != nil {
		t.Fatalf("Infuse URL invalid: %v", err)
	}
	q := u.Query()
	if q.Get("url") != "https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("Infuse url param = %q", q.Get("url"))
	}
	if q.Get("filename") != "Dune Part Two 4K DV.mkv" {
		t.Errorf("Infuse filename param = %q", q.Get("filename"))
	}
	if q.Get("position") != "615" {
		t.Errorf("Infuse position param = %q", q.Get("position"))
	}
	if q.Get("sub") != "https://nas.example.local:3000/api/media/subtitles/s1.vtt?token=def" {
		t.Errorf("Infuse sub param = %q", q.Get("sub"))
	}
	if q.Get("x-success") != "" {
		t.Errorf("Infuse must NOT attach raw JSON callback as x-success, got %q", q.Get("x-success"))
	}
	if strings.Contains(byID["vidhub"].URL, "x-success=") {
		t.Errorf("VidHub must NOT attach raw JSON callback as x-success, got %q", byID["vidhub"].URL)
	}
	if strings.Contains(infuse.URL, "+") {
		t.Errorf("Infuse URL should use %%20 instead of + for spaces: %q", infuse.URL)
	}

	// VidHub check
	if !strings.HasPrefix(byID["vidhub"].URL, "open-vidhub://x-callback-url/play?") {
		t.Errorf("VidHub URL = %q", byID["vidhub"].URL)
	}

	// IINA check
	if !strings.HasPrefix(byID["iina"].URL, "iina://weblink?url=https%3A%2F%2F") {
		t.Errorf("IINA URL = %q", byID["iina"].URL)
	}

	// VLC & PotPlayer checks
	if byID["vlc"].URL != "vlc://https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("VLC URL = %q", byID["vlc"].URL)
	}
	if byID["potplayer"].URL != "potplayer://https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("PotPlayer URL = %q", byID["potplayer"].URL)
	}

	// nPlayer HTTPS check
	if byID["nplayer"].URL != "nplayer-https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("nPlayer HTTPS URL = %q", byID["nplayer"].URL)
	}

	// nPlayer HTTP check
	httpLinks := BuildExternalPlayerLinks("", file, "Test", 0, "http://10.0.0.2:3000/stream", "", "")
	var httpNPlayer string
	for _, l := range httpLinks {
		if l.ID == "nplayer" {
			httpNPlayer = l.URL
			break
		}
	}
	if httpNPlayer != "nplayer-http://10.0.0.2:3000/stream" {
		t.Errorf("nPlayer HTTP URL = %q", httpNPlayer)
	}

	// MPV URL + CLI check
	mpv := byID["mpv"]
	if mpv.URL != "mpv://https://nas.example.local:3000/api/media/stream/f1?token=abc" {
		t.Errorf("MPV URL = %q", mpv.URL)
	}
	if !strings.Contains(mpv.CLI, "mpv ") || !strings.Contains(mpv.CLI, "--start=615") || !strings.Contains(mpv.CLI, "--sub-file=") {
		t.Errorf("MPV CLI = %q", mpv.CLI)
	}

	// M3U playlist check
	m3u := string(BuildM3UPlaylist("沙丘 2\nInjected", 9960, "https://nas.example.local:3000/api/media/stream/f1?token=abc"))
	wantM3U := "#EXTM3U\n#EXTINF:9960,沙丘 2 Injected\nhttps://nas.example.local:3000/api/media/stream/f1?token=abc\n"
	if m3u != wantM3U {
		t.Errorf("M3U =\n%q\nwant\n%q", m3u, wantM3U)
	}
	m3uUnknown := string(BuildM3UPlaylist("", 0, "http://host/s"))
	if !strings.Contains(m3uUnknown, "#EXTINF:-1,VelaBox Stream\n") {
		t.Errorf("M3U unknown duration = %q", m3uUnknown)
	}
}

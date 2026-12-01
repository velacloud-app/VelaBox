package media

import (
	"bytes"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	"velabox/internal/model"
)

// EvaluateBrowserPlayback inspects a media file's container, codecs, and HDR format
// to recommend direct browser playback ("direct"), HLS remux ("remux_recommended"),
// or an external native player ("external_recommended") along with a Chinese explanation.
func EvaluateBrowserPlayback(f model.MediaFile, ffmpegAvailable bool) (hint string, note string, canRemux bool) {
	container := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(f.Container), "."))
	if container == "" && f.Path != "" {
		container = strings.ToLower(strings.TrimPrefix(filepath.Ext(f.Path), "."))
	}
	vcodec := strings.ToLower(strings.TrimSpace(f.VideoCodec))
	acodec := strings.ToLower(strings.TrimSpace(f.AudioCodec))
	hdr := strings.ToUpper(strings.TrimSpace(f.HDRType))

	// Disc images cannot be remuxed directly via single-file stream remux.
	if container == "iso" || container == "img" || container == "bdmv" {
		return "external_recommended",
			"光盘镜像格式浏览器无法直接播放，建议使用 VelaPlay / Infuse / VidHub / IINA / PotPlayer 播放",
			false
	}

	canRemux = ffmpegAvailable

	// Dolby Vision almost never renders correctly in standard web browsers.
	if hdr == "DV" || strings.Contains(hdr, "DOLBY") {
		return "external_recommended",
			"检测到杜比视界（Dolby Vision），浏览器可能出现偏色或无法点亮，建议使用 VelaPlay / Infuse / VidHub / IINA 等原生播放器",
			canRemux
	}

	// Check container compatibility.
	containerOK := false
	switch container {
	case "mp4", "m4v", "webm", "mov":
		containerOK = true
	}

	// Check video codec compatibility.
	videoOK := false
	switch vcodec {
	case "", "h264", "hevc", "vp9", "vp8", "av1":
		videoOK = true
	}

	// Check audio codec compatibility.
	audioOK := false
	switch acodec {
	case "", "aac", "opus", "mp3", "flac", "vorbis":
		audioOK = true
	}

	if !videoOK {
		return "external_recommended",
			fmt.Sprintf("视频编码（%s）浏览器不支持直接解码，建议使用外部播放器原盘直连", strings.ToUpper(vcodec)),
			canRemux
	}

	if containerOK && audioOK {
		if vcodec == "hevc" {
			return "direct",
				"支持浏览器直连播放（HEVC 编码依赖系统硬件解码，如遇黑屏或卡顿请切换外部播放器）",
				canRemux
		}
		return "direct",
			"浏览器原生支持直连播放，无需转码",
			canRemux
	}

	var reasons []string
	if !containerOK && container != "" {
		reasons = append(reasons, strings.ToUpper(container)+" 封装容器")
	}
	if !audioOK && acodec != "" {
		reasons = append(reasons, strings.ToUpper(acodec)+" 音轨")
	}
	reasonText := strings.Join(reasons, "与 ")
	if reasonText == "" {
		reasonText = "非浏览器原生格式"
	}

	if ffmpegAvailable {
		return "remux_recommended",
			fmt.Sprintf("检测到 %s，浏览器直连可能无声音或无法加载，建议使用 HLS 无损封装（Remux）或调用外部播放器", reasonText),
			true
	}
	return "external_recommended",
		fmt.Sprintf("检测到 %s 且未配置 FFmpeg，建议使用 VelaPlay / Infuse / VidHub / IINA / VLC / PotPlayer 外部播放器直连", reasonText),
		false
}

// BuildExternalPlayerLinks constructs properly URL-encoded deep links for VelaPlay and popular
// external media players (VelaPlay, Infuse, VidHub, IINA, VLC, PotPlayer, nPlayer, MPV).
func BuildExternalPlayerLinks(
	baseURL string,
	file model.MediaFile,
	itemTitle string,
	positionSec int64,
	streamURL, primarySubURL, callbackURL string,
) []model.MediaExternalPlayerLink {
	return BuildExternalPlayerLinksWithQueue(baseURL, file, itemTitle, positionSec, streamURL, primarySubURL, callbackURL, "")
}

// BuildExternalPlayerLinksWithQueue constructs external player deep links and attaches an optional
// signed series episode queue URL for VelaPlay so multi-episode auto-next works seamlessly.
func BuildExternalPlayerLinksWithQueue(
	baseURL string,
	file model.MediaFile,
	itemTitle string,
	positionSec int64,
	streamURL, primarySubURL, callbackURL, queueURL string,
) []model.MediaExternalPlayerLink {
	fullStreamURL := resolvePlaybackURL(baseURL, streamURL)
	fullSubURL := resolvePlaybackURL(baseURL, primarySubURL)
	fullCallbackURL := resolvePlaybackURL(baseURL, callbackURL)
	fullQueueURL := resolvePlaybackURL(baseURL, queueURL)

	filename := strings.TrimSpace(filepath.Base(file.Path))
	if filename == "" || filename == "." || filename == string(filepath.Separator) {
		filename = strings.TrimSpace(itemTitle)
	}
	displayTitle := strings.TrimSpace(itemTitle)
	if displayTitle == "" {
		displayTitle = filename
	}

	// VelaPlay native deep link (velaplay://x-callback-url/play) with silent progress callback
	// and optional signed series episode queue URL.
	velaplayParams := []string{
		"url=" + encodeURIComponent(fullStreamURL),
	}
	if displayTitle != "" {
		velaplayParams = append(velaplayParams, "name="+encodeURIComponent(displayTitle))
	}
	if positionSec > 0 {
		velaplayParams = append(velaplayParams, "position="+strconv.FormatInt(positionSec, 10))
	}
	if fullSubURL != "" {
		velaplayParams = append(velaplayParams, "sub="+encodeURIComponent(fullSubURL))
	}
	if fullCallbackURL != "" {
		velaplayParams = append(velaplayParams, "x-success="+encodeURIComponent(fullCallbackURL))
	}
	if fullQueueURL != "" {
		velaplayParams = append(velaplayParams, "queue="+encodeURIComponent(fullQueueURL))
	}
	velaplayURL := "velaplay://x-callback-url/play?" + strings.Join(velaplayParams, "&")

	// Infuse & VidHub intentionally omit x-success (they omit position params and open raw JSON tabs).
	buildXCallback := func(scheme string) string {
		params := []string{
			"url=" + encodeURIComponent(fullStreamURL),
		}
		if filename != "" {
			params = append(params, "filename="+encodeURIComponent(filename))
		}
		if positionSec > 0 {
			params = append(params, "position="+strconv.FormatInt(positionSec, 10))
		}
		if fullSubURL != "" {
			params = append(params, "sub="+encodeURIComponent(fullSubURL))
		}
		return scheme + "://x-callback-url/play?" + strings.Join(params, "&")
	}

	// IINA deep link with optional mpv options.
	iinaParams := []string{"url=" + encodeURIComponent(fullStreamURL)}
	if positionSec > 0 {
		iinaParams = append(iinaParams, "mpv_start="+strconv.FormatInt(positionSec, 10))
	}
	if fullSubURL != "" {
		iinaParams = append(iinaParams, "mpv_sub-file="+encodeURIComponent(fullSubURL))
	}
	iinaURL := "iina://weblink?" + strings.Join(iinaParams, "&")

	// nPlayer protocol replacement.
	var nplayerURL string
	switch {
	case strings.HasPrefix(fullStreamURL, "https://"):
		nplayerURL = "nplayer-https://" + strings.TrimPrefix(fullStreamURL, "https://")
	case strings.HasPrefix(fullStreamURL, "http://"):
		nplayerURL = "nplayer-http://" + strings.TrimPrefix(fullStreamURL, "http://")
	default:
		nplayerURL = "nplayer-http://" + fullStreamURL
	}

	// MPV copyable CLI command.
	mpvArgs := []string{"mpv"}
	if displayTitle != "" {
		mpvArgs = append(mpvArgs, "--force-media-title="+shellSingleQuote(displayTitle))
	}
	if positionSec > 0 {
		mpvArgs = append(mpvArgs, "--start="+strconv.FormatInt(positionSec, 10))
	}
	if fullSubURL != "" {
		mpvArgs = append(mpvArgs, "--sub-file="+shellSingleQuote(fullSubURL))
	}
	mpvArgs = append(mpvArgs, shellSingleQuote(fullStreamURL))

	return []model.MediaExternalPlayerLink{
		{
			ID:       "velaplay",
			Name:     "VelaPlay",
			URL:      velaplayURL,
			Platform: "macOS / iOS / iPadOS / tvOS",
		},
		{
			ID:       "infuse",
			Name:     "Infuse",
			URL:      buildXCallback("infuse"),
			Platform: "iOS / iPadOS / macOS / tvOS",
		},
		{
			ID:       "vidhub",
			Name:     "VidHub",
			URL:      buildXCallback("open-vidhub"),
			Platform: "iOS / iPadOS / macOS / tvOS",
		},
		{
			ID:       "iina",
			Name:     "IINA",
			URL:      iinaURL,
			Platform: "macOS",
		},
		{
			ID:       "vlc",
			Name:     "VLC",
			URL:      "vlc://" + fullStreamURL,
			Platform: "全平台",
		},
		{
			ID:       "potplayer",
			Name:     "PotPlayer",
			URL:      "potplayer://" + fullStreamURL,
			Platform: "Windows",
		},
		{
			ID:       "nplayer",
			Name:     "nPlayer",
			URL:      nplayerURL,
			Platform: "iOS / Android",
		},
		{
			ID:       "mpv",
			Name:     "MPV",
			URL:      "mpv://" + fullStreamURL,
			CLI:      strings.Join(mpvArgs, " "),
			Platform: "macOS / Windows / Linux",
		},
	}
}

// BuildM3UPlaylist returns a standards-compliant UTF-8 #EXTM3U playlist pointing to streamURL.
func BuildM3UPlaylist(title string, durationSec int64, streamURL string) []byte {
	cleanTitle := sanitizeM3ULine(title)
	if cleanTitle == "" {
		cleanTitle = "VelaBox Stream"
	}
	cleanURL := sanitizeM3ULine(streamURL)
	dur := durationSec
	if dur <= 0 {
		dur = -1
	}

	var buf bytes.Buffer
	buf.WriteString("#EXTM3U\n")
	buf.WriteString(fmt.Sprintf("#EXTINF:%d,%s\n", dur, cleanTitle))
	buf.WriteString(cleanURL)
	buf.WriteByte('\n')
	return buf.Bytes()
}

func resolvePlaybackURL(baseURL, target string) string {
	target = strings.TrimSpace(target)
	if target == "" {
		return ""
	}
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		return target
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return target
	}
	if strings.HasPrefix(target, "/") {
		return baseURL + target
	}
	return baseURL + "/" + target
}

func encodeURIComponent(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func sanitizeM3ULine(s string) string {
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.TrimSpace(s)
}

package ai

import (
	"testing"

	"velabox/internal/model"
)

func TestParseFilenameShortDramaAllSeasons(t *testing.T) {
	cases := []struct {
		name      string
		file      string
		parent    string
		mediaType model.MediaType
		title     string
		season    int
		episode   int
		res       string
		edition   string
	}{
		{
			name:      "S01 bare single digit mp4",
			file:      "1.mp4",
			parent:    "持械入宋：第一季.720p.WEB-DL.H.265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    1,
			episode:   1,
			res:       "720p",
			edition:   "WEB-DL",
		},
		{
			name:      "S02 zero-padded uppercase MP4",
			file:      "01.MP4",
			parent:    "持械入宋：第二季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    2,
			episode:   1,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S03 numeric episode",
			file:      "15.mp4",
			parent:    "持械入宋：第三季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    3,
			episode:   15,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S04 pure Chinese episode 第01集",
			file:      "第01集.mp4",
			parent:    "持械入宋：第四季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    4,
			episode:   1,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S04 pure Chinese episode 第100集",
			file:      "第100集.mp4",
			parent:    "持械入宋：第四季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    4,
			episode:   100,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S04 pure Chinese episode with trailing tech tags",
			file:      "第01集.1080p.WEB-DL.mp4",
			parent:    "持械入宋：第四季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    4,
			episode:   1,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S05 numeric episode",
			file:      "88.mp4",
			parent:    "持械入宋：第五季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    5,
			episode:   88,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S06 Chinese episode",
			file:      "第24集.mp4",
			parent:    "持械入宋：第六季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    6,
			episode:   24,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S07 three-digit zero-padded mp4",
			file:      "001.mp4",
			parent:    "持械入宋：第七季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    7,
			episode:   1,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S08 three-digit numeric episode",
			file:      "099.mp4",
			parent:    "持械入宋：第八季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    8,
			episode:   99,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S09 full filename with colon before season and E001",
			file:      "持械入宋：第九季.E001.1080p.WEB-DL.H265.AAC-HHWEB.mp4",
			parent:    "持械入宋：第九季.1080p.WEB-DL.H265.AAC-HHWEB",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    9,
			episode:   1,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S10 two-digit uppercase MP4",
			file:      "47.MP4",
			parent:    "持械入宋：第十季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    10,
			episode:   47,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "S11 three-digit uppercase MP4",
			file:      "113.MP4",
			parent:    "持械入宋：第十一季.1080p.WEB-DL.H265.AAC",
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    11,
			episode:   113,
			res:       "1080p",
			edition:   "WEB-DL",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseFilename(tc.file, tc.parent)
			if !got.IsMedia {
				t.Fatalf("expected IsMedia=true, got false (reason=%q)", got.Reason)
			}
			if got.MediaType != tc.mediaType {
				t.Errorf("MediaType = %q, want %q", got.MediaType, tc.mediaType)
			}
			if got.Title != tc.title {
				t.Errorf("Title = %q, want %q", got.Title, tc.title)
			}
			if got.Season != tc.season || got.Episode != tc.episode {
				t.Errorf("S%02dE%02d, want S%02dE%02d", got.Season, got.Episode, tc.season, tc.episode)
			}
			if got.Resolution != tc.res {
				t.Errorf("Resolution = %q, want %q", got.Resolution, tc.res)
			}
			if got.Edition != tc.edition {
				t.Errorf("Edition = %q, want %q", got.Edition, tc.edition)
			}
		})
	}
}

func TestParseFilenamePureEpisodeParentFallback(t *testing.T) {
	cases := []struct {
		name      string
		file      string
		parent    string
		isMedia   bool
		mediaType model.MediaType
		title     string
		season    int
		episode   int
	}{
		{
			name:      "E01 with tech tags falls back to parent",
			file:      "E01.1080p.WEB-DL.mp4",
			parent:    "持械入宋：第四季.1080p.WEB-DL.H265.AAC",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    4,
			episode:   1,
		},
		{
			name:      "EP12 falls back to parent",
			file:      "EP12.mp4",
			parent:    "庆余年·第二季.2024.1080p.WEB-DL",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "庆余年",
			season:    2,
			episode:   12,
		},
		{
			name:      "Episode 05 falls back to parent",
			file:      "Episode 05.mkv",
			parent:    "三体 (2023)",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "三体",
			season:    1,
			episode:   5,
		},
		{
			name:      "S02E05 falls back to parent",
			file:      "S02E05.mkv",
			parent:    "权力的游戏 (2011)",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "权力的游戏",
			season:    2,
			episode:   5,
		},
		{
			name:      "S02E05 with tech tags falls back to parent",
			file:      "S02E05.1080p.WEB-DL.H265.mkv",
			parent:    "权力的游戏 (2011)",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "权力的游戏",
			season:    2,
			episode:   5,
		},
		{
			name:      "1x03 falls back to parent",
			file:      "1x03.mkv",
			parent:    "暗黑 (2017)",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "暗黑",
			season:    1,
			episode:   3,
		},
		{
			name:      "第1话 falls back to parent as anime",
			file:      "第1话.mp4",
			parent:    "凡人修仙传：第三季.1080p",
			isMedia:   true,
			mediaType: model.MediaTypeAnime,
			title:     "凡人修仙传",
			season:    3,
			episode:   1,
		},
		{
			name:      "ASCII colon and tilde separators trimmed from parent",
			file:      "第02集.mp4",
			parent:    "持械入宋: 第三季.1080p",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    3,
			episode:   2,
		},
		{
			name:      "Full-width tilde separator trimmed from parent",
			file:      "第03集.mp4",
			parent:    "持械入宋～第五季.1080p",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "持械入宋",
			season:    5,
			episode:   3,
		},
		{
			name:    "Pure episode without parent is unidentifiable",
			file:    "第100集.mp4",
			parent:  "",
			isMedia: false,
		},
		{
			name:    "Pure episode under season-only dir with tech tags is unidentifiable",
			file:    "E01.1080p.mp4",
			parent:  "Season 4.1080p.WEB-DL",
			isMedia: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseFilename(tc.file, tc.parent)
			if got.IsMedia != tc.isMedia {
				t.Fatalf("IsMedia = %v, want %v (result=%+v)", got.IsMedia, tc.isMedia, got)
			}
			if !tc.isMedia {
				return
			}
			if got.MediaType != tc.mediaType {
				t.Errorf("MediaType = %q, want %q", got.MediaType, tc.mediaType)
			}
			if got.Title != tc.title {
				t.Errorf("Title = %q, want %q", got.Title, tc.title)
			}
			if got.Season != tc.season || got.Episode != tc.episode {
				t.Errorf("S%02dE%02d, want S%02dE%02d", got.Season, got.Episode, tc.season, tc.episode)
			}
		})
	}
}

func TestIsWeakOrGenericTitleEpisodeSeasonTokens(t *testing.T) {
	weakTokens := []string{
		"第01集", "第100集", "第1话", "第十二話",
		"E01", "E001", "E01v2", "EP01", "EP1", "Episode 1", "Episode 01",
		"S01E01", "S02EP05", "S01E01v2", "S01", "S04",
		"Season 1", "Season 4", "第一季", "第四季", "第十一季",
		"1x01", "第四季 第100集", "Season 1 Episode 2",
	}
	for _, tok := range weakTokens {
		if !isWeakOrGenericTitle(tok) {
			t.Errorf("isWeakOrGenericTitle(%q) = false, want true", tok)
		}
	}

	validTitles := []string{
		"持械入宋", "2012", "1917", "第九区", "第一滴血",
		"Re：从零开始的异世界生活", "Season of the Witch", "Blade Runner 2049",
	}
	for _, title := range validTitles {
		if isWeakOrGenericTitle(title) {
			t.Errorf("isWeakOrGenericTitle(%q) = true, want false", title)
		}
	}
}

func TestParseFilenameNonRegressionAndSanitizeFilename(t *testing.T) {
	nonRegCases := []struct {
		name      string
		file      string
		parent    string
		mediaType model.MediaType
		title     string
		year      string
		season    int
		episode   int
	}{
		{
			name:      "Movie titled 2012",
			file:      "2012.2009.1080p.mkv",
			mediaType: model.MediaTypeMovie,
			title:     "2012",
			year:      "2009",
		},
		{
			name:      "Movie titled 1917",
			file:      "1917.2019.mkv",
			mediaType: model.MediaTypeMovie,
			title:     "1917",
			year:      "2019",
		},
		{
			name:      "Chinese numeral movie 第九区",
			file:      "第九区.2009.mkv",
			mediaType: model.MediaTypeMovie,
			title:     "第九区",
			year:      "2009",
		},
		{
			name:      "Chinese numeral movie 第一滴血",
			file:      "第一滴血.1982.1080p.mkv",
			mediaType: model.MediaTypeMovie,
			title:     "第一滴血",
			year:      "1982",
		},
		{
			name:      "Internal full-width colon preserved in title",
			file:      "Re：从零开始的异世界生活.S01E01.mkv",
			mediaType: model.MediaTypeTV,
			title:     "Re：从零开始的异世界生活",
			season:    1,
			episode:   1,
		},
	}

	for _, tc := range nonRegCases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseFilename(tc.file, tc.parent)
			if !got.IsMedia {
				t.Fatalf("expected IsMedia=true, got false (reason=%q)", got.Reason)
			}
			if got.MediaType != tc.mediaType {
				t.Errorf("MediaType = %q, want %q", got.MediaType, tc.mediaType)
			}
			if got.Title != tc.title {
				t.Errorf("Title = %q, want %q", got.Title, tc.title)
			}
			if got.Year != tc.year {
				t.Errorf("Year = %q, want %q", got.Year, tc.year)
			}
			if got.Season != tc.season || got.Episode != tc.episode {
				t.Errorf("S%02dE%02d, want S%02dE%02d", got.Season, got.Episode, tc.season, tc.episode)
			}
		})
	}

	sanitizeCases := []struct {
		in   string
		want string
	}{
		{"持械入宋：", "持械入宋"},
		{"持械入宋:", "持械入宋"},
		{"：持械入宋：", "持械入宋"},
		{"持械入宋：：", "持械入宋"},
		{"持械入宋：?", "持械入宋"},
		{"Re：从零", "Re - 从零"},
		{"Re：从零开始的异世界生活", "Re - 从零开始的异世界生活"},
		{"Star Wars: Episode IV", "Star Wars - Episode IV"},
		{"A：：B", "A - B"},
		{"：", ""},
		{":", ""},
	}
	for _, tc := range sanitizeCases {
		if got := SanitizeFilename(tc.in); got != tc.want {
			t.Errorf("SanitizeFilename(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

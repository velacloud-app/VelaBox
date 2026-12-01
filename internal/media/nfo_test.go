package media

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"velabox/internal/model"
)

func TestNFO_MovieRoundTrip(t *testing.T) {
	dir := t.TempDir()
	videoPath := filepath.Join(dir, "Interstellar (2014).mkv")
	nfoPath := filepath.Join(dir, "Interstellar (2014).nfo")

	want := NFOMetadata{
		Title:         "星际穿越",
		OriginalTitle: "Interstellar",
		SortTitle:     "Interstellar",
		Year:          "2014",
		Premiered:     "2014-11-07",
		Plot:          "一队探险家利用虫洞穿越太空，寻找人类的新家园。",
		Tagline:       "Mankind was born on Earth. It was never meant to die here.",
		Rating:        8.7,
		TMDBID:        "157336",
		IMDBID:        "tt0816692",
		DoubanID:      "1889243",
		Genres:        []string{"科幻", "冒险", "剧情"},
		Tags:          []string{"4K", "诺兰"},
		SetName:       "Christopher Nolan Sci-Fi",
		Cast: []model.MediaCastMember{
			{Name: "Matthew McConaughey", Character: "Cooper", ProfilePath: "/wJiGedOCZhwMx9DezY8uwbNxmAY.jpg"},
			{Name: "Anne Hathaway", Character: "Brand"},
		},
	}

	if err := WriteMovieNFO(nfoPath, want); err != nil {
		t.Fatalf("WriteMovieNFO failed: %v", err)
	}

	raw, err := os.ReadFile(nfoPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(raw), "<?xml version=\"1.0\" encoding=\"UTF-8\"") {
		t.Errorf("NFO missing XML UTF-8 header: %q", string(raw[:40]))
	}

	got, foundPath, err := FindAndReadNFO(videoPath, "movie")
	if err != nil {
		t.Fatalf("FindAndReadNFO failed: %v", err)
	}
	if foundPath != nfoPath {
		t.Errorf("foundPath = %q, want %q", foundPath, nfoPath)
	}
	if got.ItemType != "movie" || got.Title != want.Title || got.OriginalTitle != want.OriginalTitle ||
		got.SortTitle != want.SortTitle || got.Year != want.Year || got.Premiered != want.Premiered ||
		got.Plot != want.Plot || got.Tagline != want.Tagline || got.Rating != want.Rating ||
		got.TMDBID != want.TMDBID || got.IMDBID != want.IMDBID || got.DoubanID != want.DoubanID ||
		got.SetName != want.SetName {
		t.Errorf("Movie round-trip mismatch:\ngot  %+v\nwant %+v", got, want)
	}
	if !reflect.DeepEqual(got.Genres, want.Genres) {
		t.Errorf("Genres = %v, want %v", got.Genres, want.Genres)
	}
	if !reflect.DeepEqual(got.Tags, want.Tags) {
		t.Errorf("Tags = %v, want %v", got.Tags, want.Tags)
	}
	if !reflect.DeepEqual(got.Cast, want.Cast) {
		t.Errorf("Cast = %+v, want %+v", got.Cast, want.Cast)
	}
}

func TestNFO_TVShowSeasonEpisodeRoundTrip(t *testing.T) {
	seriesDir := t.TempDir()
	seasonDir := filepath.Join(seriesDir, "Season 01")
	if err := os.MkdirAll(seasonDir, 0o755); err != nil {
		t.Fatal(err)
	}

	tvPath := filepath.Join(seriesDir, "tvshow.nfo")
	if err := WriteTVShowNFO(tvPath, NFOMetadata{
		Title:         "三体",
		OriginalTitle: "Three-Body",
		Year:          "2023",
		Premiered:     "2023-01-15",
		Plot:          "纳米科学家汪淼进入神秘游戏三体。",
		Rating:        8.5,
		Status:        "Ended",
		TMDBID:        "197067",
		IMDBID:        "tt20242042",
		Genres:        []string{"科幻", "悬疑"},
	}); err != nil {
		t.Fatalf("WriteTVShowNFO failed: %v", err)
	}

	gotTV, p, err := FindAndReadNFO(seriesDir, "series")
	if err != nil {
		t.Fatalf("FindAndReadNFO series failed: %v", err)
	}
	if p != tvPath || gotTV.ItemType != "series" || gotTV.Status != "Ended" || gotTV.TMDBID != "197067" {
		t.Errorf("TV round-trip mismatch: path=%q meta=%+v", p, gotTV)
	}

	seasonPath := filepath.Join(seasonDir, "season.nfo")
	if err := WriteSeasonNFO(seasonPath, NFOMetadata{
		Title:     "第 1 季",
		Year:      "2023",
		Premiered: "2023-01-15",
		Plot:      "第一季剧情",
		Season:    1,
	}); err != nil {
		t.Fatalf("WriteSeasonNFO failed: %v", err)
	}

	gotSeason, p, err := FindAndReadNFO(seasonDir, "season")
	if err != nil {
		t.Fatalf("FindAndReadNFO season failed: %v", err)
	}
	if p != seasonPath || gotSeason.ItemType != "season" || gotSeason.Season != 1 || gotSeason.Title != "第 1 季" {
		t.Errorf("Season round-trip mismatch: path=%q meta=%+v", p, gotSeason)
	}

	epVideo := filepath.Join(seasonDir, "Three-Body S01E01.mkv")
	epNFO := filepath.Join(seasonDir, "Three-Body S01E01.nfo")
	if err := WriteEpisodeNFO(epNFO, NFOMetadata{
		Title:     "第一集",
		Season:    1,
		Episode:   1,
		Premiered: "2023-01-15",
		Plot:      "物理规律似乎不存在了。",
		Rating:    8.9,
		TMDBID:    "4123456",
	}); err != nil {
		t.Fatalf("WriteEpisodeNFO failed: %v", err)
	}

	gotEp, p, err := FindAndReadNFO(epVideo, "episode")
	if err != nil {
		t.Fatalf("FindAndReadNFO episode failed: %v", err)
	}
	if p != epNFO || gotEp.ItemType != "episode" || gotEp.Season != 1 || gotEp.Episode != 1 || gotEp.Premiered != "2023-01-15" {
		t.Errorf("Episode round-trip mismatch: path=%q meta=%+v", p, gotEp)
	}
}

func TestNFO_LegacyKodiFormatsAndFallbackLookup(t *testing.T) {
	dir := t.TempDir()
	// Fallback to movie.nfo when <stem>.nfo does not exist.
	movieVideo := filepath.Join(dir, "Dune.2021.mkv")
	movieNFO := filepath.Join(dir, "movie.nfo")

	legacyXML := "\xEF\xBB\xBF" + `<?xml version="1.0" encoding="utf-8"?>
<movie>
  <title>沙丘</title>
  <originaltitle>Dune</originaltitle>
  <outline>简短梗概兜底</outline>
  <tmdbid>438631</tmdbid>
  <id>tt1160419</id>
  <doubanid>3001114</doubanid>
  <ratings>
    <rating name="imdb" max="10"><value>8.0</value></rating>
    <rating name="tmdb" max="10" default="true"><value>8.2</value></rating>
  </ratings>
  <set>Dune Collection</set>
  <premiered>2021-10-22</premiered>
  <genre>科幻</genre>
  <genre>科幻</genre>
</movie>`

	if err := os.WriteFile(movieNFO, []byte(legacyXML), 0o644); err != nil {
		t.Fatal(err)
	}

	got, foundPath, err := FindAndReadNFO(movieVideo, "movie")
	if err != nil {
		t.Fatalf("FindAndReadNFO legacy failed: %v", err)
	}
	if foundPath != movieNFO {
		t.Errorf("foundPath = %q, want %q", foundPath, movieNFO)
	}
	if got.TMDBID != "438631" || got.IMDBID != "tt1160419" || got.DoubanID != "3001114" {
		t.Errorf("Legacy IDs = tmdb=%q imdb=%q douban=%q", got.TMDBID, got.IMDBID, got.DoubanID)
	}
	if got.SetName != "Dune Collection" {
		t.Errorf("Legacy string <set> = %q, want Dune Collection", got.SetName)
	}
	if got.Rating != 8.2 {
		t.Errorf("Default rating = %v, want 8.2", got.Rating)
	}
	if got.Plot != "简短梗概兜底" || got.Year != "2021" {
		t.Errorf("Plot=%q Year=%q", got.Plot, got.Year)
	}
	if len(got.Genres) != 1 || got.Genres[0] != "科幻" {
		t.Errorf("Deduplicated genres = %v", got.Genres)
	}

	// Missing NFO returns os.ErrNotExist.
	_, _, err = FindAndReadNFO(filepath.Join(t.TempDir(), "none.mkv"), "movie")
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Missing NFO err = %v, want os.ErrNotExist", err)
	}
}

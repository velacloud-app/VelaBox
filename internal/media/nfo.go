package media

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"velabox/internal/model"
)

const maxNFOBytes = 4 * 1024 * 1024

// NFOMetadata holds Kodi / Emby / Jellyfin compatible metadata parsed from or written to NFO XML files.
type NFOMetadata struct {
	ItemType      string                  `json:"item_type,omitempty"` // movie, series, season, episode
	Title         string                  `json:"title,omitempty"`
	OriginalTitle string                  `json:"original_title,omitempty"`
	SortTitle     string                  `json:"sort_title,omitempty"`
	Year          string                  `json:"year,omitempty"`
	Premiered     string                  `json:"premiered,omitempty"`
	Plot          string                  `json:"plot,omitempty"`
	Tagline       string                  `json:"tagline,omitempty"`
	Rating        float64                 `json:"rating,omitempty"`
	Status        string                  `json:"status,omitempty"`
	TMDBID        string                  `json:"tmdb_id,omitempty"`
	IMDBID        string                  `json:"imdb_id,omitempty"`
	DoubanID      string                  `json:"douban_id,omitempty"`
	Genres        []string                `json:"genres,omitempty"`
	Tags          []string                `json:"tags,omitempty"`
	SetName       string                  `json:"set_name,omitempty"`
	Season        int                     `json:"season,omitempty"`
	HasSeason     bool                    `json:"-"`
	Episode       int                     `json:"episode,omitempty"`
	Cast          []model.MediaCastMember `json:"cast,omitempty"`
}

type xmlUniqueID struct {
	Type    string `xml:"type,attr"`
	Default bool   `xml:"default,attr,omitempty"`
	Value   string `xml:",chardata"`
}

type xmlRatingEntry struct {
	Name    string  `xml:"name,attr,omitempty"`
	Max     int     `xml:"max,attr,omitempty"`
	Default bool    `xml:"default,attr,omitempty"`
	Value   float64 `xml:"value"`
}

type xmlRatings struct {
	Ratings []xmlRatingEntry `xml:"rating"`
}

type xmlActor struct {
	Name  string `xml:"name"`
	Role  string `xml:"role,omitempty"`
	Thumb string `xml:"thumb,omitempty"`
}

// xmlSet supports both Kodi's structured <set><name>...</name></set> and legacy <set>...</set>.
type xmlSet struct {
	Name string
}

func (s *xmlSet) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var raw struct {
		Name string `xml:"name"`
		Text string `xml:",chardata"`
	}
	if err := d.DecodeElement(&raw, &start); err != nil {
		return err
	}
	if n := strings.TrimSpace(raw.Name); n != "" {
		s.Name = n
	} else {
		s.Name = strings.TrimSpace(raw.Text)
	}
	return nil
}

type xmlSetOut struct {
	Name string `xml:"name"`
}

type xmlNFODoc struct {
	XMLName       xml.Name      `xml:""`
	Title         string        `xml:"title"`
	OriginalTitle string        `xml:"originaltitle"`
	SortTitle     string        `xml:"sorttitle"`
	Year          string        `xml:"year"`
	Premiered     string        `xml:"premiered"`
	Aired         string        `xml:"aired"`
	Plot          string        `xml:"plot"`
	Outline       string        `xml:"outline"`
	Tagline       string        `xml:"tagline"`
	Rating        string        `xml:"rating"`
	Ratings       *xmlRatings   `xml:"ratings"`
	Status        string        `xml:"status"`
	UniqueIDs     []xmlUniqueID `xml:"uniqueid"`
	LegacyID      string        `xml:"id"`
	LegacyTMDBID  string        `xml:"tmdbid"`
	LegacyIMDBID  string        `xml:"imdbid"`
	LegacyDouban  string        `xml:"doubanid"`
	Genres        []string      `xml:"genre"`
	Tags          []string      `xml:"tag"`
	Set           *xmlSet       `xml:"set"`
	Season        string        `xml:"season"`
	SeasonNumber  string        `xml:"seasonnumber"`
	Episode       string        `xml:"episode"`
	Actors        []xmlActor    `xml:"actor"`
}

// FindAndReadNFO searches standard Kodi/Emby sidecar NFO locations for mediaPath and parses the first match.
// Returns os.ErrNotExist if no candidate NFO file exists.
func FindAndReadNFO(mediaPath string, itemType string) (*NFOMetadata, string, error) {
	candidates := candidateNFOPaths(mediaPath, itemType)
	for _, p := range candidates {
		fi, err := os.Stat(p)
		if err != nil || fi.IsDir() {
			continue
		}
		meta, err := ReadNFOFile(p)
		if err != nil {
			return nil, p, err
		}
		return meta, p, nil
	}
	return nil, "", os.ErrNotExist
}

func candidateNFOPaths(mediaPath, itemType string) []string {
	mediaPath = strings.TrimSpace(mediaPath)
	if mediaPath == "" {
		return nil
	}
	itemType = strings.ToLower(strings.TrimSpace(itemType))

	isDir := false
	if fi, err := os.Stat(mediaPath); err == nil {
		isDir = fi.IsDir()
	} else if filepath.Ext(mediaPath) == "" {
		isDir = true
	}

	var dir, stem string
	if isDir {
		dir = mediaPath
	} else {
		dir = filepath.Dir(mediaPath)
		stem = strings.TrimSuffix(mediaPath, filepath.Ext(mediaPath))
	}

	var raw []string
	switch itemType {
	case "episode":
		if stem != "" {
			raw = append(raw, stem+".nfo")
		}
	case "movie":
		if stem != "" {
			raw = append(raw, stem+".nfo")
		}
		raw = append(raw, filepath.Join(dir, "movie.nfo"))
	case "series", "tvshow", "tv":
		raw = append(raw, filepath.Join(dir, "tvshow.nfo"))
		if stem != "" {
			raw = append(raw, stem+".nfo")
		}
	case "season":
		raw = append(raw, filepath.Join(dir, "season.nfo"))
	default:
		if stem != "" {
			raw = append(raw, stem+".nfo")
		}
		raw = append(raw,
			filepath.Join(dir, "movie.nfo"),
			filepath.Join(dir, "tvshow.nfo"),
			filepath.Join(dir, "season.nfo"),
		)
	}

	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		clean := filepath.Clean(p)
		if !seen[clean] {
			seen[clean] = true
			out = append(out, clean)
		}
	}
	return out
}

// ReadNFOFile reads and parses an NFO XML file from disk.
func ReadNFOFile(path string) (*NFOMetadata, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxNFOBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxNFOBytes {
		return nil, fmt.Errorf("nfo file exceeds %d bytes: %s", maxNFOBytes, path)
	}
	return ParseNFO(data)
}

// ParseNFO parses raw Kodi/Emby NFO XML bytes into NFOMetadata.
func ParseNFO(data []byte) (*NFOMetadata, error) {
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, errors.New("empty nfo content")
	}

	var doc xmlNFODoc
	dec := xml.NewDecoder(bytes.NewReader(data))
	dec.Strict = false
	dec.Entity = xml.HTMLEntity
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse nfo xml: %w", err)
	}

	meta := &NFOMetadata{
		Title:         strings.TrimSpace(doc.Title),
		OriginalTitle: strings.TrimSpace(doc.OriginalTitle),
		SortTitle:     strings.TrimSpace(doc.SortTitle),
		Year:          strings.TrimSpace(doc.Year),
		Premiered:     strings.TrimSpace(doc.Premiered),
		Plot:          strings.TrimSpace(doc.Plot),
		Tagline:       strings.TrimSpace(doc.Tagline),
		Status:        strings.TrimSpace(doc.Status),
	}

	switch strings.ToLower(doc.XMLName.Local) {
	case "movie":
		meta.ItemType = "movie"
	case "tvshow":
		meta.ItemType = "series"
	case "season":
		meta.ItemType = "season"
	case "episodedetails":
		meta.ItemType = "episode"
	}

	if meta.Premiered == "" {
		meta.Premiered = strings.TrimSpace(doc.Aired)
	}
	if meta.Year == "" && len(meta.Premiered) >= 4 {
		if _, err := strconv.Atoi(meta.Premiered[:4]); err == nil {
			meta.Year = meta.Premiered[:4]
		}
	}
	if meta.Plot == "" {
		meta.Plot = strings.TrimSpace(doc.Outline)
	}

	// Parse rating: prefer <ratings> default entry, then first <ratings> entry, then legacy <rating>.
	if doc.Ratings != nil && len(doc.Ratings.Ratings) > 0 {
		for _, r := range doc.Ratings.Ratings {
			if r.Default && r.Value > 0 {
				meta.Rating = r.Value
				break
			}
		}
		if meta.Rating == 0 {
			for _, r := range doc.Ratings.Ratings {
				if r.Value > 0 {
					meta.Rating = r.Value
					break
				}
			}
		}
	}
	if meta.Rating == 0 && strings.TrimSpace(doc.Rating) != "" {
		if v, err := strconv.ParseFloat(strings.TrimSpace(doc.Rating), 64); err == nil && v > 0 {
			meta.Rating = v
		}
	}

	// Parse unique IDs + legacy ID fallbacks.
	for _, uid := range doc.UniqueIDs {
		val := strings.TrimSpace(uid.Value)
		if val == "" {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(uid.Type)) {
		case "tmdb", "themoviedb":
			if meta.TMDBID == "" {
				meta.TMDBID = val
			}
		case "imdb":
			if meta.IMDBID == "" {
				meta.IMDBID = val
			}
		case "douban":
			if meta.DoubanID == "" {
				meta.DoubanID = val
			}
		}
	}
	if meta.TMDBID == "" {
		meta.TMDBID = strings.TrimSpace(doc.LegacyTMDBID)
	}
	if meta.IMDBID == "" {
		meta.IMDBID = strings.TrimSpace(doc.LegacyIMDBID)
	}
	if meta.IMDBID == "" {
		if id := strings.TrimSpace(doc.LegacyID); strings.HasPrefix(strings.ToLower(id), "tt") {
			meta.IMDBID = id
		}
	}
	if meta.DoubanID == "" {
		meta.DoubanID = strings.TrimSpace(doc.LegacyDouban)
	}

	meta.Genres = compactCleanStrings(doc.Genres)
	meta.Tags = compactCleanStrings(doc.Tags)
	if doc.Set != nil && doc.Set.Name != "" {
		meta.SetName = doc.Set.Name
	}

	seasonStr := strings.TrimSpace(doc.Season)
	if seasonStr == "" {
		seasonStr = strings.TrimSpace(doc.SeasonNumber)
	}
	if seasonStr != "" {
		if n, err := strconv.Atoi(seasonStr); err == nil {
			meta.Season = n
			meta.HasSeason = true
		}
	}
	if epStr := strings.TrimSpace(doc.Episode); epStr != "" {
		if n, err := strconv.Atoi(epStr); err == nil {
			meta.Episode = n
		}
	}

	for _, a := range doc.Actors {
		name := strings.TrimSpace(a.Name)
		if name == "" {
			continue
		}
		meta.Cast = append(meta.Cast, model.MediaCastMember{
			Name:        name,
			Character:   strings.TrimSpace(a.Role),
			ProfilePath: strings.TrimSpace(a.Thumb),
		})
	}
	return meta, nil
}

func compactCleanStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	var out []string
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

// ---------- Atomic Kodi NFO Writers ----------

type xmlMovieOut struct {
	XMLName       xml.Name      `xml:"movie"`
	Title         string        `xml:"title,omitempty"`
	OriginalTitle string        `xml:"originaltitle,omitempty"`
	SortTitle     string        `xml:"sorttitle,omitempty"`
	Year          string        `xml:"year,omitempty"`
	Premiered     string        `xml:"premiered,omitempty"`
	Plot          string        `xml:"plot,omitempty"`
	Tagline       string        `xml:"tagline,omitempty"`
	Rating        float64       `xml:"rating,omitempty"`
	Ratings       *xmlRatings   `xml:"ratings,omitempty"`
	UniqueIDs     []xmlUniqueID `xml:"uniqueid,omitempty"`
	TMDBID        string        `xml:"tmdbid,omitempty"`
	IMDBID        string        `xml:"imdbid,omitempty"`
	DoubanID      string        `xml:"doubanid,omitempty"`
	Genres        []string      `xml:"genre,omitempty"`
	Tags          []string      `xml:"tag,omitempty"`
	Set           *xmlSetOut    `xml:"set,omitempty"`
	Actors        []xmlActor    `xml:"actor,omitempty"`
}

type xmlTVShowOut struct {
	XMLName       xml.Name      `xml:"tvshow"`
	Title         string        `xml:"title,omitempty"`
	OriginalTitle string        `xml:"originaltitle,omitempty"`
	SortTitle     string        `xml:"sorttitle,omitempty"`
	Year          string        `xml:"year,omitempty"`
	Premiered     string        `xml:"premiered,omitempty"`
	Plot          string        `xml:"plot,omitempty"`
	Tagline       string        `xml:"tagline,omitempty"`
	Rating        float64       `xml:"rating,omitempty"`
	Ratings       *xmlRatings   `xml:"ratings,omitempty"`
	Status        string        `xml:"status,omitempty"`
	UniqueIDs     []xmlUniqueID `xml:"uniqueid,omitempty"`
	TMDBID        string        `xml:"tmdbid,omitempty"`
	IMDBID        string        `xml:"imdbid,omitempty"`
	DoubanID      string        `xml:"doubanid,omitempty"`
	Genres        []string      `xml:"genre,omitempty"`
	Tags          []string      `xml:"tag,omitempty"`
	Actors        []xmlActor    `xml:"actor,omitempty"`
}

type xmlSeasonOut struct {
	XMLName      xml.Name `xml:"season"`
	Title        string   `xml:"title,omitempty"`
	SortTitle    string   `xml:"sorttitle,omitempty"`
	Year         string   `xml:"year,omitempty"`
	Premiered    string   `xml:"premiered,omitempty"`
	Plot         string   `xml:"plot,omitempty"`
	SeasonNumber int      `xml:"seasonnumber"`
}

type xmlEpisodeOut struct {
	XMLName       xml.Name      `xml:"episodedetails"`
	Title         string        `xml:"title,omitempty"`
	OriginalTitle string        `xml:"originaltitle,omitempty"`
	Season        int           `xml:"season"`
	Episode       int           `xml:"episode"`
	Aired         string        `xml:"aired,omitempty"`
	Year          string        `xml:"year,omitempty"`
	Plot          string        `xml:"plot,omitempty"`
	Rating        float64       `xml:"rating,omitempty"`
	Ratings       *xmlRatings   `xml:"ratings,omitempty"`
	UniqueIDs     []xmlUniqueID `xml:"uniqueid,omitempty"`
	TMDBID        string        `xml:"tmdbid,omitempty"`
	IMDBID        string        `xml:"imdbid,omitempty"`
	Actors        []xmlActor    `xml:"actor,omitempty"`
}

func buildUniqueIDs(meta NFOMetadata) []xmlUniqueID {
	var ids []xmlUniqueID
	if v := strings.TrimSpace(meta.TMDBID); v != "" {
		ids = append(ids, xmlUniqueID{Type: "tmdb", Default: true, Value: v})
	}
	if v := strings.TrimSpace(meta.IMDBID); v != "" {
		ids = append(ids, xmlUniqueID{Type: "imdb", Default: len(ids) == 0, Value: v})
	}
	if v := strings.TrimSpace(meta.DoubanID); v != "" {
		ids = append(ids, xmlUniqueID{Type: "douban", Default: len(ids) == 0, Value: v})
	}
	return ids
}

func buildRatings(rating float64) *xmlRatings {
	if rating <= 0 {
		return nil
	}
	return &xmlRatings{
		Ratings: []xmlRatingEntry{
			{Name: "themoviedb", Max: 10, Default: true, Value: rating},
		},
	}
}

func buildActors(cast []model.MediaCastMember) []xmlActor {
	if len(cast) == 0 {
		return nil
	}
	out := make([]xmlActor, 0, len(cast))
	for _, c := range cast {
		if name := strings.TrimSpace(c.Name); name != "" {
			out = append(out, xmlActor{
				Name:  name,
				Role:  strings.TrimSpace(c.Character),
				Thumb: strings.TrimSpace(c.ProfilePath),
			})
		}
	}
	return out
}

// WriteMovieNFO writes a Kodi-compatible <movie> NFO file atomically.
func WriteMovieNFO(path string, meta NFOMetadata) error {
	var setOut *xmlSetOut
	if s := strings.TrimSpace(meta.SetName); s != "" {
		setOut = &xmlSetOut{Name: s}
	}
	doc := xmlMovieOut{
		Title:         strings.TrimSpace(meta.Title),
		OriginalTitle: strings.TrimSpace(meta.OriginalTitle),
		SortTitle:     strings.TrimSpace(meta.SortTitle),
		Year:          strings.TrimSpace(meta.Year),
		Premiered:     strings.TrimSpace(meta.Premiered),
		Plot:          strings.TrimSpace(meta.Plot),
		Tagline:       strings.TrimSpace(meta.Tagline),
		Rating:        meta.Rating,
		Ratings:       buildRatings(meta.Rating),
		UniqueIDs:     buildUniqueIDs(meta),
		TMDBID:        strings.TrimSpace(meta.TMDBID),
		IMDBID:        strings.TrimSpace(meta.IMDBID),
		DoubanID:      strings.TrimSpace(meta.DoubanID),
		Genres:        compactCleanStrings(meta.Genres),
		Tags:          compactCleanStrings(meta.Tags),
		Set:           setOut,
		Actors:        buildActors(meta.Cast),
	}
	return writeXMLAtomically(path, doc)
}

// WriteTVShowNFO writes a Kodi-compatible <tvshow> NFO file atomically.
func WriteTVShowNFO(path string, meta NFOMetadata) error {
	doc := xmlTVShowOut{
		Title:         strings.TrimSpace(meta.Title),
		OriginalTitle: strings.TrimSpace(meta.OriginalTitle),
		SortTitle:     strings.TrimSpace(meta.SortTitle),
		Year:          strings.TrimSpace(meta.Year),
		Premiered:     strings.TrimSpace(meta.Premiered),
		Plot:          strings.TrimSpace(meta.Plot),
		Tagline:       strings.TrimSpace(meta.Tagline),
		Rating:        meta.Rating,
		Ratings:       buildRatings(meta.Rating),
		Status:        strings.TrimSpace(meta.Status),
		UniqueIDs:     buildUniqueIDs(meta),
		TMDBID:        strings.TrimSpace(meta.TMDBID),
		IMDBID:        strings.TrimSpace(meta.IMDBID),
		DoubanID:      strings.TrimSpace(meta.DoubanID),
		Genres:        compactCleanStrings(meta.Genres),
		Tags:          compactCleanStrings(meta.Tags),
		Actors:        buildActors(meta.Cast),
	}
	return writeXMLAtomically(path, doc)
}

// WriteSeasonNFO writes a Kodi-compatible <season> NFO file atomically.
func WriteSeasonNFO(path string, meta NFOMetadata) error {
	doc := xmlSeasonOut{
		Title:        strings.TrimSpace(meta.Title),
		SortTitle:    strings.TrimSpace(meta.SortTitle),
		Year:         strings.TrimSpace(meta.Year),
		Premiered:    strings.TrimSpace(meta.Premiered),
		Plot:         strings.TrimSpace(meta.Plot),
		SeasonNumber: meta.Season,
	}
	return writeXMLAtomically(path, doc)
}

// WriteEpisodeNFO writes a Kodi-compatible <episodedetails> NFO file atomically.
func WriteEpisodeNFO(path string, meta NFOMetadata) error {
	doc := xmlEpisodeOut{
		Title:         strings.TrimSpace(meta.Title),
		OriginalTitle: strings.TrimSpace(meta.OriginalTitle),
		Season:        meta.Season,
		Episode:       meta.Episode,
		Aired:         strings.TrimSpace(meta.Premiered),
		Year:          strings.TrimSpace(meta.Year),
		Plot:          strings.TrimSpace(meta.Plot),
		Rating:        meta.Rating,
		Ratings:       buildRatings(meta.Rating),
		UniqueIDs:     buildUniqueIDs(meta),
		TMDBID:        strings.TrimSpace(meta.TMDBID),
		IMDBID:        strings.TrimSpace(meta.IMDBID),
		Actors:        buildActors(meta.Cast),
	}
	return writeXMLAtomically(path, doc)
}

const xmlFileHeader = "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n"

func writeXMLAtomically(path string, v any) error {
	body, err := xml.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal nfo xml: %w", err)
	}
	var buf bytes.Buffer
	buf.Grow(len(xmlFileHeader) + len(body) + 1)
	buf.WriteString(xmlFileHeader)
	buf.Write(body)
	buf.WriteByte('\n')

	// Skip temp-create + fsync + rename when the on-disk NFO already matches byte-for-byte.
	if fi, sErr := os.Stat(path); sErr == nil && fi.Mode().IsRegular() && fi.Size() == int64(buf.Len()) {
		if existing, rErr := os.ReadFile(path); rErr == nil && bytes.Equal(existing, buf.Bytes()) {
			return nil
		}
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir nfo dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".nfo-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp nfo: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp nfo: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp nfo: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp nfo: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		return fmt.Errorf("chmod temp nfo: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp nfo: %w", err)
	}
	cleanup = false
	return nil
}

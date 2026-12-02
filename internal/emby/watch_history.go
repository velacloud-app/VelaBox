package emby

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"velabox/internal/model"
)

type embyUserDataDTO struct {
	Played                bool   `json:"Played"`
	PlayCount             int    `json:"PlayCount"`
	PlaybackPositionTicks int64  `json:"PlaybackPositionTicks"`
	IsFavorite            bool   `json:"IsFavorite"`
	LastPlayedDate        string `json:"LastPlayedDate"`
}

type embyWatchItemDTO struct {
	ID                string            `json:"Id"`
	Name              string            `json:"Name"`
	OriginalTitle     string            `json:"OriginalTitle"`
	Type              string            `json:"Type"`
	SeriesID          string            `json:"SeriesId"`
	SeriesName        string            `json:"SeriesName"`
	ProductionYear    int               `json:"ProductionYear"`
	Path              string            `json:"Path"`
	RunTimeTicks      int64             `json:"RunTimeTicks"`
	ProviderIDs       map[string]string `json:"ProviderIds"`
	ParentIndexNumber *int              `json:"ParentIndexNumber"`
	IndexNumber       *int              `json:"IndexNumber"`
	UserData          *embyUserDataDTO  `json:"UserData"`
}

type embyWatchItemsResp struct {
	Items            []embyWatchItemDTO `json:"Items"`
	TotalRecordCount int                `json:"TotalRecordCount"`
}

// ListUsers returns all users configured on the Emby server.
func (c *Client) ListUsers(ctx context.Context) ([]model.EmbyUserInfo, error) {
	var users []embyUser
	if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/Users", nil, nil, &users); err != nil {
		return nil, err
	}
	out := make([]model.EmbyUserInfo, 0, len(users))
	for _, u := range users {
		id := strings.TrimSpace(u.ID)
		if id == "" {
			continue
		}
		out = append(out, model.EmbyUserInfo{
			ID:              id,
			Name:            strings.TrimSpace(u.Name),
			IsAdministrator: u.Policy.IsAdministrator,
		})
	}
	return out, nil
}

// FetchUserWatchHistory retrieves all played, resumable (in-progress), and favorited movies,
// episodes, videos, and series for userID (or the configured/administrator Emby user when empty).
// Note: Emby's Filters parameter acts as logical AND, so played, resumable, and favorite items
// are queried in separate passes and deduplicated by Emby item ID.
func (c *Client) FetchUserWatchHistory(ctx context.Context, userID string) (*model.EmbyUserWatchHistory, error) {
	target := strings.TrimSpace(userID)
	resolvedID := target
	resolvedName := ""

	users, usersErr := c.ListUsers(ctx)
	if target == "" {
		uid, err := c.GetAdminUserID(ctx)
		if err != nil {
			return nil, err
		}
		resolvedID = uid
	}
	if usersErr == nil && len(users) > 0 {
		matchedByID := false
		for _, u := range users {
			if u.ID == resolvedID {
				resolvedName = u.Name
				matchedByID = true
				break
			}
		}
		// Allow passing an Emby username as a convenience when no exact ID matched.
		if !matchedByID && target != "" {
			for _, u := range users {
				if strings.EqualFold(u.Name, target) {
					resolvedID = u.ID
					resolvedName = u.Name
					break
				}
			}
		}
	}

	type filterPass struct {
		filter string
		types  string
	}
	passes := []filterPass{
		{filter: "IsPlayed", types: "Movie,Episode,Video,Series"},
		{filter: "IsResumable", types: "Movie,Episode,Video"},
		{filter: "IsFavorite", types: "Movie,Episode,Video,Series"},
	}

	const pageSize = 500
	endpoint := fmt.Sprintf("/emby/Users/%s/Items", url.PathEscape(resolvedID))
	byID := make(map[string]model.EmbyWatchRecord)
	order := make([]string, 0, 256)

	for _, pass := range passes {
		startIndex := 0
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			q := url.Values{}
			q.Set("Recursive", "true")
			q.Set("IncludeItemTypes", pass.types)
			q.Set("Filters", pass.filter)
			q.Set("EnableUserData", "true")
			q.Set("Fields", "Path,ProviderIds,RunTimeTicks,UserData,SeriesId,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear,OriginalTitle")
			q.Set("StartIndex", strconv.Itoa(startIndex))
			q.Set("Limit", strconv.Itoa(pageSize))

			var page embyWatchItemsResp
			if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &page); err != nil {
				return nil, err
			}
			for _, raw := range page.Items {
				rec, ok := convertEmbyWatchItem(raw)
				if !ok {
					continue
				}
				if prev, exists := byID[rec.EmbyItemID]; exists {
					byID[rec.EmbyItemID] = mergeDuplicateEmbyWatchRecord(prev, rec)
				} else {
					byID[rec.EmbyItemID] = rec
					order = append(order, rec.EmbyItemID)
				}
			}
			if len(page.Items) == 0 || page.TotalRecordCount <= 0 || startIndex+len(page.Items) >= page.TotalRecordCount {
				break
			}
			startIndex += len(page.Items)
		}
	}

	// Enrich episode records with parent Series ProviderIds (TMDB/IMDb) and ProductionYear in batches
	// so episodes match reliably even when file paths differ from Emby.
	seriesIDSet := make(map[string]struct{})
	for _, id := range order {
		rec := byID[id]
		if rec.ItemType == "Episode" && rec.SeriesID != "" {
			seriesIDSet[rec.SeriesID] = struct{}{}
		}
	}
	if len(seriesIDSet) > 0 {
		seriesMeta := c.fetchEmbySeriesProviderMeta(ctx, resolvedID, seriesIDSet)
		for _, id := range order {
			rec := byID[id]
			if rec.ItemType == "Episode" && rec.SeriesID != "" {
				if sm, ok := seriesMeta[rec.SeriesID]; ok {
					rec.SeriesTMDBID = sm.tmdbID
					rec.SeriesIMDbID = sm.imdbID
					rec.SeriesYear = sm.year
					if rec.SeriesName == "" {
						rec.SeriesName = sm.name
					}
					byID[id] = rec
				}
			}
		}
	}

	records := make([]model.EmbyWatchRecord, 0, len(order))
	for _, id := range order {
		records = append(records, byID[id])
	}
	return &model.EmbyUserWatchHistory{
		UserID:   resolvedID,
		UserName: resolvedName,
		Records:  records,
	}, nil
}

type embySeriesMeta struct {
	name   string
	tmdbID string
	imdbID string
	year   string
}

func (c *Client) fetchEmbySeriesProviderMeta(ctx context.Context, userID string, seriesIDs map[string]struct{}) map[string]embySeriesMeta {
	out := make(map[string]embySeriesMeta, len(seriesIDs))
	ids := make([]string, 0, len(seriesIDs))
	for id := range seriesIDs {
		ids = append(ids, id)
	}
	const chunkSize = 100
	endpoint := fmt.Sprintf("/emby/Users/%s/Items", url.PathEscape(userID))
	for start := 0; start < len(ids); start += chunkSize {
		if ctx.Err() != nil {
			break
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		q := url.Values{}
		q.Set("Ids", strings.Join(ids[start:end], ","))
		q.Set("Fields", "ProviderIds,ProductionYear,OriginalTitle")
		var page embyWatchItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &page); err != nil {
			continue
		}
		for _, it := range page.Items {
			id := strings.TrimSpace(it.ID)
			if id == "" {
				continue
			}
			yr := ""
			if it.ProductionYear > 0 {
				yr = strconv.Itoa(it.ProductionYear)
			}
			out[id] = embySeriesMeta{
				name:   strings.TrimSpace(it.Name),
				tmdbID: providerID(it.ProviderIDs, "Tmdb"),
				imdbID: providerID(it.ProviderIDs, "Imdb"),
				year:   yr,
			}
		}
	}
	return out
}

func convertEmbyWatchItem(raw embyWatchItemDTO) (model.EmbyWatchRecord, bool) {
	id := strings.TrimSpace(raw.ID)
	if id == "" {
		return model.EmbyWatchRecord{}, false
	}
	itemType := strings.TrimSpace(raw.Type)
	switch itemType {
	case "Movie", "Episode", "Video", "Series":
	default:
		return model.EmbyWatchRecord{}, false
	}

	var (
		watched    bool
		playCount  int
		posMS      int64
		favorited  bool
		lastPlayed *time.Time
	)
	if raw.UserData != nil {
		watched = raw.UserData.Played
		playCount = raw.UserData.PlayCount
		if raw.UserData.PlaybackPositionTicks > 0 {
			posMS = raw.UserData.PlaybackPositionTicks / 10_000
		}
		favorited = raw.UserData.IsFavorite
		if lp := parseEmbyTimestamp(raw.UserData.LastPlayedDate); lp != nil {
			lastPlayed = lp
		}
	}
	if watched && playCount <= 0 {
		playCount = 1
	}
	// Skip items with no watch/progress/favorite state at all.
	if !watched && posMS <= 0 && !favorited {
		return model.EmbyWatchRecord{}, false
	}

	var durMS int64
	if raw.RunTimeTicks > 0 {
		durMS = raw.RunTimeTicks / 10_000
	}
	yr := ""
	if raw.ProductionYear > 0 {
		yr = strconv.Itoa(raw.ProductionYear)
	}
	seasonNum := 0
	if raw.ParentIndexNumber != nil && *raw.ParentIndexNumber >= 0 {
		seasonNum = *raw.ParentIndexNumber
	}
	epNum := 0
	if raw.IndexNumber != nil && *raw.IndexNumber >= 0 {
		epNum = *raw.IndexNumber
	}

	return model.EmbyWatchRecord{
		EmbyItemID:    id,
		ItemType:      itemType,
		Name:          strings.TrimSpace(raw.Name),
		OriginalTitle: strings.TrimSpace(raw.OriginalTitle),
		Year:          yr,
		Path:          strings.TrimSpace(raw.Path),
		TMDBID:        providerID(raw.ProviderIDs, "Tmdb"),
		IMDbID:        providerID(raw.ProviderIDs, "Imdb"),
		SeriesID:      strings.TrimSpace(raw.SeriesID),
		SeriesName:    strings.TrimSpace(raw.SeriesName),
		SeasonNumber:  seasonNum,
		EpisodeNumber: epNum,
		Watched:       watched,
		PlayCount:     playCount,
		PositionMS:    posMS,
		DurationMS:    durMS,
		Favorited:     favorited,
		LastPlayedAt:  lastPlayed,
	}, true
}

func mergeDuplicateEmbyWatchRecord(a, b model.EmbyWatchRecord) model.EmbyWatchRecord {
	out := a
	out.Watched = a.Watched || b.Watched
	out.Favorited = a.Favorited || b.Favorited
	if b.PlayCount > out.PlayCount {
		out.PlayCount = b.PlayCount
	}
	if out.Watched && out.PlayCount <= 0 {
		out.PlayCount = 1
	}
	if b.PositionMS > out.PositionMS {
		out.PositionMS = b.PositionMS
	}
	if out.DurationMS <= 0 && b.DurationMS > 0 {
		out.DurationMS = b.DurationMS
	}
	if out.Path == "" {
		out.Path = b.Path
	}
	if out.TMDBID == "" {
		out.TMDBID = b.TMDBID
	}
	if out.IMDbID == "" {
		out.IMDbID = b.IMDbID
	}
	if out.LastPlayedAt == nil || (b.LastPlayedAt != nil && b.LastPlayedAt.After(*out.LastPlayedAt)) {
		out.LastPlayedAt = b.LastPlayedAt
	}
	return out
}

func parseEmbyTimestamp(raw string) *time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.9999999",
		"2006-01-02T15:04:05",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			u := t.UTC()
			return &u
		}
	}
	return nil
}

package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"path/filepath"
	"strings"

	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/download"
	"velabox/internal/emby"
	"velabox/internal/embyaudit"
	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/qb"
	"velabox/internal/server"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

// --- Server Adapter: *media.Service + *store.Store -> server.MediaService ---

type serverMediaAdapter struct {
	svc *media.Service
	st  *store.Store
}

func (a *serverMediaAdapter) GetHub(ctx context.Context, profileID string) (*model.MediaHubResponse, error) {
	return a.svc.GetHub(ctx, profileID)
}

func (a *serverMediaAdapter) Capabilities() model.MediaCapabilities {
	return a.svc.Capabilities()
}

func (a *serverMediaAdapter) RefreshCapabilities() model.MediaCapabilities {
	return a.svc.RefreshCapabilities()
}

func (a *serverMediaAdapter) ListLibraries() ([]model.MediaLibrary, error) {
	if a.svc != nil {
		return a.svc.ListLibraries()
	}
	if a.st == nil {
		return nil, errors.New("media store unavailable")
	}
	return a.st.ListMediaLibraries()
}

func (a *serverMediaAdapter) QueryItems(q store.MediaItemQuery) ([]model.MediaItem, int, error) {
	return a.svc.QueryItems(q)
}

func (a *serverMediaAdapter) GetDetail(ctx context.Context, itemID, profileID, baseURL string) (*model.MediaDetailResponse, error) {
	return a.svc.GetDetail(ctx, itemID, profileID, baseURL)
}

func (a *serverMediaAdapter) BuildPlayInfo(ctx context.Context, itemID, fileID, profileID, baseURL string) (*model.MediaPlayInfo, error) {
	return a.svc.BuildPlayInfo(ctx, itemID, fileID, profileID, baseURL)
}

func (a *serverMediaAdapter) BuildVelaPlayQueue(ctx context.Context, itemID, profileID, baseURL string) (*model.VelaPlayQueueResponse, error) {
	return a.svc.BuildVelaPlayQueue(ctx, itemID, profileID, baseURL)
}

func (a *serverMediaAdapter) SetWatchFlags(profileID, itemID string, watched, favorited, inWatchlist, keepForever *bool) (*model.MediaWatchState, error) {
	return a.svc.SetWatchFlags(profileID, itemID, watched, favorited, inWatchlist, keepForever)
}

func (a *serverMediaAdapter) SaveMarker(itemID, kind string, startMS, endMS int64, applyToSeries bool) ([]model.MediaMarker, error) {
	return a.svc.SaveMarker(itemID, kind, startMS, endMS, applyToSeries)
}

func (a *serverMediaAdapter) HydrateItem(ctx context.Context, itemID string) (*model.MediaItem, error) {
	return a.svc.HydrateItem(ctx, itemID)
}

func (a *serverMediaAdapter) RecordProgress(profileID, itemID, fileID string, positionMS, durationMS int64, event string) (*model.MediaWatchState, error) {
	return a.svc.RecordProgress(profileID, itemID, fileID, positionMS, durationMS, event)
}

func (a *serverMediaAdapter) ScanAll(ctx context.Context, hydrate bool) (model.MediaScanStatus, error) {
	return a.svc.ScanAll(ctx, hydrate)
}

func (a *serverMediaAdapter) ScanAllWithOptions(ctx context.Context, hydrate, force bool) (model.MediaScanStatus, error) {
	return a.svc.ScanAllWithOptions(ctx, hydrate, force)
}

func (a *serverMediaAdapter) StartScanAsync(hydrate bool) (model.MediaScanStatus, error) {
	return a.svc.StartScanAsync(hydrate)
}

func (a *serverMediaAdapter) StartScanAsyncWithOptions(hydrate, force bool) (model.MediaScanStatus, error) {
	return a.svc.StartScanAsyncWithOptions(hydrate, force)
}

func (a *serverMediaAdapter) GetScanStatus() model.MediaScanStatus {
	return a.svc.GetScanStatus()
}

func (a *serverMediaAdapter) ReconcileDisk(ctx context.Context, triggerScanOnNew bool) (model.MediaReconcileResult, error) {
	return a.svc.ReconcileDisk(ctx, triggerScanOnNew)
}

func (a *serverMediaAdapter) ListEmbyUsers(ctx context.Context) ([]model.EmbyUserInfo, error) {
	return a.svc.ListEmbyUsers(ctx)
}

func (a *serverMediaAdapter) SyncEmbyWatchHistory(ctx context.Context, embyUserID, profileID string) (*model.EmbyWatchSyncResult, error) {
	return a.svc.SyncEmbyWatchHistory(ctx, embyUserID, profileID)
}

func (a *serverMediaAdapter) DeleteItem(ctx context.Context, itemID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	return a.svc.DeleteItem(ctx, itemID, opts)
}

func (a *serverMediaAdapter) DeleteFile(ctx context.Context, fileID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	return a.svc.DeleteFile(ctx, fileID, opts)
}

func (a *serverMediaAdapter) ListProfiles() ([]model.MediaProfile, error) {
	return a.svc.ListProfiles()
}

func (a *serverMediaAdapter) SaveProfile(p *model.MediaProfile) error {
	saved, err := a.svc.SaveProfile(p)
	if err != nil {
		return err
	}
	if saved != nil && p != nil {
		*p = *saved
	}
	return nil
}

func (a *serverMediaAdapter) DeleteProfile(id string) error {
	return a.svc.DeleteProfile(id)
}

func (a *serverMediaAdapter) ListCollections(profileID string) ([]model.MediaCollection, error) {
	return a.svc.ListCollections(profileID)
}

func (a *serverMediaAdapter) GetCollection(id, profileID string) (*model.MediaCollection, error) {
	return a.svc.GetCollection(id, profileID)
}

func (a *serverMediaAdapter) SaveCollection(c *model.MediaCollection, itemIDs []string) (*model.MediaCollection, error) {
	return a.svc.SaveCollection(c, itemIDs)
}

func (a *serverMediaAdapter) AddItemToCollection(collectionID, itemID string) error {
	return a.svc.AddItemToCollection(collectionID, itemID)
}

func (a *serverMediaAdapter) DeleteCollection(id string) error {
	return a.svc.DeleteCollection(id)
}

func (a *serverMediaAdapter) GetStats(profileID string) (model.MediaStats, error) {
	if a.svc != nil {
		return a.svc.GetStats(profileID)
	}
	if a.st == nil {
		return model.MediaStats{}, errors.New("media store unavailable")
	}
	pid := strings.TrimSpace(profileID)
	if pid == "" {
		pid = "default"
	}
	return a.st.GetMediaStats(pid)
}

func (a *serverMediaAdapter) VerifyStreamToken(token, fileID string) (string, bool) {
	return a.svc.VerifyStreamToken(token, fileID)
}

func (a *serverMediaAdapter) VerifyScopeToken(token, scope, id string) bool {
	return a.svc.VerifyScopeToken(token, scope, id)
}

func (a *serverMediaAdapter) SignScopeToken(scope, id string) string {
	return a.svc.SignScopeToken(scope, id)
}

func (a *serverMediaAdapter) SessionBelongsToFile(sessionID, fileID string) bool {
	return a.svc.SessionBelongsToFile(sessionID, fileID)
}

func (a *serverMediaAdapter) FileBelongsToItem(fileID, itemID string) bool {
	return a.svc.FileBelongsToItem(fileID, itemID)
}

func (a *serverMediaAdapter) VerifySubtitleStreamToken(token, subID string) bool {
	if a.st == nil || a.svc == nil {
		return false
	}
	sub, err := a.st.GetMediaSubtitle(strings.TrimSpace(subID))
	if err != nil || sub == nil || strings.TrimSpace(sub.FileID) == "" {
		return false
	}
	_, ok := a.svc.VerifyStreamToken(token, sub.FileID)
	return ok
}

func (a *serverMediaAdapter) ServeDirectStream(w http.ResponseWriter, r *http.Request, fileID string) {
	a.svc.ServeDirectStream(w, r, fileID)
}

func (a *serverMediaAdapter) ServeRemuxStream(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, startSec float64) {
	a.svc.ServeRemuxStream(w, r, fileID, audioIndex, startSec)
}

func (a *serverMediaAdapter) ServeHLSPlaylist(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, token string) {
	a.svc.ServeHLSPlaylist(w, r, fileID, audioIndex, token)
}

func (a *serverMediaAdapter) ServeHLSSegment(w http.ResponseWriter, r *http.Request, sessionID, filename string) {
	a.svc.ServeHLSSegment(w, r, sessionID, filename)
}

func (a *serverMediaAdapter) ServeSubtitleVTT(w http.ResponseWriter, r *http.Request, subID string, offsetMS int64) {
	a.svc.ServeSubtitleVTT(w, r, subID, offsetMS)
}

func (a *serverMediaAdapter) ServeSubtitleRaw(w http.ResponseWriter, r *http.Request, subID string) {
	a.svc.ServeSubtitleRaw(w, r, subID)
}

func (a *serverMediaAdapter) ServeArtwork(w http.ResponseWriter, r *http.Request, itemID, kind, size string) {
	a.svc.ServeArtwork(w, r, itemID, kind, size)
}

func (a *serverMediaAdapter) ServeM3UPlaylist(w http.ResponseWriter, r *http.Request, itemID, fileID, baseURL, profileID string) {
	a.svc.ServeM3UPlaylist(w, r, itemID, fileID, baseURL, profileID)
}

// --- Hybrid Emby / Built-in VelaCinema LocalCatalog Bridge ---

// hybridLibraryAdapter routes library queries, syncing, tagging, and refreshes to an external
// Emby server when configured (Emby.Enabled && Emby.APIKey != ""), and seamlessly falls back
// to VelaCinema's built-in LocalCatalog when Media.Enabled is true so subscribe, organizer,
// embyaudit, and /api/v1/emby/* operate 100% Emby-free.
type hybridLibraryAdapter struct {
	cfgMgr *config.Manager
	st     *store.Store
	emby   *emby.Client
	media  *media.Service
}

func (h *hybridLibraryAdapter) useExternalEmby() bool {
	if h == nil || h.emby == nil {
		return false
	}
	if h.cfgMgr == nil {
		return true
	}
	cfg := h.cfgMgr.ReadOnly()
	return cfg.Emby.Enabled && strings.TrimSpace(cfg.Emby.APIKey) != ""
}

func (h *hybridLibraryAdapter) useLocalMedia() bool {
	if h == nil || h.media == nil {
		return false
	}
	if h.cfgMgr == nil {
		return true
	}
	return h.cfgMgr.ReadOnly().Media.Enabled
}

var errMediaLibraryDisabled = errors.New("媒体库未启用（请在系统配置中开启内置影院或外部兼容服务）")

func (h *hybridLibraryAdapter) TestConnection(ctx context.Context) (string, error) {
	if h.useExternalEmby() {
		return h.emby.TestConnection(ctx)
	}
	if h.useLocalMedia() {
		return "VelaCinema (内置媒体中心)", nil
	}
	return "", errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	if h.useExternalEmby() {
		return h.emby.GetCounts(ctx)
	}
	if h.useLocalMedia() {
		return h.media.Catalog().GetCounts()
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error) {
	if h.useExternalEmby() {
		return h.emby.GetLibraries(ctx)
	}
	if h.useLocalMedia() {
		return h.media.Catalog().GetLibraries()
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	if h.useExternalEmby() {
		return h.emby.SyncLibrary(ctx, st)
	}
	if h.useLocalMedia() {
		scanStatus, err := h.media.ScanAll(ctx, false)
		if err != nil && !errors.Is(err, media.ErrScanAlreadyRunning) {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			log.Printf("[HybridCatalog] local media scan completed with warnings: %v", err)
		}
		items, err := h.media.Catalog().ListCatalogItems()
		if err != nil {
			return nil, err
		}
		targetStore := st
		if targetStore == nil {
			targetStore = h.st
		}
		// ScanAll already mirrored emby_items when mutations occurred on h.st; only write
		// when targeting a different store or when emby_items is out of sync/empty.
		needReplace := targetStore != nil && (targetStore != h.st || (scanStatus.AddedItems == 0 && scanStatus.UpdatedItems == 0 && scanStatus.MissingFiles == 0))
		if needReplace && targetStore == h.st {
			if existing, cErr := targetStore.ListEmbyItems("", 1); cErr == nil && len(existing) > 0 && len(items) > 0 {
				needReplace = false
			}
		}
		if needReplace {
			if err := targetStore.ReplaceEmbyItems(items); err != nil {
				return nil, err
			}
		}
		return items, nil
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) ExistsMovie(ctx context.Context, title, year, tmdbID string) (bool, error) {
	if h.useExternalEmby() {
		return h.emby.ExistsMovie(ctx, title, year, tmdbID)
	}
	if h.useLocalMedia() {
		exists, _, err := h.media.Catalog().ExistsMovie(tmdbID, title, year)
		return exists, err
	}
	return false, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) MissingEpisodes(ctx context.Context, title, year, tmdbID string, season, totalEpisodes int) ([]int, error) {
	if h.useExternalEmby() {
		return h.emby.MissingEpisodes(ctx, title, year, tmdbID, season, totalEpisodes)
	}
	if h.useLocalMedia() {
		missing, _, err := h.media.Catalog().MissingEpisodes(tmdbID, title, season, totalEpisodes, 1)
		return missing, err
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) FetchLibraryExtraVideos(ctx context.Context) ([]model.EmbyItem, error) {
	if h.useExternalEmby() {
		return h.emby.FetchLibraryExtraVideos(ctx)
	}
	if h.useLocalMedia() {
		return h.media.Catalog().FetchExtraVideos()
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) AddItemTags(ctx context.Context, itemID string, newTags []string) ([]string, error) {
	if h.useExternalEmby() {
		return h.emby.AddItemTags(ctx, itemID, newTags)
	}
	if h.useLocalMedia() {
		if err := h.media.Catalog().AddItemTags(itemID, newTags); err != nil {
			return nil, err
		}
		if h.st != nil {
			if item, err := h.st.GetMediaItem(itemID, "default"); err == nil && item != nil {
				return append([]string(nil), item.Tags...), nil
			}
		}
		return append([]string(nil), newTags...), nil
	}
	return nil, errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) RefreshLibrary(ctx context.Context) error {
	if h.useExternalEmby() {
		return h.emby.RefreshLibrary(ctx)
	}
	if h.useLocalMedia() {
		_, err := h.media.StartScanAsync(false)
		if errors.Is(err, media.ErrScanAlreadyRunning) {
			return nil
		}
		return err
	}
	return errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) RefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) error {
	if h.useExternalEmby() {
		return h.emby.RefreshByMedia(ctx, mediaType, title, year)
	}
	if h.useLocalMedia() {
		return nil
	}
	return errMediaLibraryDisabled
}

func (h *hybridLibraryAdapter) FetchPrimaryImage(ctx context.Context, itemID string) ([]byte, string, error) {
	if h.useExternalEmby() {
		return h.emby.FetchPrimaryImage(ctx, itemID)
	}
	if h.useLocalMedia() {
		if h.st == nil || h.media == nil || h.media.Artwork() == nil {
			return nil, "", errors.New("本地媒体库海报服务暂不可用")
		}
		refs, err := h.st.GetMediaArtworkRefs(strings.TrimSpace(itemID))
		if err != nil {
			return nil, "", err
		}
		candidates := []string{refs.PosterPath, refs.ParentPoster, refs.SeriesPoster, refs.StillPath}
		for _, raw := range candidates {
			ref := strings.TrimSpace(raw)
			if ref == "" {
				continue
			}
			if data, ct, _, _, rErr := h.media.Artwork().ResolveRefWithETag(ctx, ref, "w500", ""); rErr == nil && len(data) > 0 {
				return data, ct, nil
			}
		}
		return nil, "", errors.New("本地媒体库未找到主海报")
	}
	return nil, "", errMediaLibraryDisabled
}

// --- Organizer Space Guard Adapter ---

type organizerSpaceGuardAdapter struct {
	sg     *storage.SpaceGuard
	cfgMgr *config.Manager
}

func (a *organizerSpaceGuardAdapter) EnsureSpaceBeforeOrganize(ctx context.Context, targetPaths ...string) error {
	if a == nil || a.sg == nil {
		return nil
	}
	trigger := 96.0
	if a.cfgMgr != nil {
		sgCfg := a.cfgMgr.ReadOnly().StorageGuard
		if !sgCfg.Enabled {
			return nil
		}
		if sgCfg.TriggerPercent > 0 && sgCfg.TriggerPercent <= 99.5 {
			trigger = sgCfg.TriggerPercent
		}
	}

	needsCleanup := false
	if len(targetPaths) == 0 {
		for _, m := range a.sg.InspectMounts() {
			if m.UsedPercent > trigger {
				needsCleanup = true
				break
			}
		}
	} else {
		seenDev := make(map[uint64]bool, len(targetPaths))
		for _, p := range targetPaths {
			u, ok := statPathOrAncestor(p)
			if !ok || seenDev[u.DeviceID] {
				continue
			}
			seenDev[u.DeviceID] = true
			if u.UsedPercent > trigger {
				needsCleanup = true
				break
			}
		}
	}

	if !needsCleanup {
		return nil
	}
	_, err := a.sg.RunCheck(ctx, "pre_organize", false)
	if errors.Is(err, storage.ErrAlreadyRunning) {
		return nil
	}
	return err
}

func (a *organizerSpaceGuardAdapter) IsMountCircuitOpen(path string) bool {
	if a == nil || a.sg == nil {
		return false
	}
	return a.sg.IsMountCircuitOpen(path)
}

func statPathOrAncestor(rawPath string) (storage.FSUsage, bool) {
	clean := strings.TrimSpace(rawPath)
	if clean == "" {
		return storage.FSUsage{}, false
	}
	clean = filepath.Clean(clean)
	if u, err := storage.StatFS(clean); err == nil {
		return u, true
	}
	cur := filepath.Dir(clean)
	for cur != "" && cur != "." && cur != string(filepath.Separator) {
		if u, err := storage.StatFS(cur); err == nil {
			return u, true
		}
		next := filepath.Dir(cur)
		if next == cur {
			break
		}
		cur = next
	}
	return storage.FSUsage{}, false
}

func collectWebDAVSymlinkRoots(cfg *config.Config) (allowed []string, denied []string) {
	if cfg == nil {
		return nil, nil
	}
	seen := make(map[string]struct{})
	addAllowed := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if clean == "" || clean == "." || clean == string(filepath.Separator) {
			return
		}
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		allowed = append(allowed, clean)
	}

	addAllowed(cfg.Organizer.MoviePath)
	addAllowed(cfg.Organizer.TVPath)
	addAllowed(cfg.Organizer.AnimePath)
	addAllowed(cfg.Organizer.EducationPath)
	addAllowed(cfg.Organizer.UnknownPath)
	for _, sd := range cfg.Organizer.SyncDirs {
		addAllowed(sd.SourceDir)
		addAllowed(sd.TargetDir)
	}
	for _, cl := range cfg.Media.CustomLibraries {
		for _, p := range cl.Paths {
			addAllowed(p)
		}
	}

	mappings := cfg.QBittorrent.PathMappings
	addDownload := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		addAllowed(p)
		if len(mappings) > 0 {
			if mapped, err := qb.MapToContainerPath(p, mappings); err == nil && strings.TrimSpace(mapped) != "" {
				addAllowed(filepath.FromSlash(mapped))
			}
		}
	}
	addDownload(cfg.Brush.DefaultSavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Movie.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.TV.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Anime.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Brush.SavePath)
	for _, pm := range mappings {
		addAllowed(pm.ContainerPath)
		addAllowed(pm.SavePath)
	}

	if dd := strings.TrimSpace(cfg.Server.DataDir); dd != "" {
		cleanDD := filepath.Clean(dd)
		if cleanDD != "" && cleanDD != "." && cleanDD != string(filepath.Separator) {
			denied = append(denied, cleanDD)
		}
	}
	return allowed, denied
}

func resolveBrushCircuitCheckPath(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	effectiveSavePath := strings.TrimSpace(cfg.Brush.DefaultSavePath)
	if effectiveSavePath == "" {
		effectiveSavePath = strings.TrimSpace(cfg.QBittorrent.DownloadPlan.Brush.SavePath)
	}
	if effectiveSavePath == "" {
		return ""
	}
	if len(cfg.QBittorrent.PathMappings) > 0 {
		if mapped, err := qb.MapToContainerPath(effectiveSavePath, cfg.QBittorrent.PathMappings); err == nil && strings.TrimSpace(mapped) != "" {
			return filepath.FromSlash(mapped)
		}
	}
	return effectiveSavePath
}

var (
	_ server.MediaService                     = (*serverMediaAdapter)(nil)
	_ server.MediaCapabilitiesRefresher       = (*serverMediaAdapter)(nil)
	_ server.MediaSecurityService             = (*serverMediaAdapter)(nil)
	_ server.MediaSubtitleStreamTokenVerifier = (*serverMediaAdapter)(nil)
	_ server.MediaVelaPlayQueueService        = (*serverMediaAdapter)(nil)
	_ server.MediaReconcileService            = (*serverMediaAdapter)(nil)
	_ server.MediaEmbyWatchSyncService        = (*serverMediaAdapter)(nil)
	_ server.MediaDeleteService               = (*serverMediaAdapter)(nil)
	_ server.StorageGuardService              = (*storage.SpaceGuard)(nil)
	_ brush.SpaceGuardChecker                 = (*storage.SpaceGuard)(nil)
	_ download.SpaceGuardChecker              = (*storage.SpaceGuard)(nil)
	_ embyBackend                             = (*hybridLibraryAdapter)(nil)
	_ subscribeEmbyProvider                   = (*hybridLibraryAdapter)(nil)
	_ subscribe.EmbyChecker                   = (*hybridLibraryAdapter)(nil)
	_ organizer.EmbyProvider                  = (*hybridLibraryAdapter)(nil)
	_ embyaudit.EmbyProvider                  = (*hybridLibraryAdapter)(nil)
	_ organizer.MediaIndexer                  = (*media.Service)(nil)
	_ organizer.SpaceGuardChecker             = (*organizerSpaceGuardAdapter)(nil)
)

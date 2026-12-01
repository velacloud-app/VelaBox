package subscribe

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"velabox/internal/model"
)

// PreviewSearchOptions controls interactive dry-run M-Team search for a subscription.
type PreviewSearchOptions struct {
	Keyword     string `json:"keyword,omitempty"`
	Season      int    `json:"season,omitempty"`
	UseAIVerify bool   `json:"use_ai_verify,omitempty"`
}

// PreviewSearchSubscription searches M-Team for a subscription without downloading anything,
// returning every candidate with rule match diagnostics, parsed seasons/episodes, coverage,
// previous download status, and optional AI verification verdicts.
func (s *Service) PreviewSearchSubscription(
	ctx context.Context,
	subID int64,
	opts PreviewSearchOptions,
) (*model.SubSearchPreviewResult, error) {
	if s.mteam == nil {
		return nil, errors.New("mteam searcher is not configured")
	}
	loadedSub, err := s.Get(subID)
	if err != nil {
		return nil, err
	}

	evalSub := *loadedSub
	if loadedSub.MissingEpisodes != nil {
		evalSub.MissingEpisodes = append([]int(nil), loadedSub.MissingEpisodes...)
	}
	if opts.Season > 0 && isSeriesType(evalSub.MediaType) {
		evalSub.Season = opts.Season
	}

	cfg := s.getConfig()
	dlHistory := s.loadSubDownloadHistory(evalSub.ID, evalSub.MediaType)

	// Non-mutating Emby / built-in VelaCinema completeness check for UI context.
	embyComplete := false
	effectiveMissing := append([]int(nil), evalSub.MissingEpisodes...)
	if s.hasLibraryCatalog(cfg) {
		if isSeriesType(evalSub.MediaType) {
			season := evalSub.Season
			if season <= 0 {
				season = 1
			}
			if evalSub.TotalEpisodes > 0 {
				if missing, embyErr := s.emby.MissingEpisodes(ctx, evalSub.Title, evalSub.Year, evalSub.TMDBID, season, evalSub.TotalEpisodes); embyErr == nil {
					filtered := filterEpisodesFrom(missing, evalSub.StartEpisode)
					if len(filtered) == 0 {
						embyComplete = true
						effectiveMissing = nil
					} else if len(effectiveMissing) > 0 {
						curSet := make(map[int]struct{}, len(effectiveMissing))
						for _, ep := range effectiveMissing {
							if ep > 0 {
								curSet[ep] = struct{}{}
							}
						}
						effectiveMissing = intersectEpisodes(filtered, curSet)
					} else {
						effectiveMissing = filtered
					}
				}
			}
		} else {
			if exists, embyErr := s.emby.ExistsMovie(ctx, evalSub.Title, evalSub.Year, evalSub.TMDBID); embyErr == nil && exists {
				embyComplete = true
			}
		}
	}
	evalSub.MissingEpisodes = effectiveMissing

	customKW := strings.TrimSpace(opts.Keyword)
	var queries []string
	if customKW != "" {
		queries = []string{customKW}
		if strings.TrimSpace(evalSub.SearchKeyword) == "" {
			evalSub.SearchKeyword = customKW
		}
	} else {
		queries = buildSearchKeywords(evalSub)
	}

	var (
		allCands   []model.MTeamTorrent
		seen       = make(map[string]struct{})
		usedKWs    []string
		anySuccess bool
		lastErr    error
	)
	for i, kw := range queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		usedKWs = append(usedKWs, kw)
		cands, sErr := s.mteam.Search(ctx, kw, nil)
		if sErr != nil {
			lastErr = sErr
			continue
		}
		anySuccess = true
		for _, c := range cands {
			key := strings.TrimSpace(c.ID)
			if key == "" {
				key = strings.TrimSpace(c.DownloadURL) + "|" + strings.TrimSpace(c.Title)
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			allCands = append(allCands, c)
		}
		// Fetch up to 2 fallback keywords if the first narrow query returned fewer than 15 results
		// so users can see season packs and related releases transparently.
		if customKW != "" || (len(allCands) >= 15 && i >= 0) || i >= 1 {
			if len(allCands) > 0 {
				break
			}
		}
	}
	if !anySuccess && lastErr != nil {
		return nil, lastErr
	}

	matcher := newCompiledSubMatcher(evalSub, cfg.Subscribe.DefaultFilter, cfg.Subscribe.OrderBy)
	missingSet := make(map[int]struct{}, len(effectiveMissing))
	for _, ep := range effectiveMissing {
		if ep > 0 {
			missingSet[ep] = struct{}{}
		}
	}

	type evaluatedItem struct {
		cand      model.SubSearchCandidate
		mc        matchedCandidate
		freeScore int
	}

	evalItems := make([]evaluatedItem, 0, len(allCands))
	var matchedForAI []model.MTeamTorrent
	for _, t := range allCands {
		mc, reasons := matcher.evaluateCandidate(t)
		tid := strings.TrimSpace(t.ID)
		_, alreadyDL := dlHistory.torrentIDs[tid]
		dlStatus := dlHistory.torrentStatus[tid]

		var covered []int
		if isSeriesType(evalSub.MediaType) && len(missingSet) > 0 {
			if len(mc.se.Episodes) > 0 {
				covered = intersectEpisodes(mc.se.Episodes, missingSet)
			} else if mc.se.IsSeasonPack {
				covered = append([]int(nil), effectiveMissing...)
			}
		}

		epLabel := ""
		if isSeriesType(evalSub.MediaType) {
			seasonForLabel := evalSub.Season
			if len(mc.se.Seasons) > 0 {
				if seasonForLabel <= 0 || !containsInt(mc.se.Seasons, seasonForLabel) {
					seasonForLabel = mc.se.Seasons[0]
				}
			}
			epLabel = formatSeasonEpisodesLabel(seasonForLabel, mc.se.Episodes, mc.se.IsSeasonPack)
		}

		item := model.SubSearchCandidate{
			Torrent:           t,
			Matched:           len(reasons) == 0,
			AlreadyDownloaded: alreadyDL,
			DownloadStatus:    dlStatus,
			ParsedSeasons:     mc.se.Seasons,
			ParsedEpisodes:    mc.se.Episodes,
			IsSeasonPack:      mc.se.IsSeasonPack,
			EpisodesLabel:     epLabel,
			CoveredMissing:    covered,
			RejectReasons:     reasons,
		}
		if item.Matched {
			matchedForAI = append(matchedForAI, t)
		}
		evalItems = append(evalItems, evaluatedItem{
			cand:      item,
			mc:        mc,
			freeScore: mc.freeScore,
		})
	}

	usedAI := false
	if opts.UseAIVerify && s.verifier != nil && len(matchedForAI) > 0 {
		if verdicts, calledAI, vErr := s.verifier.VerifySubscriptionTorrents(ctx, evalSub, matchedForAI); vErr == nil && len(verdicts) > 0 {
			usedAI = calledAI || len(verdicts) > 0
			for i := range evalItems {
				t := evalItems[i].cand.Torrent
				key := strings.TrimSpace(t.ID)
				if key == "" {
					key = strings.TrimSpace(t.Title)
				}
				if v, ok := verdicts[key]; ok {
					vc := v
					evalItems[i].cand.AIVerdict = &vc
					if !v.Match && v.Confidence >= 0.65 {
						evalItems[i].cand.Matched = false
						reason := strings.TrimSpace(v.Reason)
						if reason == "" {
							reason = "与订阅影片不符"
						}
						evalItems[i].cand.RejectReasons = append(evalItems[i].cand.RejectReasons, "AI 核验拦截："+reason)
					}
				}
			}
		}
	}

	// Rank matched candidates using the exact subscription sort order to pick recommendations.
	var matchedIndices []int
	for i := range evalItems {
		if evalItems[i].cand.Matched && !evalItems[i].cand.AlreadyDownloaded {
			matchedIndices = append(matchedIndices, i)
		}
	}
	rankOrder := make([]matchedCandidate, len(matchedIndices))
	idxByKey := make(map[string]int, len(matchedIndices))
	for i, origIdx := range matchedIndices {
		rankOrder[i] = evalItems[origIdx].mc
		k := candidateKey(evalItems[origIdx].cand.Torrent)
		idxByKey[k] = origIdx
	}
	matcher.sortMatches(rankOrder)

	recommendedCount := 0
	if len(rankOrder) > 0 {
		if !isSeriesType(evalSub.MediaType) || len(missingSet) == 0 {
			// Recommend top-ranked fresh match (and full pack if series).
			topIdx := idxByKey[candidateKey(rankOrder[0].torrent)]
			evalItems[topIdx].cand.Recommended = true
			recommendedCount = 1
		} else {
			// Recommend full-season pack or greedy missing-episode coverage.
			rem := make(map[int]struct{}, len(missingSet))
			for ep := range missingSet {
				rem[ep] = struct{}{}
			}
			pickedPack := false
			if len(rem) > 1 {
				for _, mc := range rankOrder {
					if mc.se.IsSeasonPack && (len(mc.se.Episodes) == 0 || coversAllRemaining(mc.se.Episodes, rem)) {
						if oi, ok := idxByKey[candidateKey(mc.torrent)]; ok {
							evalItems[oi].cand.Recommended = true
							recommendedCount = 1
							pickedPack = true
						}
						break
					}
				}
			}
			if !pickedPack {
				for _, mc := range rankOrder {
					if len(mc.se.Episodes) == 0 {
						continue
					}
					cov := intersectEpisodes(mc.se.Episodes, rem)
					if len(cov) == 0 {
						continue
					}
					if oi, ok := idxByKey[candidateKey(mc.torrent)]; ok {
						evalItems[oi].cand.Recommended = true
						recommendedCount++
					}
					for _, ep := range cov {
						delete(rem, ep)
					}
					if len(rem) == 0 {
						break
					}
				}
			}
		}
	}

	// Sort all candidates into intuitive workbench order:
	// 1. Recommended -> 2. Matched fresh -> 3. Matched already downloaded -> 4. Unmatched (by seeders/free/size)
	sort.SliceStable(evalItems, func(i, j int) bool {
		a, b := evalItems[i], evalItems[j]
		tier := func(x evaluatedItem) int {
			switch {
			case x.cand.Recommended:
				return 0
			case x.cand.Matched && !x.cand.AlreadyDownloaded:
				return 1
			case x.cand.Matched && x.cand.AlreadyDownloaded:
				return 2
			case x.cand.AlreadyDownloaded:
				return 3
			default:
				return 4
			}
		}
		ta, tb := tier(a), tier(b)
		if ta != tb {
			return ta < tb
		}
		if matcher.preferFree && a.freeScore != b.freeScore {
			return a.freeScore > b.freeScore
		}
		if a.cand.Torrent.Seeders != b.cand.Torrent.Seeders {
			return a.cand.Torrent.Seeders > b.cand.Torrent.Seeders
		}
		if a.cand.Torrent.Size != b.cand.Torrent.Size {
			return a.cand.Torrent.Size > b.cand.Torrent.Size
		}
		return a.cand.Torrent.ID < b.cand.Torrent.ID
	})

	candidates := make([]model.SubSearchCandidate, len(evalItems))
	matchedCount := 0
	alreadyDLCount := 0
	for i, it := range evalItems {
		candidates[i] = it.cand
		if it.cand.Matched {
			matchedCount++
		}
		if it.cand.AlreadyDownloaded {
			alreadyDLCount++
		}
	}

	msg := ""
	switch {
	case len(candidates) == 0:
		msg = fmt.Sprintf("关键词「%s」在 M-Team 暂未检索到任何候选种子，可尝试修改关键词或使用英文原名搜索", strings.Join(usedKWs, " / "))
	case matchedCount == 0:
		msg = fmt.Sprintf("检索到 %d 条候选，均未命中当前过滤条件，可在下方查看每条种子的过滤原因或手动勾选下载", len(candidates))
	case embyComplete:
		msg = fmt.Sprintf("媒体库已齐全，检索到 %d 条候选（%d 条匹配规则），如需洗版可手动选择下载", len(candidates), matchedCount)
	case recommendedCount > 0:
		msg = fmt.Sprintf("共检索到 %d 条候选，其中 %d 条符合规则、推荐下载 %d 条，请核对后选择下载", len(candidates), matchedCount, recommendedCount)
	case alreadyDLCount > 0:
		msg = fmt.Sprintf("共检索到 %d 条候选，%d 条符合规则均已推送过下载", len(candidates), matchedCount)
	default:
		msg = fmt.Sprintf("共检索到 %d 条候选，%d 条符合规则", len(candidates), matchedCount)
	}

	return &model.SubSearchPreviewResult{
		SubscriptionID:         evalSub.ID,
		Title:                  evalSub.Title,
		OriginalTitle:          evalSub.OriginalTitle,
		Year:                   evalSub.Year,
		MediaType:              evalSub.MediaType,
		Season:                 evalSub.Season,
		TotalEpisodes:          evalSub.TotalEpisodes,
		MissingEpisodes:        effectiveMissing,
		KeywordsUsed:           usedKWs,
		TotalCandidates:        len(candidates),
		MatchedCount:           matchedCount,
		RecommendedCount:       recommendedCount,
		AlreadyDownloadedCount: alreadyDLCount,
		EmbyAlreadyComplete:    embyComplete,
		UsedAIVerify:           usedAI,
		Message:                msg,
		Candidates:             candidates,
	}, nil
}

// DownloadSelectedTorrents downloads user-chosen M-Team torrent(s) for a subscription,
// records subscription download history, reconciles missing episodes, and returns exact per-torrent results.
func (s *Service) DownloadSelectedTorrents(
	ctx context.Context,
	subID int64,
	torrents []model.MTeamTorrent,
) (*model.SubDownloadSelectionResult, error) {
	return s.DownloadSelectedTorrentsForSeason(ctx, subID, torrents, 0)
}

// DownloadSelectedTorrentsForSeason downloads user-chosen M-Team torrent(s) for a subscription,
// optionally overriding the target season (e.g. when previewing another season from the detail drawer).
// When seasonOverride targets a different season than sub.Season, download history and episode labels
// record seasonOverride and only a matching sibling subscription (via FindSubscriptionByDouban) is
// reconciled, preventing cross-season downloads from mutating sub.MissingEpisodes.
func (s *Service) DownloadSelectedTorrentsForSeason(
	ctx context.Context,
	subID int64,
	torrents []model.MTeamTorrent,
	seasonOverride int,
) (*model.SubDownloadSelectionResult, error) {
	if s.mteam == nil {
		return nil, errors.New("mteam searcher is not configured")
	}
	if s.dl == nil {
		return nil, errors.New("downloader is not configured")
	}
	if len(torrents) == 0 {
		return nil, errors.New("at least one torrent must be selected")
	}
	loadedSub, err := s.Get(subID)
	if err != nil {
		return nil, err
	}

	subCopy := *loadedSub
	if loadedSub.MissingEpisodes != nil {
		subCopy.MissingEpisodes = append([]int(nil), loadedSub.MissingEpisodes...)
	}
	sub := &subCopy

	isSeries := isSeriesType(sub.MediaType)
	crossSeason := isSeries && seasonOverride > 0 && seasonOverride != sub.Season
	targetSeason := sub.Season
	if crossSeason {
		targetSeason = seasonOverride
	}

	var siblingLoaded *model.Subscription
	if crossSeason && strings.TrimSpace(sub.DoubanID) != "" && s.store != nil {
		if sib, sibErr := s.store.FindSubscriptionByDouban(sub.DoubanID, targetSeason); sibErr == nil && sib != nil && sib.ID != sub.ID {
			siblingLoaded = sib
		}
	}

	submitSub := *sub
	var reconcileLoaded *model.Subscription
	var reconcileSub *model.Subscription
	if !crossSeason {
		reconcileLoaded = loadedSub
		reconcileSub = sub
	} else if siblingLoaded != nil {
		sibCopy := *siblingLoaded
		if siblingLoaded.MissingEpisodes != nil {
			sibCopy.MissingEpisodes = append([]int(nil), siblingLoaded.MissingEpisodes...)
		}
		submitSub = sibCopy
		submitSub.Season = targetSeason
		reconcileLoaded = siblingLoaded
		reconcileSub = &sibCopy
	} else {
		submitSub.Season = targetSeason
	}

	res := &model.SubDownloadSelectionResult{
		SubscriptionID: sub.ID,
		Title:          sub.Title,
		Items:          make([]model.SubDownloadedItem, 0, len(torrents)),
	}

	downloadedEps := make(map[int]struct{})
	resolvedAll := false
	var submittedTitles []string

	for _, t := range torrents {
		if strings.TrimSpace(t.ID) == "" && strings.TrimSpace(t.DownloadURL) == "" {
			res.Failed++
			res.Items = append(res.Items, model.SubDownloadedItem{
				TorrentTitle: t.Title,
				TorrentSize:  t.Size,
				Status:       "error",
				Error:        "种子 ID 与下载链接均为空",
			})
			continue
		}

		epLabel := ""
		var se TorrentSEInfo
		if isSeries {
			se = ParseTorrentSeasonEpisodes(t.Title, t.SmallDescr)
			seasonForLabel := targetSeason
			if seasonForLabel <= 0 && len(se.Seasons) > 0 {
				seasonForLabel = se.Seasons[0]
			}
			epLabel = formatSeasonEpisodesLabel(seasonForLabel, se.Episodes, se.IsSeasonPack)
		}

		hash, subErr := s.fetchAndSubmitWithHash(ctx, submitSub, t, epLabel)
		if subErr != nil {
			res.Failed++
			res.Items = append(res.Items, model.SubDownloadedItem{
				TorrentID:    t.ID,
				TorrentTitle: t.Title,
				TorrentSize:  t.Size,
				Episodes:     epLabel,
				Status:       "error",
				Error:        subErr.Error(),
			})
			continue
		}

		res.Submitted++
		submittedTitles = append(submittedTitles, t.Title)
		res.Items = append(res.Items, model.SubDownloadedItem{
			TorrentID:    t.ID,
			TorrentTitle: t.Title,
			TorrentSize:  t.Size,
			Episodes:     epLabel,
			TorrentHash:  hash,
			Status:       "submitted",
		})

		if reconcileSub != nil {
			if isSeries {
				for _, ep := range se.Episodes {
					if ep > 0 {
						downloadedEps[ep] = struct{}{}
					}
				}
				if se.IsSeasonPack && (reconcileSub.Season <= 0 || len(se.Seasons) == 0 || containsInt(se.Seasons, reconcileSub.Season)) {
					if len(se.Episodes) == 0 || len(reconcileSub.MissingEpisodes) == 0 {
						if reconcileSub.TotalEpisodes > 0 {
							resolvedAll = true
						}
					} else {
						rem := make(map[int]struct{}, len(reconcileSub.MissingEpisodes))
						for _, ep := range reconcileSub.MissingEpisodes {
							rem[ep] = struct{}{}
						}
						if coversAllRemaining(se.Episodes, rem) && reconcileSub.TotalEpisodes > 0 {
							resolvedAll = true
						}
					}
				}
			} else {
				reconcileSub.State = "completed"
			}
		}
	}

	if res.Submitted > 0 {
		if reconcileSub != nil && reconcileLoaded != nil {
			now := time.Now()
			reconcileSub.LastSearchedAt = now
			if resolvedAll {
				reconcileSub.MissingEpisodes = nil
				reconcileSub.State = "completed"
				reconcileSub.CompletedAt = now
			} else if len(downloadedEps) > 0 && len(reconcileSub.MissingEpisodes) > 0 {
				reconcileSub.MissingEpisodes = subtractEpisodeSet(reconcileSub.MissingEpisodes, downloadedEps)
				if len(reconcileSub.MissingEpisodes) == 0 && reconcileSub.TotalEpisodes > 0 {
					reconcileSub.State = "completed"
					reconcileSub.CompletedAt = now
				}
			}

			completedByAction := reconcileSub.State == "completed"
			_, finalSub, _ := s.persistSearchOutcome(*reconcileLoaded, reconcileSub, searchPersistOpts{
				completedBySearch: completedByAction,
				resolvedAll:       resolvedAll,
				downloadedCount:   res.Submitted,
				downloadedEps:     downloadedEps,
			})
			if finalSub != nil {
				// Keep a descriptive last_search_message naming the first downloaded torrent.
				summaryMsg := fmt.Sprintf("已手动推送 %d 个种子：%s", res.Submitted, truncateRuneStr(submittedTitles[0], 72))
				if res.Submitted > 1 {
					summaryMsg = fmt.Sprintf("已手动推送 %d 个种子（含 %s 等）", res.Submitted, truncateRuneStr(submittedTitles[0], 56))
				}
				finalSub.LastSearchMessage = summaryMsg
				_, _ = s.store.UpsertSubscription(finalSub)
				if !crossSeason {
					sub = finalSub
				}
			}
		}
		res.Message = fmt.Sprintf("已成功推送 %d 个种子至 qBittorrent", res.Submitted)
		if res.Failed > 0 {
			res.Message += fmt.Sprintf("（%d 个失败）", res.Failed)
		}
	} else {
		res.Message = "所选种子均推送失败，请检查下方失败原因"
	}

	res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)
	res.StateAfter = sub.State
	return res, nil
}

func candidateKey(t model.MTeamTorrent) string {
	if id := strings.TrimSpace(t.ID); id != "" {
		return id
	}
	return strings.TrimSpace(t.DownloadURL) + "|" + strings.TrimSpace(t.Title)
}

func truncateRuneStr(s string, maxRunes int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) <= maxRunes || maxRunes <= 0 {
		return string(r)
	}
	return string(r[:maxRunes]) + "…"
}

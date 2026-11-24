package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"velabox/internal/config"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
)

type mockEmbyAudit struct {
	report          *model.EmbyAuditReport
	subAuditReport  *model.AISubscriptionAuditReport
	lastRunOpts     embyaudit.AnalyzeOptions
	lastMTeamReq    embyaudit.MTeamCheckRequest
	lastSupReq      embyaudit.SupplementRequest
	lastSupBatch    []embyaudit.SupplementRequest
	lastTagReq      embyaudit.ApplyEducationTagsRequest
	lastOrganizeReq embyaudit.OrganizeEducationRequest
	lastUnrecOrgReq embyaudit.OrganizeUnrecognizedRequest
	lastSubAuditReq embyaudit.SubscriptionAuditRequest
}

func (m *mockEmbyAudit) GetLatestReport() (*model.EmbyAuditReport, error) {
	return m.report, nil
}

func (m *mockEmbyAudit) GetStatus() embyaudit.AuditRunStatus {
	return embyaudit.AuditRunStatus{Running: false, Phase: "分析完成"}
}

func (m *mockEmbyAudit) StartAnalyzeAsync(opts embyaudit.AnalyzeOptions) (embyaudit.AuditRunStatus, error) {
	m.lastRunOpts = opts
	return embyaudit.AuditRunStatus{Running: true, Phase: "正在同步 Emby 媒体库索引…"}, nil
}

func (m *mockEmbyAudit) AnalyzeLibrary(ctx context.Context, opts embyaudit.AnalyzeOptions) (*model.EmbyAuditReport, error) {
	m.lastRunOpts = opts
	if m.report == nil {
		m.report = &model.EmbyAuditReport{
			ID: "audit-mock-1",
			Summary: model.EmbyAuditSummary{
				TotalItems:         10,
				MissingSeriesCount: 1,
				EducationItemCount: 2,
				EducationUntagged:  2,
				Headline:           "发现 1 部剧集缺集，2 项无 Tag 教育资源",
			},
			MissingSeries: []model.EmbyMissingSeries{
				{EmbyItemID: "ser-1", Title: "诛仙", MissingSummary: "S01 缺 E03"},
			},
			EducationGroups: []model.EmbyEducationGroup{
				{GroupKey: "python", Title: "Python入门", Subject: "编程开发", ItemCount: 2, MissingTagCount: 2},
			},
		}
	}
	return m.report, nil
}

func (m *mockEmbyAudit) SearchMTeamForMissing(ctx context.Context, req embyaudit.MTeamCheckRequest) (*embyaudit.MTeamCheckResult, error) {
	m.lastMTeamReq = req
	return &embyaudit.MTeamCheckResult{
		EmbyItemID: req.EmbyItemID,
		Title:      req.Title,
		Season:     req.Season,
		Available:  true,
		Message:    "馒头找到 1 个可用种子",
		Candidates: []model.EmbyMTeamCandidate{{TorrentID: "5001", Title: "ZhuXian.S01E03", Free: true}},
	}, nil
}

func (m *mockEmbyAudit) SupplementSeries(ctx context.Context, req embyaudit.SupplementRequest) (*embyaudit.SupplementResult, error) {
	m.lastSupReq = req
	return &embyaudit.SupplementResult{
		EmbyItemID:     req.EmbyItemID,
		Title:          req.Title,
		Season:         req.Season,
		Mode:           req.Mode,
		Status:         "downloaded",
		SubscriptionID: 7,
		Downloaded:     1,
		Message:        "已通过馒头推送下载",
	}, nil
}

func (m *mockEmbyAudit) SupplementBatch(ctx context.Context, reqs []embyaudit.SupplementRequest) ([]embyaudit.SupplementResult, error) {
	m.lastSupBatch = append([]embyaudit.SupplementRequest(nil), reqs...)
	out := make([]embyaudit.SupplementResult, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, embyaudit.SupplementResult{
			EmbyItemID: r.EmbyItemID,
			Title:      r.Title,
			Mode:       r.Mode,
			Status:     "subscribed",
		})
	}
	return out, nil
}

func (m *mockEmbyAudit) ApplyEducationTags(ctx context.Context, req embyaudit.ApplyEducationTagsRequest) (*embyaudit.ApplyEducationTagsResult, error) {
	m.lastTagReq = req
	return &embyaudit.ApplyEducationTagsResult{
		DryRun:  req.DryRun,
		Total:   2,
		Applied: 2,
	}, nil
}

func (m *mockEmbyAudit) OrganizeEducationResources(ctx context.Context, req embyaudit.OrganizeEducationRequest) (*embyaudit.OrganizeEducationResult, error) {
	m.lastOrganizeReq = req
	return &embyaudit.OrganizeEducationResult{
		RunID:         "edu-run-1",
		DryRun:        req.DryRun,
		EducationRoot: "/data/media/education",
		Scanned:       2,
		Organized:     2,
	}, nil
}

func (m *mockEmbyAudit) OrganizeUnrecognizedItems(ctx context.Context, req embyaudit.OrganizeUnrecognizedRequest) (*embyaudit.OrganizeUnrecognizedResult, error) {
	m.lastUnrecOrgReq = req
	return &embyaudit.OrganizeUnrecognizedResult{
		RunID:         "unrec-run-1",
		DryRun:        req.DryRun,
		Scanned:       1,
		Organized:     1,
		Quarantined:   1,
		EmbyRefreshed: !req.DryRun,
		Items: []embyaudit.UnrecognizedOrganizeOutcome{
			{EmbyItemID: "u1", RawTitle: "Doctor-X", Status: "dry_run"},
		},
	}, nil
}

func (m *mockEmbyAudit) GetLatestSubscriptionAudit() (*model.AISubscriptionAuditReport, error) {
	return m.subAuditReport, nil
}

func (m *mockEmbyAudit) AuditSubscriptions(ctx context.Context, req embyaudit.SubscriptionAuditRequest) (*model.AISubscriptionAuditReport, error) {
	m.lastSubAuditReq = req
	m.subAuditReport = &model.AISubscriptionAuditReport{
		TotalChecked:     2,
		AccurateCount:    1,
		MismatchCount:    1,
		RejectedTorrents: 2,
		UsedAI:           true,
		UsedTMDB:         true,
		Items: []model.AISubscriptionAuditItem{
			{SubscriptionID: 31, Title: "沙丘", Status: "mismatch", HasSuggestion: true, SuggestedOriginalTitle: "Dune"},
		},
	}
	return m.subAuditReport, nil
}

func TestEmbyAuditHTTPEndpoints(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}

	// 1. Nil EmbyAudit returns 503.
	srvNil := New(cfgMgr, Dependencies{})
	rec := httptest.NewRecorder()
	srvNil.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/emby/analysis", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when EmbyAudit nil, got %d", rec.Code)
	}

	mockAudit := &mockEmbyAudit{}
	srv := New(cfgMgr, Dependencies{EmbyAudit: mockAudit})
	h := srv.Handler()

	// 2. POST /api/v1/emby/analysis/run
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/run",
		bytes.NewBufferString(`{"sync_emby":false,"check_mteam":true,"force_refresh":true}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("analysis run failed: %d %s", rec.Code, rec.Body.String())
	}
	if mockAudit.lastRunOpts.SyncEmby || !mockAudit.lastRunOpts.CheckMTeam || !mockAudit.lastRunOpts.ForceRefresh {
		t.Fatalf("unexpected AnalyzeOptions: %+v", mockAudit.lastRunOpts)
	}

	// 3. GET /api/v1/emby/analysis
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/emby/analysis", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("audit-mock-1")) {
		t.Fatalf("get latest analysis failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. POST /api/v1/emby/analysis/mteam-check validation & success
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/mteam-check", bytes.NewBufferString(`{}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on empty mteam-check, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/mteam-check",
		bytes.NewBufferString(`{"emby_item_id":"ser-1","title":"诛仙","season":1}`)))
	if rec.Code != http.StatusOK || mockAudit.lastMTeamReq.EmbyItemID != "ser-1" {
		t.Fatalf("mteam-check failed: %d %s", rec.Code, rec.Body.String())
	}

	// 5. POST /api/v1/emby/analysis/supplement (single + batch)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/supplement",
		bytes.NewBufferString(`{"emby_item_id":"ser-1","title":"诛仙","season":1,"mode":"subscribe_and_search"}`)))
	if rec.Code != http.StatusOK || mockAudit.lastSupReq.Mode != "subscribe_and_search" {
		t.Fatalf("single supplement failed: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/supplement",
		bytes.NewBufferString(`{"items":[{"emby_item_id":"ser-1","title":"诛仙","mode":"subscribe_only"},{"emby_item_id":"ser-2","title":"三体","mode":"subscribe_only"}]}`)))
	if rec.Code != http.StatusOK || len(mockAudit.lastSupBatch) != 2 {
		t.Fatalf("batch supplement failed: %d %s", rec.Code, rec.Body.String())
	}

	// 6. POST /api/v1/emby/analysis/education/tag (with dry_run query)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/education/tag?dry_run=true",
		bytes.NewBufferString(`{"untagged_only":true}`)))
	if rec.Code != http.StatusOK || !mockAudit.lastTagReq.DryRun || !mockAudit.lastTagReq.UntaggedOnly {
		t.Fatalf("education tag failed: %d %s req=%+v", rec.Code, rec.Body.String(), mockAudit.lastTagReq)
	}

	// 7. POST /api/v1/emby/analysis/education/organize (respects dry_run)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/education/organize",
		bytes.NewBufferString(`{"group_keys":["python"],"dry_run":true}`)))
	if rec.Code != http.StatusOK || !mockAudit.lastOrganizeReq.DryRun {
		t.Fatalf("education organize failed: %d %s req=%+v", rec.Code, rec.Body.String(), mockAudit.lastOrganizeReq)
	}
	var env APIResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Code != 0 {
		t.Fatalf("unexpected envelope: %s", rec.Body.String())
	}

	// 8. POST /api/v1/emby/analysis/unrecognized/organize (with dry_run query & item_ids)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/unrecognized/organize?dry_run=true",
		bytes.NewBufferString(`{"item_ids":["u1"]}`)))
	if rec.Code != http.StatusOK || !mockAudit.lastUnrecOrgReq.DryRun || len(mockAudit.lastUnrecOrgReq.ItemIDs) != 1 || mockAudit.lastUnrecOrgReq.ItemIDs[0] != "u1" {
		t.Fatalf("unrecognized organize failed: %d %s req=%+v", rec.Code, rec.Body.String(), mockAudit.lastUnrecOrgReq)
	}

	// 9. POST & GET /api/v1/ai/subscriptions/audit
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/ai/subscriptions/audit",
		bytes.NewBufferString(`{"subscription_ids":[31],"check_mteam":true,"force_refresh":true}`)))
	if rec.Code != http.StatusOK || !mockAudit.lastSubAuditReq.CheckMTeam || !mockAudit.lastSubAuditReq.ForceRefresh || len(mockAudit.lastSubAuditReq.SubscriptionIDs) != 1 {
		t.Fatalf("ai subscription audit POST failed: %d %s req=%+v", rec.Code, rec.Body.String(), mockAudit.lastSubAuditReq)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"rejected_torrents":2`)) {
		t.Fatalf("expected rejected_torrents in POST response: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ai/subscriptions/audit", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"suggested_original_title":"Dune"`)) {
		t.Fatalf("ai subscription audit GET failed: %d %s", rec.Code, rec.Body.String())
	}

	// 10. Nil EmbyAudit returns 503 for new endpoints as well.
	rec = httptest.NewRecorder()
	srvNil.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/emby/analysis/unrecognized/organize", bytes.NewBufferString(`{}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when EmbyAudit nil on unrecognized organize, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srvNil.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ai/subscriptions/audit", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when EmbyAudit nil on subscription audit GET, got %d", rec.Code)
	}
}

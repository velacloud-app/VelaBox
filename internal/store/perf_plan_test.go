package store

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"velabox/internal/model"
)

// TestSQLiteQueryPlanRegressionGates asserts EXPLAIN QUERY PLAN for critical queries
// so O(N^2) joins, dead partial indexes, and accidental full scans cannot regress.
func TestSQLiteQueryPlanRegressionGates(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "plan-gates.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now().UTC()
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID: "lib-1", Name: "Movies", MediaType: "mixed", Paths: []string{"/media"}, Enabled: true,
	}); err != nil {
		t.Fatalf("upsert lib: %v", err)
	}
	items := make([]model.MediaItem, 0, 120)
	files := make([]model.MediaFile, 0, 120)
	for i := 0; i < 60; i++ {
		id := fmt.Sprintf("mov-%03d", i)
		items = append(items, model.MediaItem{
			ID: id, LibraryID: "lib-1", ItemType: "movie",
			Title: fmt.Sprintf("Movie %d", i), Year: "2024",
			TMDBID: fmt.Sprintf("%d", 10000+i), DirPath: fmt.Sprintf("/media/m%d", i),
			Rating: 8.0, AddedAt: now.Add(-time.Duration(i) * time.Minute),
		})
		files = append(files, model.MediaFile{
			ID: fmt.Sprintf("f-%03d", i), ItemID: id, Path: fmt.Sprintf("/media/m%d/v.mkv", i),
			Size: int64(1000 + i*100), Width: 3840, Height: 2160,
		})
	}
	for s := 1; s <= 3; s++ {
		serID := fmt.Sprintf("ser-%d", s)
		items = append(items, model.MediaItem{
			ID: serID, LibraryID: "lib-1", ItemType: "series",
			Title: fmt.Sprintf("Series %d", s), DirPath: fmt.Sprintf("/media/s%d", s),
			AddedAt: now,
		})
		for e := 1; e <= 20; e++ {
			epID := fmt.Sprintf("ep-%d-%02d", s, e)
			items = append(items, model.MediaItem{
				ID: epID, LibraryID: "lib-1", SeriesID: serID, ParentID: serID, ItemType: "episode",
				Title: fmt.Sprintf("E%02d", e), SeasonNumber: 1, EpisodeNumber: e, AddedAt: now,
			})
			files = append(files, model.MediaFile{
				ID: fmt.Sprintf("fe-%d-%02d", s, e), ItemID: epID, Path: fmt.Sprintf("/media/s%d/e%02d.mkv", s, e),
				Size: 2048, Width: 1920, Height: 1080,
			})
		}
	}
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("batch items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch(files); err != nil {
		t.Fatalf("batch files: %v", err)
	}
	// Reload stat1 cleanly by running ANALYZE and checking plans on the writer/fresh reader.
	_, _ = st.db.Exec(`ANALYZE`)
	st.readDB.SetMaxIdleConns(0)
	st.readDB.SetMaxIdleConns(4)

	explain := func(q string, args ...any) string {
		rows, err := st.readDB.Query("EXPLAIN QUERY PLAN "+q, args...)
		if err != nil {
			t.Fatalf("explain failed for %q: %v", q, err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatalf("scan plan: %v", err)
			}
			lines = append(lines, detail)
		}
		return strings.Join(lines, "\n")
	}

	// 1. size_desc CTE must build an AUTOMATIC COVERING INDEX on sr (O(N log N)), never nested-loop SCAN sr.
	sizePlan := explain(`WITH item_size_rollups AS (
		SELECT CAST(COALESCE(NULLIF(mi.series_id, ''), mi.id) AS TEXT) AS root_id, COALESCE(SUM(mf.size), 0) AS total_bytes
		FROM media_files mf JOIN media_items mi ON mi.id = mf.item_id WHERE mf.missing = 0 GROUP BY root_id
	) SELECT i.id FROM media_items i LEFT JOIN item_size_rollups sr ON sr.root_id = i.id WHERE i.item_type IN ('movie','series','video') ORDER BY COALESCE(sr.total_bytes,0) DESC LIMIT 20`)
	if strings.Contains(sizePlan, "SCAN sr") && !strings.Contains(sizePlan, "AUTOMATIC") {
		t.Fatalf("size_desc regressed to O(N^2) nested-loop scan:\n%s", sizePlan)
	}

	// 2. FindMediaItemByTMDBInLibrary must use idx_media_items_tmdb.
	tmdbPlan := explain(`SELECT id FROM media_items i WHERE i.tmdb_id != '' AND i.tmdb_id=? AND i.item_type=?`, "10010", "movie")
	if !strings.Contains(tmdbPlan, "idx_media_items_tmdb") {
		t.Fatalf("FindMediaItemByTMDBInLibrary did not use idx_media_items_tmdb:\n%s", tmdbPlan)
	}

	// 3. FindMediaItemByDir must use idx_media_items_dir_type.
	dirPlan := explain(`SELECT id FROM media_items i WHERE i.dir_path != '' AND i.dir_path=? AND i.item_type=?`, "/media/m10", "movie")
	if !strings.Contains(dirPlan, "idx_media_items_dir_type") {
		t.Fatalf("FindMediaItemByDir did not use idx_media_items_dir_type:\n%s", dirPlan)
	}

	// 4. Series episode rollup must use idx_media_items_series_se.
	serPlan := explain(`SELECT COALESCE(SUM(mf.size), 0) FROM media_items ep CROSS JOIN media_files mf ON mf.item_id = ep.id AND mf.missing=0 WHERE ep.item_type='episode' AND ep.series_id=?`, "ser-1")
	if !strings.Contains(serPlan, "idx_media_items_series_se") {
		t.Fatalf("series file rollup did not use idx_media_items_series_se:\n%s", serPlan)
	}

	// 5. organized_sources PK lookup.
	orgPlan := explain(`SELECT 1 FROM organized_sources WHERE source_path=? LIMIT 1`, "/dl/a.mkv")
	if !strings.Contains(orgPlan, "SEARCH organized_sources USING COVERING INDEX") {
		t.Fatalf("organized_sources lookup did not use covering PK index:\n%s", orgPlan)
	}
}

func TestEmbyAuditReportGzipStorageAndLegacyCompatibility(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "audit-gzip.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Build a report large enough (>1 KiB) to trigger transparent gzip compression.
	rep := &model.EmbyAuditReport{
		ID:         "audit-gz-1",
		StartedAt:  time.Now().Add(-time.Minute).UTC(),
		FinishedAt: time.Now().UTC(),
		Warnings:   []string{strings.Repeat("高质量全库体检摘要内容", 200)},
	}
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	etag, stored, gzipped, err := st.GetLatestEmbyAuditReportStored()
	if err != nil || etag == "" || !gzipped || len(stored) == 0 {
		t.Fatalf("expected gzipped stored report: etag=%q gzipped=%v len=%d err=%v", etag, gzipped, len(stored), err)
	}

	got, err := st.GetLatestEmbyAuditReport()
	if err != nil || got == nil || got.ID != rep.ID || len(got.Warnings) != 1 || got.Warnings[0] != rep.Warnings[0] {
		t.Fatalf("round-trip GetLatestEmbyAuditReport mismatch: got=%+v err=%v", got, err)
	}
	rawETag, rawPlain, err := st.GetLatestEmbyAuditReportRaw()
	if err != nil || rawETag != etag || len(rawPlain) <= len(stored) {
		t.Fatalf("GetLatestEmbyAuditReportRaw mismatch: etag=%q plain=%d gz=%d err=%v", rawETag, len(rawPlain), len(stored), err)
	}
}

func TestOrganizeRecordsBloatCapAndLedgerPreservation(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "org-cap.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now()
	if _, err := st.AddOrganizeRecord(&model.OrganizeRecord{
		RunID: "r1", SourcePath: "/dl/ok.mkv", TargetPath: "/media/ok.mkv",
		Status: "success", TransferMode: "copy", CreatedAt: now.Add(-120 * 24 * time.Hour),
	}); err != nil {
		t.Fatalf("add success: %v", err)
	}

	// Seed 5,200 recent failed rows (> maxRetainedNonSuccessOrgRecords).
	batch := make([]*model.OrganizeRecord, 0, 5200)
	for i := 0; i < 5200; i++ {
		batch = append(batch, &model.OrganizeRecord{
			RunID: "r-fail", SourcePath: fmt.Sprintf("/dl/fail-%d.mkv", i),
			Status: "failed", TransferMode: "copy", Message: "conflict", CreatedAt: now,
		})
	}
	if err := st.AddOrganizeRecordsBatch(batch); err != nil {
		t.Fatalf("add failed batch: %v", err)
	}

	res, err := st.RunMaintenance(context.Background())
	if err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}
	if res.OldNonSuccessOrgDeleted != 200 {
		t.Fatalf("expected 200 excess failed rows capped, got %d", res.OldNonSuccessOrgDeleted)
	}
	if ok, err := st.HasOrganizedSource("/dl/ok.mkv"); err != nil || !ok {
		t.Fatalf("expected organized_sources ledger preserved: ok=%v err=%v", ok, err)
	}
}

func TestWatchWriteDoesNotBumpCatalogWriteGen(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "split-gen.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	catBefore := st.CatalogWriteGen()
	watchBefore := st.WatchWriteGen()
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "m1", PositionMS: 1000, DurationMS: 60000},
	}); err != nil {
		t.Fatalf("UpsertMediaWatchStatesBatch: %v", err)
	}
	if st.CatalogWriteGen() != catBefore {
		t.Fatalf("watch write unexpectedly bumped CatalogWriteGen: %d -> %d", catBefore, st.CatalogWriteGen())
	}
	if st.WatchWriteGen() <= watchBefore {
		t.Fatalf("watch write did not bump WatchWriteGen")
	}
}

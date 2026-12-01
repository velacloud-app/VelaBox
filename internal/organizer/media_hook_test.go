package organizer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"velabox/internal/config"
	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/store"
)

type indexedCall struct {
	rec      model.OrganizeRecord
	analysis model.AIAnalysisResult
}

type mockMediaIndexer struct {
	mu    sync.Mutex
	calls []indexedCall
	err   error
}

func (m *mockMediaIndexer) IndexOrganizedFile(_ context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, indexedCall{rec: rec, analysis: analysis})
	return m.err
}

func (m *mockMediaIndexer) snapshot() []indexedCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]indexedCall, len(m.calls))
	copy(out, m.calls)
	return out
}

type mockSpaceGuard struct {
	mu           sync.Mutex
	ensureCalls  [][]string
	ensureErr    error
	circuitOpen  bool
	openPaths    map[string]bool
	checkedPaths []string
}

func (g *mockSpaceGuard) EnsureSpaceBeforeOrganize(_ context.Context, targetPaths ...string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	cp := make([]string, len(targetPaths))
	copy(cp, targetPaths)
	g.ensureCalls = append(g.ensureCalls, cp)
	return g.ensureErr
}

func (g *mockSpaceGuard) IsMountCircuitOpen(path string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkedPaths = append(g.checkedPaths, path)
	if g.openPaths != nil {
		for prefix, open := range g.openPaths {
			if open && (path == prefix || strings.HasPrefix(path, prefix+string(filepath.Separator))) {
				return true
			}
		}
	}
	return g.circuitOpen
}

func (g *mockSpaceGuard) snapshotEnsureCalls() [][]string {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([][]string, len(g.ensureCalls))
	for i, c := range g.ensureCalls {
		cp := make([]string, len(c))
		copy(cp, c)
		out[i] = cp
	}
	return out
}

type hookTestEnv struct {
	root          string
	dataDir       string
	dlDir         string
	syncDir       string
	movieDir      string
	tvDir         string
	animeDir      string
	educationDir  string
	unknownDir    string
	cfgMgr        *config.Manager
	st            *store.Store
	emby          *mockEmby
	qb            *mockQB
	indexer       *mockMediaIndexer
	spaceGuard    *mockSpaceGuard
	svc           *Service
}

func newHookTestEnv(t *testing.T, transferMode string, embyEnabled bool) *hookTestEnv {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	dlDir := filepath.Join(root, "downloads")
	syncDir := filepath.Join(root, "incoming")
	movieDir := filepath.Join(root, "media", "movies")
	tvDir := filepath.Join(root, "media", "tv")
	animeDir := filepath.Join(root, "media", "anime")
	educationDir := filepath.Join(root, "media", "education")
	unknownDir := filepath.Join(root, "media", "unknown")

	for _, dir := range []string{dataDir, dlDir, syncDir, movieDir, tvDir, animeDir, educationDir, unknownDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	cfgMgr, err := config.NewManager(filepath.Join(root, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dataDir
		c.Emby.Enabled = embyEnabled
		c.Emby.AutoRefresh = true
		c.AI.Enabled = false
		c.Organizer.MoviePath = movieDir
		c.Organizer.TVPath = tvDir
		c.Organizer.AnimePath = animeDir
		c.Organizer.EducationPath = educationDir
		c.Organizer.UnknownPath = unknownDir
		c.Organizer.TransferMode = transferMode
		c.Organizer.MinFileSizeMB = 0
		c.Organizer.EnableSecondaryCategory = true
		c.Organizer.DryRun = false
		c.Organizer.SyncDirs = []config.SyncDirConfig{
			{
				ID:        "sync-1",
				Name:      "Incoming",
				SourceDir: syncDir,
				Mode:      transferMode,
				Enabled:   true,
			},
		}
		return nil
	}); err != nil {
		t.Fatalf("Modify config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	embyMock := &mockEmby{}
	qbMock := &mockQB{files: make(map[string][]model.QBTorrentFile)}
	idxMock := &mockMediaIndexer{}
	sgMock := &mockSpaceGuard{}

	svc := NewService(cfgMgr, st, nil, embyMock, qbMock)
	svc.SetMediaIndexer(idxMock)
	svc.SetSpaceGuard(sgMock)

	return &hookTestEnv{
		root:         root,
		dataDir:      dataDir,
		dlDir:        dlDir,
		syncDir:      syncDir,
		movieDir:     movieDir,
		tvDir:        tvDir,
		animeDir:     animeDir,
		educationDir: educationDir,
		unknownDir:   unknownDir,
		cfgMgr:       cfgMgr,
		st:           st,
		emby:         embyMock,
		qb:           qbMock,
		indexer:      idxMock,
		spaceGuard:   sgMock,
		svc:          svc,
	}
}

func TestMediaIndexerHook_AllThreePipelines(t *testing.T) {
	t.Run("SyncCompletedDownloads", func(t *testing.T) {
		env := newHookTestEnv(t, "hardlink", false)
		src := filepath.Join(env.dlDir, "Inception.2010.2160p.mkv")
		writeFileBytes(t, src, []byte("inception-video-bytes"))

		if err := env.st.UpsertDownloadTask(&model.DownloadTask{
			Hash:        "hash-inception-1",
			Name:        "Inception.2010.2160p.mkv",
			Source:      "subscribe",
			MediaType:   model.MediaTypeMovie,
			Title:       "Inception",
			Year:        "2010",
			SavePath:    env.dlDir,
			ContentPath: src,
			Progress:    1.0,
			State:       "uploading",
		}); err != nil {
			t.Fatalf("UpsertDownloadTask: %v", err)
		}

		sum, err := env.svc.SyncCompletedDownloads(context.Background(), false)
		if err != nil {
			t.Fatalf("SyncCompletedDownloads: %v", err)
		}
		if sum.Organized != 1 || sum.Failed != 0 {
			t.Fatalf("unexpected summary: %+v", sum)
		}

		calls := env.indexer.snapshot()
		if len(calls) != 1 {
			t.Fatalf("expected 1 IndexOrganizedFile call, got %d", len(calls))
		}
		if calls[0].rec.Status != "success" || calls[0].rec.SourceType != "qb" || calls[0].rec.TorrentHash != "hash-inception-1" {
			t.Fatalf("unexpected indexed record: %+v", calls[0].rec)
		}
		if _, err := os.Stat(calls[0].rec.TargetPath); err != nil {
			t.Fatalf("expected target file at %s: %v", calls[0].rec.TargetPath, err)
		}
		if calls[0].analysis.Title != "Inception" || calls[0].analysis.MediaType != model.MediaTypeMovie {
			t.Fatalf("unexpected analysis: %+v", calls[0].analysis)
		}
	})

	t.Run("SyncDirectories", func(t *testing.T) {
		env := newHookTestEnv(t, "hardlink", false)
		src := filepath.Join(env.syncDir, "Interstellar.2014.1080p.mkv")
		writeFileBytes(t, src, []byte("interstellar-video-bytes"))

		sum, err := env.svc.SyncDirectories(context.Background(), "", false)
		if err != nil {
			t.Fatalf("SyncDirectories: %v", err)
		}
		if sum.Organized != 1 || sum.Failed != 0 {
			t.Fatalf("unexpected summary: %+v", sum)
		}

		calls := env.indexer.snapshot()
		if len(calls) != 1 {
			t.Fatalf("expected 1 IndexOrganizedFile call, got %d", len(calls))
		}
		if calls[0].rec.Status != "success" || calls[0].rec.SourceType != "dir_sync" {
			t.Fatalf("unexpected indexed record: %+v", calls[0].rec)
		}
		if _, err := os.Stat(calls[0].rec.TargetPath); err != nil {
			t.Fatalf("expected target file at %s: %v", calls[0].rec.TargetPath, err)
		}
	})

	t.Run("RunAIOrganize", func(t *testing.T) {
		env := newHookTestEnv(t, "hardlink", false)
		src := filepath.Join(env.unknownDir, "Dune.2021.2160p.mkv")
		writeFileBytes(t, src, []byte("dune-video-bytes"))

		sum, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false)
		if err != nil {
			t.Fatalf("RunAIOrganize: %v", err)
		}
		if sum.Organized != 1 || sum.Failed != 0 || sum.Quarantined != 1 {
			t.Fatalf("unexpected summary: %+v", sum)
		}

		calls := env.indexer.snapshot()
		if len(calls) != 1 {
			t.Fatalf("expected 1 IndexOrganizedFile call, got %d", len(calls))
		}
		if calls[0].rec.Status != "success" || calls[0].rec.SourceType != "ai_calibrate" {
			t.Fatalf("unexpected indexed record: %+v", calls[0].rec)
		}
		if calls[0].rec.QuarantinePath == "" {
			t.Fatalf("expected QuarantinePath populated on indexed record")
		}
		if _, err := os.Stat(calls[0].rec.TargetPath); err != nil {
			t.Fatalf("expected target file at %s: %v", calls[0].rec.TargetPath, err)
		}
	})
}

func TestMediaIndexerHook_DryRunAndSkippedDoNotIndex(t *testing.T) {
	env := newHookTestEnv(t, "copy", false)

	dlSrc := filepath.Join(env.dlDir, "Arrival.2016.1080p.mkv")
	writeFileBytes(t, dlSrc, []byte("arrival-bytes"))
	if err := env.st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-arrival",
		Name:        "Arrival.2016.1080p.mkv",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "Arrival",
		Year:        "2016",
		SavePath:    env.dlDir,
		ContentPath: dlSrc,
		Progress:    1.0,
		State:       "uploading",
	}); err != nil {
		t.Fatalf("UpsertDownloadTask: %v", err)
	}

	syncSrc := filepath.Join(env.syncDir, "Tenet.2020.1080p.mkv")
	writeFileBytes(t, syncSrc, []byte("tenet-bytes"))

	unknownSrc := filepath.Join(env.unknownDir, "Memento.2000.1080p.mkv")
	writeFileBytes(t, unknownSrc, []byte("memento-bytes"))

	// Dry-run across all three pipelines must NOT call IndexOrganizedFile or EnsureSpaceBeforeOrganize.
	if _, err := env.svc.SyncCompletedDownloads(context.Background(), true); err != nil {
		t.Fatalf("SyncCompletedDownloads dryRun: %v", err)
	}
	if _, err := env.svc.SyncDirectories(context.Background(), "", true); err != nil {
		t.Fatalf("SyncDirectories dryRun: %v", err)
	}
	if _, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, true); err != nil {
		t.Fatalf("RunAIOrganize dryRun: %v", err)
	}

	if got := len(env.indexer.snapshot()); got != 0 {
		t.Fatalf("expected 0 indexer calls during dry-run, got %d", got)
	}
	if got := len(env.spaceGuard.snapshotEnsureCalls()); got != 0 {
		t.Fatalf("expected 0 EnsureSpaceBeforeOrganize calls during dry-run, got %d", got)
	}

	// Pre-populate identical target so TransferFile returns ("exists", "skipped", nil).
	targetPath := filepath.Join(env.movieDir, "外语电影", "Arrival (2016)", "Arrival (2016) - 1080p.mkv")
	writeFileBytes(t, targetPath, []byte("arrival-bytes"))

	sum, err := env.svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads identical target: %v", err)
	}
	if sum.Skipped != 1 || sum.Organized != 0 {
		t.Fatalf("expected identical target skipped, got %+v", sum)
	}
	if got := len(env.indexer.snapshot()); got != 0 {
		t.Fatalf("expected 0 indexer calls when TransferFile status is skipped, got %d", got)
	}
}

func TestMediaIndexerHook_ErrorIsNonFatal(t *testing.T) {
	env := newHookTestEnv(t, "hardlink", false)
	env.indexer.err = errors.New("velacinema index write failed")

	src := filepath.Join(env.dlDir, "Dunkirk.2017.1080p.mkv")
	writeFileBytes(t, src, []byte("dunkirk-video-bytes"))
	if err := env.st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-dunkirk",
		Name:        "Dunkirk.2017.1080p.mkv",
		Source:      "subscribe",
		MediaType:   model.MediaTypeMovie,
		Title:       "Dunkirk",
		Year:        "2017",
		SavePath:    env.dlDir,
		ContentPath: src,
		Progress:    1.0,
		State:       "uploading",
	}); err != nil {
		t.Fatalf("UpsertDownloadTask: %v", err)
	}

	sum, err := env.svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads should not fail on indexer error: %v", err)
	}
	if sum.Organized != 1 || sum.Failed != 0 {
		t.Fatalf("expected Organized=1 Failed=0 despite indexer error, got %+v", sum)
	}
	if len(sum.Records) != 1 || sum.Records[0].Status != "success" {
		t.Fatalf("expected record status=success, got %+v", sum.Records)
	}
	if len(env.indexer.snapshot()) != 1 {
		t.Fatalf("expected indexer to be invoked once")
	}

	task, err := env.st.GetDownloadTaskByHash("hash-dunkirk")
	if err != nil || task == nil || !task.Organized {
		t.Fatalf("expected download task marked organized=true despite indexer error, got task=%+v err=%v", task, err)
	}
}

func TestSpaceGuardHook_PreOrganizeCalledWithTargetPaths(t *testing.T) {
	env := newHookTestEnv(t, "hardlink", false)
	env.spaceGuard.ensureErr = errors.New("space guard busy") // must remain non-fatal

	dlSrc := filepath.Join(env.dlDir, "Gravity.2013.1080p.mkv")
	writeFileBytes(t, dlSrc, []byte("gravity-bytes"))
	if err := env.st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-gravity",
		Name:        "Gravity.2013.1080p.mkv",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "Gravity",
		Year:        "2013",
		SavePath:    env.dlDir,
		ContentPath: dlSrc,
		Progress:    1.0,
		State:       "uploading",
	}); err != nil {
		t.Fatalf("UpsertDownloadTask: %v", err)
	}

	syncSrc := filepath.Join(env.syncDir, "Whiplash.2014.1080p.mkv")
	writeFileBytes(t, syncSrc, []byte("whiplash-bytes"))

	unknownSrc := filepath.Join(env.unknownDir, "Parasite.2019.1080p.mkv")
	writeFileBytes(t, unknownSrc, []byte("parasite-bytes"))

	if _, err := env.svc.SyncCompletedDownloads(context.Background(), false); err != nil {
		t.Fatalf("SyncCompletedDownloads: %v", err)
	}
	if _, err := env.svc.SyncDirectories(context.Background(), "", false); err != nil {
		t.Fatalf("SyncDirectories: %v", err)
	}
	if _, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false); err != nil {
		t.Fatalf("RunAIOrganize: %v", err)
	}

	wantPaths := []string{env.movieDir, env.tvDir, env.animeDir, env.educationDir}
	calls := env.spaceGuard.snapshotEnsureCalls()
	if len(calls) != 3 {
		t.Fatalf("expected 3 EnsureSpaceBeforeOrganize calls (qb, dir_sync, ai_organize), got %d", len(calls))
	}
	for i, got := range calls {
		if !reflect.DeepEqual(got, wantPaths) {
			t.Fatalf("call %d paths=%v, want %v", i, got, wantPaths)
		}
	}
}

func TestSpaceGuardHook_CircuitBreakerSkipsCopyAndCrossDeviceTransfers(t *testing.T) {
	t.Run("CopyModeBlockedAcrossAllPipelines", func(t *testing.T) {
		env := newHookTestEnv(t, "copy", false)
		env.spaceGuard.circuitOpen = true

		// 1. SyncCompletedDownloads
		dlSrc := filepath.Join(env.dlDir, "Oppenheimer.2023.2160p.mkv")
		writeFileBytes(t, dlSrc, []byte("oppenheimer-bytes"))
		if err := env.st.UpsertDownloadTask(&model.DownloadTask{
			Hash:        "hash-opp",
			Name:        "Oppenheimer.2023.2160p.mkv",
			Source:      "subscribe",
			MediaType:   model.MediaTypeMovie,
			Title:       "Oppenheimer",
			Year:        "2023",
			SavePath:    env.dlDir,
			ContentPath: dlSrc,
			Progress:    1.0,
			State:       "uploading",
		}); err != nil {
			t.Fatalf("UpsertDownloadTask: %v", err)
		}

		qbSum, err := env.svc.SyncCompletedDownloads(context.Background(), false)
		if err != nil {
			t.Fatalf("SyncCompletedDownloads: %v", err)
		}
		if qbSum.Failed != 1 || qbSum.Organized != 0 {
			t.Fatalf("expected Failed=1 Organized=0, got %+v", qbSum)
		}
		if len(qbSum.Records) != 1 || qbSum.Records[0].Status != "failed" || qbSum.Records[0].Message != circuitOpenErrMsg {
			t.Fatalf("unexpected qb record: %+v", qbSum.Records)
		}
		if _, statErr := os.Stat(qbSum.Records[0].TargetPath); !os.IsNotExist(statErr) {
			t.Fatalf("target file must NOT be written when circuit is open: %s", qbSum.Records[0].TargetPath)
		}
		task, _ := env.st.GetDownloadTaskByHash("hash-opp")
		if task == nil || task.Organized {
			t.Fatalf("download task must remain unorganized when skipped by circuit breaker: %+v", task)
		}

		// 2. SyncDirectories
		syncSrc := filepath.Join(env.syncDir, "Barbie.2023.1080p.mkv")
		writeFileBytes(t, syncSrc, []byte("barbie-bytes"))
		dirSum, err := env.svc.SyncDirectories(context.Background(), "", false)
		if err != nil {
			t.Fatalf("SyncDirectories: %v", err)
		}
		if dirSum.Failed != 1 || dirSum.Organized != 0 {
			t.Fatalf("expected dir Failed=1 Organized=0, got %+v", dirSum)
		}
		if len(dirSum.Records) != 1 || dirSum.Records[0].Status != "failed" || dirSum.Records[0].Message != circuitOpenErrMsg {
			t.Fatalf("unexpected dir record: %+v", dirSum.Records)
		}
		if _, statErr := os.Stat(dirSum.Records[0].TargetPath); !os.IsNotExist(statErr) {
			t.Fatalf("target file must NOT be written when circuit is open: %s", dirSum.Records[0].TargetPath)
		}

		// 3. RunAIOrganize
		unknownSrc := filepath.Join(env.unknownDir, "Joker.2019.1080p.mkv")
		writeFileBytes(t, unknownSrc, []byte("joker-bytes"))
		aiSum, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false)
		if err != nil {
			t.Fatalf("RunAIOrganize: %v", err)
		}
		if aiSum.Failed != 1 || aiSum.Organized != 0 {
			t.Fatalf("expected ai Failed=1 Organized=0, got %+v", aiSum)
		}
		if len(aiSum.Records) != 1 || aiSum.Records[0].Status != "failed" || aiSum.Records[0].Message != circuitOpenErrMsg {
			t.Fatalf("unexpected ai record: %+v", aiSum.Records)
		}
		if _, statErr := os.Stat(aiSum.Records[0].TargetPath); !os.IsNotExist(statErr) {
			t.Fatalf("target file must NOT be written when circuit is open: %s", aiSum.Records[0].TargetPath)
		}

		if got := len(env.indexer.snapshot()); got != 0 {
			t.Fatalf("expected 0 indexer calls when circuit breaker blocked all transfers, got %d", got)
		}
	})

	t.Run("CrossDeviceMoveBlockedButSameDeviceMoveAndHardlinkAllowed", func(t *testing.T) {
		origDevFn := pathDeviceIDFunc
		t.Cleanup(func() { pathDeviceIDFunc = origDevFn })

		// Case A: Cross-device move (src dev 100 != target dev 200) -> BLOCKED!
		envCross := newHookTestEnv(t, "move", false)
		envCross.spaceGuard.circuitOpen = true
		pathDeviceIDFunc = func(p string) (uint64, bool) {
			if strings.HasPrefix(p, envCross.syncDir) {
				return 100, true
			}
			return 200, true
		}

		crossSrc := filepath.Join(envCross.syncDir, "Avatar.2009.1080p.mkv")
		writeFileBytes(t, crossSrc, []byte("avatar-bytes"))
		sumCross, err := envCross.svc.SyncDirectories(context.Background(), "", false)
		if err != nil {
			t.Fatalf("SyncDirectories cross-device move: %v", err)
		}
		if sumCross.Failed != 1 || sumCross.Organized != 0 {
			t.Fatalf("expected cross-device move blocked, got %+v", sumCross)
		}
		if len(sumCross.Records) != 1 || sumCross.Records[0].Message != circuitOpenErrMsg {
			t.Fatalf("expected circuitOpenErrMsg, got %+v", sumCross.Records)
		}
		if _, err := os.Stat(crossSrc); err != nil {
			t.Fatalf("source file must remain intact when cross-device move is blocked: %v", err)
		}

		// Case B: Cross-device hardlink (would fall back to atomicCopy) -> BLOCKED!
		envCrossHL := newHookTestEnv(t, "hardlink", false)
		envCrossHL.spaceGuard.circuitOpen = true
		pathDeviceIDFunc = func(p string) (uint64, bool) {
			if strings.HasPrefix(p, envCrossHL.dlDir) {
				return 100, true
			}
			return 200, true
		}
		hlSrc := filepath.Join(envCrossHL.dlDir, "Matrix.1999.1080p.mkv")
		writeFileBytes(t, hlSrc, []byte("matrix-bytes"))
		if err := envCrossHL.st.UpsertDownloadTask(&model.DownloadTask{
			Hash:        "hash-matrix",
			Name:        "Matrix.1999.1080p.mkv",
			Source:      "manual",
			MediaType:   model.MediaTypeMovie,
			Title:       "Matrix",
			Year:        "1999",
			SavePath:    envCrossHL.dlDir,
			ContentPath: hlSrc,
			Progress:    1.0,
			State:       "uploading",
		}); err != nil {
			t.Fatalf("UpsertDownloadTask: %v", err)
		}
		sumCrossHL, err := envCrossHL.svc.SyncCompletedDownloads(context.Background(), false)
		if err != nil {
			t.Fatalf("SyncCompletedDownloads cross-device hardlink: %v", err)
		}
		if sumCrossHL.Failed != 1 || sumCrossHL.Organized != 0 {
			t.Fatalf("expected cross-device hardlink blocked, got %+v", sumCrossHL)
		}
		if len(sumCrossHL.Records) != 1 || sumCrossHL.Records[0].Message != circuitOpenErrMsg {
			t.Fatalf("expected circuitOpenErrMsg, got %+v", sumCrossHL.Records)
		}

		// Case C: Same-device hardlink & same-device move allocate 0 blocks -> ALLOWED!
		pathDeviceIDFunc = func(_ string) (uint64, bool) { return 100, true }

		envSameHL := newHookTestEnv(t, "hardlink", false)
		envSameHL.spaceGuard.circuitOpen = true
		sameHLSrc := filepath.Join(envSameHL.syncDir, "Heat.1995.1080p.mkv")
		writeFileBytes(t, sameHLSrc, []byte("heat-bytes"))
		sumSameHL, err := envSameHL.svc.SyncDirectories(context.Background(), "", false)
		if err != nil {
			t.Fatalf("SyncDirectories same-device hardlink: %v", err)
		}
		if sumSameHL.Organized != 1 || sumSameHL.Failed != 0 {
			t.Fatalf("expected same-device hardlink allowed when circuit open, got %+v", sumSameHL)
		}

		envSameMove := newHookTestEnv(t, "move", false)
		envSameMove.spaceGuard.circuitOpen = true
		sameMoveSrc := filepath.Join(envSameMove.syncDir, "Fargo.1996.1080p.mkv")
		writeFileBytes(t, sameMoveSrc, []byte("fargo-bytes"))
		sumSameMove, err := envSameMove.svc.SyncDirectories(context.Background(), "", false)
		if err != nil {
			t.Fatalf("SyncDirectories same-device move: %v", err)
		}
		if sumSameMove.Organized != 1 || sumSameMove.Failed != 0 {
			t.Fatalf("expected same-device move allowed when circuit open, got %+v", sumSameMove)
		}
	})
}

func TestEmbyDisabledGracefullySkipsRefreshWhileVelaCinemaIndexes(t *testing.T) {
	env := newHookTestEnv(t, "hardlink", false)
	env.emby.refreshError = errors.New("external emby is shut down")

	// 1. SyncCompletedDownloads
	dlSrc := filepath.Join(env.dlDir, "Soul.2020.2160p.mkv")
	writeFileBytes(t, dlSrc, []byte("soul-bytes"))
	if err := env.st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-soul",
		Name:        "Soul.2020.2160p.mkv",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "Soul",
		Year:        "2020",
		SavePath:    env.dlDir,
		ContentPath: dlSrc,
		Progress:    1.0,
		State:       "uploading",
	}); err != nil {
		t.Fatalf("UpsertDownloadTask: %v", err)
	}
	qbSum, err := env.svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads: %v", err)
	}
	if qbSum.Organized != 1 || qbSum.EmbyRefreshed {
		t.Fatalf("expected Organized=1 EmbyRefreshed=false, got %+v", qbSum)
	}

	// 2. SyncDirectories
	syncSrc := filepath.Join(env.syncDir, "Coco.2017.1080p.mkv")
	writeFileBytes(t, syncSrc, []byte("coco-bytes"))
	dirSum, err := env.svc.SyncDirectories(context.Background(), "", false)
	if err != nil {
		t.Fatalf("SyncDirectories: %v", err)
	}
	if dirSum.Organized != 1 || dirSum.EmbyRefreshed {
		t.Fatalf("expected Organized=1 EmbyRefreshed=false, got %+v", dirSum)
	}

	// 3. RunAIOrganize
	unknownSrc := filepath.Join(env.unknownDir, "Up.2009.1080p.mkv")
	writeFileBytes(t, unknownSrc, []byte("up-bytes"))
	aiSum, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false)
	if err != nil {
		t.Fatalf("RunAIOrganize: %v", err)
	}
	if aiSum.Organized != 1 || aiSum.EmbyRefreshed {
		t.Fatalf("expected Organized=1 EmbyRefreshed=false, got %+v", aiSum)
	}

	// External Emby refresh must NEVER have been invoked when cfg.Emby.Enabled == false,
	// while RunAIOrganize seeds the local catalog via SyncLibrary when cfg.Media.Enabled == true.
	if env.emby.fullRefresh != 0 || len(env.emby.refreshedBy) != 0 {
		t.Fatalf("external Emby refresh must not be invoked when disabled: full=%d byMedia=%v",
			env.emby.fullRefresh, env.emby.refreshedBy)
	}
	if env.emby.syncCalls != 1 {
		t.Fatalf("expected RunAIOrganize to seed empty local catalog once when media.enabled=true, got sync=%d", env.emby.syncCalls)
	}
	// Built-in VelaCinema indexer must have received all 3 organized files!
	if got := len(env.indexer.snapshot()); got != 3 {
		t.Fatalf("expected 3 VelaCinema index calls, got %d", got)
	}

	// When BOTH Emby.Enabled == false AND Media.Enabled == false, RunAIOrganize must NOT call SyncLibrary either.
	envOff := newHookTestEnv(t, "hardlink", false)
	if _, err := envOff.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.Enabled = false
		return nil
	}); err != nil {
		t.Fatalf("disable media: %v", err)
	}
	writeFileBytes(t, filepath.Join(envOff.unknownDir, "Wall-E.2008.1080p.mkv"), []byte("walle-bytes"))
	offSum, err := envOff.svc.RunAIOrganize(context.Background(), envOff.unknownDir, false)
	if err != nil || offSum.Organized != 1 {
		t.Fatalf("RunAIOrganize both disabled unexpected: sum=%+v err=%v", offSum, err)
	}
	if envOff.emby.syncCalls != 0 || envOff.emby.fullRefresh != 0 || len(envOff.emby.refreshedBy) != 0 {
		t.Fatalf("expected 0 catalog calls when both Emby & Media disabled, got sync=%d full=%d byMedia=%v",
			envOff.emby.syncCalls, envOff.emby.fullRefresh, envOff.emby.refreshedBy)
	}
}

func TestEmbyFreeClosedLoop_RunAIOrganizeSeedsCatalogAndRealMediaService(t *testing.T) {
	t.Run("SeedsPlannerIndexViaLocalCatalog", func(t *testing.T) {
		env := newHookTestEnv(t, "hardlink", false)
		existingShowDir := filepath.Join(env.tvDir, "国产剧", "庆余年 CustomDir")
		if err := os.MkdirAll(existingShowDir, 0o755); err != nil {
			t.Fatalf("mkdir existingShowDir: %v", err)
		}
		env.emby.items = []model.EmbyItem{
			{
				ID:       "local-series-qyn",
				Name:     "庆余年",
				ItemType: "Series",
				Year:     "2019",
				Path:     existingShowDir,
			},
		}

		epSrc := filepath.Join(env.unknownDir, "庆余年.2019.S01E02.1080p.WEB-DL.mkv")
		writeFileBytes(t, epSrc, []byte("qyn-ep02-bytes"))

		sum, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false)
		if err != nil {
			t.Fatalf("RunAIOrganize failed: %v", err)
		}
		if sum.Organized != 1 || sum.Failed != 0 || sum.EmbyRefreshed {
			t.Fatalf("unexpected RunAIOrganize summary: %+v", sum)
		}
		if env.emby.syncCalls != 1 {
			t.Fatalf("expected SyncLibrary called once to seed PlannerIndex in Emby-free mode, got %d", env.emby.syncCalls)
		}
		if env.emby.fullRefresh != 0 || len(env.emby.refreshedBy) != 0 {
			t.Fatalf("expected 0 external Emby refresh calls, got full=%d byMedia=%v", env.emby.fullRefresh, env.emby.refreshedBy)
		}

		indexed := env.indexer.snapshot()
		if len(indexed) != 1 {
			t.Fatalf("expected 1 IndexOrganizedFile call, got %d", len(indexed))
		}
		wantPrefix := filepath.Clean(existingShowDir) + string(filepath.Separator)
		if !strings.HasPrefix(filepath.Clean(indexed[0].rec.TargetPath), wantPrefix) {
			t.Fatalf("expected PlannerIndex seeded from LocalCatalog to align target under %s, got %s",
				existingShowDir, indexed[0].rec.TargetPath)
		}
	})

	t.Run("RealMediaServiceIndexesAndAlignsExistingFolder", func(t *testing.T) {
		env := newHookTestEnv(t, "hardlink", false)
		if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
			c.Emby.Enabled = false
			c.Media.Enabled = true
			c.Media.WriteNFO = false
			return nil
		}); err != nil {
			t.Fatalf("modify config: %v", err)
		}

		mediaSvc := media.NewService(env.cfgMgr, env.st, nil, nil)
		t.Cleanup(func() { _ = mediaSvc.Close() })
		env.svc.SetMediaIndexer(mediaSvc)

		// 1. Organize a movie with Emby disabled -> real media.Service must index it immediately into SQLite.
		movieSrc := filepath.Join(env.syncDir, "Inception.2010.1080p.BluRay.mkv")
		writeFileBytes(t, movieSrc, []byte("inception-real-media-bytes"))
		dirSum, err := env.svc.SyncDirectories(context.Background(), "", false)
		if err != nil || dirSum.Organized != 1 {
			t.Fatalf("SyncDirectories movie unexpected: sum=%+v err=%v", dirSum, err)
		}
		exists, _, err := mediaSvc.Catalog().ExistsMovie("", "Inception", "2010")
		if err != nil || !exists {
			t.Fatalf("expected real VelaCinema LocalCatalog to immediately find indexed movie Inception (2010), exists=%v err=%v", exists, err)
		}

		// 2. Seed an existing series in VelaCinema's SQLite media_items under a custom category folder (emby_items stays empty!),
		//    then organize S01E02 via RunAIOrganize -> loadContext must read media_items and align into that exact folder
		//    instead of creating a duplicate folder under the default secondary category ("欧美剧").
		customShowDir := filepath.Join(env.tvDir, "经典收藏", "Shogun (2024)")
		ep1Path := filepath.Join(customShowDir, "Season 1", "Shogun - S01E01.mkv")
		writeFileBytes(t, ep1Path, []byte("shogun-ep01-bytes"))
		if _, err := mediaSvc.ScanAll(context.Background(), true); err != nil {
			t.Fatalf("mediaSvc.ScanAll: %v", err)
		}
		// Ensure emby_items table is completely empty to prove alignment comes purely from VelaCinema media_items!
		if err := env.st.ReplaceEmbyItems(nil); err != nil {
			t.Fatalf("clear emby_items: %v", err)
		}

		ep2Src := filepath.Join(env.unknownDir, "Shogun.2024.S01E02.1080p.WEB-DL.mkv")
		writeFileBytes(t, ep2Src, []byte("shogun-ep02-bytes"))
		aiSum, err := env.svc.RunAIOrganize(context.Background(), env.unknownDir, false)
		if err != nil || aiSum.Organized != 1 {
			t.Fatalf("RunAIOrganize ep2 unexpected: sum=%+v err=%v", aiSum, err)
		}
		wantPrefix := filepath.Clean(customShowDir) + string(filepath.Separator)
		gotTarget := aiSum.Records[0].TargetPath
		if !strings.HasPrefix(filepath.Clean(gotTarget), wantPrefix) {
			t.Fatalf("expected Emby-free loadContext to align S01E02 into existing VelaCinema folder %s, got %s",
				customShowDir, gotTarget)
		}

		missing, found, err := mediaSvc.Catalog().MissingEpisodes("", "Shogun", 1, 3, 1)
		if err != nil || !found || !reflect.DeepEqual(missing, []int{3}) {
			t.Fatalf("expected VelaCinema LocalCatalog MissingEpisodes=[3] after S01E01+S01E02, got missing=%v found=%v err=%v",
				missing, found, err)
		}
	})
}

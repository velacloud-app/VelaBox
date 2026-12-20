package applog

import (
	"bytes"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStoreRotationAndStrictSizeCap(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	// Use small cap (8 KiB total, 2 KiB segment) to verify automatic deletion of oldest logs.
	st, err := NewStore(dir, Options{
		MaxTotalBytes: 8 * 1024,
		SegmentBytes:  2 * 1024,
		MemCapacity:   500,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	payload := strings.Repeat("A", 200)
	for i := 0; i < 120; i++ {
		st.Record(LevelInfo, "media", payload, false)
	}

	stats := st.Stats()
	if stats.TotalBytes > 8*1024 {
		t.Fatalf("total log bytes exceeded cap: got %d > %d", stats.TotalBytes, 8*1024)
	}
	if stats.FileCount == 0 || stats.FileCount > 5 {
		t.Fatalf("unexpected segment file count: %d", stats.FileCount)
	}

	// Verify actual disk usage matches cap strictly.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	var diskBytes int64
	for _, de := range entries {
		fi, err := de.Info()
		if err == nil {
			diskBytes += fi.Size()
		}
	}
	if diskBytes > 8*1024 {
		t.Fatalf("disk usage %d exceeded cap %d", diskBytes, 8*1024)
	}

	// Reload from disk and confirm persistence across restarts.
	if err := st.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	st2, err := NewStore(dir, Options{
		MaxTotalBytes: 8 * 1024,
		SegmentBytes:  2 * 1024,
		MemCapacity:   500,
	})
	if err != nil {
		t.Fatalf("reload NewStore: %v", err)
	}
	defer st2.Close()
	res := st2.Query(QueryOptions{Limit: 100})
	if len(res.Items) == 0 {
		t.Fatalf("expected persisted entries after reload, got 0")
	}
	if res.LatestID < 120 {
		t.Fatalf("expected resumed monotonic ID >= 120, got %d", res.LatestID)
	}
}

func TestStoreFilteringIncrementalAndSecretScrubbing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	st, err := NewStore(dir, Options{MaxTotalBytes: 1024 * 1024})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	e1 := st.Record(LevelInfo, "media", "扫描开始 https://api.tmdb.org/3/test?api_key=supersecret123", false)
	e2 := st.Record(LevelWarn, "subscribe", "代理 socks5://alice:mypassword@192.168.1.2:1080 重试中", false)
	e3 := st.Record(LevelError, "brush", "抓取失败 Bearer abcdefgh1234567890", false)

	if strings.Contains(e1.Message, "supersecret123") {
		t.Fatalf("api_key leaked: %q", e1.Message)
	}
	if strings.Contains(e2.Message, "mypassword") {
		t.Fatalf("proxy password leaked: %q", e2.Message)
	}
	if strings.Contains(e3.Message, "abcdefgh1234567890") {
		t.Fatalf("bearer token leaked: %q", e3.Message)
	}

	// Filter warn+
	warnPlus := st.Query(QueryOptions{Level: "warn+"})
	if len(warnPlus.Items) != 2 {
		t.Fatalf("expected 2 warn+ entries, got %d", len(warnPlus.Items))
	}
	// Filter module
	brushOnly := st.Query(QueryOptions{Module: "brush"})
	if len(brushOnly.Items) != 1 || brushOnly.Items[0].ID != e3.ID {
		t.Fatalf("unexpected brush filter result: %+v", brushOnly.Items)
	}
	// Incremental after_id
	inc := st.Query(QueryOptions{AfterID: e1.ID})
	if len(inc.Items) != 2 || inc.Items[0].ID != e2.ID || inc.Items[1].ID != e3.ID {
		t.Fatalf("unexpected incremental query result: %+v", inc.Items)
	}

	// Export plain text
	var buf bytes.Buffer
	if err := st.ExportText(&buf, QueryOptions{Module: "media"}); err != nil {
		t.Fatalf("ExportText: %v", err)
	}
	if !strings.Contains(buf.String(), "[media    ]") || strings.Contains(buf.String(), "supersecret123") {
		t.Fatalf("unexpected export output: %q", buf.String())
	}

	// Clear resets stats & entries
	if err := st.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	afterClear := st.Query(QueryOptions{})
	if len(afterClear.Items) != 0 || afterClear.Stats.TotalBytes != 0 {
		t.Fatalf("expected empty store after Clear, got len=%d bytes=%d", len(afterClear.Items), afterClear.Stats.TotalBytes)
	}
}

func TestStdLogAndSlogBridges(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	st, err := NewStore(dir, Options{MaxTotalBytes: 1024 * 1024})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	var echo bytes.Buffer
	stdLogger := log.New(StdLogWriter(st, &echo), "", log.LstdFlags)
	stdLogger.Printf("[Brush] started task 1")
	stdLogger.Printf("[Media] scan failed: permission denied")

	slogger := slog.New(NewSlogHandler(st, slog.NewTextHandler(&echo, nil)))
	slogger.Warn("media hydration retry", "item_id", "mov_1")

	res := st.Query(QueryOptions{Limit: 10})
	if len(res.Items) != 3 {
		t.Fatalf("expected 3 captured logs, got %d: %+v", len(res.Items), res.Items)
	}
	if res.Items[0].Module != "brush" || res.Items[0].Level != LevelInfo {
		t.Fatalf("unexpected item 0: %+v", res.Items[0])
	}
	if res.Items[1].Module != "media" || res.Items[1].Level != LevelError {
		t.Fatalf("unexpected item 1: %+v", res.Items[1])
	}
	if res.Items[2].Module != "media" || res.Items[2].Level != LevelWarn || !strings.Contains(res.Items[2].Message, "item_id=mov_1") {
		t.Fatalf("unexpected item 2: %+v", res.Items[2])
	}

	// Go's slog.SetDefault bridges stdlib log.Printf("[Tag] ...") as slog.LevelInfo.
	// Verify bracket tag takes precedence over keywords inside URLs and upgrades failure severity.
	slogger.Info(`[Updater] deferred startup update check failed: Get "https://download.velacloud.app/velabox/latest.json": timeout`)
	slogger.Info(`[Scheduler] started 12 periodic jobs`)
	res2 := st.Query(QueryOptions{Module: "system,updater", Limit: 10})
	foundUpdater := false
	for _, it := range res2.Items {
		if it.Module == "updater" && it.Level == LevelError && !strings.HasPrefix(it.Message, "[Updater]") {
			foundUpdater = true
		}
	}
	if !foundUpdater {
		t.Fatalf("expected bracket-tagged updater error in system,updater query, got %+v", res2.Items)
	}
}

func TestSecretScrubbingExpandedPatterns(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "logs")
	st, err := NewStore(dir, Options{MaxTotalBytes: 1024 * 1024})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	cases := []struct {
		name   string
		input  string
		leaked []string
		kept   []string
	}{
		{
			name:   "query params sign passkey x-api-key x_api_key auth",
			input:  "GET https://tracker.example.invalid/rss?passkey=pkSecret99&sign=hmacSig88&x-api-key=hdrKey77&x_api_key=altKey66&auth=authTok55&id=42",
			leaked: []string{"pkSecret99", "hmacSig88", "hdrKey77", "altKey66", "authTok55"},
			kept:   []string{"passkey=***", "sign=***", "x-api-key=***", "x_api_key=***", "auth=***", "id=42"},
		},
		{
			name:   "key-value equals sign passkey x-api-key x_api_key secret",
			input:  "request failed sign=kvSig11 passkey=kvPass22 x-api-key=kvKey33 x_api_key=kvKey44 secret=kvSec55 item_id=mov_1",
			leaked: []string{"kvSig11", "kvPass22", "kvKey33", "kvKey44", "kvSec55"},
			kept:   []string{"sign=***", "passkey=***", "x-api-key=***", "x_api_key=***", "secret=***", "item_id=mov_1"},
		},
		{
			name:   "header colon x-api-key and uppercase BEARER",
			input:  "upstream rejected X-API-Key: colonKey999 and BEARER upperToken123456",
			leaked: []string{"colonKey999", "upperToken123456"},
			kept:   []string{"X-API-Key: ***", "BEARER ***"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := st.Record(LevelWarn, "system", tc.input, false)
			for _, bad := range tc.leaked {
				if strings.Contains(e.Message, bad) {
					t.Errorf("secret %q leaked in %q", bad, e.Message)
				}
			}
			for _, good := range tc.kept {
				if !strings.Contains(e.Message, good) {
					t.Errorf("expected %q in sanitized message %q", good, e.Message)
				}
			}
		})
	}
}

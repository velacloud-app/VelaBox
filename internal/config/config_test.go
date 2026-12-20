package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestConfigLoadUpdatePersist(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	cfg := mgr.Get()
	if cfg.Server.Port != 3000 || cfg.Organizer.BackupRetainCount != 3 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.Emby.Enabled {
		t.Fatalf("expected Default().Emby.Enabled == false (Emby-free by default), got true")
	}
	if !cfg.Media.Enabled {
		t.Fatalf("expected Default().Media.Enabled == true, got false")
	}
	cfg.Server.Port = 8088
	cfg.MTeam.APIKey = "test-key"
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	mgr2, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("reload manager: %v", err)
	}
	if mgr2.Get().Server.Port != 8088 || mgr2.Get().MTeam.APIKey != "test-key" {
		t.Fatalf("persisted config mismatch: %+v", mgr2.Get())
	}
}

func TestConfigDeepCloneAllNestedSlices(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	input := mgr.Get()
	input.MTeam.LargePackCategories = []string{"401"}
	input.QBittorrent.PathMappings = []PathMapping{{SavePath: "/a", ContainerPath: "/b"}}
	input.Douban.Users = []string{"u1"}
	input.Douban.Types = []string{"wish"}
	input.Organizer.IgnoredFiles = []string{"sample"}
	input.Organizer.IgnoredPaths = []string{"/brush"}
	input.Organizer.SyncDirs = []SyncDirConfig{
		{ID: "d1", Enabled: true, IgnoredKeywords: []string{"kw1", "kw2"}},
	}
	input.Subscribe.DefaultFilter.Teams = []string{"CMCT", "FRDS"}
	input.AutoRemove.Rules = []AutoRemoveRule{
		{Name: "r1", Enabled: true, Categories: []string{"movies"}, Tags: []string{"BRUSH"}},
	}

	if err := mgr.Update(input); err != nil {
		t.Fatalf("update: %v", err)
	}

	// Mutate caller's input slices after Update; internal state must not change.
	input.MTeam.LargePackCategories[0] = "MUTATED"
	input.QBittorrent.PathMappings[0].SavePath = "MUTATED"
	input.Douban.Users[0] = "MUTATED"
	input.Douban.Types[0] = "MUTATED"
	input.Organizer.IgnoredFiles[0] = "MUTATED"
	input.Organizer.IgnoredPaths[0] = "MUTATED"
	input.Organizer.SyncDirs[0].IgnoredKeywords[0] = "MUTATED"
	input.Subscribe.DefaultFilter.Teams[0] = "MUTATED"
	input.AutoRemove.Rules[0].Categories[0] = "MUTATED"
	input.AutoRemove.Rules[0].Tags[0] = "MUTATED"

	snap := mgr.Get()
	if snap.Subscribe.DefaultFilter.Teams[0] != "CMCT" ||
		snap.Organizer.SyncDirs[0].IgnoredKeywords[0] != "kw1" ||
		snap.AutoRemove.Rules[0].Categories[0] != "movies" ||
		snap.AutoRemove.Rules[0].Tags[0] != "BRUSH" ||
		snap.MTeam.LargePackCategories[0] != "401" ||
		snap.QBittorrent.PathMappings[0].SavePath != "/a" {
		t.Fatalf("Update() did not deep-copy nested slices: %+v", snap)
	}

	// Mutate Get() snapshot slices; subsequent Get() must remain unaffected.
	snap.Subscribe.DefaultFilter.Teams[0] = "SNAP-MUTATED"
	snap.Organizer.SyncDirs[0].IgnoredKeywords[0] = "SNAP-MUTATED"
	snap.AutoRemove.Rules[0].Categories[0] = "SNAP-MUTATED"
	snap.AutoRemove.Rules[0].Tags[0] = "SNAP-MUTATED"

	fresh := mgr.Get()
	if fresh.Subscribe.DefaultFilter.Teams[0] != "CMCT" ||
		fresh.Organizer.SyncDirs[0].IgnoredKeywords[0] != "kw1" ||
		fresh.AutoRemove.Rules[0].Categories[0] != "movies" ||
		fresh.AutoRemove.Rules[0].Tags[0] != "BRUSH" {
		t.Fatalf("Get() did not deep-copy nested slices: %+v", fresh)
	}
}

func TestConfigModifyAtomicConcurrentAndRollback(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	// Error returned by fn must not mutate runtime config or disk.
	_, err = mgr.Modify(func(c *Config) error {
		c.Server.Port = 9999
		return errors.New("validation failed")
	})
	if err == nil {
		t.Fatalf("expected error from Modify")
	}
	if mgr.Get().Server.Port != 3000 {
		t.Fatalf("failed Modify mutated runtime port: %d", mgr.Get().Server.Port)
	}

	// Concurrent Modify calls must never lose updates.
	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, mErr := mgr.Modify(func(c *Config) error {
				c.Douban.Users = append(c.Douban.Users, fmt.Sprintf("user-%d", idx))
				return nil
			})
			if mErr != nil {
				errCh <- mErr
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for mErr := range errCh {
		t.Fatalf("concurrent Modify error: %v", mErr)
	}

	got := mgr.Get()
	if len(got.Douban.Users) != workers {
		t.Fatalf("expected %d users after concurrent Modify, got %d (%v)", workers, len(got.Douban.Users), got.Douban.Users)
	}
}

func TestConfigEnvOnlySecretsNotPersistedUnlessOverridden(t *testing.T) {
	t.Setenv("VELABOX_API_KEY", "env-server-secret")
	t.Setenv("MTEAM_API_KEY", "env-mteam-secret")
	t.Setenv("EMBY_API_KEY", "env-emby-secret")
	t.Setenv("AI_API_KEY", "env-ai-secret")
	t.Setenv("TMDB_API_KEY", "env-tmdb-secret")
	t.Setenv("DOUBAN_FRODO_API_KEY", "env-frodo-key")
	t.Setenv("DOUBAN_FRODO_API_SECRET", "env-frodo-secret")
	t.Setenv("DOUBAN_FRODO_REFERER", "https://example.invalid/env-frodo")

	cfgPath := filepath.Join(t.TempDir(), "velabox.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	// Runtime config has all env secrets.
	rt := mgr.Get()
	if rt.Server.APIKey != "env-server-secret" ||
		mgr.APIKey() != "env-server-secret" ||
		rt.MTeam.APIKey != "env-mteam-secret" ||
		rt.Emby.APIKey != "env-emby-secret" ||
		rt.AI.APIKey != "env-ai-secret" ||
		rt.TMDB.APIKey != "env-tmdb-secret" ||
		rt.Douban.FrodoAPIKey != "env-frodo-key" ||
		rt.Douban.FrodoAPISecret != "env-frodo-secret" ||
		rt.Douban.FrodoReferer != "https://example.invalid/env-frodo" {
		t.Fatalf("runtime config missing env secrets: %+v", rt)
	}

	envSecrets := []string{
		"env-server-secret",
		"env-mteam-secret",
		"env-emby-secret",
		"env-ai-secret",
		"env-tmdb-secret",
		"env-frodo-key",
		"env-frodo-secret",
		"https://example.invalid/env-frodo",
	}

	// Initial disk file must NOT contain env-only secrets.
	raw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read disk yaml: %v", err)
	}
	for _, secret := range envSecrets {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("initial yaml leaked env secret %q", secret)
		}
	}

	// Saving an unrelated setting must NOT leak env-only secrets to disk, while keeping runtime populated.
	if _, err := mgr.Modify(func(c *Config) error {
		c.MTeam.LargePackMinGB = 75
		return nil
	}); err != nil {
		t.Fatalf("modify unrelated: %v", err)
	}
	raw2, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read disk yaml after unrelated modify: %v", err)
	}
	for _, secret := range envSecrets {
		if strings.Contains(string(raw2), secret) {
			t.Fatalf("unrelated modify leaked env secret %q to disk", secret)
		}
	}
	if mgr.Get().MTeam.APIKey != "env-mteam-secret" ||
		mgr.Get().Server.APIKey != "env-server-secret" ||
		mgr.Get().Douban.FrodoAPIKey != "env-frodo-key" ||
		mgr.Get().Douban.FrodoAPISecret != "env-frodo-secret" ||
		mgr.Get().Douban.FrodoReferer != "https://example.invalid/env-frodo" ||
		mgr.Get().MTeam.LargePackMinGB != 75 {
		t.Fatalf("runtime state mismatch after unrelated modify: server=%+v mteam=%+v douban=%+v", mgr.Get().Server, mgr.Get().MTeam, mgr.Get().Douban)
	}

	// Explicitly overriding MTeam.APIKey and Server.APIKey persists those overrides while keeping other env-only secrets off disk.
	if _, err := mgr.Modify(func(c *Config) error {
		c.MTeam.APIKey = "user-explicit-mteam-key"
		c.Server.APIKey = "user-explicit-server-key"
		return nil
	}); err != nil {
		t.Fatalf("modify explicit secret: %v", err)
	}
	raw3, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read disk yaml after explicit override: %v", err)
	}
	var diskCfg Config
	if err := yaml.Unmarshal(raw3, &diskCfg); err != nil {
		t.Fatalf("unmarshal disk yaml: %v", err)
	}
	if diskCfg.MTeam.APIKey != "user-explicit-mteam-key" || diskCfg.Server.APIKey != "user-explicit-server-key" {
		t.Fatalf("expected explicit overrides on disk, got mteam=%q server=%q", diskCfg.MTeam.APIKey, diskCfg.Server.APIKey)
	}
	if diskCfg.Emby.APIKey != "" || diskCfg.AI.APIKey != "" || diskCfg.TMDB.APIKey != "" ||
		diskCfg.Douban.FrodoAPIKey != "" || diskCfg.Douban.FrodoAPISecret != "" || diskCfg.Douban.FrodoReferer != "" {
		t.Fatalf("other env-only secrets leaked to disk: emby=%q ai=%q tmdb=%q frodoKey=%q frodoSecret=%q frodoReferer=%q",
			diskCfg.Emby.APIKey, diskCfg.AI.APIKey, diskCfg.TMDB.APIKey,
			diskCfg.Douban.FrodoAPIKey, diskCfg.Douban.FrodoAPISecret, diskCfg.Douban.FrodoReferer)
	}
	if mgr.Get().Emby.APIKey != "env-emby-secret" ||
		mgr.Get().MTeam.APIKey != "user-explicit-mteam-key" ||
		mgr.Get().Server.APIKey != "user-explicit-server-key" ||
		mgr.Get().Douban.FrodoAPIKey != "env-frodo-key" {
		t.Fatalf("runtime secrets mismatch after explicit override")
	}
}

func TestConfigAITimeoutAndRetriesBounds(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "velabox.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	if _, err := mgr.Modify(func(c *Config) error {
		c.AI.TimeoutSeconds = 90
		c.AI.MaxRetries = 2
		return nil
	}); err != nil {
		t.Fatalf("modify ai timeout 90: %v", err)
	}
	if got := mgr.Get().AI; got.TimeoutSeconds != 90 || got.MaxRetries != 2 {
		t.Fatalf("expected timeout=90 retries=2, got %+v", got)
	}
	if _, err := mgr.Modify(func(c *Config) error {
		c.AI.TimeoutSeconds = 999
		c.AI.MaxRetries = 20
		return nil
	}); err != nil {
		t.Fatalf("modify ai upper clamp: %v", err)
	}
	if got := mgr.Get().AI; got.TimeoutSeconds != 180 || got.MaxRetries != 5 {
		t.Fatalf("expected upper clamp timeout=180 retries=5, got %+v", got)
	}
	if _, err := mgr.Modify(func(c *Config) error {
		c.AI.TimeoutSeconds = 0
		c.AI.MaxRetries = -2
		return nil
	}); err != nil {
		t.Fatalf("modify ai lower clamp: %v", err)
	}
	if got := mgr.Get().AI; got.TimeoutSeconds != 30 || got.MaxRetries != 0 {
		t.Fatalf("expected lower clamp timeout=30 retries=0, got %+v", got)
	}
}

func TestConfigReadOnlyAPIKeyAndLockFreeConcurrentReads(t *testing.T) {
	// Nil and uninitialized managers safely fall back to defaults.
	var nilMgr *Manager
	if nilMgr.ReadOnly().Server.Port != 3000 || nilMgr.APIKey() != "" {
		t.Fatalf("unexpected nil manager ReadOnly/APIKey")
	}
	uninit := &Manager{}
	if uninit.ReadOnly().Server.Port != 3000 || uninit.APIKey() != "" {
		t.Fatalf("unexpected uninitialized manager ReadOnly/APIKey")
	}

	cfgPath := filepath.Join(t.TempDir(), "velabox.yaml")
	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	snap1 := mgr.ReadOnly()
	snap2 := mgr.ReadOnly()
	if snap1 != snap2 {
		t.Fatalf("expected ReadOnly() to return identical snapshot pointer when unchanged")
	}
	if mgr.APIKey() != "" {
		t.Fatalf("expected empty default APIKey, got %q", mgr.APIKey())
	}

	// Update Server.APIKey with surrounding whitespace and verify APIKey() trims it
	// while the previously captured ReadOnly() snapshot stays immutable.
	if _, err := mgr.Modify(func(c *Config) error {
		c.Server.APIKey = "  secret-token-123 \t\n"
		c.Server.Port = 8123
		c.Douban.Users = []string{"alice"}
		return nil
	}); err != nil {
		t.Fatalf("modify api key: %v", err)
	}

	snap3 := mgr.ReadOnly()
	if snap3 == snap1 {
		t.Fatalf("expected ReadOnly() pointer to advance after Modify")
	}
	if snap1.Server.Port != 3000 || snap1.Server.APIKey != "" || len(snap1.Douban.Users) != 0 {
		t.Fatalf("previous ReadOnly() snapshot was mutated in place: %+v", snap1)
	}
	if snap3.Server.Port != 8123 || mgr.APIKey() != "secret-token-123" {
		t.Fatalf("unexpected updated ReadOnly/APIKey: port=%d apiKey=%q", snap3.Server.Port, mgr.APIKey())
	}

	// Prove readers (Get, ReadOnly, APIKey) are never blocked while a writer holds mu.
	inModify := make(chan struct{})
	releaseModify := make(chan struct{})
	modifyDone := make(chan error, 1)
	go func() {
		_, mErr := mgr.Modify(func(c *Config) error {
			close(inModify)
			<-releaseModify
			c.Server.APIKey = "rotated-key"
			c.Server.Port = 8456
			return nil
		})
		modifyDone <- mErr
	}()

	<-inModify
	// While Modify holds mu, readers must complete immediately and still see the previous committed snapshot.
	if got := mgr.APIKey(); got != "secret-token-123" {
		t.Fatalf("expected committed APIKey during in-flight Modify, got %q", got)
	}
	if got := mgr.ReadOnly().Server.Port; got != 8123 {
		t.Fatalf("expected committed ReadOnly port during in-flight Modify, got %d", got)
	}
	if got := mgr.Get().Server.Port; got != 8123 {
		t.Fatalf("expected committed Get port during in-flight Modify, got %d", got)
	}
	close(releaseModify)
	if err := <-modifyDone; err != nil {
		t.Fatalf("Modify failed: %v", err)
	}
	if mgr.APIKey() != "rotated-key" || mgr.ReadOnly().Server.Port != 8456 {
		t.Fatalf("expected rotated config after Modify, got key=%q port=%d", mgr.APIKey(), mgr.ReadOnly().Server.Port)
	}

	// Stress concurrent Get / ReadOnly / APIKey readers alongside concurrent Modify writers under -race.
	const writers = 6
	const readers = 8
	const iters = 25

	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	errCh := make(chan error, writers+readers)

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				ro := mgr.ReadOnly()
				_ = ro.Server.Port
				for _, u := range ro.Douban.Users {
					_ = len(u)
				}
				key := mgr.APIKey()
				if key == "" {
					errCh <- errors.New("observed unexpected empty APIKey during concurrent Modify")
					return
				}
				g := mgr.Get()
				if g.Server.Port <= 0 {
					errCh <- fmt.Errorf("invalid port from Get(): %d", g.Server.Port)
					return
				}
			}
		}()
	}

	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			for i := 0; i < iters; i++ {
				_, mErr := mgr.Modify(func(c *Config) error {
					c.Server.Port = 8000 + id*100 + i
					c.Server.APIKey = fmt.Sprintf("  key-%d-%d  ", id, i)
					c.Douban.Users = append(c.Douban.Users[:0], fmt.Sprintf("u-%d-%d", id, i))
					return nil
				})
				if mErr != nil {
					errCh <- mErr
					return
				}
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Fatalf("concurrent read/modify error: %v", e)
	}
}

func TestConfigAutoUpdateDefaultsNormalizationAndBackwardsCompat(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "legacy.yaml")

	// Simulate an existing config.yaml from v1.1.2 without an auto_update block.
	if err := os.WriteFile(cfgPath, []byte("server:\n  port: 3005\n"), 0o644); err != nil {
		t.Fatalf("write legacy yaml: %v", err)
	}

	mgr, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("load legacy yaml: %v", err)
	}
	cfg := mgr.Get()
	if cfg.Server.Port != 3005 {
		t.Fatalf("expected legacy port 3005, got %d", cfg.Server.Port)
	}
	if !cfg.AutoUpdate.Enabled || cfg.AutoUpdate.CheckIntervalHours != 24 || cfg.AutoUpdate.AutoApply || cfg.AutoUpdate.Channel != "stable" || cfg.AutoUpdate.FeedURL != "" {
		t.Fatalf("unexpected auto_update defaults for legacy config: %+v", cfg.AutoUpdate)
	}

	// Normalization & persistence check.
	if _, err := mgr.Modify(func(c *Config) error {
		c.AutoUpdate.Enabled = false
		c.AutoUpdate.CheckIntervalHours = 9999
		c.AutoUpdate.AutoApply = true
		c.AutoUpdate.Channel = "  BETA  "
		c.AutoUpdate.FeedURL = "  https://download.velacloud.app/velabox/latest.json  "
		c.AutoUpdate.SkippedVersion = " 1.3.0 "
		return nil
	}); err != nil {
		t.Fatalf("modify auto_update: %v", err)
	}

	reloaded, err := NewManager(cfgPath)
	if err != nil {
		t.Fatalf("reload config: %v", err)
	}
	got := reloaded.Get().AutoUpdate
	if got.Enabled || got.CheckIntervalHours != 720 || !got.AutoApply || got.Channel != "beta" ||
		got.FeedURL != "https://download.velacloud.app/velabox/latest.json" || got.SkippedVersion != "1.3.0" {
		t.Fatalf("unexpected persisted auto_update: %+v", got)
	}
}

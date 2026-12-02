package applog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxTotalBytes caps total persisted log size at 10 MiB.
	DefaultMaxTotalBytes int64 = 10 * 1024 * 1024
	// DefaultSegmentBytes rotates segment files every 2 MiB so pruning drops oldest 2 MiB cleanly.
	DefaultSegmentBytes int64 = 2 * 1024 * 1024
	// DefaultMemCapacity keeps the latest 5000 structured entries in memory for instant UI queries.
	DefaultMemCapacity = 5000
	maxMessageRunes    = 4096
)

// Level represents normalized log severity.
type Level string

const (
	LevelDebug Level = "debug"
	LevelInfo  Level = "info"
	LevelWarn  Level = "warn"
	LevelError Level = "error"
)

// Entry represents a single unified structured log record.
type Entry struct {
	ID      int64  `json:"id"`
	Time    string `json:"ts"`
	Level   Level  `json:"level"`
	Module  string `json:"module"`
	Message string `json:"message"`
}

// Stats summarizes persisted disk usage and in-memory log counts.
type Stats struct {
	Dir            string         `json:"dir"`
	TotalBytes     int64          `json:"total_bytes"`
	MaxBytes       int64          `json:"max_bytes"`
	FileCount      int            `json:"file_count"`
	TotalEntries   int            `json:"total_entries"`
	LatestID       int64          `json:"latest_id"`
	CountsByLevel  map[string]int `json:"counts_by_level"`
	CountsByModule map[string]int `json:"counts_by_module"`
}

// QueryOptions filters log entries for UI viewing and incremental polling.
type QueryOptions struct {
	Module   string
	Level    string // "", "all", "debug", "info", "warn", "error", "warn+"
	Keyword  string
	AfterID  int64
	BeforeID int64
	Limit    int
}

// QueryResult is returned by Store.Query.
type QueryResult struct {
	Items        []Entry `json:"items"`
	TotalMatched int     `json:"total_matched"`
	LatestID     int64   `json:"latest_id"`
	Stats        Stats   `json:"stats"`
}

// Options configures a Store.
type Options struct {
	MaxTotalBytes int64
	SegmentBytes  int64
	MemCapacity   int
	Echo          io.Writer // optional writer (e.g. os.Stdout) for direct applog calls
}

type segFile struct {
	seq  int64
	path string
	size int64
}

// Store is a thread-safe, bounded (default 10 MiB) rotating JSONL log store
// with an in-memory ring buffer for low-latency querying and live polling.
type Store struct {
	mu            sync.RWMutex
	dir           string
	maxTotalBytes int64
	segmentBytes  int64
	memCap        int
	echo          io.Writer

	nextID     int64
	activeSeq  int64
	activeFile *os.File
	activeSize int64
	segments   []segFile
	totalBytes int64

	entries []Entry
	closed  bool
}

var (
	defaultStore atomic.Pointer[Store]

	reSegmentFile    = regexp.MustCompile(`^velabox-(\d+)\.jsonl$`)
	reStdLogPrefix   = regexp.MustCompile(`^\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}:\d{2}(?:\.\d+)?\s+`)
	reBracketTag     = regexp.MustCompile(`^\[([A-Za-z0-9_-]+)\]\s*(.*)$`)
	reQuerySecret    = regexp.MustCompile(`(?i)([?&](?:api_key|apikey|token|pass|password|cookie|secret)=)[^&\s"'<>]+`)
	reProxyCreds     = regexp.MustCompile(`(?i)((?:http|https|socks5h?|socks)://[^/\s:@]+:)([^/\s@]+)(@)`)
	reBearerSecret   = regexp.MustCompile(`(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
	reKeyValueSecret = regexp.MustCompile(`(?i)\b(api_key|apikey|password|cookie|token)\s*=\s*([^\s,;"'&]+)`)
)

// SetDefault sets the process-wide default applog Store.
func SetDefault(s *Store) {
	defaultStore.Store(s)
}

// Default returns the process-wide default applog Store (may be nil in unit tests).
func Default() *Store {
	return defaultStore.Load()
}

// NewStore opens or creates a rotating JSONL log store under dir and loads existing
// recent entries while strictly enforcing the configured MaxTotalBytes cap (default 10 MiB).
func NewStore(dir string, opts Options) (*Store, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, fmt.Errorf("applog dir is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir applog dir: %w", err)
	}
	maxTotal := opts.MaxTotalBytes
	if maxTotal <= 0 {
		maxTotal = DefaultMaxTotalBytes
	}
	segBytes := opts.SegmentBytes
	if segBytes <= 0 {
		segBytes = DefaultSegmentBytes
	}
	if segBytes > maxTotal {
		segBytes = maxTotal
	}
	// Ensure at least 2 segments fit within maxTotal so pruning never wipes all logs at once.
	if maxTotal >= 2048 && segBytes > maxTotal/2 {
		segBytes = maxTotal / 2
	}
	memCap := opts.MemCapacity
	if memCap <= 0 {
		memCap = DefaultMemCapacity
	}

	s := &Store{
		dir:           dir,
		maxTotalBytes: maxTotal,
		segmentBytes:  segBytes,
		memCap:        memCap,
		echo:          opts.Echo,
		entries:       make([]Entry, 0, minInt(memCap, 512)),
	}

	if err := s.loadExistingLocked(); err != nil {
		return nil, err
	}
	if err := s.openOrContinueActiveLocked(); err != nil {
		return nil, err
	}
	return s, nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (s *Store) loadExistingLocked() error {
	dirEntries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	var segs []segFile
	for _, de := range dirEntries {
		if de.IsDir() {
			continue
		}
		m := reSegmentFile.FindStringSubmatch(de.Name())
		if len(m) != 2 {
			continue
		}
		seq, pErr := strconv.ParseInt(m[1], 10, 64)
		if pErr != nil || seq <= 0 {
			continue
		}
		fi, iErr := de.Info()
		if iErr != nil {
			continue
		}
		segs = append(segs, segFile{
			seq:  seq,
			path: filepath.Join(s.dir, de.Name()),
			size: fi.Size(),
		})
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].seq < segs[j].seq })
	s.segments = segs
	s.recomputeTotalBytesLocked()
	s.pruneOldestLocked()

	// Replay remaining segments into in-memory buffer so logs survive restarts.
	var maxID int64
	for _, seg := range s.segments {
		f, oErr := os.Open(seg.path)
		if oErr != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 256*1024)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var e Entry
			if json.Unmarshal(line, &e) != nil || e.Message == "" {
				continue
			}
			if e.ID <= maxID {
				maxID++
				e.ID = maxID
			} else {
				maxID = e.ID
			}
			s.appendMemLocked(e)
		}
		_ = f.Close()
	}
	s.nextID = maxID
	if len(s.segments) > 0 {
		s.activeSeq = s.segments[len(s.segments)-1].seq
	}
	return nil
}

func (s *Store) openOrContinueActiveLocked() error {
	if s.activeFile != nil {
		_ = s.activeFile.Close()
		s.activeFile = nil
	}
	if len(s.segments) > 0 {
		last := s.segments[len(s.segments)-1]
		if last.size < s.segmentBytes {
			f, err := os.OpenFile(last.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err == nil {
				s.activeFile = f
				s.activeSeq = last.seq
				s.activeSize = last.size
				return nil
			}
		}
	}
	return s.rotateLocked()
}

func (s *Store) rotateLocked() error {
	if s.activeFile != nil {
		_ = s.activeFile.Close()
		s.activeFile = nil
	}
	s.activeSeq++
	p := filepath.Join(s.dir, fmt.Sprintf("velabox-%06d.jsonl", s.activeSeq))
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open log segment %s: %w", p, err)
	}
	s.activeFile = f
	s.activeSize = 0
	s.segments = append(s.segments, segFile{seq: s.activeSeq, path: p, size: 0})
	s.pruneOldestLocked()
	return nil
}

func (s *Store) recomputeTotalBytesLocked() {
	var total int64
	for _, seg := range s.segments {
		total += seg.size
	}
	s.totalBytes = total
}

func (s *Store) pruneOldestLocked() {
	for s.totalBytes > s.maxTotalBytes && len(s.segments) > 1 {
		oldest := s.segments[0]
		_ = os.Remove(oldest.path)
		s.totalBytes -= oldest.size
		if s.totalBytes < 0 {
			s.totalBytes = 0
		}
		s.segments = s.segments[1:]
	}
}

func (s *Store) appendMemLocked(e Entry) {
	if len(s.entries) >= s.memCap {
		// Drop oldest 10% batch to keep amortized O(1) slice maintenance.
		drop := s.memCap / 10
		if drop < 1 {
			drop = 1
		}
		copy(s.entries, s.entries[drop:])
		s.entries = s.entries[:len(s.entries)-drop]
	}
	s.entries = append(s.entries, e)
}

// Close flushes and closes the active log file.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.activeFile != nil {
		err := s.activeFile.Close()
		s.activeFile = nil
		return err
	}
	return nil
}

// Record appends a structured log entry to memory and disk (rotating & pruning to <= MaxTotalBytes).
// When echoLine is true and Store.echo is configured, also writes a human-readable line to echo.
func (s *Store) Record(level Level, module, message string, echoLine bool) Entry {
	if s == nil {
		return Entry{}
	}
	cleanMsg := sanitizeLogMessage(message)
	if cleanMsg == "" {
		return Entry{}
	}
	lvl := normalizeLevel(level)
	mod := NormalizeModule(module)
	now := time.Now()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Entry{}
	}
	s.nextID++
	e := Entry{
		ID:      s.nextID,
		Time:    now.Format("2006-01-02T15:04:05.000-07:00"),
		Level:   lvl,
		Module:  mod,
		Message: cleanMsg,
	}
	s.appendMemLocked(e)

	if line, err := json.Marshal(e); err == nil {
		line = append(line, '\n')
		lineLen := int64(len(line))
		if s.activeFile == nil || (s.activeSize > 0 && s.activeSize+lineLen > s.segmentBytes) {
			_ = s.rotateLocked()
		}
		if s.activeFile != nil {
			if n, wErr := s.activeFile.Write(line); wErr == nil && n > 0 {
				written := int64(n)
				s.activeSize += written
				s.totalBytes += written
				if len(s.segments) > 0 {
					s.segments[len(s.segments)-1].size = s.activeSize
				}
				if s.totalBytes > s.maxTotalBytes {
					s.pruneOldestLocked()
				}
			}
		}
	}
	echo := s.echo
	s.mu.Unlock()

	if echoLine && echo != nil {
		_, _ = fmt.Fprintf(echo, "%s [%s] [%s] %s\n",
			now.Format("2006/01/02 15:04:05"),
			strings.ToUpper(string(lvl)),
			mod,
			cleanMsg,
		)
	}
	return e
}

// Query filters in-memory entries and returns matching entries plus current disk/count stats.
func (s *Store) Query(opts QueryOptions) QueryResult {
	if s == nil {
		return QueryResult{Items: []Entry{}}
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	modFilter := strings.ToLower(strings.TrimSpace(opts.Module))
	if modFilter == "all" {
		modFilter = ""
	}
	lvlFilter := strings.ToLower(strings.TrimSpace(opts.Level))
	if lvlFilter == "all" {
		lvlFilter = ""
	}
	kw := strings.ToLower(strings.TrimSpace(opts.Keyword))

	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := s.buildStatsLocked()
	matched := make([]Entry, 0, minInt(limit, len(s.entries)))
	totalMatched := 0

	if opts.AfterID > 0 {
		// Incremental tail mode: ascending order for IDs strictly > AfterID.
		for _, e := range s.entries {
			if e.ID <= opts.AfterID {
				continue
			}
			if !entryMatches(e, modFilter, lvlFilter, kw) {
				continue
			}
			totalMatched++
			if len(matched) < limit {
				matched = append(matched, e)
			}
		}
	} else {
		// Reverse scan to pick latest matching entries first (optionally < BeforeID).
		for i := len(s.entries) - 1; i >= 0; i-- {
			e := s.entries[i]
			if opts.BeforeID > 0 && e.ID >= opts.BeforeID {
				continue
			}
			if !entryMatches(e, modFilter, lvlFilter, kw) {
				continue
			}
			totalMatched++
			if len(matched) < limit {
				matched = append(matched, e)
			}
		}
		// Reverse back to chronological ascending order so terminal/list views stay consistent.
		for i, j := 0, len(matched)-1; i < j; i, j = i+1, j-1 {
			matched[i], matched[j] = matched[j], matched[i]
		}
	}

	return QueryResult{
		Items:        matched,
		TotalMatched: totalMatched,
		LatestID:     s.nextID,
		Stats:        stats,
	}
}

// Stats returns current disk usage, file count, and per-level/module totals.
func (s *Store) Stats() Stats {
	if s == nil {
		return Stats{
			MaxBytes:       DefaultMaxTotalBytes,
			CountsByLevel:  map[string]int{},
			CountsByModule: map[string]int{},
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.buildStatsLocked()
}

func (s *Store) buildStatsLocked() Stats {
	byLevel := map[string]int{
		"debug": 0,
		"info":  0,
		"warn":  0,
		"error": 0,
	}
	byModule := make(map[string]int, 10)
	for _, e := range s.entries {
		byLevel[string(e.Level)]++
		byModule[e.Module]++
	}
	return Stats{
		Dir:            s.dir,
		TotalBytes:     s.totalBytes,
		MaxBytes:       s.maxTotalBytes,
		FileCount:      len(s.segments),
		TotalEntries:   len(s.entries),
		LatestID:       s.nextID,
		CountsByLevel:  byLevel,
		CountsByModule: byModule,
	}
}

// Clear removes all persisted log segments and empties the in-memory buffer.
func (s *Store) Clear() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeFile != nil {
		_ = s.activeFile.Close()
		s.activeFile = nil
	}
	for _, seg := range s.segments {
		_ = os.Remove(seg.path)
	}
	s.segments = nil
	s.totalBytes = 0
	s.activeSize = 0
	s.entries = s.entries[:0]
	return s.rotateLocked()
}

// ExportText streams matching persisted log entries from disk in plain-text format.
func (s *Store) ExportText(w io.Writer, opts QueryOptions) error {
	if s == nil || w == nil {
		return nil
	}
	modFilter := strings.ToLower(strings.TrimSpace(opts.Module))
	if modFilter == "all" {
		modFilter = ""
	}
	lvlFilter := strings.ToLower(strings.TrimSpace(opts.Level))
	if lvlFilter == "all" {
		lvlFilter = ""
	}
	kw := strings.ToLower(strings.TrimSpace(opts.Keyword))

	s.mu.RLock()
	paths := make([]string, len(s.segments))
	for i, seg := range s.segments {
		paths[i] = seg.path
	}
	s.mu.RUnlock()

	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 256*1024)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var e Entry
			if json.Unmarshal(line, &e) != nil {
				continue
			}
			if !entryMatches(e, modFilter, lvlFilter, kw) {
				continue
			}
			if _, wErr := fmt.Fprintf(w, "%s [%-5s] [%-9s] %s\n", e.Time, strings.ToUpper(string(e.Level)), e.Module, e.Message); wErr != nil {
				_ = f.Close()
				return wErr
			}
		}
		_ = f.Close()
	}
	return nil
}

func moduleMatches(entryMod, modFilter string) bool {
	if modFilter == "" {
		return true
	}
	if !strings.Contains(modFilter, ",") {
		return strings.EqualFold(entryMod, modFilter)
	}
	for _, part := range strings.Split(modFilter, ",") {
		if t := strings.TrimSpace(part); t != "" && strings.EqualFold(entryMod, t) {
			return true
		}
	}
	return false
}

func entryMatches(e Entry, modFilter, lvlFilter, kw string) bool {
	if !moduleMatches(e.Module, modFilter) {
		return false
	}
	if lvlFilter != "" {
		switch lvlFilter {
		case "warn+":
			if e.Level != LevelWarn && e.Level != LevelError {
				return false
			}
		case "info+":
			if e.Level == LevelDebug {
				return false
			}
		default:
			if string(e.Level) != lvlFilter {
				return false
			}
		}
	}
	if kw != "" {
		if !strings.Contains(strings.ToLower(e.Message), kw) &&
			!strings.Contains(strings.ToLower(e.Module), kw) &&
			!strings.Contains(strings.ToLower(string(e.Level)), kw) {
			return false
		}
	}
	return true
}

// --- Package-level convenience helpers ---

func Debug(module, msg string) {
	if st := Default(); st != nil {
		st.Record(LevelDebug, module, msg, false)
	}
}

func Debugf(module, format string, args ...any) {
	Debug(module, fmt.Sprintf(format, args...))
}

func Info(module, msg string) {
	if st := Default(); st != nil {
		st.Record(LevelInfo, module, msg, true)
	}
}

func Infof(module, format string, args ...any) {
	Info(module, fmt.Sprintf(format, args...))
}

func Warn(module, msg string) {
	if st := Default(); st != nil {
		st.Record(LevelWarn, module, msg, true)
	}
}

func Warnf(module, format string, args ...any) {
	Warn(module, fmt.Sprintf(format, args...))
}

func Error(module, msg string) {
	if st := Default(); st != nil {
		st.Record(LevelError, module, msg, true)
	}
}

func Errorf(module, format string, args ...any) {
	Error(module, fmt.Sprintf(format, args...))
}

// --- Standard library log.SetOutput interceptor ---

type stdLogWriter struct {
	store *Store
	echo  io.Writer
	mu    sync.Mutex
	buf   bytes.Buffer
}

// StdLogWriter returns an io.Writer suitable for log.SetOutput that forwards raw bytes to echo
// and captures every completed log line into store with inferred module and severity.
func StdLogWriter(store *Store, echo io.Writer) io.Writer {
	return &stdLogWriter{store: store, echo: echo}
}

func (w *stdLogWriter) Write(p []byte) (int, error) {
	if w.echo != nil {
		_, _ = w.echo.Write(p)
	}
	if w.store == nil || len(p) == 0 {
		return len(p), nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Write(p)
	for {
		data := w.buf.Bytes()
		idx := bytes.IndexByte(data, '\n')
		if idx < 0 {
			if w.buf.Len() > 16*1024 {
				w.captureLine(string(data))
				w.buf.Reset()
			}
			break
		}
		line := string(data[:idx])
		w.buf.Next(idx + 1)
		w.captureLine(line)
	}
	return len(p), nil
}

func (w *stdLogWriter) captureLine(raw string) {
	line := strings.TrimSpace(raw)
	if line == "" {
		return
	}
	line = reStdLogPrefix.ReplaceAllString(line, "")
	module := "system"
	msg := line
	if m := reBracketTag.FindStringSubmatch(line); len(m) == 3 {
		module = NormalizeModule(m[1])
		if strings.TrimSpace(m[2]) != "" {
			msg = strings.TrimSpace(m[2])
		}
	}
	lvl := inferLevelFromText(msg)
	w.store.Record(lvl, module, msg, false)
}

// --- Standard library log/slog Handler bridge ---

type slogBridge struct {
	store      *Store
	downstream slog.Handler
	attrs      []slog.Attr
	group      string
}

// NewSlogHandler wraps downstream so every slog record is also captured into store.
func NewSlogHandler(store *Store, downstream slog.Handler) slog.Handler {
	return &slogBridge{store: store, downstream: downstream}
}

func (h *slogBridge) Enabled(ctx context.Context, lvl slog.Level) bool {
	if h.downstream != nil {
		return h.downstream.Enabled(ctx, lvl)
	}
	return lvl >= slog.LevelInfo
}

func (h *slogBridge) Handle(ctx context.Context, r slog.Record) error {
	if h.store != nil {
		module := "system"
		var kv []string
		collect := func(a slog.Attr) {
			if a.Key == "" {
				return
			}
			val := strings.TrimSpace(a.Value.String())
			if strings.EqualFold(a.Key, "module") && val != "" {
				module = NormalizeModule(val)
				return
			}
			key := a.Key
			if h.group != "" {
				key = h.group + "." + key
			}
			kv = append(kv, fmt.Sprintf("%s=%s", key, val))
		}
		for _, a := range h.attrs {
			collect(a)
		}
		r.Attrs(func(a slog.Attr) bool {
			collect(a)
			return true
		})

		msg := strings.TrimSpace(r.Message)
		lvl := slogLevelToLevel(r.Level)
		if m := reBracketTag.FindStringSubmatch(msg); len(m) == 3 {
			if module == "system" {
				module = NormalizeModule(m[1])
			}
			if strings.TrimSpace(m[2]) != "" {
				msg = strings.TrimSpace(m[2])
			}
			if lvl == LevelInfo {
				lvl = inferLevelFromText(msg)
			}
		} else if module == "system" {
			module = inferModuleFromSlogMessage(msg)
		}
		if len(kv) > 0 {
			msg = msg + " (" + strings.Join(kv, ", ") + ")"
		}
		h.store.Record(lvl, module, msg, false)
	}
	if h.downstream != nil {
		return h.downstream.Handle(ctx, r)
	}
	return nil
}

func (h *slogBridge) WithAttrs(attrs []slog.Attr) slog.Handler {
	cp := &slogBridge{
		store:      h.store,
		attrs:      append(append([]slog.Attr(nil), h.attrs...), attrs...),
		group:      h.group,
		downstream: h.downstream,
	}
	if h.downstream != nil {
		cp.downstream = h.downstream.WithAttrs(attrs)
	}
	return cp
}

func (h *slogBridge) WithGroup(name string) slog.Handler {
	grp := name
	if h.group != "" && name != "" {
		grp = h.group + "." + name
	} else if h.group != "" {
		grp = h.group
	}
	cp := &slogBridge{
		store:      h.store,
		attrs:      append([]slog.Attr(nil), h.attrs...),
		group:      grp,
		downstream: h.downstream,
	}
	if h.downstream != nil {
		cp.downstream = h.downstream.WithGroup(name)
	}
	return cp
}

func slogLevelToLevel(lvl slog.Level) Level {
	switch {
	case lvl >= slog.LevelError:
		return LevelError
	case lvl >= slog.LevelWarn:
		return LevelWarn
	case lvl <= slog.LevelDebug:
		return LevelDebug
	default:
		return LevelInfo
	}
}

func normalizeLevel(l Level) Level {
	switch strings.ToLower(strings.TrimSpace(string(l))) {
	case "debug":
		return LevelDebug
	case "warn", "warning":
		return LevelWarn
	case "error", "err":
		return LevelError
	default:
		return LevelInfo
	}
}

// NormalizeModule maps module names and legacy bracket prefixes into canonical log modules.
func NormalizeModule(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "media", "cinema", "velacinema", "hybridcatalog", "transcode", "webdav", "artwork", "tmdb", "bangumi", "fanart":
		return "media"
	case "subscribe", "sub", "douban":
		return "subscribe"
	case "brush", "mteam", "m-team":
		return "brush"
	case "download", "qb", "qbittorrent", "autoremove":
		return "download"
	case "organizer", "organize", "ai", "embyaudit", "emby":
		return "organizer"
	case "storage", "storageguard", "spaceguard":
		return "storage"
	case "scheduler", "cron", "maintenance":
		return "scheduler"
	case "updater", "update":
		return "updater"
	default:
		return "system"
	}
}

func inferModuleFromSlogMessage(msg string) string {
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "media") || strings.Contains(low, "artwork") || strings.Contains(low, "hydration") || strings.Contains(low, "transcode") || strings.Contains(low, "webdav"):
		return "media"
	case strings.Contains(low, "subscribe") || strings.Contains(low, "douban"):
		return "subscribe"
	case strings.Contains(low, "brush") || strings.Contains(low, "mteam"):
		return "brush"
	case strings.Contains(low, "qb") || strings.Contains(low, "torrent") || strings.Contains(low, "download"):
		return "download"
	case strings.Contains(low, "organiz") || strings.Contains(low, "audit"):
		return "organizer"
	case strings.Contains(low, "storage") || strings.Contains(low, "space guard"):
		return "storage"
	default:
		return "system"
	}
}

func inferLevelFromText(msg string) Level {
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "panic") || strings.Contains(low, "fatal") || strings.Contains(low, "error:") || strings.Contains(low, "failed:") || strings.Contains(low, " failed") || strings.Contains(low, "失败") || strings.Contains(low, "异常"):
		return LevelError
	case strings.Contains(low, "warn") || strings.Contains(low, "skipping") || strings.Contains(low, "skip ") || strings.Contains(low, "警告") || strings.Contains(low, "跳过"):
		return LevelWarn
	default:
		return LevelInfo
	}
}

func sanitizeLogMessage(raw string) string {
	s := strings.TrimSpace(strings.ReplaceAll(raw, "\r", ""))
	s = strings.ReplaceAll(s, "\n", " | ")
	if s == "" {
		return ""
	}
	s = reQuerySecret.ReplaceAllString(s, "${1}***")
	s = reProxyCreds.ReplaceAllString(s, "${1}***${3}")
	s = reBearerSecret.ReplaceAllString(s, "${1}***")
	s = reKeyValueSecret.ReplaceAllString(s, "${1}=***")
	runes := []rune(s)
	if len(runes) > maxMessageRunes {
		s = string(runes[:maxMessageRunes]) + "...(truncated)"
	}
	return s
}

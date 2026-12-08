package media

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"velabox/internal/config"
	"velabox/internal/model"
)

const (
	defaultSubtitleMemLRUBytes = 16 * 1024 * 1024 // 16 MiB hot WebVTT RAM cache (~600 tracks)
	defaultSubtitleExtractConc = 3
)

type subtitleSFCall struct {
	done chan struct{}
	val  []byte
	err  error
}

// subtitleCache provides a two-tier (in-memory LRU + gzipped persistent disk) singleflight
// cache for converted external and extracted embedded WebVTT tracks.
// Base (offsetMS=0) WebVTT tracks are cached permanently keyed by (sourcePath, size, mtime, streamIdx),
// so subsequent plays, replays, and ±250ms offset adjustments run in < 0.2 ms without touching FFmpeg.
type subtitleCache struct {
	cfgMgr     *config.Manager
	mem        *artworkMemLRU
	extractSem chan struct{}

	sfMu    sync.Mutex
	inFlight map[string]*subtitleSFCall
}

func newSubtitleCache(cfgMgr *config.Manager) *subtitleCache {
	return &subtitleCache{
		cfgMgr:     cfgMgr,
		mem:        newArtworkMemLRU(defaultSubtitleMemLRUBytes),
		extractSem: make(chan struct{}, defaultSubtitleExtractConc),
		inFlight:   make(map[string]*subtitleSFCall),
	}
}

func (c *subtitleCache) cacheDir() string {
	dataDir := "/config"
	if c != nil && c.cfgMgr != nil {
		if dd := strings.TrimSpace(c.cfgMgr.ReadOnly().Server.DataDir); dd != "" {
			dataDir = dd
		}
	}
	return filepath.Join(dataDir, "media_cache", "subtitles")
}

func subtitleCacheKeyHash(kind, path string, size, mtime int64, streamIdx int) string {
	raw := fmt.Sprintf("v1|%s|%s|%d|%d|%d", kind, filepath.Clean(path), size, mtime, streamIdx)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (c *subtitleCache) diskPath(keyHash string) string {
	shard := "00"
	if len(keyHash) >= 2 {
		shard = keyHash[:2]
	}
	return filepath.Join(c.cacheDir(), shard, keyHash+".vtt.gz")
}

func computeSubtitleETag(keyHash string, offsetMS int64, length int) string {
	prefix := keyHash
	if len(prefix) > 20 {
		prefix = prefix[:20]
	}
	return fmt.Sprintf("\"sub-%s-%d-%x\"", prefix, offsetMS, length)
}

func (c *subtitleCache) getCached(keyHash string) ([]byte, bool) {
	if c == nil || keyHash == "" {
		return nil, false
	}
	if data, _, _, ok := c.mem.Get(keyHash); ok && len(data) > 0 {
		return data, true
	}
	p := c.diskPath(keyHash)
	raw, err := os.ReadFile(p)
	if err != nil || len(raw) == 0 {
		return nil, false
	}
	plain, err := gunzipSubtitleBytes(raw)
	if err != nil || len(plain) == 0 {
		return nil, false
	}
	c.mem.Put(keyHash, plain, "text/vtt; charset=utf-8", "")
	return plain, true
}

func (c *subtitleCache) putCached(keyHash string, plainVTT []byte) {
	if c == nil || keyHash == "" || len(plainVTT) == 0 {
		return
	}
	c.mem.Put(keyHash, plainVTT, "text/vtt; charset=utf-8", "")
	gz, err := gzipSubtitleBytes(plainVTT)
	if err != nil || len(gz) == 0 {
		return
	}
	_ = writeFileAtomically(c.diskPath(keyHash), gz)
}

func (c *subtitleCache) getOrLoad(ctx context.Context, keyHash string, loadFn func(context.Context) ([]byte, error)) ([]byte, error) {
	if data, ok := c.getCached(keyHash); ok {
		return data, nil
	}

	c.sfMu.Lock()
	if call, ok := c.inFlight[keyHash]; ok {
		c.sfMu.Unlock()
		select {
		case <-call.done:
			return call.val, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &subtitleSFCall{done: make(chan struct{})}
	c.inFlight[keyHash] = call
	c.sfMu.Unlock()

	go func() {
		defer func() {
			c.sfMu.Lock()
			if c.inFlight[keyHash] == call {
				delete(c.inFlight, keyHash)
			}
			c.sfMu.Unlock()
			close(call.done)
		}()

		if data, ok := c.getCached(keyHash); ok {
			call.val = data
			return
		}
		// Bound concurrent FFmpeg subtitle demux jobs so disk I/O is never saturated.
		workCtx := context.WithoutCancel(ctx)
		select {
		case c.extractSem <- struct{}{}:
			defer func() { <-c.extractSem }()
		case <-ctx.Done():
			call.err = ctx.Err()
			return
		}

		data, err := loadFn(workCtx)
		if err != nil {
			call.err = err
			return
		}
		if len(data) > 0 {
			c.putCached(keyHash, data)
		}
		call.val = data
	}()

	select {
	case <-call.done:
		return call.val, call.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func gzipSubtitleBytes(plain []byte) ([]byte, error) {
	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := gz.Write(plain); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gunzipSubtitleBytes(gzData []byte) ([]byte, error) {
	if len(gzData) < 2 || gzData[0] != 0x1f || gzData[1] != 0x8b {
		return gzData, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(gzData))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	return io.ReadAll(io.LimitReader(gr, maxSubtitleReadBytes+1))
}

// extractEmbeddedSubtitleCached extracts embedded subtitle streamIndex (caching ALL text subtitle
// tracks of mf in a single FFmpeg pass when multiple text tracks exist) so switching tracks or
// adjusting offset never re-reads the multi-GB media file.
func (s *Service) extractEmbeddedSubtitleCached(ctx context.Context, mf *model.MediaFile, targetStreamIdx int) ([]byte, error) {
	if s.subCache == nil {
		return s.transcode.ExtractEmbeddedSubtitleVTT(ctx, mf.Path, targetStreamIdx)
	}
	fileSize, fileMtime := mf.Size, mf.Mtime
	if fileSize <= 0 || fileMtime == 0 {
		if fi, err := os.Stat(mf.Path); err == nil {
			fileSize = fi.Size()
			fileMtime = fi.ModTime().Unix()
		}
	}
	targetKey := subtitleCacheKeyHash("emb", mf.Path, fileSize, fileMtime, targetStreamIdx)
	return s.subCache.getOrLoad(ctx, targetKey, func(workCtx context.Context) ([]byte, error) {
		// Discover sibling extractable embedded text tracks for this file so ONE sequential
		// read of the MKV/MP4 caches ALL subtitle tracks simultaneously.
		var siblingStreams []int
		if subs, err := s.store.ListMediaSubtitles(mf.ID); err == nil && len(subs) > 1 {
			seen := make(map[int]bool, len(subs))
			for _, sub := range subs {
				if sub.Source != "embedded" || sub.StreamIndex < 0 {
					continue
				}
				if isBitmapSubtitleFormat(sub.Format) || !isExtractableTextSubtitleFormat(sub.Format) {
					continue
				}
				if seen[sub.StreamIndex] {
					continue
				}
				seen[sub.StreamIndex] = true
				siblingStreams = append(siblingStreams, sub.StreamIndex)
			}
		}

		if len(siblingStreams) > 1 {
			if allMap, err := s.transcode.ExtractAllEmbeddedSubtitlesVTT(workCtx, mf.Path, siblingStreams); err == nil && len(allMap) > 0 {
				for idx, raw := range allMap {
					if len(raw) == 0 {
						continue
					}
					if normalized, cErr := ConvertToWebVTT(raw, "vtt", 0); cErr == nil && len(normalized) > 0 {
						raw = normalized
					}
					k := subtitleCacheKeyHash("emb", mf.Path, fileSize, fileMtime, idx)
					s.subCache.putCached(k, raw)
				}
				if targetRaw, ok := allMap[targetStreamIdx]; ok && len(targetRaw) > 0 {
					if normalized, cErr := ConvertToWebVTT(targetRaw, "vtt", 0); cErr == nil && len(normalized) > 0 {
						return normalized, nil
					}
					return targetRaw, nil
				}
			}
		}

		// Single-track extraction fallback.
		raw, err := s.transcode.ExtractEmbeddedSubtitleVTT(workCtx, mf.Path, targetStreamIdx)
		if err != nil {
			return nil, err
		}
		if normalized, cErr := ConvertToWebVTT(raw, "vtt", 0); cErr == nil && len(normalized) > 0 {
			return normalized, nil
		}
		return raw, nil
	})
}

package qb

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"velabox/internal/config"
)

// ErrPathTraversal is returned when a mapped path attempts to escape the configured container directory.
var ErrPathTraversal = errors.New("path traversal detected")

const (
	baseSymlinkCacheMax      = 256
	baseSymlinkCacheTTL      = 5 * time.Minute
	compiledMappingsCacheMax = 128
)

type cachedBaseRealPath struct {
	realPath  string
	expiresAt time.Time
}

type compiledMapping struct {
	cleanSave      string
	cleanContainer string
}

var (
	baseRealPathCache   sync.Map // osBase (string) -> cachedBaseRealPath
	baseRealPathWriteMu sync.Mutex
	baseRealPathCount   int

	compiledMappingsCache   sync.Map // cacheKey (string) -> []compiledMapping
	compiledMappingsWriteMu sync.Mutex
	compiledMappingsCount   int
)

func pathMappingsCacheKey(mappings []config.PathMapping) (string, bool) {
	totalLen := len(mappings) * 2
	for _, m := range mappings {
		if strings.IndexByte(m.SavePath, '\x00') >= 0 || strings.IndexByte(m.ContainerPath, '\x00') >= 0 {
			return "", false
		}
		totalLen += len(m.SavePath) + len(m.ContainerPath)
	}
	var b strings.Builder
	b.Grow(totalLen)
	for _, m := range mappings {
		b.WriteString(m.SavePath)
		b.WriteByte('\x00')
		b.WriteString(m.ContainerPath)
		b.WriteByte('\x00')
	}
	return b.String(), true
}

func compilePathMappings(mappings []config.PathMapping) ([]compiledMapping, error) {
	compiled := make([]compiledMapping, 0, len(mappings))
	for _, m := range mappings {
		if strings.TrimSpace(m.SavePath) == "" || strings.TrimSpace(m.ContainerPath) == "" {
			continue
		}
		cleanSave, err := normalizeSafePath(m.SavePath)
		if err != nil {
			return nil, fmt.Errorf("invalid mapping save_path %q: %w", m.SavePath, err)
		}
		cleanContainer, err := normalizeSafePath(m.ContainerPath)
		if err != nil {
			return nil, fmt.Errorf("invalid mapping container_path %q: %w", m.ContainerPath, err)
		}
		compiled = append(compiled, compiledMapping{
			cleanSave:      cleanSave,
			cleanContainer: cleanContainer,
		})
	}
	// Longest SavePath prefix wins; preserve original order on equal lengths.
	if len(compiled) > 1 {
		sort.SliceStable(compiled, func(i, j int) bool {
			return len(compiled[i].cleanSave) > len(compiled[j].cleanSave)
		})
	}
	return compiled, nil
}

func getCompiledMappings(mappings []config.PathMapping) ([]compiledMapping, error) {
	if len(mappings) == 0 {
		return nil, nil
	}
	key, cacheable := pathMappingsCacheKey(mappings)
	if cacheable {
		if v, ok := compiledMappingsCache.Load(key); ok {
			return v.([]compiledMapping), nil
		}
	}

	compiled, err := compilePathMappings(mappings)
	if err != nil {
		return nil, err
	}

	if cacheable {
		compiledMappingsWriteMu.Lock()
		if _, existed := compiledMappingsCache.Load(key); !existed {
			if compiledMappingsCount >= compiledMappingsCacheMax {
				compiledMappingsCache.Range(func(k, _ any) bool {
					compiledMappingsCache.Delete(k)
					return true
				})
				compiledMappingsCount = 0
			}
			compiledMappingsCount++
			compiledMappingsCache.Store(key, compiled)
		}
		compiledMappingsWriteMu.Unlock()
	}

	return compiled, nil
}

func resolveBaseRealPath(osBase string) (string, error) {
	now := time.Now()
	if v, ok := baseRealPathCache.Load(osBase); ok {
		entry := v.(cachedBaseRealPath)
		if now.Before(entry.expiresAt) {
			return entry.realPath, nil
		}
	}

	realBase, err := filepath.EvalSymlinks(osBase)
	if err != nil {
		return "", err
	}
	realBase = filepath.Clean(realBase)

	baseRealPathWriteMu.Lock()
	if _, existed := baseRealPathCache.Load(osBase); !existed {
		if baseRealPathCount >= baseSymlinkCacheMax {
			baseRealPathCache.Range(func(k, _ any) bool {
				baseRealPathCache.Delete(k)
				return true
			})
			baseRealPathCount = 0
		}
		baseRealPathCount++
	}
	baseRealPathCache.Store(osBase, cachedBaseRealPath{
		realPath:  realBase,
		expiresAt: now.Add(baseSymlinkCacheTTL),
	})
	baseRealPathWriteMu.Unlock()

	return realBase, nil
}

// MapToContainerPath maps a qBittorrent host path (save_path or content_path) into
// the local container path using the longest matching SavePath prefix in mappings.
//
// Slashes and redundant separators are normalized, path traversal segments ("..")
// and symlink escapes outside ContainerPath are strictly rejected, and if no valid
// mapping is configured (or none matches), the cleaned qbPath is returned.
func MapToContainerPath(qbPath string, mappings []config.PathMapping) (string, error) {
	cleanQB, err := normalizeSafePath(qbPath)
	if err != nil {
		return "", err
	}
	return mapCleanToContainerPath(cleanQB, qbPath, mappings)
}

func mapCleanToContainerPath(cleanQB, origQB string, mappings []config.PathMapping) (string, error) {
	if len(mappings) == 0 {
		return cleanQB, nil
	}

	compiled, err := getCompiledMappings(mappings)
	if err != nil {
		return "", err
	}
	if len(compiled) == 0 {
		return cleanQB, nil
	}

	for _, m := range compiled {
		rel, ok := matchPathPrefix(cleanQB, m.cleanSave)
		if !ok {
			continue
		}
		joined := m.cleanContainer
		if rel != "" {
			joined = path.Join(m.cleanContainer, rel)
		}
		if !isLexicallyWithin(m.cleanContainer, joined) {
			return "", fmt.Errorf("%w: %q escapes %q", ErrPathTraversal, origQB, m.cleanContainer)
		}
		if err := verifyRealPathContainment(m.cleanContainer, joined, rel); err != nil {
			return "", err
		}
		return joined, nil
	}

	return cleanQB, nil
}

// MapTorrentFile safely joins a torrent save_path with a relative file path from qBittorrent
// and maps the resulting path into the container path space.
func MapTorrentFile(savePath, relPath string, mappings []config.PathMapping) (string, error) {
	if strings.TrimSpace(relPath) == "" {
		return "", errors.New("empty relative torrent file path")
	}
	if strings.IndexByte(relPath, '\x00') >= 0 {
		return "", fmt.Errorf("%w: null byte in relative path", ErrPathTraversal)
	}
	normRel := relPath
	if strings.IndexByte(normRel, '\\') >= 0 {
		normRel = strings.ReplaceAll(normRel, "\\", "/")
	}
	if strings.HasPrefix(normRel, "/") || hasWindowsDrive(normRel) {
		return "", fmt.Errorf("%w: absolute relative path %q", ErrPathTraversal, relPath)
	}
	if hasParentSegment(normRel) {
		return "", fmt.Errorf("%w: parent reference in %q", ErrPathTraversal, relPath)
	}

	cleanSave, err := normalizeSafePath(savePath)
	if err != nil {
		return "", err
	}
	var combined string
	if hasWindowsDrive(cleanSave) {
		combined = cleanSave[:2] + path.Join(cleanSave[2:], normRel)
	} else {
		combined = path.Join(cleanSave, normRel)
	}
	if !isLexicallyWithin(cleanSave, combined) {
		return "", fmt.Errorf("%w: %q escapes save_path %q", ErrPathTraversal, relPath, cleanSave)
	}
	return mapCleanToContainerPath(combined, combined, mappings)
}

func hasParentSegment(s string) bool {
	for len(s) > 0 {
		var seg string
		if idx := strings.IndexByte(s, '/'); idx >= 0 {
			seg = s[:idx]
			s = s[idx+1:]
		} else {
			seg = s
			s = ""
		}
		if seg == ".." {
			return true
		}
	}
	return false
}

func normalizeSafePath(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", errors.New("empty path")
	}
	if strings.IndexByte(raw, '\x00') >= 0 {
		return "", fmt.Errorf("%w: null byte in path", ErrPathTraversal)
	}
	s := raw
	if strings.IndexByte(s, '\\') >= 0 {
		s = strings.ReplaceAll(s, "\\", "/")
	}
	if hasParentSegment(s) {
		return "", fmt.Errorf("%w: path contains '..' segment", ErrPathTraversal)
	}
	if hasWindowsDrive(s) {
		drive := strings.ToUpper(s[:2])
		rest := s[2:]
		if rest == "" {
			return drive + "/", nil
		}
		if !strings.HasPrefix(rest, "/") {
			rest = "/" + rest
		}
		return drive + path.Clean(rest), nil
	}
	return path.Clean(s), nil
}

func hasWindowsDrive(s string) bool {
	if len(s) < 2 || s[1] != ':' {
		return false
	}
	c := s[0]
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func matchPathPrefix(target, prefix string) (string, bool) {
	if hasWindowsDrive(target) && hasWindowsDrive(prefix) {
		return matchWindowsPathPrefix(target, prefix)
	}
	if target == prefix {
		return "", true
	}
	if prefix == "/" {
		if strings.HasPrefix(target, "/") {
			return strings.TrimPrefix(target, "/"), true
		}
		return "", false
	}
	withSlash := prefix
	if !strings.HasSuffix(withSlash, "/") {
		withSlash += "/"
	}
	if strings.HasPrefix(target, withSlash) {
		return strings.TrimPrefix(target, withSlash), true
	}
	return "", false
}

func matchWindowsPathPrefix(target, prefix string) (string, bool) {
	tTrim := strings.TrimRight(target, "/")
	pTrim := strings.TrimRight(prefix, "/")
	tSegs := strings.Split(tTrim, "/")
	pSegs := strings.Split(pTrim, "/")
	if len(pSegs) > len(tSegs) {
		return "", false
	}
	for i := range pSegs {
		if !strings.EqualFold(tSegs[i], pSegs[i]) {
			return "", false
		}
	}
	if len(tSegs) == len(pSegs) {
		return "", true
	}
	return strings.Join(tSegs[len(pSegs):], "/"), true
}

func isLexicallyWithin(base, target string) bool {
	if hasWindowsDrive(base) && hasWindowsDrive(target) {
		_, ok := matchWindowsPathPrefix(target, base)
		return ok
	}
	if target == base {
		return true
	}
	if base == "/" {
		return strings.HasPrefix(target, "/")
	}
	withSlash := base
	if !strings.HasSuffix(withSlash, "/") {
		withSlash += "/"
	}
	return strings.HasPrefix(target, withSlash)
}

func verifyRealPathContainment(cleanBase, cleanTarget, rel string) error {
	osBase := filepath.FromSlash(cleanBase)
	osTarget := filepath.FromSlash(cleanTarget)

	realBase, err := resolveBaseRealPath(osBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// Container root does not exist locally (e.g., virtual path or unmounted dir);
			// lexical containment has already been verified.
			return nil
		}
		return fmt.Errorf("%w: resolve container base %q: %w", ErrPathTraversal, osBase, err)
	}

	if realTarget, err := filepath.EvalSymlinks(osTarget); err == nil {
		if !isOSPathWithin(realBase, filepath.Clean(realTarget)) {
			return fmt.Errorf("%w: symlink target %q escapes %q", ErrPathTraversal, realTarget, realBase)
		}
		return nil
	}

	if rel == "" {
		return nil
	}
	cur := osBase
	for rem := rel; len(rem) > 0; {
		var part string
		if idx := strings.IndexByte(rem, '/'); idx >= 0 {
			part = rem[:idx]
			rem = rem[idx+1:]
		} else {
			part = rem
			rem = ""
		}
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, lerr := os.Lstat(cur)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("%w: lstat %q: %w", ErrPathTraversal, cur, lerr)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			if resolved, rerr := filepath.EvalSymlinks(cur); rerr == nil {
				if !isOSPathWithin(realBase, filepath.Clean(resolved)) {
					return fmt.Errorf("%w: symlink %q escapes %q", ErrPathTraversal, cur, realBase)
				}
				continue
			}
			// Handle dangling symlink pointing outside realBase.
			linkDst, rdErr := os.Readlink(cur)
			if rdErr != nil {
				return fmt.Errorf("%w: readlink %q: %w", ErrPathTraversal, cur, rdErr)
			}
			if !filepath.IsAbs(linkDst) {
				linkDst = filepath.Join(filepath.Dir(cur), linkDst)
			}
			linkDst = filepath.Clean(linkDst)
			if !isOSPathWithin(realBase, linkDst) && !isOSPathWithin(filepath.Clean(osBase), linkDst) {
				return fmt.Errorf("%w: dangling symlink %q escapes %q", ErrPathTraversal, cur, realBase)
			}
		}
	}
	return nil
}

func isOSPathWithin(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

//go:build linux

package media

import (
	"context"
	"encoding/binary"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"velabox/internal/applog"
)

const (
	maxInotifyWatches      = 4096
	inotifyWatchMask       = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO |
		unix.IN_CLOSE_WRITE | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF
	watchSafetyRefreshInterval = 6 * time.Hour
)

type linuxInotifyWatcher struct {
	svc        *Service
	fd         int
	wdToPath   map[int]string
	pathToWD   map[string]int
	capWarned  bool
	quarantine map[string]bool
	unknownDir string
}

func (s *Service) startFSWatcher(ctx context.Context) {
	if s == nil {
		return
	}
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		s.runLinuxFSWatcher(ctx)
	}()
}

func (s *Service) runLinuxFSWatcher(ctx context.Context) {
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		applog.Warnf("media", "Linux inotify 实时目录监听初始化失败，将自动回退至快速定时同步: %v", err)
		return
	}
	defer func() {
		s.watchActive.Store(false)
		_ = unix.Close(fd)
	}()

	w := &linuxInotifyWatcher{
		svc:      s,
		fd:       fd,
		wdToPath: make(map[int]string),
		pathToWD: make(map[string]int),
	}

	w.syncWatches()
	s.watchActive.Store(true)
	applog.Infof("media", "已启用媒体库实时目录监听 (inotify)，监听目录数 %d", len(w.pathToWD))

	quietWindow := s.watchDebounceQuiet
	if quietWindow <= 0 {
		quietWindow = defaultWatchDebounceQuiet
	}
	maxWindow := s.watchDebounceMax
	if maxWindow <= 0 {
		maxWindow = defaultWatchDebounceMax
	}

	// Use an eventfd to wake unix.Poll immediately on shutdown or config root changes,
	// allowing true blocking Poll(timeout=-1) with ZERO idle wakeups/sec on NAS hosts.
	efd, efdErr := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	wakeStop := make(chan struct{})
	if efdErr == nil {
		defer func() {
			close(wakeStop)
			_ = unix.Close(efd)
		}()
		signalWake := func() {
			var one [8]byte
			binary.LittleEndian.PutUint64(one[:], 1)
			_, _ = unix.Write(efd, one[:])
		}
		go func() {
			refreshTicker := time.NewTicker(watchSafetyRefreshInterval)
			defer refreshTicker.Stop()
			for {
				select {
				case <-ctx.Done():
					signalWake()
					return
				case <-s.stopCh:
					signalWake()
					return
				case <-wakeStop:
					return
				case <-s.watchRefreshCh:
					// Re-deliver to main loop via eventfd wake; set flag via non-blocking channel below.
					signalWake()
				case <-refreshTicker.C:
					signalWake()
				}
			}
		}()
	}

	refreshTicker := time.NewTicker(watchSafetyRefreshInterval)
	defer refreshTicker.Stop()

	var (
		pendingKind  watchChangeKind
		pendingSince time.Time
		lastEventAt  time.Time
		buf          = make([]byte, 32*1024)
		efdBuf       [8]byte
		pollFDs      []unix.PollFd
	)
	if efdErr == nil {
		pollFDs = []unix.PollFd{
			{Fd: int32(fd), Events: unix.POLLIN},
			{Fd: int32(efd), Events: unix.POLLIN},
		}
	} else {
		pollFDs = []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	}

	flushIfDue := func(now time.Time) {
		if pendingKind == watchChangeNone {
			return
		}
		if now.Sub(lastEventAt) < quietWindow && now.Sub(pendingSince) < maxWindow {
			return
		}
		kind := pendingKind
		pendingKind = watchChangeNone
		pendingSince = time.Time{}
		lastEventAt = time.Time{}
		s.dispatchWatchSync(ctx, kind)
	}

	nextPollTimeoutMS := func(now time.Time) int {
		if pendingKind == watchChangeNone {
			if efdErr == nil {
				return -1 // True zero-wakeup blocking wait until kernel inotify or eventfd fires.
			}
			return 1000
		}
		remQuiet := quietWindow - now.Sub(lastEventAt)
		remMax := maxWindow - now.Sub(pendingSince)
		rem := remQuiet
		if remMax < rem {
			rem = remMax
		}
		if rem <= 0 {
			return 0
		}
		ms := int(rem.Milliseconds())
		if ms < 10 {
			ms = 10
		}
		return ms
	}

	lastSyncAt := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-refreshTicker.C:
			w.syncWatches()
			lastSyncAt = time.Now()
		default:
		}

		for i := range pollFDs {
			pollFDs[i].Revents = 0
		}
		nReady, pErr := unix.Poll(pollFDs, nextPollTimeoutMS(time.Now()))
		if pErr != nil {
			if pErr == syscall.EINTR {
				continue
			}
			applog.Warnf("media", "inotify poll 异常，退出实时监听并回退快速定时同步: %v", pErr)
			return
		}

		// Check eventfd wakeups (shutdown or root refresh).
		if efdErr == nil && len(pollFDs) > 1 && (pollFDs[1].Revents&unix.POLLIN) != 0 {
			_, _ = unix.Read(efd, efdBuf[:])
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			default:
			}
			if time.Since(lastSyncAt) >= time.Second {
				w.syncWatches()
				lastSyncAt = time.Now()
			}
		}

		now := time.Now()
		if nReady > 0 && (pollFDs[0].Revents&unix.POLLIN) != 0 {
			for {
				n, rErr := unix.Read(fd, buf)
				if rErr != nil {
					if rErr == syscall.EAGAIN || rErr == syscall.EWOULDBLOCK || rErr == syscall.EINTR {
						break
					}
					applog.Warnf("media", "inotify 读取异常，退出实时监听: %v", rErr)
					return
				}
				if n <= 0 {
					break
				}
				evKind := w.parseEvents(buf[:n])
				if evKind > pendingKind {
					pendingKind = evKind
				}
				if evKind != watchChangeNone {
					if pendingSince.IsZero() {
						pendingSince = now
					}
					lastEventAt = now
				}
			}
		}

		flushIfDue(time.Now())
	}
}

func (w *linuxInotifyWatcher) refreshFilterConfig() {
	q := map[string]bool{
		".ai-organize-quarantine": true,
		".nastools-quarantine":    true,
	}
	unknownDir := ""
	if w.svc.cfgMgr != nil {
		cfg := w.svc.cfgMgr.ReadOnly()
		if qd := strings.TrimSpace(cfg.Organizer.QuarantineDir); qd != "" {
			q[strings.ToLower(filepath.Base(qd))] = true
		}
		if up := strings.TrimSpace(cfg.Organizer.UnknownPath); up != "" {
			unknownDir = filepath.Clean(up)
		}
	}
	w.quarantine = q
	w.unknownDir = unknownDir
}

func (w *linuxInotifyWatcher) syncWatches() {
	w.refreshFilterConfig()
	roots := w.svc.collectAccessibleLibraryRoots()

	desired := make(map[string]struct{})
	for _, root := range roots {
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.IsDir() {
				return nil
			}
			clean := filepath.Clean(path)
			if clean != root {
				name := d.Name()
				if strings.HasPrefix(name, ".") || w.quarantine[strings.ToLower(name)] {
					return filepath.SkipDir
				}
				if w.unknownDir != "" && (clean == w.unknownDir || isPathUnderDir(w.unknownDir, clean)) {
					return filepath.SkipDir
				}
			}
			if len(desired) >= maxInotifyWatches {
				return fs.SkipAll
			}
			desired[clean] = struct{}{}
			return nil
		})
	}

	// Remove stale watches no longer in desired set.
	for path, wd := range w.pathToWD {
		if _, ok := desired[path]; !ok {
			_, _ = unix.InotifyRmWatch(w.fd, uint32(wd))
			delete(w.pathToWD, path)
			delete(w.wdToPath, wd)
		}
	}

	// Add missing watches up to cap.
	for path := range desired {
		if _, ok := w.pathToWD[path]; ok {
			continue
		}
		w.addWatchSingle(path)
	}
}

func (w *linuxInotifyWatcher) addWatchSingle(dir string) {
	if len(w.pathToWD) >= maxInotifyWatches {
		if !w.capWarned {
			w.capWarned = true
			applog.Warnf("media", "媒体目录数量超过实时监听上限 (%d)，超出部分将由 2 分钟快速同步兜底", maxInotifyWatches)
		}
		return
	}
	if _, exists := w.pathToWD[dir]; exists {
		return
	}
	wd, err := unix.InotifyAddWatch(w.fd, dir, inotifyWatchMask)
	if err != nil {
		if !w.capWarned && (err == syscall.ENOSPC || err == syscall.EMFILE) {
			w.capWarned = true
			applog.Warnf("media", "系统 inotify 监听配额已满，剩余目录将由 2 分钟快速同步兜底: %v", err)
		}
		return
	}
	w.pathToWD[dir] = wd
	w.wdToPath[wd] = dir
}

func (w *linuxInotifyWatcher) addWatchRecursive(dir string) {
	cleanRoot := filepath.Clean(strings.TrimSpace(dir))
	if cleanRoot == "" || cleanRoot == "." {
		return
	}
	_ = filepath.WalkDir(cleanRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		clean := filepath.Clean(path)
		name := d.Name()
		if strings.HasPrefix(name, ".") || w.quarantine[strings.ToLower(name)] {
			return filepath.SkipDir
		}
		if w.unknownDir != "" && (clean == w.unknownDir || isPathUnderDir(w.unknownDir, clean)) {
			return filepath.SkipDir
		}
		if len(w.pathToWD) >= maxInotifyWatches {
			return fs.SkipAll
		}
		w.addWatchSingle(clean)
		return nil
	})
}

func (w *linuxInotifyWatcher) parseEvents(raw []byte) watchChangeKind {
	result := watchChangeNone
	offset := 0
	const headerSize = int(unsafe.Sizeof(unix.InotifyEvent{}))

	for offset+headerSize <= len(raw) {
		ev := (*unix.InotifyEvent)(unsafe.Pointer(&raw[offset]))
		offset += headerSize

		nameLen := int(ev.Len)
		if nameLen < 0 || offset+nameLen > len(raw) {
			break
		}
		nameBytes := raw[offset : offset+nameLen]
		offset += nameLen

		name := strings.TrimRight(string(nameBytes), "\x00")
		mask := ev.Mask
		wd := int(ev.Wd)

		if (mask & unix.IN_Q_OVERFLOW) != 0 {
			return watchChangeNeedsScan
		}
		if (mask & unix.IN_IGNORED) != 0 {
			if p, ok := w.wdToPath[wd]; ok {
				delete(w.wdToPath, wd)
				if curWD, ok2 := w.pathToWD[p]; ok2 && curWD == wd {
					delete(w.pathToWD, p)
				}
			}
			continue
		}

		dirPath, hasDir := w.wdToPath[wd]
		if (mask & (unix.IN_DELETE_SELF | unix.IN_MOVE_SELF)) != 0 {
			if hasDir {
				delete(w.wdToPath, wd)
				delete(w.pathToWD, dirPath)
				if _, err := os.Stat(dirPath); os.IsNotExist(err) {
					if result < watchChangeDeleteOnly {
						result = watchChangeDeleteOnly
					}
				} else {
					result = watchChangeNeedsScan
				}
			}
			continue
		}

		isDir := (mask & unix.IN_ISDIR) != 0
		if !isWatchRelevantName(name, isDir, w.quarantine) {
			continue
		}

		if isDir {
			if (mask & (unix.IN_CREATE | unix.IN_MOVED_TO)) != 0 {
				if hasDir {
					w.addWatchRecursive(filepath.Join(dirPath, name))
				}
				result = watchChangeNeedsScan
			} else if (mask & (unix.IN_DELETE | unix.IN_MOVED_FROM)) != 0 {
				if hasDir {
					deletedDir := filepath.Clean(filepath.Join(dirPath, name))
					for p, cwd := range w.pathToWD {
						if p == deletedDir || isPathUnderDir(deletedDir, p) {
							_, _ = unix.InotifyRmWatch(w.fd, uint32(cwd))
							delete(w.pathToWD, p)
							delete(w.wdToPath, cwd)
						}
					}
				}
				if result < watchChangeDeleteOnly {
					result = watchChangeDeleteOnly
				}
			}
			continue
		}

		// File event for video or subtitle file.
		if (mask & (unix.IN_CREATE | unix.IN_MOVED_TO | unix.IN_CLOSE_WRITE)) != 0 {
			result = watchChangeNeedsScan
		} else if (mask & (unix.IN_DELETE | unix.IN_MOVED_FROM)) != 0 {
			if result < watchChangeDeleteOnly {
				result = watchChangeDeleteOnly
			}
		}
	}
	return result
}

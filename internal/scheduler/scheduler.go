package scheduler

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultJobHardTimeout = 30 * time.Minute
	jitterMinInterval     = 10 * time.Second
)

// JobFunc defines a background job callback.
type JobFunc func(ctx context.Context) error

// JobInfo exposes live runtime metadata for a scheduled job.
type JobInfo struct {
	Name      string        `json:"name"`
	Interval  time.Duration `json:"interval"`
	Running   bool          `json:"running"`
	RunCount  int64         `json:"run_count"`
	LastRunAt time.Time     `json:"last_run_at,omitempty"`
	LastError string        `json:"last_error,omitempty"`
}

type jobEntry struct {
	name      string
	interval  time.Duration
	runAtBoot bool
	fn        JobFunc
	running   atomic.Bool
	runCount  atomic.Int64
	mu        sync.RWMutex
	lastRunAt time.Time
	lastError string
}

// Scheduler runs periodic background tasks with overlap protection and graceful shutdown.
type Scheduler struct {
	mu      sync.Mutex
	jobs    []*jobEntry
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// New creates a new Scheduler instance.
func New() *Scheduler {
	return &Scheduler{}
}

// Register adds a named periodic job. Invalid (<= 0) intervals are ignored.
func (s *Scheduler) Register(name string, interval time.Duration, runAtBoot bool, fn JobFunc) {
	if interval <= 0 || fn == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs = append(s.jobs, &jobEntry{
		name:      name,
		interval:  interval,
		runAtBoot: runAtBoot,
		fn:        fn,
	})
}

func jobStartupStagger(index int, interval time.Duration) time.Duration {
	if index <= 0 || interval < time.Second {
		return 0
	}
	stagger := time.Duration(index) * 1500 * time.Millisecond
	maxStagger := interval / 4
	if maxStagger > 15*time.Second {
		maxStagger = 15 * time.Second
	}
	if stagger > maxStagger {
		stagger = maxStagger
	}
	return stagger
}

// Start launches all registered jobs in separate goroutines until ctx is cancelled or Stop is called.
// Calling Start more than once is a safe no-op.
func (s *Scheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return
	}
	s.started = true
	runCtx, cancel := context.WithCancel(ctx)
	s.cancel = cancel
	entries := append([]*jobEntry(nil), s.jobs...)
	s.wg.Add(len(entries))
	s.mu.Unlock()

	for i, entry := range entries {
		idx := i
		e := entry
		go func() {
			defer s.wg.Done()
			if e.runAtBoot {
				s.execute(runCtx, e)
			}
			if stagger := jobStartupStagger(idx, e.interval); stagger > 0 {
				timer := time.NewTimer(stagger)
				select {
				case <-runCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
			// For intervals >= 10s, apply +-10% jitter per tick to prevent periodic
			// thundering-herd collisions on NAS disks and SQLite write locks.
			if e.interval >= jitterMinInterval {
				for {
					wait := jitterDuration(e.interval)
					timer := time.NewTimer(wait)
					select {
					case <-runCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
						s.execute(runCtx, e)
					}
				}
			}
			ticker := time.NewTicker(e.interval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					s.execute(runCtx, e)
				}
			}
		}()
	}
}

func jitterDuration(base time.Duration) time.Duration {
	if base < jitterMinInterval {
		return base
	}
	spread := int64(base / 5) // +-10% total span of 20%
	if spread <= 0 {
		return base
	}
	offset := rand.Int64N(spread) - spread/2
	return base + time.Duration(offset)
}

func (s *Scheduler) execute(ctx context.Context, e *jobEntry) {
	if !e.running.CompareAndSwap(false, true) {
		log.Printf("[Scheduler] skip overlapping job: %s", e.name)
		return
	}
	defer e.running.Store(false)

	jobCtx := ctx
	var jobCancel context.CancelFunc
	if e.interval >= time.Minute {
		jobCtx, jobCancel = context.WithTimeout(ctx, defaultJobHardTimeout)
		defer jobCancel()
	}

	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
				log.Printf("[Scheduler] panic recovered in job %s: %v", e.name, r)
			}
		}()
		err = e.fn(jobCtx)
	}()

	e.runCount.Add(1)
	e.mu.Lock()
	e.lastRunAt = time.Now()
	if err != nil {
		e.lastError = err.Error()
		log.Printf("[Scheduler] job %s failed: %v", e.name, err)
	} else {
		e.lastError = ""
	}
	e.mu.Unlock()
}

// Stop cancels all scheduled loops and waits for active runs to exit.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
}

// Jobs returns a snapshot of all registered job states.
func (s *Scheduler) Jobs() []JobInfo {
	s.mu.Lock()
	entries := append([]*jobEntry(nil), s.jobs...)
	s.mu.Unlock()

	out := make([]JobInfo, 0, len(entries))
	for _, e := range entries {
		e.mu.RLock()
		info := JobInfo{
			Name:      e.name,
			Interval:  e.interval,
			Running:   e.running.Load(),
			RunCount:  e.runCount.Load(),
			LastRunAt: e.lastRunAt,
			LastError: e.lastError,
		}
		e.mu.RUnlock()
		out = append(out, info)
	}
	return out
}

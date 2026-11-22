package scheduler

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSchedulerRunsAndAvoidsOverlap(t *testing.T) {
	s := New()
	var count atomic.Int32
	s.Register("fast-job", 20*time.Millisecond, true, func(ctx context.Context) error {
		count.Add(1)
		time.Sleep(15 * time.Millisecond)
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Start(ctx)
	time.Sleep(90 * time.Millisecond)
	s.Stop()

	if count.Load() < 2 {
		t.Fatalf("expected job to run at least twice, got %d", count.Load())
	}
	jobs := s.Jobs()
	if len(jobs) != 1 || jobs[0].Name != "fast-job" || jobs[0].RunCount < 2 {
		t.Fatalf("unexpected job info: %+v", jobs)
	}
}

func TestSchedulerDoubleStartIsNoOp(t *testing.T) {
	s := New()
	var runs atomic.Int32
	s.Register("boot-only", time.Hour, true, func(ctx context.Context) error {
		runs.Add(1)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Start(ctx)
	s.Start(ctx)
	s.Start(ctx)

	time.Sleep(40 * time.Millisecond)
	s.Stop()

	if got := runs.Load(); got != 1 {
		t.Fatalf("expected boot-only job to run exactly once across multiple Start() calls, got %d", got)
	}
}

func TestSchedulerConcurrentStartStopRaceFree(t *testing.T) {
	for i := 0; i < 50; i++ {
		s := New()
		for j := 0; j < 4; j++ {
			s.Register("job", 5*time.Millisecond, true, func(ctx context.Context) error {
				select {
				case <-ctx.Done():
				case <-time.After(2 * time.Millisecond):
				}
				return nil
			})
		}

		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			s.Start(ctx)
		}()
		go func() {
			defer wg.Done()
			s.Start(ctx)
		}()
		go func() {
			defer wg.Done()
			s.Stop()
		}()
		wg.Wait()
		cancel()
		s.Stop()
	}
}

func TestSchedulerRecordsRecoveredPanicInJobs(t *testing.T) {
	s := New()
	done := make(chan struct{})
	var once sync.Once
	s.Register("panic-job", time.Hour, true, func(ctx context.Context) error {
		defer once.Do(func() { close(done) })
		panic("boom-something-broke")
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Start(ctx)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for panic-job")
	}
	s.Stop()

	jobs := s.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("expected 1 job, got %d", len(jobs))
	}
	if jobs[0].RunCount != 1 {
		t.Fatalf("expected RunCount=1, got %d", jobs[0].RunCount)
	}
	if !strings.Contains(jobs[0].LastError, "panic: boom-something-broke") {
		t.Fatalf("expected recovered panic recorded in LastError, got %q", jobs[0].LastError)
	}
}

func TestJobStartupStagger(t *testing.T) {
	if got := jobStartupStagger(0, time.Minute); got != 0 {
		t.Fatalf("index 0 should have 0 stagger, got %v", got)
	}
	if got := jobStartupStagger(3, 500*time.Millisecond); got != 0 {
		t.Fatalf("sub-second interval should have 0 stagger, got %v", got)
	}
	if got := jobStartupStagger(2, time.Minute); got != 3*time.Second {
		t.Fatalf("index 2 on 1m interval should stagger 3s, got %v", got)
	}
	if got := jobStartupStagger(5, 4*time.Second); got != 1*time.Second {
		t.Fatalf("stagger should cap at interval/4 (1s), got %v", got)
	}
	if got := jobStartupStagger(20, time.Hour); got != 15*time.Second {
		t.Fatalf("stagger should cap at 15s, got %v", got)
	}
}

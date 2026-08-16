package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestOutboundRPSLimiterDisabledIsImmediate(t *testing.T) {
	limiter := NewOutboundRPSLimiter(0)
	started := time.Now()
	if err := limiter.Acquire(context.Background(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 50*time.Millisecond {
		t.Fatalf("disabled limiter waited %v", elapsed)
	}
}

func TestOutboundRPSLimiterNegativeRPSIsDisabled(t *testing.T) {
	limiter := NewOutboundRPSLimiter(-1)
	if _, ok := limiter.(noopOutboundLimiter); !ok {
		t.Fatalf("limiter type = %T, want noopOutboundLimiter", limiter)
	}
	started := time.Now()
	if err := limiter.Acquire(context.Background(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 50*time.Millisecond {
		t.Fatalf("disabled limiter waited %v", elapsed)
	}
}

func TestOutboundRPSIntervalToleratesNonPositiveRPS(t *testing.T) {
	for _, rps := range []int{0, -1, -1_000_000} {
		if got := outboundRPSInterval(rps); got != minOutboundRPSInterval {
			t.Fatalf("outboundRPSInterval(%d) = %v, want %v", rps, got, minOutboundRPSInterval)
		}
	}
}

func TestNewOutboundRPSLimiterInternalConstructorToleratesNonPositiveRPS(t *testing.T) {
	base := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)
	limiter := newOutboundRPSLimiter(0, newOutboundLimiterClockFake(base))
	if limiter.interval != minOutboundRPSInterval {
		t.Fatalf("interval = %v, want %v", limiter.interval, minOutboundRPSInterval)
	}
	if err := limiter.Acquire(context.Background(), base.Add(time.Second)); err != nil {
		t.Fatalf("Acquire() error = %v", err)
	}
}

func TestOutboundRPSLimiterExtremeRPSIsNotDisabled(t *testing.T) {
	limiter := NewOutboundRPSLimiter(2_000_000_000)
	if _, ok := limiter.(noopOutboundLimiter); ok {
		t.Fatal("extreme positive RPS must not use disabled no-op limiter")
	}
	typed, ok := limiter.(*outboundRPSLimiter)
	if !ok {
		t.Fatalf("limiter type = %T, want *outboundRPSLimiter", limiter)
	}
	if typed.interval <= 0 {
		t.Fatalf("interval = %v, want > 0", typed.interval)
	}
	if typed.interval < time.Nanosecond {
		t.Fatalf("interval = %v, want at least 1ns", typed.interval)
	}
}

func TestOutboundRPSLimiterEnforcesAverageRate(t *testing.T) {
	limiter := NewOutboundRPSLimiter(5) // 5/sec => ~200ms spacing
	deadline := time.Now().Add(2 * time.Second)
	started := time.Now()
	for i := 0; i < 3; i++ {
		if err := limiter.Acquire(context.Background(), deadline); err != nil {
			t.Fatalf("Acquire(%d) error = %v", i, err)
		}
	}
	elapsed := time.Since(started)
	if elapsed < 350*time.Millisecond {
		t.Fatalf("elapsed = %v, want paced waits for 3 acquires at 5 rps", elapsed)
	}
}

func TestOutboundRPSLimiterDeadlineReturnsRateLimited(t *testing.T) {
	limiter := NewOutboundRPSLimiter(1)
	if err := limiter.Acquire(context.Background(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("first Acquire() error = %v", err)
	}
	err := limiter.Acquire(context.Background(), time.Now().Add(20*time.Millisecond))
	if !errors.Is(err, ErrOutboundRateLimited) {
		t.Fatalf("second Acquire() error = %v, want ErrOutboundRateLimited", err)
	}
}

func TestOutboundRPSLimiterDeadlinePrecedesCanceledContext(t *testing.T) {
	limiter := NewOutboundRPSLimiter(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := limiter.Acquire(ctx, time.Now().Add(-time.Millisecond))
	if !errors.Is(err, ErrOutboundRateLimited) {
		t.Fatalf("Acquire() error = %v, want ErrOutboundRateLimited", err)
	}
}

type outboundLimiterTimerFake struct {
	c        chan time.Time
	stopOnce sync.Once
}

func newOutboundLimiterTimerFake() *outboundLimiterTimerFake {
	return &outboundLimiterTimerFake{c: make(chan time.Time, 1)}
}

func (t *outboundLimiterTimerFake) C() <-chan time.Time { return t.c }
func (t *outboundLimiterTimerFake) Stop() bool {
	stopped := false
	t.stopOnce.Do(func() { stopped = true })
	return stopped
}

type outboundLimiterTimerRequest struct {
	duration time.Duration
	timer    *outboundLimiterTimerFake
}

type outboundLimiterClockFake struct {
	mu       sync.Mutex
	now      time.Time
	requests []outboundLimiterTimerRequest
	created  chan struct{}
}

func newOutboundLimiterClockFake(now time.Time) *outboundLimiterClockFake {
	return &outboundLimiterClockFake{
		now:     now,
		created: make(chan struct{}, 1),
	}
}

func (c *outboundLimiterClockFake) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *outboundLimiterClockFake) SetNow(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

func (c *outboundLimiterClockFake) NewTimer(duration time.Duration) outboundLimiterTimer {
	timer := newOutboundLimiterTimerFake()
	c.mu.Lock()
	c.requests = append(c.requests, outboundLimiterTimerRequest{duration: duration, timer: timer})
	c.mu.Unlock()
	select {
	case c.created <- struct{}{}:
	default:
	}
	return timer
}

func (c *outboundLimiterClockFake) waitForTimer(t *testing.T) *outboundLimiterTimerFake {
	t.Helper()
	select {
	case <-c.created:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for timer creation")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.requests) == 0 {
		t.Fatal("timer request missing")
	}
	return c.requests[len(c.requests)-1].timer
}

func TestOutboundRPSLimiterDeadlinePrecedesContextCancellationDuringWait(t *testing.T) {
	base := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC)
	clock := newOutboundLimiterClockFake(base)
	limiter := newOutboundRPSLimiter(10, clock)
	deadline := base.Add(150 * time.Millisecond)
	farDeadline := base.Add(time.Second)
	if err := limiter.Acquire(context.Background(), farDeadline); err != nil {
		t.Fatalf("first Acquire() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- limiter.Acquire(ctx, deadline)
	}()

	timer := clock.waitForTimer(t)
	if timer == nil {
		t.Fatal("timer = nil, want fake timer in select wait")
	}

	clock.SetNow(base.Add(200 * time.Millisecond))
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrOutboundRateLimited) {
			t.Fatalf("Acquire() error = %v, want ErrOutboundRateLimited", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Acquire did not return after cancellation")
	}
}

func TestOutboundRPSLimiterContextCanceled(t *testing.T) {
	limiter := NewOutboundRPSLimiter(1)
	if err := limiter.Acquire(context.Background(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("first Acquire() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := limiter.Acquire(ctx, time.Now().Add(time.Second))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire() error = %v, want context.Canceled", err)
	}
}

func TestOutboundRPSLimiterContextCanceledDuringWait(t *testing.T) {
	limiter := NewOutboundRPSLimiter(1)
	deadline := time.Now().Add(5 * time.Second)
	if err := limiter.Acquire(context.Background(), deadline); err != nil {
		t.Fatalf("first Acquire() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- limiter.Acquire(ctx, deadline)
	}()
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire() error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire did not return after context cancel")
	}
}

func TestOutboundRPSLimiterConcurrentAcquiresPaceAggregate(t *testing.T) {
	const (
		rps = 20
		n   = 5
	)
	limiter := NewOutboundRPSLimiter(rps)
	deadline := time.Now().Add(5 * time.Second)
	started := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := limiter.Acquire(context.Background(), deadline); err != nil {
				t.Errorf("Acquire() error = %v", err)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(started)
	minElapsed := time.Duration(n-1) * time.Second / time.Duration(rps) // 200ms for 5 at 20 rps
	const pacingTolerance = 20 * time.Millisecond
	if elapsed < minElapsed-pacingTolerance {
		t.Fatalf("elapsed = %v, want aggregate pacing of at least %v for %d concurrent acquires at %d rps", elapsed, minElapsed-pacingTolerance, n, rps)
	}
}

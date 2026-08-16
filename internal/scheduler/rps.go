package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrOutboundRateLimited = errors.New("outbound rate limited")

const minOutboundRPSInterval = time.Nanosecond

type OutboundLimiter interface {
	Acquire(ctx context.Context, deadline time.Time) error
}

// outboundLimiterTimer allows a pending wait to be interrupted without relying
// on real wall-clock timing in tests.
type outboundLimiterTimer interface {
	C() <-chan time.Time
	Stop() bool
}

type outboundLimiterClock interface {
	Now() time.Time
	NewTimer(time.Duration) outboundLimiterTimer
}

type noopOutboundLimiter struct{}

func (noopOutboundLimiter) Acquire(context.Context, time.Time) error { return nil }

type realOutboundLimiterClock struct{}

func (realOutboundLimiterClock) Now() time.Time { return time.Now() }

func (realOutboundLimiterClock) NewTimer(duration time.Duration) outboundLimiterTimer {
	return &realOutboundLimiterTimer{timer: time.NewTimer(duration)}
}

type realOutboundLimiterTimer struct{ timer *time.Timer }

func (t *realOutboundLimiterTimer) C() <-chan time.Time { return t.timer.C }
func (t *realOutboundLimiterTimer) Stop() bool          { return t.timer.Stop() }

type outboundRPSLimiter struct {
	interval time.Duration
	mu       sync.Mutex
	next     time.Time
	clock    outboundLimiterClock
}

// outboundRPSInterval never divides by a non-positive rate, so an internal
// caller that bypasses NewOutboundRPSLimiter cannot panic.
func outboundRPSInterval(rps int) time.Duration {
	if rps <= 0 {
		return minOutboundRPSInterval
	}
	interval := time.Second / time.Duration(rps)
	if interval < minOutboundRPSInterval {
		return minOutboundRPSInterval
	}
	return interval
}

func newOutboundRPSLimiter(rps int, clock outboundLimiterClock) *outboundRPSLimiter {
	if clock == nil {
		clock = realOutboundLimiterClock{}
	}
	return &outboundRPSLimiter{
		interval: outboundRPSInterval(rps),
		clock:    clock,
	}
}

func NewOutboundRPSLimiter(rps int) OutboundLimiter {
	if rps <= 0 {
		return noopOutboundLimiter{}
	}
	return newOutboundRPSLimiter(rps, realOutboundLimiterClock{})
}

func (l *outboundRPSLimiter) Acquire(ctx context.Context, deadline time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		now := l.clock.Now()
		if !now.Before(deadline) {
			return ErrOutboundRateLimited
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		l.mu.Lock()
		if l.next.IsZero() || !l.next.After(now) {
			l.next = now.Add(l.interval)
			l.mu.Unlock()
			return nil
		}
		waitUntil := l.next
		l.mu.Unlock()

		if waitUntil.After(deadline) {
			return ErrOutboundRateLimited
		}
		timer := l.clock.NewTimer(waitUntil.Sub(now))
		select {
		case <-ctx.Done():
			timer.Stop()
			if !l.clock.Now().Before(deadline) {
				return ErrOutboundRateLimited
			}
			return ctx.Err()
		case <-timer.C():
		}
	}
}

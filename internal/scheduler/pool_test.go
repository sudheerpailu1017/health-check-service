package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

const testEventuallyTimeout = 2 * time.Second

func eventually(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.NewTimer(testEventuallyTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for %s", description)
		case <-ticker.C:
		}
	}
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func requireErrorIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want errors.Is(_, %v)", err, target)
	}
}

type blockingChecker struct {
	mu              sync.Mutex
	calls           int
	active          int
	maxActive       int
	panicCalls      map[int]bool
	started         chan int
	release         chan struct{}
	contextCanceled atomic.Bool
}

func newBlockingChecker() *blockingChecker {
	return &blockingChecker{
		panicCalls: make(map[int]bool),
		started:    make(chan int, 256),
		release:    make(chan struct{}, 256),
	}
}

func (c *blockingChecker) Check(ctx context.Context, _ domain.CheckJob) domain.CheckResult {
	c.mu.Lock()
	c.calls++
	call := c.calls
	c.active++
	if c.active > c.maxActive {
		c.maxActive = c.active
	}
	shouldPanic := c.panicCalls[call]
	c.mu.Unlock()
	c.started <- call
	defer func() {
		c.mu.Lock()
		c.active--
		c.mu.Unlock()
	}()
	if shouldPanic {
		panic("sentinel checker panic")
	}
	select {
	case <-c.release:
		status := 204
		return domain.CheckResult{
			CheckedAt:  time.Date(2026, 8, 15, 12, 0, call, 0, time.UTC),
			StatusCode: &status,
			Latency:    time.Duration(call) * time.Millisecond,
			State:      domain.HealthHealthy,
		}
	case <-ctx.Done():
		c.contextCanceled.Store(true)
		return domain.CheckResult{
			CheckedAt: time.Date(2026, 8, 15, 12, 0, call, 0, time.UTC),
			State:     domain.HealthUnhealthy,
			ErrorType: "internal",
		}
	}
}

func (c *blockingChecker) PanicOnCall(call int) {
	c.mu.Lock()
	c.panicCalls[call] = true
	c.mu.Unlock()
}

func (c *blockingChecker) WaitUntilStarted(t *testing.T, count int) {
	t.Helper()
	for c.CallCount() < count {
		select {
		case <-c.started:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("checker calls = %d, want at least %d", c.CallCount(), count)
		}
	}
}

func (c *blockingChecker) Release(count int) {
	for range count {
		c.release <- struct{}{}
	}
}

func (c *blockingChecker) CallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *blockingChecker) MaxConcurrent() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.maxActive
}

func (c *blockingChecker) ContextWasCanceled() bool { return c.contextCanceled.Load() }

type immediateChecker struct{ result domain.CheckResult }

func (c immediateChecker) Check(context.Context, domain.CheckJob) domain.CheckResult { return c.result }

type completionAttempt struct {
	job    domain.CheckJob
	result domain.CheckResult
}

type recordingStore struct {
	mu          sync.Mutex
	script      []error
	attempts    []completionAttempt
	completions []completionAttempt
	attempted   chan struct{}
	block       chan struct{}
	panicCalls  map[int]bool
}

func newRecordingStore() *recordingStore {
	return &recordingStore{
		attempted:  make(chan struct{}, 256),
		panicCalls: make(map[int]bool),
	}
}

func (s *recordingStore) Script(errors ...error) {
	s.mu.Lock()
	s.script = append([]error(nil), errors...)
	s.mu.Unlock()
}

func (s *recordingStore) PanicOnCall(call int) {
	s.mu.Lock()
	s.panicCalls[call] = true
	s.mu.Unlock()
}

func (s *recordingStore) CompleteCheck(ctx context.Context, job domain.CheckJob, result domain.CheckResult) error {
	s.mu.Lock()
	call := len(s.attempts) + 1
	s.attempts = append(s.attempts, completionAttempt{job: job, result: result})
	shouldPanic := s.panicCalls[call]
	var err error
	if len(s.script) > 0 {
		err = s.script[0]
		s.script = s.script[1:]
	}
	block := s.block
	s.mu.Unlock()
	s.attempted <- struct{}{}
	if shouldPanic {
		panic("sentinel persistence panic")
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err == nil {
		s.mu.Lock()
		s.completions = append(s.completions, completionAttempt{job: job, result: result})
		s.mu.Unlock()
	}
	return err
}

func (s *recordingStore) WaitForAttempts(t *testing.T, count int) {
	t.Helper()
	for s.AttemptCount() < count {
		select {
		case <-s.attempted:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("persistence attempts = %d, want at least %d", s.AttemptCount(), count)
		}
	}
}

func (s *recordingStore) WaitForCompletions(t *testing.T, count int) {
	t.Helper()
	eventually(t, func() bool { return s.CompletionCount() >= count }, fmt.Sprintf("%d completions", count))
}

func (s *recordingStore) WaitForInternalFailures(t *testing.T, count int) {
	t.Helper()
	eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		n := 0
		for _, attempt := range s.completions {
			if attempt.result.State == domain.HealthUnhealthy && attempt.result.ErrorType == "internal" {
				n++
			}
		}
		return n >= count
	}, fmt.Sprintf("%d internal-failure completions", count))
}

func (s *recordingStore) AttemptCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.attempts)
}

func (s *recordingStore) CompletionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.completions)
}

func (s *recordingStore) Attempts() []completionAttempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]completionAttempt(nil), s.attempts...)
}

// The remaining methods deliberately implement the entire canonical Store
// interface, so later interface evolution cannot be hidden by a partial fake.
func (*recordingStore) CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected CreateEndpoint call")
}
func (*recordingStore) ListEndpoints(context.Context, int) ([]domain.Endpoint, error) {
	return nil, errors.New("unexpected ListEndpoints call")
}
func (*recordingStore) GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected GetEndpoint call")
}
func (*recordingStore) DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected DisableEndpoint call")
}
func (*recordingStore) EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected EnableEndpoint call")
}
func (*recordingStore) DeleteEndpoint(context.Context, uuid.UUID) error {
	return errors.New("unexpected DeleteEndpoint call")
}
func (*recordingStore) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (*recordingStore) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (*recordingStore) ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error) {
	return nil, errors.New("unexpected ClaimDue call")
}
func (*recordingStore) Probe(context.Context) error {
	return errors.New("unexpected Probe call")
}
func (*recordingStore) VerifySchema(context.Context) error {
	return errors.New("unexpected VerifySchema call")
}

type sleepRequest struct {
	duration time.Duration
	release  chan struct{}
}

type controlledClock struct {
	mu       sync.Mutex
	now      time.Time
	requests chan sleepRequest
}

func newControlledClock(now time.Time) *controlledClock {
	return &controlledClock{now: now, requests: make(chan sleepRequest, 32)}
}

func (c *controlledClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *controlledClock) Sleep(ctx context.Context, duration time.Duration) error {
	release := make(chan struct{})
	c.requests <- sleepRequest{duration: duration, release: release}
	select {
	case <-release:
		c.mu.Lock()
		c.now = c.now.Add(duration)
		c.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *controlledClock) WaitForSleep(t *testing.T, want time.Duration) sleepRequest {
	t.Helper()
	select {
	case request := <-c.requests:
		if request.duration != want {
			t.Fatalf("sleep = %v, want %v", request.duration, want)
		}
		return request
	case <-time.After(testEventuallyTimeout):
		t.Fatalf("timed out waiting for sleep %v", want)
		return sleepRequest{}
	}
}

func (c *controlledClock) Advance(duration time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
}

type panickingClock struct {
	mu                sync.Mutex
	now               time.Time
	nowCalls          int
	sleepCalls        int
	panicOnNowCalls   map[int]bool
	panicOnSleepCalls map[int]bool
}

func newPanickingClock(now time.Time, nowCalls, sleepCalls []int) *panickingClock {
	clock := &panickingClock{
		now:               now,
		panicOnNowCalls:   make(map[int]bool),
		panicOnSleepCalls: make(map[int]bool),
	}
	for _, call := range nowCalls {
		clock.panicOnNowCalls[call] = true
	}
	for _, call := range sleepCalls {
		clock.panicOnSleepCalls[call] = true
	}
	return clock
}

func (c *panickingClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nowCalls++
	if c.panicOnNowCalls[c.nowCalls] {
		panic("sentinel clock Now panic")
	}
	return c.now
}

func (c *panickingClock) Sleep(ctx context.Context, duration time.Duration) error {
	c.mu.Lock()
	c.sleepCalls++
	call := c.sleepCalls
	shouldPanic := c.panicOnSleepCalls[call]
	if !shouldPanic {
		c.now = c.now.Add(duration)
	}
	c.mu.Unlock()
	if shouldPanic {
		panic("sentinel clock Sleep panic")
	}
	return ctx.Err()
}

type recordingMetrics struct {
	mu                 sync.Mutex
	poolStates         [][2]int
	lastCompleted      []time.Time
	workerPanics       atomic.Int64
	persistenceErrors  atomic.Int64
	leaseLost          atomic.Int64
	leaseExpired       atomic.Int64
	outboundThrottled  atomic.Int64
	panicOnWorkerPanic atomic.Bool
	panicOnThrottle    atomic.Bool
}

func (m *recordingMetrics) SetPoolState(inFlight, capacity int) {
	m.mu.Lock()
	m.poolStates = append(m.poolStates, [2]int{inFlight, capacity})
	m.mu.Unlock()
}

func (m *recordingMetrics) PoolStates() [][2]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][2]int(nil), m.poolStates...)
}

func (m *recordingMetrics) SetLastCompleted(completed time.Time) {
	m.mu.Lock()
	m.lastCompleted = append(m.lastCompleted, completed)
	m.mu.Unlock()
}

func (m *recordingMetrics) LastCompleted() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.lastCompleted...)
}

func (m *recordingMetrics) WorkerPanic() {
	if m.panicOnWorkerPanic.Load() {
		panic("sentinel metrics panic")
	}
	m.workerPanics.Add(1)
}
func (m *recordingMetrics) ResultPersistenceFailed() { m.persistenceErrors.Add(1) }
func (m *recordingMetrics) LeaseLost()               { m.leaseLost.Add(1) }
func (m *recordingMetrics) LeaseExpired()            { m.leaseExpired.Add(1) }
func (m *recordingMetrics) OutboundThrottled() {
	if m.panicOnThrottle.Load() {
		panic("sentinel throttle metrics panic")
	}
	m.outboundThrottled.Add(1)
}

type countingLimiter struct {
	calls     atomic.Int64
	mu        sync.Mutex
	err       error
	deadlines []time.Time
}

func (l *countingLimiter) Acquire(_ context.Context, deadline time.Time) error {
	l.calls.Add(1)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deadlines = append(l.deadlines, deadline)
	return l.err
}

func (l *countingLimiter) SetError(err error) {
	l.mu.Lock()
	l.err = err
	l.mu.Unlock()
}

func (l *countingLimiter) Deadlines() []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]time.Time(nil), l.deadlines...)
}

func deterministicJob(index int, now time.Time) domain.CheckJob {
	return domain.CheckJob{
		EndpointID:         uuid.MustParse(fmt.Sprintf("00000000-0000-4000-8000-%012d", index+1)),
		URL:                fmt.Sprintf("https://health-%d.example.test/status?secret=must-not-log", index),
		ExpectedStatusCode: 204,
		ScheduledFor:       now.Add(time.Duration(index) * time.Second),
		IntervalSeconds:    30,
		LeaseOwner:         "pod-safe-owner",
		LeaseToken:         uuid.MustParse(fmt.Sprintf("10000000-0000-4000-8000-%012d", index+1)),
		LeaseUntil:         now.Add(30 * time.Second),
	}
}

type poolFixture struct {
	t          *testing.T
	pool       *Pool
	checker    *blockingChecker
	store      *recordingStore
	metrics    *recordingMetrics
	clock      *controlledClock
	workerCtx  context.Context
	cancel     context.CancelFunc
	baseTime   time.Time
	logEntries *observer.ObservedLogs
}

func newPoolFixture(t *testing.T, workerCount int) *poolFixture {
	t.Helper()
	return newPoolFixtureWithOptions(t, workerCount)
}

func newPoolFixtureWithOptions(t *testing.T, workerCount int, options ...PoolOption) *poolFixture {
	t.Helper()
	return newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           workerCount,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, options...)
}

func newPoolFixtureWithConfig(t *testing.T, config PoolConfig, options ...PoolOption) *poolFixture {
	t.Helper()
	baseTime := time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC)
	checker := newBlockingChecker()
	repository := newRecordingStore()
	metrics := &recordingMetrics{}
	clock := newControlledClock(baseTime)
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	options = append([]PoolOption{WithPoolClock(clock)}, options...)
	pool, err := NewPool(config, checker, repository, metrics, zap.New(core), options...)
	requireNoError(t, err)
	f := &poolFixture{
		t: t, pool: pool, checker: checker, store: repository, metrics: metrics,
		clock: clock, workerCtx: workerCtx, cancel: cancel, baseTime: baseTime,
		logEntries: logs,
	}
	registerPoolCleanup(t, pool, cancel)
	return f
}

func registerPoolCleanup(t *testing.T, pool *Pool, cancel context.CancelFunc) {
	t.Helper()
	t.Cleanup(func() {
		cancel()
		pool.StopAccepting()
		done := make(chan struct{})
		go func() {
			pool.workerWG.Wait()
			<-pool.drainDone
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(testEventuallyTimeout):
			t.Errorf("pool worker/drain goroutines did not stop")
		}
	})
}

func (f *poolFixture) job(index int) domain.CheckJob {
	return deterministicJob(index, f.baseTime)
}

func (f *poolFixture) start() { f.pool.Start(f.workerCtx) }

func TestNewPoolRejectsInvalidConfiguration(t *testing.T) {
	valid := PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second}
	checker := newBlockingChecker()
	repository := newRecordingStore()
	tests := []struct {
		name    string
		config  PoolConfig
		checker *blockingChecker
		store   *recordingStore
	}{
		{name: "zero workers", config: PoolConfig{MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "negative workers", config: PoolConfig{WorkerCount: -1, MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "zero minimum backoff", config: PoolConfig{WorkerCount: 1, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "negative maximum backoff", config: PoolConfig{WorkerCount: 1, MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: -time.Second}, checker: checker, store: repository},
		{name: "maximum below minimum", config: PoolConfig{WorkerCount: 1, MinPersistenceBackoff: time.Second, MaxPersistenceBackoff: 200 * time.Millisecond}, checker: checker, store: repository},
		{name: "minimum below policy", config: PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200*time.Millisecond - time.Nanosecond, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "maximum above policy", config: PoolConfig{WorkerCount: 1, MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: 2*time.Second + time.Nanosecond}, checker: checker, store: repository},
		{name: "negative request timeout", config: PoolConfig{WorkerCount: 1, RequestTimeout: -time.Nanosecond, MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "request timeout at lease duration", config: PoolConfig{WorkerCount: 1, RequestTimeout: fixedDispatcherLeaseDuration, MinPersistenceBackoff: valid.MinPersistenceBackoff, MaxPersistenceBackoff: valid.MaxPersistenceBackoff}, checker: checker, store: repository},
		{name: "nil checker", config: valid, store: repository},
		{name: "nil store", config: valid, checker: checker},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool, err := NewPool(test.config, test.checker, test.store, nil, nil)
			if err == nil || pool != nil {
				t.Fatalf("NewPool() = (%v, %v), want (nil, error)", pool, err)
			}
		})
	}
}

func TestNewPoolAcceptsRetryPolicyBoundaries(t *testing.T) {
	checker := newBlockingChecker()
	repository := newRecordingStore()
	for _, config := range []PoolConfig{
		{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 200 * time.Millisecond},
		{WorkerCount: 1, MinPersistenceBackoff: 2 * time.Second, MaxPersistenceBackoff: 2 * time.Second},
		{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second},
	} {
		pool, err := NewPool(config, checker, repository, nil, nil)
		if err != nil || pool == nil {
			t.Fatalf("NewPool(%#v) = (%v, %v), want non-nil pool and nil error", config, pool, err)
		}
	}
}

func TestNewPoolAcceptsRequestTimeoutBoundaries(t *testing.T) {
	checker := newBlockingChecker()
	repository := newRecordingStore()
	for _, requestTimeout := range []time.Duration{0, time.Nanosecond, fixedDispatcherLeaseDuration - time.Nanosecond} {
		config := PoolConfig{
			WorkerCount:           1,
			RequestTimeout:        requestTimeout,
			MinPersistenceBackoff: 200 * time.Millisecond,
			MaxPersistenceBackoff: 2 * time.Second,
		}
		pool, err := NewPool(config, checker, repository, nil, nil)
		if err != nil || pool == nil {
			t.Fatalf("NewPool(RequestTimeout=%v) = (%v, %v), want non-nil pool and nil error", requestTimeout, pool, err)
		}
	}
}

// Built-in rate limiting must never wait against the bare lease deadline, so an
// enabled OutboundRPS without a request-timeout reservation is a configuration
// error rather than a silently unsafe default. Injecting a limiter bypasses that
// configuration path, so the invariant does not apply to injected limiters.
func TestNewPoolRejectsEnabledOutboundRPSWithoutRequestTimeout(t *testing.T) {
	pool, err := NewPool(PoolConfig{
		WorkerCount:           1,
		OutboundRPS:           1,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, newBlockingChecker(), newRecordingStore(), nil, nil)

	if err == nil || pool != nil {
		t.Fatalf("NewPool() = (%v, %v), want (nil, error) for enabled OutboundRPS without RequestTimeout", pool, err)
	}
}

func TestNewPoolAcceptsZeroRequestTimeoutWhenBuiltInLimitingIsNotUsed(t *testing.T) {
	tests := []struct {
		name    string
		config  PoolConfig
		options []PoolOption
	}{
		{
			name:   "outbound RPS disabled",
			config: PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second},
		},
		{
			name:    "injection bypasses built-in limiter configuration",
			config:  PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second},
			options: []PoolOption{WithOutboundLimiter(&countingLimiter{})},
		},
		{
			name:    "injection makes an enabled built-in rate inert",
			config:  PoolConfig{WorkerCount: 1, OutboundRPS: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second},
			options: []PoolOption{WithOutboundLimiter(&countingLimiter{})},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pool, err := NewPool(test.config, newBlockingChecker(), newRecordingStore(), nil, nil, test.options...)
			if err != nil || pool == nil {
				t.Fatalf("NewPool() = (%v, %v), want non-nil pool and nil error", pool, err)
			}
		})
	}
}

func TestNewPoolRejectsTypedNilOutboundLimiter(t *testing.T) {
	checker := newBlockingChecker()
	repository := newRecordingStore()
	var limiter *countingLimiter

	pool, err := NewPool(PoolConfig{
		WorkerCount:           1,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, checker, repository, nil, nil, WithOutboundLimiter(limiter))

	if err == nil || pool != nil {
		t.Fatalf("NewPool() = (%v, %v), want (nil, error) for typed-nil limiter", pool, err)
	}
}

func TestPoolAcquiresOutboundLimiterBeforeCheck(t *testing.T) {
	limiter := &countingLimiter{}
	f := newPoolFixtureWithOptions(t, 1, WithOutboundLimiter(limiter))
	f.start()

	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	if got := limiter.calls.Load(); got != 1 {
		t.Fatalf("limiter calls = %d when checker started, want 1", got)
	}
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)
}

func TestPoolSkipsHTTPAndPersistenceWhenLimiterDenied(t *testing.T) {
	limiter := &countingLimiter{err: ErrOutboundRateLimited}
	f := newPoolFixtureWithOptions(t, 1, WithOutboundLimiter(limiter))
	f.start()

	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after outbound throttle")

	if got := limiter.calls.Load(); got != 1 {
		t.Fatalf("limiter calls = %d, want 1", got)
	}
	if got := f.checker.CallCount(); got != 0 {
		t.Fatalf("checker calls = %d, want 0", got)
	}
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts = %d, want 0", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 1 {
		t.Fatalf("outbound throttled count = %d, want 1", got)
	}
}

func TestPoolContextCancellationWhileAcquiringSkipsWorkWithoutThrottle(t *testing.T) {
	limiter := &countingLimiter{err: context.Canceled}
	f := newPoolFixtureWithOptions(t, 1, WithOutboundLimiter(limiter))
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.cancel()
	f.start()

	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after canceled limiter acquire")

	if got := limiter.calls.Load(); got != 1 {
		t.Fatalf("limiter calls = %d, want 1", got)
	}
	if got := f.checker.CallCount(); got != 0 {
		t.Fatalf("checker calls = %d, want 0", got)
	}
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts = %d, want 0", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 0 {
		t.Fatalf("outbound throttled count = %d, want 0", got)
	}
}

// The limiter reports ErrOutboundRateLimited whenever the acquire deadline wins,
// including when the worker context is already canceled, so the pool must count
// that denial instead of attributing it to shutdown.
func TestPoolCountsThrottleWhenDeadlineWinsUnderCanceledContext(t *testing.T) {
	limiter := &countingLimiter{err: ErrOutboundRateLimited}
	f := newPoolFixtureWithOptions(t, 1, WithOutboundLimiter(limiter))
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.cancel()
	f.start()

	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after canceled-context throttle")

	if got := f.checker.CallCount(); got != 0 {
		t.Fatalf("checker calls = %d, want 0", got)
	}
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts = %d, want 0", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 1 {
		t.Fatalf("outbound throttled count = %d, want 1", got)
	}
}

func TestPoolThrottleMetricPanicDoesNotPersistOrKillWorker(t *testing.T) {
	limiter := &countingLimiter{err: ErrOutboundRateLimited}
	f := newPoolFixtureWithOptions(t, 1, WithOutboundLimiter(limiter))
	f.metrics.panicOnThrottle.Store(true)
	f.start()

	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after throttle metric panic")
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts = %d, want 0", got)
	}

	f.metrics.panicOnThrottle.Store(false)
	limiter.SetError(nil)
	requireNoError(t, f.pool.Submit(context.Background(), f.job(1)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)
}

func TestPoolConfigOutboundRPSLimitsChecks(t *testing.T) {
	f := newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           2,
		OutboundRPS:           1,
		RequestTimeout:        50 * time.Millisecond,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	})
	f.start()

	first := f.job(0)
	first.LeaseUntil = time.Now().Add(2 * time.Second)
	requireNoError(t, f.pool.Submit(context.Background(), first))
	f.checker.WaitUntilStarted(t, 1)

	second := f.job(1)
	second.LeaseUntil = time.Now().Add(100 * time.Millisecond)
	requireNoError(t, f.pool.Submit(context.Background(), second))
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after configured-rate throttle")

	if got := f.checker.CallCount(); got != 1 {
		t.Fatalf("checker calls = %d, want 1 when second check cannot acquire before lease expiry", got)
	}
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts before first check release = %d, want 0", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 1 {
		t.Fatalf("outbound throttled count = %d, want 1", got)
	}
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)
}

func TestPoolReservesRequestTimeoutFromLeaseWhenAcquiring(t *testing.T) {
	tests := []struct {
		name           string
		requestTimeout time.Duration
	}{
		{name: "no reservation by default", requestTimeout: 0},
		{name: "reserves configured request timeout", requestTimeout: 5 * time.Second},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			limiter := &countingLimiter{}
			f := newPoolFixtureWithConfig(t, PoolConfig{
				WorkerCount:           1,
				RequestTimeout:        test.requestTimeout,
				MinPersistenceBackoff: 200 * time.Millisecond,
				MaxPersistenceBackoff: 2 * time.Second,
			}, WithOutboundLimiter(limiter))
			f.start()

			job := f.job(0)
			requireNoError(t, f.pool.Submit(context.Background(), job))
			f.checker.WaitUntilStarted(t, 1)

			deadlines := limiter.Deadlines()
			if len(deadlines) != 1 {
				t.Fatalf("limiter acquire deadlines = %d, want 1", len(deadlines))
			}
			want := job.LeaseUntil.Add(-test.requestTimeout)
			if !deadlines[0].Equal(want) {
				t.Fatalf("acquire deadline = %v, want %v", deadlines[0], want)
			}
			f.checker.Release(1)
			f.store.WaitForCompletions(t, 1)
		})
	}
}

// A token granted with only the request-timeout budget left would start an HTTP
// request that cannot finish inside the lease, so the pool must be denied first.
func TestPoolDeniesOutboundStartWhenOnlyRequestTimeoutLeaseBudgetRemains(t *testing.T) {
	const requestTimeout = 500 * time.Millisecond
	f := newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           1,
		OutboundRPS:           1,
		RequestTimeout:        requestTimeout,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	})
	f.start()

	job := f.job(0)
	job.LeaseUntil = time.Now().Add(requestTimeout)
	requireNoError(t, f.pool.Submit(context.Background(), job))
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after lease-budget denial")

	if got := f.checker.CallCount(); got != 0 {
		t.Fatalf("checker calls = %d, want 0 when only the request-timeout budget remains", got)
	}
	if got := f.store.AttemptCount(); got != 0 {
		t.Fatalf("persistence attempts = %d, want 0", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 1 {
		t.Fatalf("outbound throttled count = %d, want 1", got)
	}
}

func TestPoolStartsOutboundCheckWhenLeaseBudgetExceedsRequestTimeout(t *testing.T) {
	f := newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           1,
		OutboundRPS:           1,
		RequestTimeout:        500 * time.Millisecond,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	})
	f.start()

	job := f.job(0)
	job.LeaseUntil = time.Now().Add(5 * time.Second)
	requireNoError(t, f.pool.Submit(context.Background(), job))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)

	if got := f.metrics.outboundThrottled.Load(); got != 0 {
		t.Fatalf("outbound throttled count = %d, want 0", got)
	}
}

func TestPoolDefaultOutboundRPSNeverThrottlesExhaustedLeaseBudget(t *testing.T) {
	f := newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           1,
		RequestTimeout:        5 * time.Second,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	})
	if _, ok := f.pool.limiter.(noopOutboundLimiter); !ok {
		t.Fatalf("limiter type = %T, want noopOutboundLimiter for default OutboundRPS", f.pool.limiter)
	}
	f.start()

	job := f.job(0)
	job.LeaseUntil = time.Now()
	requireNoError(t, f.pool.Submit(context.Background(), job))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)

	if got := f.metrics.outboundThrottled.Load(); got != 0 {
		t.Fatalf("outbound throttled count = %d, want 0", got)
	}
}

func TestPoolDrainCompletesWhenEnabledLimiterWaitIsCanceled(t *testing.T) {
	f := newPoolFixtureWithConfig(t, PoolConfig{
		WorkerCount:           2,
		OutboundRPS:           1,
		RequestTimeout:        50 * time.Millisecond,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	})
	f.start()

	first := f.job(0)
	first.LeaseUntil = time.Now().Add(10 * time.Second)
	requireNoError(t, f.pool.Submit(context.Background(), first))
	f.checker.WaitUntilStarted(t, 1)

	second := f.job(1)
	second.LeaseUntil = time.Now().Add(10 * time.Second)
	requireNoError(t, f.pool.Submit(context.Background(), second))
	eventually(t, func() bool { return f.pool.Available() == 0 }, "second job waiting for an outbound token")

	f.cancel()
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), testEventuallyTimeout)
	defer cancelDrain()
	requireNoError(t, f.pool.Drain(drainCtx))

	if got := f.checker.CallCount(); got != 1 {
		t.Fatalf("checker calls = %d, want 1 because the waiting job never acquired a token", got)
	}
	if got := f.metrics.outboundThrottled.Load(); got != 0 {
		t.Fatalf("outbound throttled count = %d, want 0 for a canceled wait", got)
	}
}

func TestPoolDoesNotCountLeaseExpiredWhenPersistenceRetryCannotFitBeforeLeaseDeadline(t *testing.T) {
	repository := newRecordingStore()
	repository.Script(errors.New("database unavailable"))
	metrics := &recordingMetrics{}
	pool, err := NewPool(PoolConfig{
		WorkerCount:           1,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, immediateChecker{result: domain.CheckResult{
		CheckedAt: time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC),
		State:     domain.HealthHealthy,
	}}, repository, metrics, zap.NewNop())
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	clock := newControlledClock(time.Date(2026, 8, 15, 12, 0, 0, 0, time.UTC))
	job := domain.CheckJob{
		EndpointID:         uuid.New(),
		ScheduledFor:       time.Date(2026, 8, 15, 11, 59, 55, 0, time.UTC),
		IntervalSeconds:    30,
		LeaseUntil:         clock.Now().Add(150 * time.Millisecond),
		LeaseOwner:         "pod-a",
		LeaseToken:         uuid.New(),
		ExpectedStatusCode: 204,
		URL:                "https://example.test/health",
	}
	result := domain.CheckResult{
		CheckedAt: clock.Now(),
		State:     domain.HealthHealthy,
	}

	pool.persistWithClock(context.Background(), job, result, clock)

	if got := metrics.leaseExpired.Load(); got != 0 {
		t.Fatalf("lease expired count = %d, want 0 for local abandonment before atomic reclaim", got)
	}
	if got := metrics.persistenceErrors.Load(); got != 1 {
		t.Fatalf("result persistence failures = %d, want 1", got)
	}
	if attempts := repository.AttemptCount(); attempts != 1 {
		t.Fatalf("persistence attempts = %d, want 1", attempts)
	}
}

func TestPoolNeverExceedsWorkerCount(t *testing.T) {
	f := newPoolFixture(t, 20)
	f.start()
	for i := 0; i < 20; i++ {
		requireNoError(t, f.pool.Submit(context.Background(), f.job(i)))
	}
	f.checker.WaitUntilStarted(t, 20)
	if got := f.pool.Available(); got != 0 {
		t.Fatalf("Available() = %d, want 0", got)
	}

	submitCtx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- f.pool.Submit(submitCtx, f.job(20)) }()
	eventually(t, func() bool { return f.pool.Available() == 0 }, "full pool while submit waits")
	cancel()
	requireErrorIs(t, <-result, context.Canceled)
	if got := f.checker.MaxConcurrent(); got != 20 {
		t.Fatalf("MaxConcurrent() = %d, want 20", got)
	}
	f.checker.Release(20)
	f.store.WaitForCompletions(t, 20)
}

func TestPoolMetricsTrackAcceptedAndCompletedBoundaries(t *testing.T) {
	f := newPoolFixture(t, 2)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	requireNoError(t, f.pool.Submit(context.Background(), f.job(1)))
	f.checker.WaitUntilStarted(t, 2)
	eventually(t, func() bool {
		states := f.metrics.PoolStates()
		return len(states) >= 3 && states[0] == [2]int{0, 2} && states[1] == [2]int{1, 2} && states[2] == [2]int{2, 2}
	}, "initial and accepted pool metric boundaries")
	f.checker.Release(2)
	f.store.WaitForCompletions(t, 2)
	eventually(t, func() bool {
		states := f.metrics.PoolStates()
		if len(states) != 5 {
			return false
		}
		return states[3] == [2]int{1, 2} && states[4] == [2]int{0, 2}
	}, "completed pool metric boundaries")
}

func TestPoolReturnsCapacityOnlyAfterPersistenceFinishes(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.block = make(chan struct{})
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	if got := f.pool.Available(); got != 0 {
		t.Fatalf("Available() = %d while persistence blocked, want 0", got)
	}
	close(f.store.block)
	f.store.WaitForCompletions(t, 1)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after persistence")
}

func TestPoolStopAcceptingWakesWaitingSubmitWithoutDeadline(t *testing.T) {
	f := newPoolFixture(t, 1)
	waitEntered := make(chan struct{})
	var waitEnteredOnce sync.Once
	f.pool.capacityWaitHook = func() { waitEnteredOnce.Do(func() { close(waitEntered) }) }
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	result := make(chan error, 1)
	go func() { result <- f.pool.Submit(context.Background(), f.job(1)) }()
	select {
	case <-waitEntered:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("Submit did not enter the full-capacity wait path")
	}
	if got := f.pool.capacityWaiters.Load(); got != 1 {
		t.Fatalf("capacity waiters = %d, want 1 before StopAccepting", got)
	}
	f.pool.StopAccepting()
	select {
	case err := <-result:
		requireErrorIs(t, err, domain.ErrPoolClosed)
	case <-time.After(testEventuallyTimeout):
		t.Fatal("waiting Submit did not wake after StopAccepting")
	}
	eventually(t, func() bool { return f.pool.capacityWaiters.Load() == 0 }, "capacity waiter exit")
	requireErrorIs(t, f.pool.Submit(context.Background(), f.job(2)), domain.ErrPoolClosed)
	f.checker.Release(1)
}

func TestPoolSubmitStopRaceNeverAcceptsAfterStopReturns(t *testing.T) {
	for iteration := 0; iteration < 50; iteration++ {
		f := newPoolFixture(t, 2)
		f.start()
		requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
		requireNoError(t, f.pool.Submit(context.Background(), f.job(1)))
		f.checker.WaitUntilStarted(t, 2)

		const contenders = 16
		ready := sync.WaitGroup{}
		ready.Add(contenders)
		start := make(chan struct{})
		results := make(chan error, contenders)
		for i := 0; i < contenders; i++ {
			go func(index int) {
				ready.Done()
				<-start
				results <- f.pool.Submit(context.Background(), f.job(index+2))
			}(i)
		}
		ready.Wait()
		close(start)
		f.pool.StopAccepting()
		for range contenders {
			requireErrorIs(t, <-results, domain.ErrPoolClosed)
		}
		requireErrorIs(t, f.pool.Submit(context.Background(), f.job(99)), domain.ErrPoolClosed)
		f.checker.Release(2)
	}
}

func TestDrainStopsAcceptanceAndWaitsForInFlightJob(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	drained := make(chan error, 1)
	go func() { drained <- f.pool.Drain(context.Background()) }()
	eventually(t, func() bool {
		return errors.Is(f.pool.Submit(context.Background(), f.job(1)), domain.ErrPoolClosed)
	}, "Drain closing admission")
	select {
	case err := <-drained:
		t.Fatalf("Drain returned before accepted job completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	f.checker.Release(1)
	requireNoError(t, <-drained)
	f.store.WaitForCompletions(t, 1)
}

func TestDrainDeadlineDoesNotCancelWorkerContext(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	drainCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	requireErrorIs(t, f.pool.Drain(drainCtx), context.DeadlineExceeded)
	if f.checker.ContextWasCanceled() {
		t.Fatal("Drain canceled the independently-owned worker context")
	}
	f.cancel()
	eventually(t, f.checker.ContextWasCanceled, "worker cancellation reaching checker")
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after worker cancellation")
}

func TestDrainIsSafeWhenEmptyAndConcurrent(t *testing.T) {
	f := newPoolFixture(t, 2)
	f.start()
	const drains = 20
	results := make(chan error, drains)
	for range drains {
		go func() { results <- f.pool.Drain(context.Background()) }()
	}
	for range drains {
		requireNoError(t, <-results)
	}
	requireErrorIs(t, f.pool.Submit(context.Background(), f.job(0)), domain.ErrPoolClosed)
}

func TestDrainRepeatedDeadlinesShareOnePoolWaiter(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)

	for range 50 {
		drainCtx, cancel := context.WithCancel(context.Background())
		cancel()
		requireErrorIs(t, f.pool.Drain(drainCtx), context.Canceled)
	}
	eventually(t, func() bool { return f.pool.drainWaiters.Load() == 1 }, "one shared drain waiter")

	f.checker.Release(1)
	requireNoError(t, f.pool.Drain(context.Background()))
	eventually(t, func() bool { return f.pool.drainWaiters.Load() == 0 }, "shared drain waiter exit")
}

func TestPoolDuplicateStartIsSafeAndDoesNotDuplicateExecution(t *testing.T) {
	f := newPoolFixture(t, 2)
	f.pool.Start(f.workerCtx)
	f.pool.Start(f.workerCtx)
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 1)
	if got := f.checker.CallCount(); got != 1 {
		t.Fatalf("checker calls = %d, want 1", got)
	}
}

func TestPoolCanceledBeforeStartAccountsForAcceptedJob(t *testing.T) {
	f := newPoolFixture(t, 1)
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.cancel()
	f.pool.Start(f.workerCtx)
	f.store.WaitForCompletions(t, 1)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity for canceled queued job")
	requireErrorIs(t, f.pool.Submit(context.Background(), f.job(1)), domain.ErrPoolClosed)
}

func TestWorkerPanicPersistsInternalFailureAndWorkerContinues(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.checker.PanicOnCall(1)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.store.WaitForInternalFailures(t, 1)
	attempt := f.store.Attempts()[0]
	if attempt.result.CheckedAt.IsZero() || attempt.result.CheckedAt.Location() != time.UTC {
		t.Fatalf("panic CheckedAt = %v, want non-zero UTC", attempt.result.CheckedAt)
	}
	if attempt.result.State != domain.HealthUnhealthy || attempt.result.StatusCode != nil || attempt.result.ErrorType != "internal" || attempt.result.Latency < 0 {
		t.Fatalf("panic result = %#v, want unhealthy/internal with nil status and nonnegative latency", attempt.result)
	}
	requireNoError(t, f.pool.Submit(context.Background(), f.job(1)))
	f.checker.Release(1)
	f.store.WaitForCompletions(t, 2)
	if got := f.metrics.workerPanics.Load(); got != 1 {
		t.Fatalf("worker panic metric = %d, want 1", got)
	}
	eventually(t, func() bool { return len(f.metrics.LastCompleted()) == 2 }, "panic/success completion metric updates")
	completed := f.metrics.LastCompleted()
	if len(completed) != 2 || completed[0].IsZero() || completed[0].Location() != time.UTC {
		t.Fatalf("panic/success authoritative completions = %#v, want two UTC updates", completed)
	}
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after checker panic")
}

func TestWorkerPanicWithNilMetricsAndLoggerIsSafe(t *testing.T) {
	checker := newBlockingChecker()
	checker.PanicOnCall(1)
	repository := newRecordingStore()
	workerCtx, cancel := context.WithCancel(context.Background())
	pool, err := NewPool(PoolConfig{
		WorkerCount:           1,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, checker, repository, nil, nil)
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(0, time.Now().UTC())))
	repository.WaitForInternalFailures(t, 1)
	eventually(t, func() bool { return pool.Available() == 1 }, "capacity after panic with nil dependencies")
}

func TestWorkerPanicInMetricsAndLoggerDoesNotKillWorkerOrLeakCapacity(t *testing.T) {
	checker := newBlockingChecker()
	checker.PanicOnCall(1)
	repository := newRecordingStore()
	metrics := &recordingMetrics{}
	metrics.panicOnWorkerPanic.Store(true)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second}, checker, repository, metrics, zap.New(panickingCore{}))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(0, time.Now().UTC())))
	repository.WaitForInternalFailures(t, 1)
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(1, time.Now().UTC())))
	checker.Release(1)
	repository.WaitForCompletions(t, 2)
	eventually(t, func() bool { return pool.Available() == 1 }, "capacity after metrics/logger panics")
	pool.StopAccepting()
}

func TestWorkerPanicFromClockBeforeFirstNowPersistsFallbackAndReusesWorker(t *testing.T) {
	baseTime := time.Now().UTC()
	clock := newPanickingClock(baseTime, []int{1}, nil)
	checker := newBlockingChecker()
	repository := newRecordingStore()
	metrics := &recordingMetrics{}
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(PoolConfig{
		WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second,
	}, checker, repository, metrics, zap.New(core), WithPoolClock(clock))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)

	requireNoError(t, pool.Submit(context.Background(), deterministicJob(0, baseTime)))
	repository.WaitForInternalFailures(t, 1)
	attempt := repository.Attempts()[0]
	if attempt.result.CheckedAt.IsZero() || attempt.result.CheckedAt.Location() != time.UTC || attempt.result.Latency < 0 {
		t.Fatalf("fallback panic result = %#v, want real UTC timestamp and nonnegative latency", attempt.result)
	}
	if attempt.result.State != domain.HealthUnhealthy || attempt.result.StatusCode != nil || attempt.result.ErrorType != "internal" {
		t.Fatalf("fallback panic result = %#v, want unhealthy/internal with nil status", attempt.result)
	}
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(1, baseTime)))
	checker.WaitUntilStarted(t, 1)
	checker.Release(1)
	repository.WaitForCompletions(t, 2)
	if got := metrics.workerPanics.Load(); got != 1 {
		t.Fatalf("worker panic metric = %d, want 1", got)
	}
	if got := len(logs.FilterMessage("worker_panic").All()); got != 1 {
		t.Fatalf("worker_panic logs = %d, want 1", got)
	}
	eventually(t, func() bool { return pool.Available() == 1 }, "capacity after clock Now panic")
}

func TestWorkerPanicHandlerDoesNotCallInjectedClockAgain(t *testing.T) {
	baseTime := time.Now().UTC()
	clock := newPanickingClock(baseTime, []int{2}, nil)
	checker := newBlockingChecker()
	checker.PanicOnCall(1)
	repository := newRecordingStore()
	metrics := &recordingMetrics{}
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(PoolConfig{
		WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second,
	}, checker, repository, metrics, zap.New(core), WithPoolClock(clock))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(0, baseTime)))
	repository.WaitForInternalFailures(t, 1)
	if got := metrics.workerPanics.Load(); got != 1 {
		t.Fatalf("worker panic metric = %d, want 1", got)
	}
	if got := len(logs.FilterMessage("worker_panic").All()); got != 1 {
		t.Fatalf("worker_panic logs = %d, want 1", got)
	}
	eventually(t, func() bool { return pool.Available() == 1 }, "capacity after panic-handler clock hazard")
}

func TestWorkerPanicFromClockSleepPersistsFallbackOnce(t *testing.T) {
	baseTime := time.Now().UTC()
	clock := newPanickingClock(baseTime, []int{3}, []int{1})
	checker := newBlockingChecker()
	repository := newRecordingStore()
	repository.Script(errors.New("opaque persistence failure"), nil)
	metrics := &recordingMetrics{}
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(PoolConfig{
		WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second,
	}, checker, repository, metrics, zap.New(core), WithPoolClock(clock))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	requireNoError(t, pool.Submit(context.Background(), deterministicJob(0, baseTime)))
	checker.WaitUntilStarted(t, 1)
	checker.Release(1)
	repository.WaitForInternalFailures(t, 1)
	if got := metrics.workerPanics.Load(); got != 1 {
		t.Fatalf("worker panic metric = %d, want 1", got)
	}
	if got := len(logs.FilterMessage("worker_panic").All()); got != 1 {
		t.Fatalf("worker_panic logs = %d, want 1", got)
	}
	eventually(t, func() bool { return pool.Available() == 1 }, "capacity after clock Sleep panic")
}

func TestPersistenceRetryUsesExponentialBackoffAndPreservesResult(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(errors.New("opaque database failure"), errors.New("second opaque failure"), nil)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	first := f.clock.WaitForSleep(t, 200*time.Millisecond)
	close(first.release)
	f.store.WaitForAttempts(t, 2)
	second := f.clock.WaitForSleep(t, 400*time.Millisecond)
	close(second.release)
	f.store.WaitForCompletions(t, 1)
	attempts := f.store.Attempts()
	if len(attempts) != 3 {
		t.Fatalf("attempts = %d, want 3", len(attempts))
	}
	for i := 1; i < len(attempts); i++ {
		if !reflect.DeepEqual(attempts[0].result, attempts[i].result) {
			t.Fatalf("retry %d result changed: first=%#v retry=%#v", i, attempts[0].result, attempts[i].result)
		}
	}
	if got := f.metrics.persistenceErrors.Load(); got != 2 {
		t.Fatalf("persistence error metric = %d, want 2", got)
	}
	eventually(t, func() bool { return len(f.metrics.LastCompleted()) == 1 }, "retry completion metric update")
	completed := f.metrics.LastCompleted()
	if len(completed) != 1 || !completed[0].Equal(attempts[0].result.CheckedAt) || completed[0].Location() != time.UTC {
		t.Fatalf("authoritative completion updates = %#v, want one final retry success time", completed)
	}
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after retry success")
}

func TestPersistenceRetryBackoffCapsAtTwoSeconds(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(
		errors.New("failure 1"), errors.New("failure 2"), errors.New("failure 3"),
		errors.New("failure 4"), errors.New("failure 5"), errors.New("failure 6"), nil,
	)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	want := []time.Duration{
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		2 * time.Second,
		2 * time.Second,
	}
	for index, duration := range want {
		f.store.WaitForAttempts(t, index+1)
		request := f.clock.WaitForSleep(t, duration)
		close(request.release)
	}
	f.store.WaitForCompletions(t, 1)
}

func TestPersistenceRetryLongSequenceSaturatesWithoutOverflow(t *testing.T) {
	f := newPoolFixture(t, 1)
	const failures = 80
	script := make([]error, failures+1)
	for index := 0; index < failures; index++ {
		script[index] = errors.New("opaque persistence failure")
	}
	f.store.Script(script...)
	job := f.job(0)
	job.LeaseUntil = f.baseTime.Add(10 * time.Minute)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), job))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	for index := 0; index < failures; index++ {
		f.store.WaitForAttempts(t, index+1)
		want := 2 * time.Second
		switch index {
		case 0:
			want = 200 * time.Millisecond
		case 1:
			want = 400 * time.Millisecond
		case 2:
			want = 800 * time.Millisecond
		case 3:
			want = 1600 * time.Millisecond
		}
		request := f.clock.WaitForSleep(t, want)
		close(request.release)
	}
	f.store.WaitForCompletions(t, 1)
}

func TestPersistenceRetryStopsImmediatelyOnLeaseLoss(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(domain.ErrLeaseLost)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after lease loss")
	if got := f.store.AttemptCount(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
	if got := f.metrics.leaseLost.Load(); got != 1 {
		t.Fatalf("lease-lost metric = %d, want 1", got)
	}
	if got := f.metrics.LastCompleted(); len(got) != 0 {
		t.Fatalf("lease-lost completion timestamps = %#v, want none", got)
	}
}

func TestPersistenceRetryNeverSleepsPastLeaseExpiry(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(errors.New("opaque database failure"))
	job := f.job(0)
	job.LeaseUntil = f.baseTime.Add(199 * time.Millisecond)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), job))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after lease expiry")
	select {
	case request := <-f.clock.requests:
		t.Fatalf("unexpected sleep beyond lease: %v", request.duration)
	default:
	}
	if got := f.metrics.leaseExpired.Load(); got != 0 {
		t.Fatalf("lease-expired metric = %d, want 0 before any atomic reclaim", got)
	}
}

func TestPersistencePanicIsRecoveredAndRetried(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.PanicOnCall(1)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	retry := f.clock.WaitForSleep(t, 200*time.Millisecond)
	close(retry.release)
	f.store.WaitForCompletions(t, 1)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after persistence panic")
}

func TestPersistenceRetryCancellationRestoresCapacity(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(errors.New("opaque database failure"))
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	_ = f.clock.WaitForSleep(t, 200*time.Millisecond)
	f.cancel()
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after retry cancellation")
}

func TestPoolWorkerCancellationReachesBlockedPersistence(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.block = make(chan struct{})
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	f.cancel()
	eventually(t, func() bool { return f.pool.Available() == 1 }, "capacity after blocked persistence cancellation")
	if got := f.store.CompletionCount(); got != 0 {
		t.Fatalf("completions = %d, want 0 after canceled persistence", got)
	}
}

func TestPoolLogsOnlyBoundedSafeJobFields(t *testing.T) {
	f := newPoolFixture(t, 1)
	f.store.Script(errors.New("database-url=postgres://secret:password@host/db"), domain.ErrLeaseLost)
	f.start()
	requireNoError(t, f.pool.Submit(context.Background(), f.job(0)))
	f.checker.WaitUntilStarted(t, 1)
	f.checker.Release(1)
	f.store.WaitForAttempts(t, 1)
	retry := f.clock.WaitForSleep(t, 200*time.Millisecond)
	close(retry.release)
	eventually(t, func() bool { return f.pool.Available() == 1 }, "logging path completion")
	encoded, err := json.Marshal(f.logEntries.AllUntimed())
	requireNoError(t, err)
	text := string(encoded)
	for _, forbidden := range []string{"https://", "must-not-log", "secret:password", "postgres://", f.job(0).LeaseToken.String()} {
		if contains := stringContains(text, forbidden); contains {
			t.Fatalf("logs contain forbidden value %q: %s", forbidden, text)
		}
	}
	for _, event := range []string{"result_persistence_failed", "lease_lost"} {
		if !stringContains(text, event) {
			t.Fatalf("logs do not contain event %q: %s", event, text)
		}
	}
}

func TestPoolCheckCompletedMapsSecretErrorTypeToInternal(t *testing.T) {
	repository := newRecordingStore()
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(PoolConfig{
		WorkerCount:           1,
		MinPersistenceBackoff: 200 * time.Millisecond,
		MaxPersistenceBackoff: 2 * time.Second,
	}, immediateChecker{result: domain.CheckResult{
		CheckedAt: time.Now().UTC(),
		State:     domain.HealthUnhealthy,
		ErrorType: "postgres://secret:password@database/raw-error",
	}}, repository, nil, zap.New(core))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	job := deterministicJob(0, time.Now().UTC())
	requireNoError(t, pool.Submit(context.Background(), job))
	repository.WaitForCompletions(t, 1)
	eventually(t, func() bool { return pool.Available() == 1 }, "completion log")
	entries := logs.FilterMessage("check_completed").All()
	if len(entries) != 1 {
		t.Fatalf("check_completed entries = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if got := fields["error_type"]; got != "internal" {
		t.Fatalf("error_type = %#v, want internal", got)
	}
	encoded, err := json.Marshal(entries)
	requireNoError(t, err)
	if text := string(encoded); stringContains(text, "secret:password") || stringContains(text, "postgres://") {
		t.Fatalf("check_completed leaked checker error text: %s", text)
	}
}

func TestPoolTypedCheckLogFailsClosedForInvalidJobURL(t *testing.T) {
	repository := newRecordingStore()
	core, logs := observer.New(zapcore.DebugLevel)
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	status := 204
	pool, err := NewPool(PoolConfig{WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second}, immediateChecker{result: domain.CheckResult{CheckedAt: time.Now().UTC(), StatusCode: &status, State: domain.HealthHealthy}}, repository, nil, zap.New(core))
	requireNoError(t, err)
	pool.Start(workerCtx)
	registerPoolCleanup(t, pool, cancel)
	job := deterministicJob(0, time.Now().UTC())
	job.URL = "not a URL containing sentinel-secret"
	requireNoError(t, pool.Submit(context.Background(), job))
	repository.WaitForCompletions(t, 1)
	eventually(t, func() bool { return pool.Available() == 1 }, "invalid-url completion")
	if got := len(logs.FilterMessage("check_completed").All()); got != 0 {
		t.Fatalf("invalid job URL emitted %d check_completed logs", got)
	}
}

func stringContains(value, fragment string) bool {
	for i := 0; i+len(fragment) <= len(value); i++ {
		if value[i:i+len(fragment)] == fragment {
			return true
		}
	}
	return false
}

type panickingCore struct{}

func (panickingCore) Enabled(zapcore.Level) bool { return true }
func (panickingCore) With([]zapcore.Field) zapcore.Core {
	return panickingCore{}
}
func (core panickingCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return checked.AddCore(entry, core)
}
func (panickingCore) Write(zapcore.Entry, []zapcore.Field) error { panic("sentinel logger panic") }
func (panickingCore) Sync() error                                { return nil }

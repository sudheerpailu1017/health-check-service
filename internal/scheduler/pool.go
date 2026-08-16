package scheduler

import (
	"context"
	"errors"
	"reflect"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

const (
	minimumPersistenceBackoff = 200 * time.Millisecond
	maximumPersistenceBackoff = 2 * time.Second
)

// Metrics is the scheduler-owned, low-cardinality observability boundary.
// Task 12 can adapt its concrete Prometheus instruments to these events.
type Metrics interface {
	SetPoolState(int, int)
	SetLastCompleted(time.Time)
	WorkerPanic()
	ResultPersistenceFailed()
	LeaseLost()
	LeaseExpired()
	OutboundThrottled()
}

var _ Metrics = (*observability.Metrics)(nil)

// PoolClock keeps persistence retry policy deterministic in tests.
type PoolClock interface {
	Now() time.Time
	Sleep(context.Context, time.Duration) error
}

type realPoolClock struct{}

func (realPoolClock) Now() time.Time { return time.Now() }

func (realPoolClock) Sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type PoolConfig struct {
	WorkerCount int
	OutboundRPS int
	// RequestTimeout is the outbound HTTP budget reserved from every job lease
	// when the pool computes the acquire deadline it passes to whichever
	// limiter is installed, so a token is never granted so late that the
	// request cannot finish inside the lease. It is required whenever
	// OutboundRPS configures the built-in limiter; zero reserves nothing and is
	// accepted only when OutboundRPS configures nothing.
	RequestTimeout        time.Duration
	MinPersistenceBackoff time.Duration
	MaxPersistenceBackoff time.Duration
}

type PoolOption func(*Pool) error

func WithPoolClock(clock PoolClock) PoolOption {
	return func(pool *Pool) error {
		if clock == nil {
			return errors.New("pool clock is required")
		}
		pool.clock = clock
		return nil
	}
}

// WithOutboundLimiter replaces the built-in limiter, which makes
// PoolConfig.OutboundRPS inert. The pool still computes the acquire deadline
// from PoolConfig.RequestTimeout and passes it to the supplied limiter.
func WithOutboundLimiter(limiter OutboundLimiter) PoolOption {
	return func(pool *Pool) error {
		if isNilDependency(limiter) {
			return errors.New("outbound limiter is required")
		}
		pool.limiter = limiter
		pool.limiterInjected = true
		return nil
	}
}

// WithPoolJitter installs a bounded-duration retry transform. The transform's
// result is clamped to the configured minimum/maximum retry bounds.
func WithPoolJitter(jitter func(time.Duration) time.Duration) PoolOption {
	return func(pool *Pool) error {
		if jitter == nil {
			return errors.New("pool jitter is required")
		}
		pool.jitter = jitter
		return nil
	}
}

type Pool struct {
	config     PoolConfig
	checker    store.Checker
	repository store.Store
	metrics    Metrics
	logger     *observability.Logger
	clock      PoolClock
	jitter     func(time.Duration) time.Duration
	limiter    OutboundLimiter
	// limiterInjected records that a caller replaced the built-in limiter, so
	// PoolConfig.OutboundRPS no longer configures anything and its invariants
	// do not apply. The pool still computes and passes the acquire deadline.
	limiterInjected bool

	jobs      chan domain.CheckJob
	capacity  chan struct{}
	closed    chan struct{}
	acceptMu  sync.Mutex
	accepting bool
	stopOnce  sync.Once

	inFlight  sync.WaitGroup
	startOnce sync.Once
	workerWG  sync.WaitGroup
	drainOnce sync.Once
	drainDone chan struct{}
	// drainWaiters is the number of pool-owned WaitGroup waiters, not callers.
	// It is tracked to make the bounded waiter invariant observable under race.
	drainWaiters atomic.Int64

	capacityWaiters  atomic.Int64
	capacityWaitHook func()
	metricMu         sync.Mutex
	metricInFlight   int
}

func NewPool(config PoolConfig, checker store.Checker, repository store.Store, metrics Metrics, logger *zap.Logger, options ...PoolOption) (*Pool, error) {
	if config.WorkerCount <= 0 {
		return nil, errors.New("worker count must be positive")
	}
	if config.RequestTimeout < 0 {
		return nil, errors.New("request timeout must not be negative")
	}
	if config.RequestTimeout >= fixedDispatcherLeaseDuration {
		return nil, errors.New("request timeout must be shorter than the fixed 15s lease duration")
	}
	if config.MinPersistenceBackoff < minimumPersistenceBackoff {
		return nil, errors.New("minimum persistence backoff must be at least 200ms")
	}
	if config.MaxPersistenceBackoff > maximumPersistenceBackoff || config.MaxPersistenceBackoff < config.MinPersistenceBackoff {
		return nil, errors.New("maximum persistence backoff must be at least the minimum and at most 2s")
	}
	if isNilDependency(checker) {
		return nil, errors.New("checker is required")
	}
	if isNilDependency(repository) {
		return nil, errors.New("store is required")
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	pool := &Pool{
		config:     config,
		checker:    checker,
		repository: repository,
		metrics:    metrics,
		logger:     observability.NewLogger(logger),
		clock:      realPoolClock{},
		jitter:     func(delay time.Duration) time.Duration { return delay },
		limiter:    NewOutboundRPSLimiter(config.OutboundRPS),
		jobs:       make(chan domain.CheckJob, config.WorkerCount),
		capacity:   make(chan struct{}, config.WorkerCount),
		closed:     make(chan struct{}),
		drainDone:  make(chan struct{}),
		accepting:  true,
	}
	for range config.WorkerCount {
		pool.capacity <- struct{}{}
	}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("nil pool option")
		}
		if err := option(pool); err != nil {
			return nil, err
		}
	}
	// The built-in limiter waits against the lease, so without a reservation it
	// could grant a token with no room left for the request itself. Explicit
	// injection bypasses built-in limiter configuration entirely, which leaves
	// OutboundRPS unused and this invariant inapplicable.
	if !pool.limiterInjected && config.OutboundRPS > 0 && config.RequestTimeout == 0 {
		return nil, errors.New("request timeout is required when outbound RPS limiting is enabled")
	}
	pool.updatePoolMetrics(0)
	return pool, nil
}

func isNilDependency(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

// Start starts exactly WorkerCount reusable worker goroutines. Repeated calls
// are intentionally idempotent.
func (p *Pool) Start(workerCtx context.Context) {
	if workerCtx == nil {
		workerCtx = context.Background()
	}
	p.startOnce.Do(func() {
		p.workerWG.Add(p.config.WorkerCount)
		for workerID := 0; workerID < p.config.WorkerCount; workerID++ {
			go p.worker(workerCtx, workerID)
		}
	})
}

func (p *Pool) worker(ctx context.Context, workerID int) {
	defer p.workerWG.Done()
	for {
		select {
		case job := <-p.jobs:
			p.processJob(ctx, workerID, job)
		case <-ctx.Done():
			// Closing admission under the same mutex used by Submit guarantees
			// that the nonblocking drain below cannot miss a concurrent enqueue.
			p.StopAccepting()
			for {
				select {
				case job := <-p.jobs:
					p.processJob(ctx, workerID, job)
				default:
					return
				}
			}
		}
	}
}

func (p *Pool) processJob(ctx context.Context, workerID int, job domain.CheckJob) {
	defer func() {
		p.updatePoolMetrics(-1)
		p.capacity <- struct{}{}
		p.inFlight.Done()
	}()
	defer func() {
		if recover() != nil {
			p.safeMetric(func(metrics Metrics) { metrics.WorkerPanic() })
			p.logger.WorkerPanic(observability.WorkerPanicFields{WorkerID: workerID, EndpointID: job.EndpointID, Stack: debug.Stack()})
		}
	}()
	p.runJob(ctx, workerID, job)
}

func (p *Pool) runJob(ctx context.Context, workerID int, job domain.CheckJob) {
	fallbackStarted := time.Now()
	defer func() {
		if recover() == nil {
			return
		}
		p.handleJobPanic(ctx, workerID, job, fallbackStarted)
	}()
	// Recovery is deliberately installed before this first injected call.
	_ = p.clock.Now()
	// The limiter reports ErrOutboundRateLimited whenever the acquire deadline
	// wins, even against a canceled context, so denials stay counted here while
	// cancellation returns the context error and stays uncounted.
	if err := p.limiter.Acquire(ctx, p.outboundAcquireDeadline(job)); err != nil {
		if errors.Is(err, ErrOutboundRateLimited) {
			p.safeMetric(func(metrics Metrics) { metrics.OutboundThrottled() })
		}
		return
	}
	result := p.checker.Check(ctx, job)
	p.persistWithLeaseBoundedRetry(ctx, job, result)
}

// outboundAcquireDeadline keeps the configured request timeout in reserve so a
// token acquired at the deadline still leaves the full request budget inside
// the lease.
func (p *Pool) outboundAcquireDeadline(job domain.CheckJob) time.Time {
	return job.LeaseUntil.Add(-p.config.RequestTimeout)
}

func (p *Pool) handleJobPanic(ctx context.Context, workerID int, job domain.CheckJob, started time.Time) {
	p.safeMetric(func(metrics Metrics) { metrics.WorkerPanic() })
	p.logger.WorkerPanic(observability.WorkerPanicFields{WorkerID: workerID, EndpointID: job.EndpointID, Stack: debug.Stack()})
	checkedAt := time.Now().UTC()
	latency := time.Since(started)
	if latency < 0 {
		latency = 0
	}
	p.persistWithClock(ctx, job, domain.CheckResult{
		CheckedAt: checkedAt,
		Latency:   latency,
		State:     domain.HealthUnhealthy,
		ErrorType: "internal",
	}, realPoolClock{})
}

func (p *Pool) Submit(ctx context.Context, job domain.CheckJob) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.admissionClosed() {
		return domain.ErrPoolClosed
	}
	if err := p.reserveCapacity(ctx); err != nil {
		return err
	}

	p.acceptMu.Lock()
	if !p.accepting {
		p.acceptMu.Unlock()
		p.capacity <- struct{}{}
		return domain.ErrPoolClosed
	}
	// Add and enqueue happen while StopAccepting is excluded. Once StopAccepting
	// returns there can be no subsequent Add racing with Drain's Wait.
	p.inFlight.Add(1)
	p.updatePoolMetrics(1)
	p.jobs <- job
	p.acceptMu.Unlock()
	return nil
}

func (p *Pool) reserveCapacity(ctx context.Context) error {
	select {
	case <-p.capacity:
		return nil
	default:
	}

	p.capacityWaiters.Add(1)
	defer p.capacityWaiters.Add(-1)
	if p.capacityWaitHook != nil {
		p.capacityWaitHook()
	}
	select {
	case <-p.closed:
		return domain.ErrPoolClosed
	case <-ctx.Done():
		if p.admissionClosed() {
			return domain.ErrPoolClosed
		}
		return ctx.Err()
	case <-p.capacity:
		return nil
	}
}

func (p *Pool) Available() int { return len(p.capacity) }

func (p *Pool) StopAccepting() {
	p.stopOnce.Do(func() {
		p.acceptMu.Lock()
		p.accepting = false
		close(p.closed)
		p.acceptMu.Unlock()
	})
	p.startDrainWaiter()
}

func (p *Pool) Drain(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.StopAccepting()
	select {
	case <-p.drainDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool) startDrainWaiter() {
	p.drainOnce.Do(func() {
		p.drainWaiters.Add(1)
		go func() {
			defer p.drainWaiters.Add(-1)
			p.inFlight.Wait()
			close(p.drainDone)
		}()
	})
}

func (p *Pool) admissionClosed() bool {
	select {
	case <-p.closed:
		return true
	default:
		return false
	}
}

var errPersistencePanic = errors.New("persistence panic")

func (p *Pool) persistWithLeaseBoundedRetry(ctx context.Context, job domain.CheckJob, result domain.CheckResult) {
	p.persistWithClock(ctx, job, result, p.clock)
}

func (p *Pool) persistWithClock(ctx context.Context, job domain.CheckJob, result domain.CheckResult, clock PoolClock) {
	backoff := p.config.MinPersistenceBackoff
	for {
		err := p.completeCheck(ctx, job, result)
		if err == nil {
			p.safeMetric(func(metrics Metrics) { metrics.SetLastCompleted(result.CheckedAt.UTC()) })
			p.logCheckCompleted(job, result)
			return
		}
		if errors.Is(err, domain.ErrLeaseLost) {
			p.safeMetric(func(metrics Metrics) { metrics.LeaseLost() })
			p.logger.LeaseLost(observability.LeaseLostFields{EndpointID: job.EndpointID, ScheduledFor: job.ScheduledFor.UTC()})
			return
		}

		delay := p.boundedJitter(backoff)
		p.safeMetric(func(metrics Metrics) { metrics.ResultPersistenceFailed() })
		p.logger.ResultPersistenceFailed(observability.ResultPersistenceFailedFields{EndpointID: job.EndpointID, ErrorType: "internal", RetryDelay: delay})
		now := clock.Now()
		if !now.Before(job.LeaseUntil) || !now.Add(delay).Before(job.LeaseUntil) {
			return
		}
		if err := clock.Sleep(ctx, delay); err != nil {
			return
		}
		if !clock.Now().Before(job.LeaseUntil) {
			return
		}
		backoff = saturatingDouble(backoff, p.config.MaxPersistenceBackoff)
	}
}

func saturatingDouble(current, maximum time.Duration) time.Duration {
	if current >= maximum || current > maximum/2 {
		return maximum
	}
	return current * 2
}

func (p *Pool) boundedJitter(backoff time.Duration) time.Duration {
	delay := p.jitter(backoff)
	if delay < p.config.MinPersistenceBackoff {
		return p.config.MinPersistenceBackoff
	}
	if delay > p.config.MaxPersistenceBackoff {
		return p.config.MaxPersistenceBackoff
	}
	return delay
}

func (p *Pool) completeCheck(ctx context.Context, job domain.CheckJob, result domain.CheckResult) (err error) {
	defer func() {
		if recover() != nil {
			err = errPersistencePanic
		}
	}()
	return p.repository.CompleteCheck(ctx, job, result)
}

func (p *Pool) safeMetric(record func(Metrics)) {
	if p.metrics == nil {
		return
	}
	defer func() { _ = recover() }()
	record(p.metrics)
}

func (p *Pool) updatePoolMetrics(delta int) {
	p.metricMu.Lock()
	p.metricInFlight += delta
	if p.metricInFlight < 0 {
		p.metricInFlight = 0
	}
	if p.metricInFlight > p.config.WorkerCount {
		p.metricInFlight = p.config.WorkerCount
	}
	inFlight := p.metricInFlight
	p.safeMetric(func(metrics Metrics) { metrics.SetPoolState(inFlight, p.config.WorkerCount) })
	p.metricMu.Unlock()
}

func (p *Pool) logCheckCompleted(job domain.CheckJob, result domain.CheckResult) {
	outcome := "error"
	errorType := boundedErrorType(result.ErrorType)
	if result.StatusCode != nil {
		errorType = "none"
		outcome = "unhealthy"
		if result.State == domain.HealthHealthy {
			outcome = "healthy"
		}
	}
	p.logger.CheckCompleted(observability.CheckCompletedFields{EndpointID: job.EndpointID, URL: job.URL, Outcome: outcome, StatusCode: result.StatusCode, Latency: result.Latency, ErrorType: errorType, ScheduledFor: job.ScheduledFor.UTC(), WorkerOwner: job.LeaseOwner})
}

func boundedErrorType(value string) string {
	switch value {
	case "none", "timeout", "dns", "connection", "tls", "internal":
		return value
	default:
		return "internal"
	}
}

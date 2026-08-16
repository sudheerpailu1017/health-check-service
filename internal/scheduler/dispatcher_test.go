package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	storepkg "github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type dispatcherMetricsFake struct {
	mu           sync.Mutex
	claimErrors  int
	leaseExpired int
}

type panickingDispatcherMetrics struct{}

func (panickingDispatcherMetrics) SchedulerClaimFailed() { panic("sentinel dispatcher metrics panic") }
func (panickingDispatcherMetrics) LeaseExpiredReclaimed(int) {
	panic("sentinel dispatcher metrics panic")
}

func (m *dispatcherMetricsFake) SchedulerClaimFailed() { m.mu.Lock(); m.claimErrors++; m.mu.Unlock() }
func (m *dispatcherMetricsFake) LeaseExpiredReclaimed(count int) {
	m.mu.Lock()
	m.leaseExpired += count
	m.mu.Unlock()
}

func TestDispatcherObservabilityReportsClaimFailureAndAtomicExpiredReclaim(t *testing.T) {
	store := newDispatcherStoreFake()
	jobs := dispatcherJobs(2)
	store.script(dispatcherClaimResult{err: errors.New("postgres://secret:password@db")}, dispatcherClaimResult{jobs: jobs, expiredLeaseReclaims: 1})
	pool := newDispatcherPoolFake(2)
	clock := newDispatcherClockFake()
	metrics := &dispatcherMetricsFake{}
	core, logs := observer.New(zapcore.DebugLevel)
	dispatcher, err := NewDispatcher(validDispatcherConfig(), store, pool, WithDispatcherClock(clock), WithDispatcherRandom(&dispatcherRandomFake{}), WithDispatcherObservability(metrics, zap.New(core)))
	if err != nil {
		t.Fatal(err)
	}
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0).release()
	pool.waitForSubmissions(t, 2)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatal(err)
	}
	metrics.mu.Lock()
	claimErrors := metrics.claimErrors
	leaseExpired := metrics.leaseExpired
	metrics.mu.Unlock()
	if claimErrors != 1 {
		t.Fatalf("claim errors = %d, want 1", claimErrors)
	}
	if leaseExpired != 1 {
		t.Fatalf("expired lease reclaims = %d, want 1", leaseExpired)
	}
	entries := logs.FilterMessage("claim_failed").All()
	if len(entries) != 1 {
		t.Fatalf("claim_failed logs = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if fields["worker_owner"] != "dispatcher-owner" || fields["error_type"] != "internal" || fields["retry_delay_ms"] != int64(200) {
		t.Fatalf("claim_failed fields = %#v", fields)
	}
}

func TestDispatcherObservabilityPanicsDoNotStopClaimLoop(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{err: errors.New("opaque database failure")}, dispatcherClaimResult{})
	clock := newDispatcherClockFake()
	dispatcher, err := NewDispatcher(validDispatcherConfig(), store, newDispatcherPoolFake(1), WithDispatcherClock(clock), WithDispatcherRandom(&dispatcherRandomFake{}), WithDispatcherObservability(panickingDispatcherMetrics{}, zap.New(panickingCore{})))
	if err != nil {
		t.Fatal(err)
	}
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0).release()
	store.waitForCalls(t, 2)
	clock.waitForTimer(t, 1)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() after observability panics = %v", err)
	}
}

func TestDispatcherNoCapacityAndClaimErrorDoNotOverwriteAuthoritativeSnapshot(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	metrics.SetSchedulerSnapshot(45*time.Second, 987)
	repository := newDispatcherStoreFake()
	repository.script(dispatcherClaimResult{err: errors.New("database unavailable")})
	pool := newDispatcherPoolFake(3)
	dispatcher, err := NewDispatcher(validDispatcherConfig(), repository, pool, WithDispatcherObservability(metrics, zap.NewNop()))
	if err != nil {
		t.Fatal(err)
	}
	if result := dispatcher.executeCycle(context.Background()); result.kind != dispatcherCycleClaimFailed {
		t.Fatalf("claim-error cycle kind = %v, want claim failed", result.kind)
	}
	pool.setAvailable(0)
	if result := dispatcher.executeCycle(context.Background()); result.kind != dispatcherCycleNoCapacity {
		t.Fatalf("no-capacity cycle kind = %v, want no capacity", result.kind)
	}
	if got := gatheredGauge(t, registry, "healthcheck_due_endpoints"); got != 987 {
		t.Fatalf("due endpoints after dispatcher cycles = %v, want authoritative 987", got)
	}
	if got := gatheredGauge(t, registry, "healthcheck_scheduler_lag_seconds"); got != 45 {
		t.Fatalf("scheduler lag after dispatcher cycles = %v, want authoritative 45", got)
	}
}

type canonicalOnlyDispatcherStore struct{ storepkg.Store }

func TestDispatcherRetainsCanonicalClaimDueFallback(t *testing.T) {
	repository := newDispatcherStoreFake()
	repository.script(dispatcherClaimResult{jobs: dispatcherJobs(1), expiredLeaseReclaims: 1})
	canonical := &canonicalOnlyDispatcherStore{Store: repository}
	pool := newDispatcherPoolFake(1)
	metrics := &dispatcherMetricsFake{}
	dispatcher, err := NewDispatcher(validDispatcherConfig(), canonical, pool, WithDispatcherObservability(metrics, zap.NewNop()))
	if err != nil {
		t.Fatal(err)
	}
	if result := dispatcher.executeCycle(context.Background()); result.kind != dispatcherCycleWork || result.fatalErr != nil {
		t.Fatalf("canonical fallback cycle = %#v, want work", result)
	}
	if len(pool.jobs()) != 1 {
		t.Fatalf("canonical fallback submissions = %d, want 1", len(pool.jobs()))
	}
	metrics.mu.Lock()
	reclaims := metrics.leaseExpired
	metrics.mu.Unlock()
	if reclaims != 0 {
		t.Fatalf("canonical fallback reclaims = %d, want 0 without metadata", reclaims)
	}
}

func TestDispatcherRejectsOutOfBoundsExpiredReclaimMetadata(t *testing.T) {
	repository := newDispatcherStoreFake()
	repository.script(dispatcherClaimResult{jobs: dispatcherJobs(1), expiredLeaseReclaims: 2})
	metrics := &dispatcherMetricsFake{}
	dispatcher, err := NewDispatcher(validDispatcherConfig(), repository, newDispatcherPoolFake(1), WithDispatcherObservability(metrics, zap.NewNop()))
	if err != nil {
		t.Fatal(err)
	}
	if result := dispatcher.executeCycle(context.Background()); result.kind != dispatcherCycleWork || result.fatalErr != nil {
		t.Fatalf("out-of-bounds metadata cycle = %#v, want work", result)
	}
	metrics.mu.Lock()
	reclaims := metrics.leaseExpired
	metrics.mu.Unlock()
	if reclaims != 0 {
		t.Fatalf("out-of-bounds reclaims = %d, want fail-closed zero", reclaims)
	}
}

func gatheredGauge(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == name && len(family.Metric) == 1 {
			return family.Metric[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("gauge %q not found", name)
	return 0
}

type dispatcherClaimResult struct {
	jobs                    []domain.CheckJob
	expiredLeaseReclaims    int
	err                     error
	committed               chan struct{}
	release                 chan struct{}
	returnAfterCancellation bool
}

type dispatcherClaimCall struct {
	owner string
	limit int
	lease time.Duration
}

type dispatcherStoreFake struct {
	mu      sync.Mutex
	results []dispatcherClaimResult
	calls   []dispatcherClaimCall
	called  chan struct{}
}

func newDispatcherStoreFake() *dispatcherStoreFake {
	return &dispatcherStoreFake{called: make(chan struct{}, 4096)}
}

func (s *dispatcherStoreFake) script(results ...dispatcherClaimResult) {
	s.mu.Lock()
	s.results = append([]dispatcherClaimResult(nil), results...)
	s.mu.Unlock()
}

func (s *dispatcherStoreFake) claimCalls() []dispatcherClaimCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]dispatcherClaimCall(nil), s.calls...)
}

func (s *dispatcherStoreFake) waitForCalls(t *testing.T, count int) {
	t.Helper()
	for len(s.claimCalls()) < count {
		select {
		case <-s.called:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("claim calls = %d, want at least %d", len(s.claimCalls()), count)
		}
	}
}

func (s *dispatcherStoreFake) ClaimDue(ctx context.Context, owner string, limit int, lease time.Duration) ([]domain.CheckJob, error) {
	batch, err := s.ClaimDueWithMetadata(ctx, owner, limit, lease)
	return batch.Jobs, err
}

func (s *dispatcherStoreFake) ClaimDueWithMetadata(ctx context.Context, owner string, limit int, lease time.Duration) (storepkg.ClaimBatch, error) {
	s.mu.Lock()
	s.calls = append(s.calls, dispatcherClaimCall{owner: owner, limit: limit, lease: lease})
	result := dispatcherClaimResult{}
	if len(s.results) > 0 {
		result = s.results[0]
		s.results = s.results[1:]
	}
	s.mu.Unlock()
	select {
	case s.called <- struct{}{}:
	default:
	}
	if result.committed != nil {
		close(result.committed)
	}
	if result.release != nil {
		if result.returnAfterCancellation {
			<-result.release
		} else {
			select {
			case <-result.release:
			case <-ctx.Done():
				return storepkg.ClaimBatch{}, ctx.Err()
			}
		}
	}
	return storepkg.ClaimBatch{
		Jobs:                 append([]domain.CheckJob(nil), result.jobs...),
		ExpiredLeaseReclaims: result.expiredLeaseReclaims,
	}, result.err
}

// The complete canonical Store surface is deliberate: dispatcher tests must
// fail to compile if that shared contract evolves without its fake evolving.
func (*dispatcherStoreFake) CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected CreateEndpoint call")
}
func (*dispatcherStoreFake) ListEndpoints(context.Context, int) ([]domain.Endpoint, error) {
	return nil, errors.New("unexpected ListEndpoints call")
}
func (*dispatcherStoreFake) GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected GetEndpoint call")
}
func (*dispatcherStoreFake) DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected DisableEndpoint call")
}
func (*dispatcherStoreFake) EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected EnableEndpoint call")
}
func (*dispatcherStoreFake) DeleteEndpoint(context.Context, uuid.UUID) error {
	return errors.New("unexpected DeleteEndpoint call")
}
func (*dispatcherStoreFake) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (*dispatcherStoreFake) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (*dispatcherStoreFake) CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error {
	return errors.New("unexpected CompleteCheck call")
}
func (*dispatcherStoreFake) Probe(context.Context) error {
	return errors.New("unexpected Probe call")
}
func (*dispatcherStoreFake) VerifySchema(context.Context) error {
	return errors.New("unexpected VerifySchema call")
}

type dispatcherSubmitCall struct {
	job domain.CheckJob
	err error
}

type dispatcherPoolFake struct {
	mu          sync.Mutex
	available   int
	submitErrs  []error
	submissions []dispatcherSubmitCall
	submitBlock chan struct{}
	submitted   chan struct{}
	afterSubmit func(int)
}

func newDispatcherPoolFake(available int) *dispatcherPoolFake {
	return &dispatcherPoolFake{available: available, submitted: make(chan struct{}, 4096)}
}

func (p *dispatcherPoolFake) Available() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.available
}

func (p *dispatcherPoolFake) setAvailable(available int) {
	p.mu.Lock()
	p.available = available
	p.mu.Unlock()
}

func (p *dispatcherPoolFake) Submit(ctx context.Context, job domain.CheckJob) error {
	p.mu.Lock()
	var err error
	if len(p.submitErrs) > 0 {
		err = p.submitErrs[0]
		p.submitErrs = p.submitErrs[1:]
	}
	block := p.submitBlock
	p.submissions = append(p.submissions, dispatcherSubmitCall{job: job, err: err})
	call := len(p.submissions)
	afterSubmit := p.afterSubmit
	p.mu.Unlock()
	if afterSubmit != nil {
		afterSubmit(call)
	}
	select {
	case p.submitted <- struct{}{}:
	default:
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (p *dispatcherPoolFake) jobs() []domain.CheckJob {
	p.mu.Lock()
	defer p.mu.Unlock()
	jobs := make([]domain.CheckJob, len(p.submissions))
	for i, submission := range p.submissions {
		jobs[i] = submission.job
	}
	return jobs
}

func (p *dispatcherPoolFake) waitForSubmissions(t *testing.T, count int) {
	t.Helper()
	for len(p.jobs()) < count {
		select {
		case <-p.submitted:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("submissions = %d, want at least %d", len(p.jobs()), count)
		}
	}
}

type dispatcherTimerFake struct {
	c        chan time.Time
	stopOnce sync.Once
	stopped  chan struct{}
}

func newDispatcherTimerFake() *dispatcherTimerFake {
	return &dispatcherTimerFake{c: make(chan time.Time, 1), stopped: make(chan struct{})}
}

func (t *dispatcherTimerFake) C() <-chan time.Time { return t.c }
func (t *dispatcherTimerFake) Stop() bool {
	stopped := false
	t.stopOnce.Do(func() {
		close(t.stopped)
		stopped = true
	})
	return stopped
}
func (t *dispatcherTimerFake) release() { t.c <- time.Unix(0, 0) }

type dispatcherTimerRequest struct {
	duration time.Duration
	timer    *dispatcherTimerFake
}

type dispatcherClockFake struct {
	mu       sync.Mutex
	requests []dispatcherTimerRequest
	created  chan struct{}
	gate     <-chan struct{}
}

func newDispatcherClockFake() *dispatcherClockFake {
	return &dispatcherClockFake{created: make(chan struct{}, 4096)}
}

func (c *dispatcherClockFake) NewTimer(duration time.Duration) DispatcherTimer {
	timer := newDispatcherTimerFake()
	c.mu.Lock()
	c.requests = append(c.requests, dispatcherTimerRequest{duration: duration, timer: timer})
	c.mu.Unlock()
	select {
	case c.created <- struct{}{}:
	default:
	}
	if c.gate != nil {
		<-c.gate
	}
	return timer
}

func (c *dispatcherClockFake) durations() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	durations := make([]time.Duration, len(c.requests))
	for i, request := range c.requests {
		durations[i] = request.duration
	}
	return durations
}

func (c *dispatcherClockFake) waitForTimer(t *testing.T, index int) *dispatcherTimerFake {
	t.Helper()
	for {
		c.mu.Lock()
		if len(c.requests) > index {
			timer := c.requests[index].timer
			c.mu.Unlock()
			return timer
		}
		c.mu.Unlock()
		select {
		case <-c.created:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("timed out waiting for timer %d", index)
		}
	}
}

type dispatcherRandomFake struct {
	mu     sync.Mutex
	values []time.Duration
	calls  []time.Duration
}

func (r *dispatcherRandomFake) Jitter(maxInclusive time.Duration) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, maxInclusive)
	if len(r.values) == 0 {
		return 0
	}
	value := r.values[0]
	r.values = r.values[1:]
	return value
}

func dispatcherJobs(count int) []domain.CheckJob {
	jobs := make([]domain.CheckJob, count)
	for i := range jobs {
		jobs[i] = domain.CheckJob{
			EndpointID: uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)),
			LeaseOwner: "store-owner",
			LeaseToken: uuid.MustParse(fmt.Sprintf("10000000-0000-0000-0000-%012d", i+1)),
		}
	}
	return jobs
}

func validDispatcherConfig() DispatcherConfig {
	return DispatcherConfig{
		MaxClaimBatchSize: 20,
		LeaseDuration:     15 * time.Second,
		PollInterval:      time.Second,
		MaxJitter:         200 * time.Millisecond,
		MaxEmptyDelay:     2 * time.Second,
		MinDBRetryDelay:   200 * time.Millisecond,
		MaxDBRetryDelay:   2 * time.Second,
		Owner:             "dispatcher-owner",
	}
}

func newTestDispatcher(t *testing.T, store *dispatcherStoreFake, pool *dispatcherPoolFake, clock *dispatcherClockFake, random *dispatcherRandomFake) *Dispatcher {
	t.Helper()
	dispatcher, err := NewDispatcher(validDispatcherConfig(), store, pool, WithDispatcherClock(clock), WithDispatcherRandom(random))
	if err != nil {
		t.Fatalf("NewDispatcher() error = %v", err)
	}
	return dispatcher
}

func waitDispatcherResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for dispatcher Run")
		return nil
	}
}

func runDispatcher(t *testing.T, dispatcher *Dispatcher, parent context.Context) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() { done <- dispatcher.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), testEventuallyTimeout)
		defer stopCancel()
		if err := dispatcher.StopAndWait(stopCtx); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("dispatcher cleanup StopAndWait() error = %v", err)
		}
		select {
		case <-dispatcher.runDone:
		case <-time.After(testEventuallyTimeout):
			t.Errorf("dispatcher Run goroutine did not stop during cleanup")
		}
	})
	return done
}

func stopDispatcher(t *testing.T, dispatcher *Dispatcher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testEventuallyTimeout)
	defer cancel()
	if err := dispatcher.StopAndWait(ctx); err != nil {
		t.Fatalf("StopAndWait() error = %v", err)
	}
}

func TestNewDispatcherAcceptsConfigurableDBRetryBounds(t *testing.T) {
	store := newDispatcherStoreFake()
	pool := newDispatcherPoolFake(20)
	clock := newDispatcherClockFake()
	random := &dispatcherRandomFake{}

	config := validDispatcherConfig()
	config.MinDBRetryDelay = 300 * time.Millisecond
	config.MaxDBRetryDelay = 1500 * time.Millisecond

	if _, err := NewDispatcher(config, store, pool, WithDispatcherClock(clock), WithDispatcherRandom(random)); err != nil {
		t.Fatalf("NewDispatcher() error = %v, want configurable DB retry bounds accepted", err)
	}
}

func TestNewDispatcherValidatesDependenciesAndPolicy(t *testing.T) {
	store := newDispatcherStoreFake()
	pool := newDispatcherPoolFake(20)
	clock := newDispatcherClockFake()
	random := &dispatcherRandomFake{}

	tests := []struct {
		name   string
		mutate func(*DispatcherConfig)
	}{
		{"non-positive batch", func(c *DispatcherConfig) { c.MaxClaimBatchSize = 0 }},
		{"non-positive lease", func(c *DispatcherConfig) { c.LeaseDuration = 0 }},
		{"fractional lease", func(c *DispatcherConfig) { c.LeaseDuration = 15*time.Second + time.Nanosecond }},
		{"non-fixed lease", func(c *DispatcherConfig) { c.LeaseDuration = 14 * time.Second }},
		{"wrong poll interval", func(c *DispatcherConfig) { c.PollInterval = 2 * time.Second }},
		{"negative jitter", func(c *DispatcherConfig) { c.MaxJitter = -time.Nanosecond }},
		{"excess jitter", func(c *DispatcherConfig) { c.MaxJitter = 200*time.Millisecond + time.Nanosecond }},
		{"non-positive empty cap", func(c *DispatcherConfig) { c.MaxEmptyDelay = 0 }},
		{"empty cap below poll", func(c *DispatcherConfig) { c.MaxEmptyDelay = 500 * time.Millisecond }},
		{"excess empty cap", func(c *DispatcherConfig) { c.MaxEmptyDelay = 2*time.Second + time.Nanosecond }},
		{"database retry below minimum", func(c *DispatcherConfig) { c.MinDBRetryDelay = 199 * time.Millisecond }},
		{"database retry above maximum", func(c *DispatcherConfig) { c.MaxDBRetryDelay = 2*time.Second + time.Nanosecond }},
		{"database retry out of order", func(c *DispatcherConfig) { c.MinDBRetryDelay = 3 * time.Second }},
		{"blank owner", func(c *DispatcherConfig) { c.Owner = " \t" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := validDispatcherConfig()
			test.mutate(&config)
			if _, err := NewDispatcher(config, store, pool, WithDispatcherClock(clock), WithDispatcherRandom(random)); err == nil {
				t.Fatal("NewDispatcher() error = nil, want validation error")
			}
		})
	}

	var nilStore *dispatcherStoreFake
	var nilPool *dispatcherPoolFake
	if _, err := NewDispatcher(validDispatcherConfig(), nilStore, pool); err == nil {
		t.Fatal("typed nil store was accepted")
	}
	if _, err := NewDispatcher(validDispatcherConfig(), store, nilPool); err == nil {
		t.Fatal("typed nil pool was accepted")
	}
	if _, err := NewDispatcher(validDispatcherConfig(), store, pool, WithDispatcherClock(nil)); err == nil {
		t.Fatal("nil clock was accepted")
	}
	if _, err := NewDispatcher(validDispatcherConfig(), store, pool, WithDispatcherRandom(nil)); err == nil {
		t.Fatal("nil random was accepted")
	}
}

func TestDispatcherRuntimeOwnerUsesExactPodNameInKubernetes(t *testing.T) {
	owner, err := resolveRuntimeOwner(
		func(key string) (string, bool) {
			switch key {
			case "KUBERNETES_SERVICE_HOST":
				return "10.0.0.1", true
			case "POD_NAME":
				return " pod-0 ", true
			default:
				return "", false
			}
		},
		func() (string, error) { return "ignored", nil },
		func() string { return "ignored" },
	)
	if err != nil {
		t.Fatalf("resolveRuntimeOwner() error = %v", err)
	}
	if owner != " pod-0 " {
		t.Fatalf("owner = %q, want exact POD_NAME", owner)
	}
}

func TestDispatcherRuntimeOwnerRequiresNonblankPodNameInKubernetes(t *testing.T) {
	_, err := resolveRuntimeOwner(
		func(key string) (string, bool) {
			if key == "KUBERNETES_SERVICE_HOST" {
				return "10.0.0.1", true
			}
			return " \t", key == "POD_NAME"
		},
		func() (string, error) { return "ignored", nil },
		func() string { return "ignored" },
	)
	if err == nil {
		t.Fatal("resolveRuntimeOwner() error = nil, want missing POD_NAME error")
	}
}

func TestDispatcherRuntimeOwnerSanitizesHostnameAndIsStableForProcess(t *testing.T) {
	owner, err := resolveRuntimeOwner(
		func(string) (string, bool) { return "", false },
		func() (string, error) { return "  Host.Name / One  ", nil },
		func() string { return "12345678-1234-1234-1234-123456789abc" },
	)
	if err != nil {
		t.Fatalf("resolveRuntimeOwner() error = %v", err)
	}
	if owner != "host-name-one-12345678-1234-1234-1234-123456789abc" {
		t.Fatalf("owner = %q", owner)
	}
	uuidCalls := 0
	source := newRuntimeOwnerSource(
		func(string) (string, bool) { return "", false },
		func() (string, error) { return "stable-host", nil },
		func() string {
			uuidCalls++
			return "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		},
	)
	first, err := source.Owner()
	if err != nil {
		t.Fatalf("owner source error = %v", err)
	}
	second, err := source.Owner()
	if err != nil {
		t.Fatalf("owner source second error = %v", err)
	}
	if first != "stable-host-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa" || first != second {
		t.Fatalf("owner source values = %q, %q", first, second)
	}
	if uuidCalls != 1 {
		t.Fatalf("UUID calls = %d, want 1", uuidCalls)
	}
}

func TestDispatcherRuntimeOwnerFallsBackWhenHostnameUnavailable(t *testing.T) {
	owner, err := resolveRuntimeOwner(
		func(string) (string, bool) { return "", false },
		func() (string, error) { return "", errors.New("unavailable") },
		func() string { return "12345678-1234-1234-1234-123456789abc" },
	)
	if err != nil {
		t.Fatalf("resolveRuntimeOwner() error = %v", err)
	}
	if owner != "host-12345678-1234-1234-1234-123456789abc" {
		t.Fatalf("owner = %q", owner)
	}
}

func TestDispatcherClaimsMinimumOfBatchAndAvailableAndSubmitsInOrder(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(7)})
	pool := newDispatcherPoolFake(7)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	pool.waitForSubmissions(t, 7)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	calls := store.claimCalls()
	if len(calls) != 1 || calls[0] != (dispatcherClaimCall{owner: "dispatcher-owner", limit: 7, lease: 15 * time.Second}) {
		t.Fatalf("claim calls = %#v", calls)
	}
	jobs := pool.jobs()
	for i, job := range jobs {
		if job.EndpointID != dispatcherJobs(7)[i].EndpointID {
			t.Fatalf("submission %d endpoint = %s", i, job.EndpointID)
		}
		if job.LeaseOwner != "dispatcher-owner" {
			t.Fatalf("submission %d owner = %q", i, job.LeaseOwner)
		}
	}
}

func TestDispatcherCapsClaimAtMaximumBatch(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(1)})
	pool := newDispatcherPoolFake(25)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	pool.waitForSubmissions(t, 1)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	calls := store.claimCalls()
	if len(calls) != 1 || calls[0].limit != 20 {
		t.Fatalf("claim calls = %#v, want limit 20", calls)
	}
}

func TestDispatcherDoesNotQueryWhenNoCapacity(t *testing.T) {
	store := newDispatcherStoreFake()
	pool := newDispatcherPoolFake(0)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if calls := len(store.claimCalls()); calls != 0 {
		t.Fatalf("ClaimDue calls = %d, want 0", calls)
	}
}

func TestDispatcherDiscardsPartialJobsReturnedWithClaimError(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(2), err: errors.New("database unavailable")})
	pool := newDispatcherPoolFake(2)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if jobs := pool.jobs(); len(jobs) != 0 {
		t.Fatalf("submitted partial jobs = %d, want 0", len(jobs))
	}
}

func TestDispatcherResetsEmptyBackoffAfterWork(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(
		dispatcherClaimResult{},
		dispatcherClaimResult{},
		dispatcherClaimResult{jobs: dispatcherJobs(1)},
		dispatcherClaimResult{},
	)
	pool := newDispatcherPoolFake(1)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	for i := 0; i < 3; i++ {
		clock.waitForTimer(t, i).release()
	}
	store.waitForCalls(t, 4)
	clock.waitForTimer(t, 3)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []time.Duration{time.Second, 2 * time.Second, time.Second, time.Second}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
}

func TestDispatcherClaimFailureBackoffResetsAfterSuccess(t *testing.T) {
	dbErr := errors.New("database unavailable")
	store := newDispatcherStoreFake()
	store.script(
		dispatcherClaimResult{err: dbErr},
		dispatcherClaimResult{},
		dispatcherClaimResult{err: dbErr},
	)
	pool := newDispatcherPoolFake(1)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0).release()
	clock.waitForTimer(t, 1).release()
	clock.waitForTimer(t, 2)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []time.Duration{200 * time.Millisecond, time.Second, 200 * time.Millisecond}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
}

func TestDispatcherRetriesClaimFailuresUntilContextCanceled(t *testing.T) {
	dbErr := errors.New("database unavailable")
	store := newDispatcherStoreFake()
	store.script(
		dispatcherClaimResult{err: dbErr},
		dispatcherClaimResult{err: dbErr},
		dispatcherClaimResult{err: dbErr},
	)
	pool := newDispatcherPoolFake(1)
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
	ctx, cancel := context.WithCancel(context.Background())
	done := runDispatcher(t, dispatcher, ctx)
	clock.waitForTimer(t, 0).release()
	clock.waitForTimer(t, 1).release()
	clock.waitForTimer(t, 2)
	cancel()
	if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if calls := len(store.claimCalls()); calls != 3 {
		t.Fatalf("ClaimDue calls = %d, want 3", calls)
	}
	want := []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
}

func TestDispatcherClaimFailureBackoffJitterAndSaturation(t *testing.T) {
	dbErr := errors.New("database unavailable")
	store := newDispatcherStoreFake()
	for range 7 {
		store.results = append(store.results, dispatcherClaimResult{err: dbErr})
	}
	pool := newDispatcherPoolFake(1)
	clock := newDispatcherClockFake()
	random := &dispatcherRandomFake{values: []time.Duration{
		-time.Nanosecond,
		200*time.Millisecond + time.Nanosecond,
		200 * time.Millisecond,
		200 * time.Millisecond,
		200 * time.Millisecond,
		200 * time.Millisecond,
		200 * time.Millisecond,
	}}
	dispatcher := newTestDispatcher(t, store, pool, clock, random)
	done := runDispatcher(t, dispatcher, context.Background())
	for i := 0; i < 6; i++ {
		clock.waitForTimer(t, i).release()
	}
	clock.waitForTimer(t, 6)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []time.Duration{
		200 * time.Millisecond,
		600 * time.Millisecond,
		time.Second,
		1800 * time.Millisecond,
		2 * time.Second,
		2 * time.Second,
		2 * time.Second,
	}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}

	maximumDuration := time.Duration(1<<63 - 1)
	if got := saturatedDouble(maximumDuration/2+1, maximumDuration); got != maximumDuration {
		t.Fatalf("overflow saturation = %v, want %v", got, maximumDuration)
	}
}

func TestDispatcherJitterIsInclusiveAndClamped(t *testing.T) {
	store := newDispatcherStoreFake()
	pool := newDispatcherPoolFake(0)
	clock := newDispatcherClockFake()
	random := &dispatcherRandomFake{values: []time.Duration{-time.Nanosecond, 200 * time.Millisecond, 200*time.Millisecond + time.Nanosecond}}
	dispatcher := newTestDispatcher(t, store, pool, clock, random)
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0).release()
	clock.waitForTimer(t, 1).release()
	clock.waitForTimer(t, 2)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []time.Duration{time.Second, 1200 * time.Millisecond, 1200 * time.Millisecond}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
}

func TestDispatcherEmptyBackoffCapsTotalWaitAtTwoSeconds(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{}, dispatcherClaimResult{})
	pool := newDispatcherPoolFake(1)
	clock := newDispatcherClockFake()
	random := &dispatcherRandomFake{values: []time.Duration{200 * time.Millisecond, 200 * time.Millisecond}}
	dispatcher := newTestDispatcher(t, store, pool, clock, random)
	done := runDispatcher(t, dispatcher, context.Background())
	clock.waitForTimer(t, 0).release()
	clock.waitForTimer(t, 1)
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	want := []time.Duration{1200 * time.Millisecond, 2 * time.Second}
	if got := clock.durations(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("waits = %v, want %v", got, want)
	}
}

func TestDispatcherStopsClaimingImmediatelyOnCancellation(t *testing.T) {
	for _, test := range []struct {
		name string
		ctx  func() context.Context
		want error
	}{
		{
			name: "canceled",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			want: context.Canceled,
		},
		{
			name: "deadline exceeded",
			ctx: func() context.Context {
				ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
				t.Cleanup(cancel)
				return ctx
			},
			want: context.DeadlineExceeded,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newDispatcherStoreFake()
			dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), newDispatcherClockFake(), &dispatcherRandomFake{})
			if err := dispatcher.Run(test.ctx()); !errors.Is(err, test.want) {
				t.Fatalf("Run() error = %v, want %v", err, test.want)
			}
			if calls := len(store.claimCalls()); calls != 0 {
				t.Fatalf("ClaimDue calls = %d, want 0", calls)
			}
		})
	}
}

func TestDispatcherCancellationDuringClaimExitsWithoutSubmit(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(1), committed: committed, release: release})
	pool := newDispatcherPoolFake(1)
	dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
	ctx, cancel := context.WithCancel(context.Background())
	done := runDispatcher(t, dispatcher, ctx)
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for blocked claim")
	}
	cancel()
	if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if jobs := pool.jobs(); len(jobs) != 0 {
		t.Fatalf("submissions = %d, want 0", len(jobs))
	}
}

func TestDispatcherCancellationAfterSuccessfulPostCommitClaimDoesNotSubmit(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseClaim := func() { releaseOnce.Do(func() { close(release) }) }
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{
		jobs:                    dispatcherJobs(2),
		committed:               committed,
		release:                 release,
		returnAfterCancellation: true,
	})
	pool := newDispatcherPoolFake(2)
	dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
	ctx, cancel := context.WithCancel(context.Background())
	done := runDispatcher(t, dispatcher, ctx)
	t.Cleanup(releaseClaim)
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for committed claim")
	}
	cancel()
	releaseClaim()
	if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if jobs := pool.jobs(); len(jobs) != 0 {
		t.Fatalf("submissions after successful canceled claim = %d, want 0", len(jobs))
	}
}

func TestDispatcherCancellationDuringFirstOfMultipleSubmitsStopsLaterHandoff(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(3)})
	pool := newDispatcherPoolFake(3)
	ctx, cancel := context.WithCancel(context.Background())
	pool.afterSubmit = func(call int) {
		if call == 1 {
			cancel()
		}
	}
	dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, ctx)
	if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	jobs := pool.jobs()
	if len(jobs) != 1 {
		t.Fatalf("submissions after first-submit cancellation = %d, want 1", len(jobs))
	}
	if jobs[0].EndpointID != dispatcherJobs(3)[0].EndpointID {
		t.Fatalf("submitted endpoint = %s, want first claimed endpoint", jobs[0].EndpointID)
	}
}

func TestDispatcherStopAndWaitCompletesCurrentClaimAndAllSubmits(t *testing.T) {
	committed := make(chan struct{})
	releaseClaim := make(chan struct{})
	releaseSubmit := make(chan struct{})
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(3), committed: committed, release: releaseClaim})
	pool := newDispatcherPoolFake(3)
	pool.submitBlock = releaseSubmit
	dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for committed claim")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.StopAndWait(context.Background()) }()
	eventually(t, dispatcher.stopRequested, "StopAndWait to record stop request")
	select {
	case err := <-stopped:
		t.Fatalf("StopAndWait returned before claim release: %v", err)
	default:
	}
	close(releaseClaim)
	pool.waitForSubmissions(t, 1)
	select {
	case err := <-stopped:
		t.Fatalf("StopAndWait returned before submit release: %v", err)
	default:
	}
	close(releaseSubmit)
	if err := waitDispatcherResult(t, stopped); err != nil {
		t.Fatalf("StopAndWait() error = %v", err)
	}
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	jobs := pool.jobs()
	if len(jobs) != 3 {
		t.Fatalf("submissions = %d, want 3", len(jobs))
	}
	seen := make(map[uuid.UUID]int)
	for _, job := range jobs {
		seen[job.EndpointID]++
	}
	for _, job := range dispatcherJobs(3) {
		if seen[job.EndpointID] != 1 {
			t.Fatalf("endpoint %s submitted %d times", job.EndpointID, seen[job.EndpointID])
		}
	}
	if calls := len(store.claimCalls()); calls != 1 {
		t.Fatalf("ClaimDue calls = %d, want 1", calls)
	}
}

func TestDispatcherStopAndWaitHonorsOwnContextAndCanBeRepeated(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(1), committed: committed, release: release})
	dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), newDispatcherClockFake(), &dispatcherRandomFake{})
	processCtx, processCancel := context.WithCancel(context.Background())
	t.Cleanup(processCancel)
	done := runDispatcher(t, dispatcher, processCtx)
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for committed claim")
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := dispatcher.StopAndWait(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("StopAndWait() error = %v, want context.Canceled", err)
	}
	close(release)
	stopDispatcher(t, dispatcher)
	if err := processCtx.Err(); err != nil {
		t.Fatalf("StopAndWait canceled process context: %v", err)
	}
	stopDispatcher(t, dispatcher)
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestDispatcherConcurrentStopAndWaitSharesCurrentCycleCompletion(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{jobs: dispatcherJobs(1), committed: committed, release: release})
	dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), newDispatcherClockFake(), &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for committed claim")
	}
	const waiters = 64
	results := make(chan error, waiters)
	for range waiters {
		go func() { results <- dispatcher.StopAndWait(context.Background()) }()
	}
	close(release)
	for range waiters {
		if err := waitDispatcherResult(t, results); err != nil {
			t.Fatalf("concurrent StopAndWait() error = %v", err)
		}
	}
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestDispatcherStopBeforeRunAndRunOnlyOnce(t *testing.T) {
	store := newDispatcherStoreFake()
	dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), newDispatcherClockFake(), &dispatcherRandomFake{})
	stopDispatcher(t, dispatcher)
	if err := dispatcher.Run(context.Background()); err != nil {
		t.Fatalf("Run() after stop error = %v", err)
	}
	if err := dispatcher.Run(context.Background()); !errors.Is(err, ErrDispatcherAlreadyRun) {
		t.Fatalf("second Run() error = %v, want ErrDispatcherAlreadyRun", err)
	}
	if calls := len(store.claimCalls()); calls != 0 {
		t.Fatalf("ClaimDue calls = %d, want 0", calls)
	}
}

func TestDispatcherConcurrentRunIsRejected(t *testing.T) {
	committed := make(chan struct{})
	release := make(chan struct{})
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{committed: committed, release: release})
	dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), newDispatcherClockFake(), &dispatcherRandomFake{})
	done := runDispatcher(t, dispatcher, context.Background())
	select {
	case <-committed:
	case <-time.After(testEventuallyTimeout):
		t.Fatal("timed out waiting for first Run")
	}
	if err := dispatcher.Run(context.Background()); !errors.Is(err, ErrDispatcherAlreadyRun) {
		t.Fatalf("concurrent Run() error = %v, want ErrDispatcherAlreadyRun", err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.StopAndWait(context.Background()) }()
	close(release)
	if err := waitDispatcherResult(t, stopped); err != nil {
		t.Fatalf("StopAndWait() error = %v", err)
	}
	if err := waitDispatcherResult(t, done); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestDispatcherSubmitErrorsTerminateAfterCycleAccounting(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"pool closed", domain.ErrPoolClosed},
		{"other", errors.New("submit failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newDispatcherStoreFake()
			store.script(dispatcherClaimResult{jobs: dispatcherJobs(3)})
			pool := newDispatcherPoolFake(3)
			pool.submitErrs = []error{nil, test.err}
			dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
			err := dispatcher.Run(context.Background())
			if !errors.Is(err, test.err) {
				t.Fatalf("Run() error = %v, want %v", err, test.err)
			}
			if jobs := pool.jobs(); len(jobs) != 2 {
				t.Fatalf("Submit calls = %d, want 2", len(jobs))
			}
			stopDispatcher(t, dispatcher)
		})
	}
}

func TestDispatcherStopWakesEveryWaitKind(t *testing.T) {
	tests := []struct {
		name      string
		available int
		result    dispatcherClaimResult
	}{
		{"normal", 1, dispatcherClaimResult{jobs: dispatcherJobs(1)}},
		{"empty", 1, dispatcherClaimResult{}},
		{"claim error", 1, dispatcherClaimResult{err: errors.New("database unavailable")}},
		{"capacity", 0, dispatcherClaimResult{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := newDispatcherStoreFake()
			store.script(test.result)
			pool := newDispatcherPoolFake(test.available)
			clock := newDispatcherClockFake()
			dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
			done := runDispatcher(t, dispatcher, context.Background())
			timer := clock.waitForTimer(t, 0)
			stopDispatcher(t, dispatcher)
			if err := waitDispatcherResult(t, done); err != nil {
				t.Fatalf("Run() error = %v", err)
			}
			select {
			case <-timer.stopped:
			default:
				t.Fatal("dispatcher wait timer was not stopped")
			}
		})
	}
}

func TestDispatcherProcessCancellationDuringWaitWinsWithoutLaterClaim(t *testing.T) {
	store := newDispatcherStoreFake()
	store.script(dispatcherClaimResult{})
	clock := newDispatcherClockFake()
	dispatcher := newTestDispatcher(t, store, newDispatcherPoolFake(1), clock, &dispatcherRandomFake{})
	ctx, cancel := context.WithCancel(context.Background())
	done := runDispatcher(t, dispatcher, ctx)
	clock.waitForTimer(t, 0)
	cancel()
	if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if calls := len(store.claimCalls()); calls != 1 {
		t.Fatalf("ClaimDue calls = %d, want 1", calls)
	}
}

func TestDispatcherObservableCancellationWinsReadyStopAndTimer(t *testing.T) {
	for iteration := range 200 {
		gate := make(chan struct{})
		var gateOnce sync.Once
		releaseGate := func() { gateOnce.Do(func() { close(gate) }) }
		store := newDispatcherStoreFake()
		pool := newDispatcherPoolFake(0)
		clock := newDispatcherClockFake()
		clock.gate = gate
		dispatcher := newTestDispatcher(t, store, pool, clock, &dispatcherRandomFake{})
		ctx, cancel := context.WithCancel(context.Background())
		done := runDispatcher(t, dispatcher, ctx)
		t.Cleanup(releaseGate)
		timer := clock.waitForTimer(t, 0)
		timer.release()
		stopped := make(chan error, 1)
		go func() { stopped <- dispatcher.StopAndWait(context.Background()) }()
		eventually(t, dispatcher.stopRequested, "StopAndWait to record stop request")
		cancel()
		releaseGate()
		if err := waitDispatcherResult(t, done); !errors.Is(err, context.Canceled) {
			t.Fatalf("iteration %d: Run() error = %v, want context.Canceled", iteration, err)
		}
		if err := waitDispatcherResult(t, stopped); err != nil {
			t.Fatalf("iteration %d: StopAndWait() error = %v", iteration, err)
		}
		if calls := len(store.claimCalls()); calls != 0 {
			t.Fatalf("iteration %d: ClaimDue calls = %d, want 0", iteration, calls)
		}
	}
}

func TestDispatcherRaceStressStopAgainstPostCommitClaim(t *testing.T) {
	for iteration := range 100 {
		committed := make(chan struct{})
		release := make(chan struct{})
		store := newDispatcherStoreFake()
		store.script(dispatcherClaimResult{jobs: dispatcherJobs(3), committed: committed, release: release})
		pool := newDispatcherPoolFake(3)
		dispatcher := newTestDispatcher(t, store, pool, newDispatcherClockFake(), &dispatcherRandomFake{})
		done := runDispatcher(t, dispatcher, context.Background())
		select {
		case <-committed:
		case <-time.After(testEventuallyTimeout):
			t.Fatalf("iteration %d: timed out waiting for committed claim", iteration)
		}
		stopped := make(chan error, 1)
		go func() { stopped <- dispatcher.StopAndWait(context.Background()) }()
		close(release)
		if err := waitDispatcherResult(t, stopped); err != nil {
			t.Fatalf("iteration %d: StopAndWait error = %v", iteration, err)
		}
		if err := waitDispatcherResult(t, done); err != nil {
			t.Fatalf("iteration %d: Run error = %v", iteration, err)
		}
		if jobs := pool.jobs(); len(jobs) != 3 {
			t.Fatalf("iteration %d: submissions = %d, want 3", iteration, len(jobs))
		}
	}
}

package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sudheerpailu/health-check-service/internal/config"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
)

func TestVersionFlagDoesNotRequireEnvironment(t *testing.T) {
	stdout := new(bytes.Buffer)
	code := mainWithArgs([]string{"--version"}, stdout, io.Discard)
	if code != 0 {
		t.Fatalf("mainWithArgs() code = %d, want 0", code)
	}
	if !regexp.MustCompile(`^health-check-service [^ ]+\n$`).MatchString(stdout.String()) {
		t.Fatalf("version output = %q, want service name and version", stdout.String())
	}
}

func TestRunStartupFailsWhenDatabaseUnavailable(t *testing.T) {
	f := newLifecycleFixture(t)
	openErr := errors.New("connect PostgreSQL: connection refused")
	f.deps.openStore = func(context.Context, config.Config) (runtimeStore, error) {
		return nil, openErr
	}

	err := run(context.Background(), f.deps)
	if !errors.Is(err, openErr) {
		t.Fatalf("run() error = %v, want %v", err, openErr)
	}
	f.events.assertAbsent(t, "http_listen")
}

func TestRunStartupFailsWhenRequiredSchemaIsMissing(t *testing.T) {
	f := newLifecycleFixture(t)
	f.store.verifySchemaErr = errors.New("prerequisite database schema: missing endpoints.lease_owner, endpoints.lease_until")

	err := run(context.Background(), f.deps)
	if err == nil || !strings.Contains(err.Error(), "prerequisite database schema") {
		t.Fatalf("run() error = %v, want prerequisite database schema failure", err)
	}
	f.events.assertAbsent(t, "http_listen")
}

func TestRunShutdownOrdersReadinessDispatcherPoolDrainAndDatabaseClose(t *testing.T) {
	f := newLifecycleFixture(t)
	f.dispatcher.runStarted = make(chan struct{})
	f.dispatcher.stopRelease = make(chan struct{})
	f.pool.drainRelease = make(chan struct{})
	f.server.shutdownRelease = make(chan struct{})
	result := make(chan error, 1)
	go func() { result <- run(context.Background(), f.deps) }()

	f.dispatcher.waitForRunStarted(t)
	f.events.waitFor(t, "http_listen")
	f.signal()
	f.events.waitFor(t, "shutdown_started")
	f.events.assertOrdered(t,
		"readiness_false",
		"dispatcher_quiesce_start",
	)

	f.events.assertAbsent(t, "pool_admission_closed")
	close(f.dispatcher.stopRelease)
	f.events.waitFor(t, "dispatcher_quiesce_complete")
	f.events.waitFor(t, "pool_admission_closed")
	close(f.server.shutdownRelease)
	close(f.pool.drainRelease)

	if err := receiveError(t, result); err != nil {
		t.Fatalf("run() error = %v", err)
	}
	f.events.assertOrdered(t,
		"readiness_false",
		"dispatcher_quiesce_complete",
		"pool_admission_closed",
		"database_close",
		"shutdown_complete",
	)
	f.events.assertOrdered(t, "pool_admission_closed", "http_shutdown_complete", "database_close")
	f.events.assertOrdered(t, "pool_admission_closed", "worker_drain_complete", "database_close")
	if f.checker.closeIdleCalls.Load() != 1 {
		t.Fatalf("checker CloseIdleConnections calls = %d, want 1", f.checker.closeIdleCalls.Load())
	}
}

func TestRunShutdownDeadlineCancelsWorkerContextAfterDrainTimeout(t *testing.T) {
	f := newLifecycleFixture(t)
	f.cfg.Shutdown.Timeout = 20 * time.Millisecond
	f.deps.config.Shutdown.Timeout = 20 * time.Millisecond
	f.dispatcher.runStarted = make(chan struct{})
	f.pool.drainBlock = true
	f.server.shutdownBlock = true
	result := make(chan error, 1)
	go func() { result <- run(context.Background(), f.deps) }()

	f.dispatcher.waitForRunStarted(t)
	f.events.waitFor(t, "http_listen")
	f.signal()

	if err := receiveError(t, result); err != nil {
		t.Fatalf("run() error = %v", err)
	}
	waitFor(t, func() bool { return f.pool.workerContextCanceled.Load() }, "worker context cancellation")
	f.events.assertOrdered(t,
		"readiness_false",
		"dispatcher_quiesce_complete",
		"pool_admission_closed",
		"worker_drain_timeout",
		"worker_cancel",
		"database_close",
		"shutdown_complete",
	)
}

func TestNewRunDependenciesCarriesDBRetryBoundsIntoDispatcher(t *testing.T) {
	cfg := config.Config{}
	cfg.Checker.WorkerCount = 1
	cfg.Checker.MaxClaimBatchSize = 20
	cfg.Checker.RequestTimeout = 5 * time.Second
	cfg.Checker.LeaseDuration = 15 * time.Second
	cfg.Checker.PollInterval = time.Second
	cfg.Checker.PollJitter = 200 * time.Millisecond
	cfg.Checker.EmptyPollMaxBackoff = 2 * time.Second
	cfg.Checker.DBRetryInitial = 300 * time.Millisecond
	cfg.Checker.DBRetryMax = 1500 * time.Millisecond
	deps := newRunDependencies(cfg)
	metrics, err := observability.NewMetrics(prometheus.NewRegistry())
	if err != nil {
		t.Fatalf("NewMetrics() error = %v", err)
	}

	if _, err := deps.newDispatcher(cfg, &fakeStore{}, &fakePool{}, metrics, zap.NewNop(), "test-owner"); err != nil {
		t.Fatalf("newDispatcher() error = %v, want custom DB retry bounds accepted", err)
	}
}

func TestNewRunDependenciesCarriesOutboundRPSIntoPoolBehavior(t *testing.T) {
	cfg := config.Config{}
	cfg.Checker.WorkerCount = 2
	cfg.Checker.OutboundRPS = 1
	cfg.Checker.RequestTimeout = 50 * time.Millisecond
	cfg.Checker.DBRetryInitial = 200 * time.Millisecond
	cfg.Checker.DBRetryMax = 2 * time.Second
	deps := newRunDependencies(cfg)
	events := &eventRecorder{}
	repository := &fakeStore{events: events}
	checkClient := &fakeChecker{
		started: make(chan struct{}, 1),
		block:   make(chan struct{}),
	}
	registry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(registry)
	if err != nil {
		t.Fatalf("NewMetrics() error = %v", err)
	}
	pool, err := deps.newPool(cfg, checkClient, repository, metrics, zap.NewNop())
	if err != nil {
		t.Fatalf("newPool() error = %v", err)
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	pool.Start(workerCtx)
	t.Cleanup(func() {
		cancel()
		pool.StopAccepting()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Second)
		defer drainCancel()
		if err := pool.Drain(drainCtx); err != nil {
			t.Errorf("Drain() error = %v", err)
		}
	})

	first := domain.CheckJob{
		EndpointID:         uuid.New(),
		URL:                "https://first.example.test/health",
		ExpectedStatusCode: http.StatusNoContent,
		ScheduledFor:       time.Now().UTC(),
		IntervalSeconds:    30,
		LeaseOwner:         "test-owner",
		LeaseToken:         uuid.New(),
		LeaseUntil:         time.Now().Add(2 * time.Second),
	}
	if err := pool.Submit(context.Background(), first); err != nil {
		t.Fatalf("first Submit() error = %v", err)
	}
	select {
	case <-checkClient.started:
	case <-time.After(time.Second):
		t.Fatal("first configured-rate check did not start")
	}

	second := first
	second.EndpointID = uuid.New()
	second.LeaseToken = uuid.New()
	second.LeaseUntil = time.Now().Add(100 * time.Millisecond)
	if err := pool.Submit(context.Background(), second); err != nil {
		t.Fatalf("second Submit() error = %v", err)
	}
	waitFor(t, func() bool { return pool.Available() == 1 }, "configured-rate throttle")

	if got := checkClient.checkCalls.Load(); got != 1 {
		t.Fatalf("checker calls = %d, want 1", got)
	}
	if got := repository.completeCalls.Load(); got != 0 {
		t.Fatalf("CompleteCheck calls before first check release = %d, want 0", got)
	}
	if got := gatheredCounter(t, registry, "healthcheck_outbound_throttled_total"); got != 1 {
		t.Fatalf("outbound throttled counter = %v, want 1", got)
	}
	close(checkClient.block)
	waitFor(t, func() bool {
		return repository.completeCalls.Load() == 1 && pool.Available() == 2
	}, "first configured-rate check completion")
}

func TestNewRunDependenciesReservesRequestTimeoutFromLeaseBudget(t *testing.T) {
	const requestTimeout = 500 * time.Millisecond
	cfg := config.Config{}
	cfg.Checker.WorkerCount = 1
	cfg.Checker.OutboundRPS = 1
	cfg.Checker.RequestTimeout = requestTimeout
	cfg.Checker.DBRetryInitial = 200 * time.Millisecond
	cfg.Checker.DBRetryMax = 2 * time.Second
	deps := newRunDependencies(cfg)
	events := &eventRecorder{}
	repository := &fakeStore{events: events}
	checkClient := &fakeChecker{
		started: make(chan struct{}, 1),
		block:   make(chan struct{}),
	}
	registry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(registry)
	if err != nil {
		t.Fatalf("NewMetrics() error = %v", err)
	}
	pool, err := deps.newPool(cfg, checkClient, repository, metrics, zap.NewNop())
	if err != nil {
		t.Fatalf("newPool() error = %v", err)
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	pool.Start(workerCtx)
	t.Cleanup(func() {
		cancel()
		pool.StopAccepting()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Second)
		defer drainCancel()
		if err := pool.Drain(drainCtx); err != nil {
			t.Errorf("Drain() error = %v", err)
		}
	})

	job := domain.CheckJob{
		EndpointID:         uuid.New(),
		URL:                "https://late-start.example.test/health",
		ExpectedStatusCode: http.StatusNoContent,
		ScheduledFor:       time.Now().UTC(),
		IntervalSeconds:    30,
		LeaseOwner:         "test-owner",
		LeaseToken:         uuid.New(),
		LeaseUntil:         time.Now().Add(requestTimeout),
	}
	if err := pool.Submit(context.Background(), job); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	waitFor(t, func() bool { return pool.Available() == 1 }, "lease-budget denial")

	if got := checkClient.checkCalls.Load(); got != 0 {
		t.Fatalf("checker calls = %d, want 0 when only the request-timeout budget remains", got)
	}
	if got := repository.completeCalls.Load(); got != 0 {
		t.Fatalf("CompleteCheck calls = %d, want 0", got)
	}
	if got := gatheredCounter(t, registry, "healthcheck_outbound_throttled_total"); got != 1 {
		t.Fatalf("outbound throttled counter = %v, want 1", got)
	}
}

type lifecycleFixture struct {
	t          *testing.T
	cfg        config.Config
	deps       runDependencies
	events     *eventRecorder
	store      *fakeStore
	checker    *fakeChecker
	pool       *fakePool
	dispatcher *fakeDispatcher
	server     *fakeServer
	signals    chan struct{}
}

func newLifecycleFixture(t *testing.T) *lifecycleFixture {
	t.Helper()
	cfg := config.Config{}
	cfg.HTTP.Address = ":8080"
	cfg.Database.URL = "postgres://postgres:postgres@127.0.0.1:55432/healthcheck?sslmode=disable"
	cfg.Database.MaxOpenConnections = 25
	cfg.Database.MaxIdleConnections = 5
	cfg.Auth.BearerToken = strings.Repeat("a", 32)
	cfg.Checker.WorkerCount = 20
	cfg.Checker.MaxClaimBatchSize = 20
	cfg.Checker.RequestTimeout = 5 * time.Second
	cfg.Checker.LeaseDuration = 15 * time.Second
	cfg.Checker.PollInterval = time.Second
	cfg.Checker.PollJitter = 200 * time.Millisecond
	cfg.Checker.EmptyPollMaxBackoff = 2 * time.Second
	cfg.Checker.DBRetryInitial = 200 * time.Millisecond
	cfg.Checker.DBRetryMax = 2 * time.Second
	cfg.Shutdown.Timeout = 10 * time.Second

	events := &eventRecorder{}
	repo := &fakeStore{events: events}
	checker := &fakeChecker{}
	pool := &fakePool{events: events}
	dispatcher := &fakeDispatcher{events: events}
	server := &fakeServer{events: events}
	signals := make(chan struct{}, 1)
	readiness := &atomic.Bool{}
	readiness.Store(true)

	f := &lifecycleFixture{
		t: t, cfg: cfg, events: events, store: repo, checker: checker, pool: pool, dispatcher: dispatcher, server: server, signals: signals,
	}
	f.deps = runDependencies{
		config:    cfg,
		newLogger: func() (*zap.Logger, error) { return zap.NewNop(), nil },
		openStore: func(context.Context, config.Config) (runtimeStore, error) { return repo, nil },
		newMetrics: func() (*observability.Metrics, http.Handler, error) {
			registry := prometheus.NewRegistry()
			metrics, err := observability.NewMetrics(registry)
			if err != nil {
				return nil, nil, err
			}
			return metrics, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil
		},
		newChecker:   func(time.Duration, *observability.Metrics, *zap.Logger) (runtimeChecker, error) { return checker, nil },
		runtimeOwner: func() (string, error) { return "pod-a", nil },
		newPool: func(config.Config, runtimeChecker, runtimeStore, *observability.Metrics, *zap.Logger) (runtimePool, error) {
			return pool, nil
		},
		newDispatcher: func(config.Config, runtimeStore, runtimePool, *observability.Metrics, *zap.Logger, string) (runtimeDispatcher, error) {
			return dispatcher, nil
		},
		newRouter: func(store.Store, string, *zap.Logger, *observability.Logger, http.Handler, func() bool, func(bool)) http.Handler {
			return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		},
		newServer: func(string, http.Handler) runtimeHTTPServer { return server },
		newMetricsHandler: func(*observability.Metrics) http.Handler {
			return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
		},
		signalSource: func() (<-chan struct{}, func()) {
			return signals, func() {}
		},
		recordEvent: events.record,
		readiness:   readiness,
	}
	return f
}

func (f *lifecycleFixture) signal() {
	f.signals <- struct{}{}
}

type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *eventRecorder) record(event string) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

func (r *eventRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

func (r *eventRecorder) waitFor(t *testing.T, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, event := range r.snapshot() {
			if event == want {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q, events=%v", want, r.snapshot())
}

func (r *eventRecorder) assertAbsent(t *testing.T, want string) {
	t.Helper()
	for _, event := range r.snapshot() {
		if event == want {
			t.Fatalf("event %q unexpectedly present in %v", want, r.snapshot())
		}
	}
}

func (r *eventRecorder) assertOrdered(t *testing.T, ordered ...string) {
	t.Helper()
	events := r.snapshot()
	index := 0
	for _, event := range events {
		if event == ordered[index] {
			index++
			if index == len(ordered) {
				return
			}
		}
	}
	t.Fatalf("events %v do not contain ordered subsequence %v", events, ordered)
}

type fakeStore struct {
	events          *eventRecorder
	verifySchemaErr error
	snapshot        store.SchedulerSnapshot
	snapshotErr     error
	snapshotCalls   atomic.Int64
	completeCalls   atomic.Int64
}

func (s *fakeStore) CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected CreateEndpoint call")
}
func (s *fakeStore) ListEndpoints(context.Context, int) ([]domain.Endpoint, error) {
	return nil, errors.New("unexpected ListEndpoints call")
}
func (s *fakeStore) GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected GetEndpoint call")
}
func (s *fakeStore) DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected DisableEndpoint call")
}
func (s *fakeStore) EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected EnableEndpoint call")
}
func (s *fakeStore) DeleteEndpoint(context.Context, uuid.UUID) error {
	return errors.New("unexpected DeleteEndpoint call")
}
func (s *fakeStore) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (s *fakeStore) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (s *fakeStore) ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error) {
	return nil, nil
}
func (s *fakeStore) CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error {
	s.completeCalls.Add(1)
	return nil
}
func (s *fakeStore) Probe(context.Context) error        { return nil }
func (s *fakeStore) VerifySchema(context.Context) error { return s.verifySchemaErr }
func (s *fakeStore) Stats() sql.DBStats                 { return sql.DBStats{MaxOpenConnections: 25} }
func (s *fakeStore) SchedulerSnapshot(context.Context) (store.SchedulerSnapshot, error) {
	s.snapshotCalls.Add(1)
	return s.snapshot, s.snapshotErr
}
func (s *fakeStore) Close() error {
	s.events.record("database_close")
	return nil
}

type fakeChecker struct {
	closeIdleCalls atomic.Int64
	checkCalls     atomic.Int64
	started        chan struct{}
	block          chan struct{}
}

func (c *fakeChecker) Check(ctx context.Context, _ domain.CheckJob) domain.CheckResult {
	c.checkCalls.Add(1)
	if c.started != nil {
		c.started <- struct{}{}
	}
	if c.block != nil {
		select {
		case <-c.block:
		case <-ctx.Done():
		}
	}
	return domain.CheckResult{
		CheckedAt: time.Now().UTC(),
		State:     domain.HealthHealthy,
	}
}
func (c *fakeChecker) CloseIdleConnections() { c.closeIdleCalls.Add(1) }

type fakePool struct {
	events                *eventRecorder
	workerCtx             context.Context
	drainRelease          chan struct{}
	drainBlock            bool
	workerContextCanceled atomic.Bool
}

func (p *fakePool) Start(ctx context.Context) {
	p.workerCtx = ctx
	go func() {
		<-ctx.Done()
		p.workerContextCanceled.Store(true)
	}()
}
func (p *fakePool) StopAccepting() { p.events.record("pool_admission_closed") }
func (p *fakePool) Drain(ctx context.Context) error {
	if p.drainRelease != nil {
		select {
		case <-p.drainRelease:
			p.events.record("worker_drain_complete")
			return nil
		case <-ctx.Done():
			p.events.record("worker_drain_timeout")
			return ctx.Err()
		}
	}
	if p.drainBlock {
		<-ctx.Done()
		p.events.record("worker_drain_timeout")
		return ctx.Err()
	}
	p.events.record("worker_drain_complete")
	return nil
}
func (p *fakePool) Available() int { return 0 }
func (p *fakePool) Submit(context.Context, domain.CheckJob) error {
	return errors.New("unexpected Submit call")
}

type fakeDispatcher struct {
	events      *eventRecorder
	runStarted  chan struct{}
	stopRelease chan struct{}
}

func (d *fakeDispatcher) Run(ctx context.Context) error {
	if d.runStarted != nil {
		close(d.runStarted)
	}
	<-ctx.Done()
	return ctx.Err()
}

func (d *fakeDispatcher) waitForRunStarted(t *testing.T) {
	t.Helper()
	if d.runStarted == nil {
		return
	}
	select {
	case <-d.runStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher Run did not start")
	}
}

func (d *fakeDispatcher) StopAndWait(ctx context.Context) error {
	d.events.record("dispatcher_quiesce_start")
	if d.stopRelease != nil {
		select {
		case <-d.stopRelease:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	d.events.record("dispatcher_quiesce_complete")
	return nil
}

type fakeServer struct {
	events          *eventRecorder
	shutdownRelease chan struct{}
	shutdownBlock   bool
	closed          atomic.Bool
}

func (s *fakeServer) ListenAndServe() error {
	s.events.record("http_listen")
	for !s.closed.Load() {
		time.Sleep(time.Millisecond)
	}
	return http.ErrServerClosed
}

func (s *fakeServer) Shutdown(ctx context.Context) error {
	if s.shutdownRelease != nil {
		select {
		case <-s.shutdownRelease:
			s.events.record("http_shutdown_complete")
			return nil
		case <-ctx.Done():
			s.events.record("http_shutdown_timeout")
			return ctx.Err()
		}
	}
	if s.shutdownBlock {
		<-ctx.Done()
		s.events.record("http_shutdown_timeout")
		return ctx.Err()
	}
	s.events.record("http_shutdown_complete")
	return nil
}

func (s *fakeServer) Close() error {
	s.closed.Store(true)
	return nil
}

func receiveError(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for run result")
		return nil
	}
}

func waitFor(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func TestStartSchedulerSnapshotLoopPublishesEnabledEndpointsAndDBStats(t *testing.T) {
	metricsRegistry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(metricsRegistry)
	if err != nil {
		t.Fatalf("new metrics: %v", err)
	}
	fake := &fakeStore{
		snapshot: store.SchedulerSnapshot{
			EnabledEndpoints: 17,
			DueEndpoints:     4,
			OldestDueAt: func() *time.Time {
				value := time.Now().UTC().Add(-time.Minute)
				return &value
			}(),
		},
	}
	stop := startSchedulerSnapshotLoop(context.Background(), fake, metrics, observability.NewLogger(zap.NewNop()))
	defer stop()
	if got := gatheredGauge(t, metricsRegistry, "healthcheck_enabled_endpoints"); got != 17 {
		t.Fatalf("enabled endpoints = %v, want 17", got)
	}
	if got := gatheredGauge(t, metricsRegistry, "healthcheck_db_pool_max_open_connections"); got != 25 {
		t.Fatalf("db max open connections = %v, want 25", got)
	}
	if got := fake.snapshotCalls.Load(); got == 0 {
		t.Fatal("scheduler snapshot loop did not query store")
	}
}

func TestStartSchedulerSnapshotLoopMarksDatabaseDownWhenSnapshotFails(t *testing.T) {
	metricsRegistry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(metricsRegistry)
	if err != nil {
		t.Fatalf("new metrics: %v", err)
	}
	metrics.SetDBUp(true)
	fake := &fakeStore{snapshotErr: errors.New("database unavailable")}

	stop := startSchedulerSnapshotLoop(context.Background(), fake, metrics, observability.NewLogger(zap.NewNop()))
	defer stop()

	if got := gatheredGauge(t, metricsRegistry, "healthcheck_db_up"); got != 0 {
		t.Fatalf("db up = %v, want 0 after scheduler snapshot failure", got)
	}
	if got := fake.snapshotCalls.Load(); got == 0 {
		t.Fatal("scheduler snapshot loop did not query store")
	}
}

func gatheredGauge(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather %s: %v", name, err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		if len(mf.Metric) == 0 || mf.Metric[0].Gauge == nil {
			t.Fatalf("%s is not a gauge metric", name)
		}
		return mf.Metric[0].Gauge.GetValue()
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

func gatheredCounter(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather %s: %v", name, err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		if len(mf.Metric) == 0 || mf.Metric[0].Counter == nil {
			t.Fatalf("%s is not a counter metric", name)
		}
		return mf.Metric[0].Counter.GetValue()
	}
	t.Fatalf("metric %s not found", name)
	return 0
}

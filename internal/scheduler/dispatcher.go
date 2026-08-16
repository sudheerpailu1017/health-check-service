package scheduler

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
)

const (
	fixedDispatcherLeaseDuration = 15 * time.Second
	fixedDispatcherPollInterval  = time.Second
	maximumDispatcherJitter      = 200 * time.Millisecond
	maximumDispatcherEmptyDelay  = 2 * time.Second
	fixedDispatcherMinDBRetry    = 200 * time.Millisecond
	fixedDispatcherMaxDBRetry    = 2 * time.Second
)

var (
	ErrDispatcherAlreadyRun = errors.New("dispatcher Run may only be called once")
	errDispatcherStopped    = errors.New("dispatcher stopped")
)

// DispatcherPool is the complete pool surface needed by the dispatcher.
// Admission ownership and worker lifecycle remain the Pool's responsibility.
type DispatcherPool interface {
	Available() int
	Submit(context.Context, domain.CheckJob) error
}

// DispatcherTimer allows a pending wait to be interrupted without a sleeper
// goroutine. Implementations must return the same channel from every C call.
type DispatcherTimer interface {
	C() <-chan time.Time
	Stop() bool
}

type DispatcherClock interface {
	NewTimer(time.Duration) DispatcherTimer
}

type DispatcherRandom interface {
	Jitter(maxInclusive time.Duration) time.Duration
}

type DispatcherConfig struct {
	MaxClaimBatchSize int
	LeaseDuration     time.Duration
	PollInterval      time.Duration
	MaxJitter         time.Duration
	MaxEmptyDelay     time.Duration
	MinDBRetryDelay   time.Duration
	MaxDBRetryDelay   time.Duration
	Owner             string
}

type DispatcherOption func(*Dispatcher) error

type DispatcherMetrics interface {
	SchedulerClaimFailed()
	LeaseExpiredReclaimed(int)
}

var _ DispatcherMetrics = (*observability.Metrics)(nil)

func WithDispatcherClock(clock DispatcherClock) DispatcherOption {
	return func(dispatcher *Dispatcher) error {
		if isNilDependency(clock) {
			return errors.New("dispatcher clock is required")
		}
		dispatcher.clock = clock
		return nil
	}
}

func WithDispatcherRandom(random DispatcherRandom) DispatcherOption {
	return func(dispatcher *Dispatcher) error {
		if isNilDependency(random) {
			return errors.New("dispatcher random source is required")
		}
		dispatcher.random = random
		return nil
	}
}

func WithDispatcherObservability(metrics DispatcherMetrics, logger *zap.Logger) DispatcherOption {
	return func(dispatcher *Dispatcher) error {
		if metrics != nil && isNilDependency(metrics) {
			return errors.New("dispatcher metrics cannot be typed nil")
		}
		dispatcher.metrics = metrics
		dispatcher.logger = observability.NewLogger(logger)
		return nil
	}
}

type realDispatcherClock struct{}

func (realDispatcherClock) NewTimer(duration time.Duration) DispatcherTimer {
	return &realDispatcherTimer{timer: time.NewTimer(duration)}
}

type realDispatcherTimer struct{ timer *time.Timer }

func (t *realDispatcherTimer) C() <-chan time.Time { return t.timer.C }
func (t *realDispatcherTimer) Stop() bool          { return t.timer.Stop() }

type realDispatcherRandom struct{}

func (realDispatcherRandom) Jitter(maxInclusive time.Duration) time.Duration {
	if maxInclusive <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(maxInclusive) + 1))
}

type Dispatcher struct {
	config  DispatcherConfig
	store   store.Store
	pool    DispatcherPool
	clock   DispatcherClock
	random  DispatcherRandom
	metrics DispatcherMetrics
	logger  *observability.Logger

	mu          sync.Mutex
	runStarted  bool
	stopping    bool
	stopCh      chan struct{}
	runDone     chan struct{}
	activeCycle chan struct{}
}

func NewDispatcher(config DispatcherConfig, repository store.Store, pool DispatcherPool, options ...DispatcherOption) (*Dispatcher, error) {
	if err := validateDispatcherConfig(config); err != nil {
		return nil, err
	}
	if isNilDependency(repository) {
		return nil, errors.New("dispatcher store is required")
	}
	if isNilDependency(pool) {
		return nil, errors.New("dispatcher pool is required")
	}
	dispatcher := &Dispatcher{
		config:  config,
		store:   repository,
		pool:    pool,
		clock:   realDispatcherClock{},
		random:  realDispatcherRandom{},
		logger:  observability.NewLogger(nil),
		stopCh:  make(chan struct{}),
		runDone: make(chan struct{}),
	}
	for _, option := range options {
		if option == nil {
			return nil, errors.New("nil dispatcher option")
		}
		if err := option(dispatcher); err != nil {
			return nil, err
		}
	}
	return dispatcher, nil
}

func validateDispatcherConfig(config DispatcherConfig) error {
	if config.MaxClaimBatchSize <= 0 {
		return errors.New("maximum claim batch size must be positive")
	}
	if config.LeaseDuration <= 0 || config.LeaseDuration%time.Second != 0 {
		return errors.New("lease duration must be positive whole seconds")
	}
	if config.LeaseDuration != fixedDispatcherLeaseDuration {
		return errors.New("lease duration must be fixed at 15s")
	}
	if config.PollInterval != fixedDispatcherPollInterval {
		return errors.New("poll interval must be fixed at 1s")
	}
	if config.MaxJitter < 0 || config.MaxJitter > maximumDispatcherJitter {
		return errors.New("maximum jitter must be between 0 and 200ms")
	}
	if config.MaxEmptyDelay < config.PollInterval || config.MaxEmptyDelay > maximumDispatcherEmptyDelay {
		return errors.New("maximum empty delay must be between the poll interval and 2s")
	}
	if config.MinDBRetryDelay < fixedDispatcherMinDBRetry || config.MinDBRetryDelay > fixedDispatcherMaxDBRetry ||
		config.MaxDBRetryDelay < fixedDispatcherMinDBRetry || config.MaxDBRetryDelay > fixedDispatcherMaxDBRetry {
		return errors.New("database retry bounds must be between 200ms and 2s and ordered")
	}
	if config.MinDBRetryDelay > config.MaxDBRetryDelay {
		return errors.New("database retry bounds must be ordered")
	}
	if strings.TrimSpace(config.Owner) == "" {
		return errors.New("dispatcher owner is required")
	}
	return nil
}

type dispatcherCycleKind uint8

const (
	dispatcherCycleNoCapacity dispatcherCycleKind = iota
	dispatcherCycleClaimFailed
	dispatcherCycleEmpty
	dispatcherCycleWork
)

type dispatcherCycleResult struct {
	kind     dispatcherCycleKind
	fatalErr error
}

func (d *Dispatcher) Run(processCtx context.Context) error {
	if processCtx == nil {
		return errors.New("dispatcher process context is required")
	}
	d.mu.Lock()
	if d.runStarted {
		d.mu.Unlock()
		return ErrDispatcherAlreadyRun
	}
	d.runStarted = true
	stoppedBeforeRun := d.stopping
	d.mu.Unlock()
	defer close(d.runDone)
	if stoppedBeforeRun {
		return nil
	}

	emptyDelay := d.config.PollInterval
	dbRetryDelay := d.config.MinDBRetryDelay
	for {
		if err := processCtx.Err(); err != nil {
			return err
		}
		if !d.beginCycle() {
			return nil
		}
		result := d.executeCycle(processCtx)
		if result.fatalErr != nil {
			return result.fatalErr
		}
		if err := processCtx.Err(); err != nil {
			return err
		}
		if d.stopRequested() {
			return nil
		}

		var delay time.Duration
		switch result.kind {
		case dispatcherCycleNoCapacity:
			delay = d.withJitter(d.config.PollInterval, d.config.PollInterval+d.config.MaxJitter)
		case dispatcherCycleClaimFailed:
			delay = d.withJitter(dbRetryDelay, d.config.MaxDBRetryDelay)
			d.safeMetric(func(metrics DispatcherMetrics) { metrics.SchedulerClaimFailed() })
			d.logger.ClaimFailed(observability.ClaimFailedFields{WorkerOwner: d.config.Owner, ErrorType: "internal", RetryDelay: delay})
			dbRetryDelay = saturatedDouble(dbRetryDelay, d.config.MaxDBRetryDelay)
		case dispatcherCycleEmpty:
			dbRetryDelay = d.config.MinDBRetryDelay
			delay = d.withJitter(emptyDelay, d.config.MaxEmptyDelay)
			emptyDelay = saturatedDouble(emptyDelay, d.config.MaxEmptyDelay)
		case dispatcherCycleWork:
			dbRetryDelay = d.config.MinDBRetryDelay
			emptyDelay = d.config.PollInterval
			delay = d.withJitter(d.config.PollInterval, d.config.PollInterval+d.config.MaxJitter)
		}
		if err := d.wait(processCtx, delay); err != nil {
			if errors.Is(err, errDispatcherStopped) {
				return nil
			}
			return err
		}
	}
}

func (d *Dispatcher) beginCycle() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stopping {
		return false
	}
	d.activeCycle = make(chan struct{})
	return true
}

func (d *Dispatcher) finishCycle() {
	d.mu.Lock()
	cycle := d.activeCycle
	d.activeCycle = nil
	if cycle != nil {
		close(cycle)
	}
	d.mu.Unlock()
}

func (d *Dispatcher) executeCycle(ctx context.Context) dispatcherCycleResult {
	defer d.finishCycle()
	available := d.pool.Available()
	if available <= 0 {
		return dispatcherCycleResult{kind: dispatcherCycleNoCapacity}
	}
	limit := min(d.config.MaxClaimBatchSize, available)
	batch, err := d.claimDue(ctx, limit)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return dispatcherCycleResult{fatalErr: ctxErr}
		}
		return dispatcherCycleResult{kind: dispatcherCycleClaimFailed}
	}
	jobs := batch.Jobs
	reclaims := batch.ExpiredLeaseReclaims
	if reclaims < 0 || reclaims > len(jobs) {
		reclaims = 0
	}
	d.safeMetric(func(metrics DispatcherMetrics) { metrics.LeaseExpiredReclaimed(reclaims) })
	if len(jobs) == 0 {
		return dispatcherCycleResult{kind: dispatcherCycleEmpty}
	}
	for i := range jobs {
		if err := ctx.Err(); err != nil {
			return dispatcherCycleResult{fatalErr: err}
		}
		jobs[i].LeaseOwner = d.config.Owner
		if err := d.pool.Submit(ctx, jobs[i]); err != nil {
			return dispatcherCycleResult{fatalErr: err}
		}
	}
	return dispatcherCycleResult{kind: dispatcherCycleWork}
}

func (d *Dispatcher) claimDue(ctx context.Context, limit int) (store.ClaimBatch, error) {
	if metadataStore, ok := d.store.(store.ClaimMetadataStore); ok {
		return metadataStore.ClaimDueWithMetadata(ctx, d.config.Owner, limit, d.config.LeaseDuration)
	}
	jobs, err := d.store.ClaimDue(ctx, d.config.Owner, limit, d.config.LeaseDuration)
	return store.ClaimBatch{Jobs: jobs}, err
}

func (d *Dispatcher) safeMetric(record func(DispatcherMetrics)) {
	if d.metrics == nil {
		return
	}
	defer func() { _ = recover() }()
	record(d.metrics)
}

func (d *Dispatcher) withJitter(base, cap time.Duration) time.Duration {
	jitter := d.random.Jitter(d.config.MaxJitter)
	if jitter < 0 {
		jitter = 0
	}
	if jitter > d.config.MaxJitter {
		jitter = d.config.MaxJitter
	}
	if base >= cap || jitter > cap-base {
		return cap
	}
	return base + jitter
}

func saturatedDouble(value, cap time.Duration) time.Duration {
	if value >= cap || value > cap-value {
		return cap
	}
	return value * 2
}

func (d *Dispatcher) wait(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := d.clock.NewTimer(duration)
	if isNilDependency(timer) {
		return errors.New("dispatcher clock returned a nil timer")
	}
	defer timer.Stop()
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.stopCh:
		if err := ctx.Err(); err != nil {
			return err
		}
		return errDispatcherStopped
	case <-timer.C():
		if err := ctx.Err(); err != nil {
			return err
		}
		return nil
	}
}

func (d *Dispatcher) stopRequested() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stopping
}

func (d *Dispatcher) StopAndWait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if !d.stopping {
		d.stopping = true
		close(d.stopCh)
	}
	cycle := d.activeCycle
	runStarted := d.runStarted
	runDone := d.runDone
	d.mu.Unlock()

	if cycle != nil {
		select {
		case <-cycle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if runStarted {
		select {
		case <-runDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type runtimeOwnerSource struct {
	once      sync.Once
	lookupEnv func(string) (string, bool)
	hostname  func() (string, error)
	newUUID   func() string
	owner     string
	err       error
}

func newRuntimeOwnerSource(
	lookupEnv func(string) (string, bool),
	hostname func() (string, error),
	newUUID func() string,
) *runtimeOwnerSource {
	return &runtimeOwnerSource{lookupEnv: lookupEnv, hostname: hostname, newUUID: newUUID}
}

func (s *runtimeOwnerSource) Owner() (string, error) {
	s.once.Do(func() {
		s.owner, s.err = resolveRuntimeOwner(s.lookupEnv, s.hostname, s.newUUID)
	})
	return s.owner, s.err
}

var processRuntimeOwner = newRuntimeOwnerSource(os.LookupEnv, os.Hostname, uuid.NewString)

// RuntimeOwner returns one stable identity for this process. Kubernetes owns
// the pod identity; local processes combine a sanitized host label and UUID.
func RuntimeOwner() (string, error) {
	return processRuntimeOwner.Owner()
}

func resolveRuntimeOwner(lookupEnv func(string) (string, bool), hostname func() (string, error), newUUID func() string) (string, error) {
	if _, inKubernetes := lookupEnv("KUBERNETES_SERVICE_HOST"); inKubernetes {
		podName, present := lookupEnv("POD_NAME")
		if !present || strings.TrimSpace(podName) == "" {
			return "", errors.New("POD_NAME is required in Kubernetes")
		}
		return podName, nil
	}
	host, err := hostname()
	if err != nil {
		host = ""
	}
	host = sanitizeOwnerPart(host)
	if host == "" {
		host = "host"
	}
	id := strings.TrimSpace(newUUID())
	if id == "" {
		id = uuid.NewString()
	}
	return host + "-" + id, nil
}

func sanitizeOwnerPart(value string) string {
	var builder strings.Builder
	separator := false
	for _, current := range strings.TrimSpace(value) {
		current = unicode.ToLower(current)
		if current >= 'a' && current <= 'z' || current >= '0' && current <= '9' {
			if separator && builder.Len() > 0 {
				builder.WriteByte('-')
			}
			builder.WriteRune(current)
			separator = false
			continue
		}
		separator = true
	}
	return builder.String()
}

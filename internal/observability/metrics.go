package observability

import (
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics owns all application collectors. Collectors stay private so callers
// cannot create arbitrary label values or bypass validation.
type Metrics struct {
	checksTotal              *prometheus.CounterVec
	checkDuration            prometheus.Histogram
	checksInFlight           prometheus.Gauge
	workerCapacity           prometheus.Gauge
	schedulerLag             prometheus.Gauge
	dueEndpoints             prometheus.Gauge
	schedulerClaimErrors     prometheus.Counter
	resultPersistErrors      prometheus.Counter
	leaseExpired             prometheus.Counter
	leaseLost                prometheus.Counter
	dbUp                     prometheus.Gauge
	dbPoolOpenConnections    prometheus.Gauge
	dbPoolMaxOpenConnections prometheus.Gauge
	dbPoolWaitCount          prometheus.Counter
	dbPoolWaitDuration       prometheus.Counter
	lastCompletedTimestamp   prometheus.Gauge
	enabledEndpoints         prometheus.Gauge
	workerPanics             prometheus.Counter
	outboundThrottled        prometheus.Counter
	dbMu                     sync.Mutex
	lastDBWaitCount          int64
	lastDBWaitDuration       time.Duration
	dbSnapshotInitialized    bool
	completionMu             sync.Mutex
	lastCompleted            time.Time
}

func NewMetrics(registerer prometheus.Registerer) (result *Metrics, err error) {
	if nilInterface(registerer) {
		return nil, errors.New("Prometheus registerer is required")
	}
	metrics := &Metrics{
		checksTotal:              prometheus.NewCounterVec(prometheus.CounterOpts{Name: "healthcheck_checks_total", Help: "Total endpoint checks by bounded outcome and error category."}, []string{"outcome", "error_type"}),
		checkDuration:            prometheus.NewHistogram(prometheus.HistogramOpts{Name: "healthcheck_check_duration_seconds", Help: "Endpoint check execution duration in seconds.", Buckets: prometheus.DefBuckets}),
		checksInFlight:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_checks_in_flight", Help: "Checks accepted by the worker pool and not yet completed."}),
		workerCapacity:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_worker_capacity", Help: "Configured worker-pool capacity."}),
		schedulerLag:             prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_scheduler_lag_seconds", Help: "Nonnegative age of the oldest claimable endpoint in the latest authoritative snapshot."}),
		dueEndpoints:             prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_due_endpoints", Help: "Claimable endpoints in the latest authoritative scheduler snapshot."}),
		schedulerClaimErrors:     prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_scheduler_claim_errors_total", Help: "Total scheduler claim failures."}),
		resultPersistErrors:      prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_result_persist_errors_total", Help: "Total result persistence failures."}),
		leaseExpired:             prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_lease_expired_total", Help: "Total atomically reclaimed expired leases."}),
		leaseLost:                prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_lease_lost_total", Help: "Total fenced completions rejected because lease ownership was lost."}),
		dbUp:                     prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_db_up", Help: "Whether the latest PostgreSQL probe succeeded (1) or failed (0)."}),
		dbPoolOpenConnections:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_db_pool_open_connections", Help: "Current open PostgreSQL pool connections."}),
		dbPoolMaxOpenConnections: prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_db_pool_max_open_connections", Help: "Configured maximum PostgreSQL pool connections."}),
		dbPoolWaitCount:          prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_db_pool_wait_count_total", Help: "Total PostgreSQL pool waits observed since process start."}),
		dbPoolWaitDuration:       prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_db_pool_wait_duration_seconds_total", Help: "Total duration spent waiting for PostgreSQL pool connections in seconds."}),
		lastCompletedTimestamp:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_last_completed_timestamp_seconds", Help: "Unix timestamp of the latest authoritative check completion."}),
		enabledEndpoints:         prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_enabled_endpoints", Help: "Current enabled endpoint count."}),
		workerPanics:             prometheus.NewCounter(prometheus.CounterOpts{Name: "healthcheck_worker_panics_total", Help: "Total contained worker panics."}),
		outboundThrottled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "healthcheck_outbound_throttled_total",
			Help: "Total outbound check starts denied by the outbound RPS limiter before lease expiry.",
		}),
	}
	collectors := []prometheus.Collector{
		metrics.checksTotal, metrics.checkDuration, metrics.checksInFlight, metrics.workerCapacity,
		metrics.schedulerLag, metrics.dueEndpoints, metrics.schedulerClaimErrors,
		metrics.resultPersistErrors, metrics.leaseExpired, metrics.leaseLost, metrics.dbUp,
		metrics.dbPoolOpenConnections, metrics.dbPoolMaxOpenConnections, metrics.dbPoolWaitCount,
		metrics.dbPoolWaitDuration, metrics.lastCompletedTimestamp, metrics.enabledEndpoints,
		metrics.workerPanics, metrics.outboundThrottled,
	}
	registered := make([]prometheus.Collector, 0, len(collectors))
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("register Prometheus metrics: %v", recovered)
		}
		if err != nil {
			for index := len(registered) - 1; index >= 0; index-- {
				safeUnregister(registerer, registered[index])
			}
			result = nil
		}
	}()
	for _, collector := range collectors {
		if registerErr := registerer.Register(collector); registerErr != nil {
			return nil, fmt.Errorf("register Prometheus metrics: %w", registerErr)
		}
		registered = append(registered, collector)
	}
	return metrics, nil
}

func safeUnregister(registerer prometheus.Registerer, collector prometheus.Collector) {
	defer func() { _ = recover() }()
	registerer.Unregister(collector)
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (m *Metrics) ObserveCheck(outcome, errorType string, duration time.Duration) {
	if m == nil || duration < 0 || !validCheckLabels(outcome, errorType) {
		return
	}
	m.checksTotal.WithLabelValues(outcome, errorType).Inc()
	m.checkDuration.Observe(duration.Seconds())
}

func validCheckLabels(outcome, errorType string) bool {
	if (outcome == "healthy" || outcome == "unhealthy") && errorType == "none" {
		return true
	}
	if outcome != "error" {
		return false
	}
	switch errorType {
	case "timeout", "dns", "connection", "tls", "internal":
		return true
	default:
		return false
	}
}

func (m *Metrics) SetPoolState(inFlight, capacity int) {
	if m == nil {
		return
	}
	if capacity < 0 {
		capacity = 0
	}
	if inFlight < 0 {
		inFlight = 0
	}
	if inFlight > capacity {
		inFlight = capacity
	}
	m.checksInFlight.Set(float64(inFlight))
	m.workerCapacity.Set(float64(capacity))
}

func (m *Metrics) SetSchedulerSnapshot(lag time.Duration, due int) {
	if m == nil {
		return
	}
	if lag < 0 {
		lag = 0
	}
	if due < 0 {
		due = 0
	}
	m.schedulerLag.Set(lag.Seconds())
	m.dueEndpoints.Set(float64(due))
}

func (m *Metrics) SchedulerClaimFailed() {
	if m != nil {
		m.schedulerClaimErrors.Inc()
	}
}
func (m *Metrics) ResultPersistenceFailed() {
	if m != nil {
		m.resultPersistErrors.Inc()
	}
}
func (m *Metrics) LeaseExpired() {
	if m != nil {
		m.leaseExpired.Inc()
	}
}
func (m *Metrics) LeaseExpiredReclaimed(count int) {
	if m != nil && count > 0 {
		m.leaseExpired.Add(float64(count))
	}
}
func (m *Metrics) LeaseLost() {
	if m != nil {
		m.leaseLost.Inc()
	}
}
func (m *Metrics) WorkerPanic() {
	if m != nil {
		m.workerPanics.Inc()
	}
}

func (m *Metrics) OutboundThrottled() {
	if m != nil {
		m.outboundThrottled.Inc()
	}
}

func (m *Metrics) SetDBUp(up bool) {
	if m == nil {
		return
	}
	if up {
		m.dbUp.Set(1)
	} else {
		m.dbUp.Set(0)
	}
}

func (m *Metrics) ObserveDBStats(stats sql.DBStats) {
	if m == nil {
		return
	}
	m.dbPoolOpenConnections.Set(float64(max(stats.OpenConnections, 0)))
	m.dbPoolMaxOpenConnections.Set(float64(max(stats.MaxOpenConnections, 0)))
	m.dbMu.Lock()
	defer m.dbMu.Unlock()
	if !m.dbSnapshotInitialized {
		m.dbPoolWaitCount.Add(float64(max(stats.WaitCount, 0)))
		m.dbPoolWaitDuration.Add(max(stats.WaitDuration, 0).Seconds())
		m.dbSnapshotInitialized = true
	} else {
		if stats.WaitCount >= m.lastDBWaitCount {
			m.dbPoolWaitCount.Add(float64(stats.WaitCount - m.lastDBWaitCount))
		}
		if stats.WaitDuration >= m.lastDBWaitDuration {
			m.dbPoolWaitDuration.Add((stats.WaitDuration - m.lastDBWaitDuration).Seconds())
		}
	}
	m.lastDBWaitCount = max(stats.WaitCount, 0)
	m.lastDBWaitDuration = max(stats.WaitDuration, 0)
}

func (m *Metrics) SetLastCompleted(completed time.Time) {
	if m == nil || completed.IsZero() || completed.Location() != time.UTC {
		return
	}
	m.completionMu.Lock()
	defer m.completionMu.Unlock()
	if !completed.After(m.lastCompleted) {
		return
	}
	m.lastCompleted = completed
	m.lastCompletedTimestamp.Set(float64(completed.UnixNano()) / float64(time.Second))
}

func (m *Metrics) SetEnabledEndpoints(count int) {
	if m == nil {
		return
	}
	m.enabledEndpoints.Set(float64(max(count, 0)))
}

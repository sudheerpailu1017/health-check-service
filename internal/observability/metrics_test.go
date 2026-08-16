package observability

import (
	"database/sql"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func findMetricFamily(t *testing.T, families []*dto.MetricFamily, name string) *dto.MetricFamily {
	t.Helper()
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("metric family %q not found", name)
	return nil
}

func TestMetricsRegisterExactBoundedFamilies(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatalf("NewMetrics() error = %v", err)
	}
	accepted := [][2]string{
		{"healthy", "none"}, {"unhealthy", "none"},
		{"error", "timeout"}, {"error", "dns"}, {"error", "connection"},
		{"error", "tls"}, {"error", "internal"},
	}
	for _, labels := range accepted {
		metrics.ObserveCheck(labels[0], labels[1], 250*time.Millisecond)
	}
	for _, labels := range [][2]string{
		{"", ""}, {"healthy", "timeout"}, {"error", "none"},
		{"unhealthy", "internal"}, {"secret-endpoint", "postgres://secret"},
	} {
		metrics.ObserveCheck(labels[0], labels[1], time.Second)
	}
	metrics.ObserveCheck("healthy", "none", -time.Second)
	metrics.SetPoolState(2, 20)
	metrics.SetSchedulerSnapshot(12*time.Second, 3)
	metrics.SchedulerClaimFailed()
	metrics.ResultPersistenceFailed()
	metrics.LeaseExpiredReclaimed(2)
	metrics.LeaseExpiredReclaimed(-1)
	metrics.LeaseLost()
	metrics.SetDBUp(true)
	metrics.ObserveDBStats(sql.DBStats{OpenConnections: 4, MaxOpenConnections: 25, WaitCount: 2, WaitDuration: 3 * time.Second})
	metrics.SetLastCompleted(time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC))
	metrics.SetEnabledEndpoints(17)
	metrics.WorkerPanic()
	metrics.OutboundThrottled()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	wantTypes := map[string]dto.MetricType{
		"healthcheck_checks_total":                        dto.MetricType_COUNTER,
		"healthcheck_check_duration_seconds":              dto.MetricType_HISTOGRAM,
		"healthcheck_checks_in_flight":                    dto.MetricType_GAUGE,
		"healthcheck_worker_capacity":                     dto.MetricType_GAUGE,
		"healthcheck_scheduler_lag_seconds":               dto.MetricType_GAUGE,
		"healthcheck_due_endpoints":                       dto.MetricType_GAUGE,
		"healthcheck_scheduler_claim_errors_total":        dto.MetricType_COUNTER,
		"healthcheck_result_persist_errors_total":         dto.MetricType_COUNTER,
		"healthcheck_lease_expired_total":                 dto.MetricType_COUNTER,
		"healthcheck_lease_lost_total":                    dto.MetricType_COUNTER,
		"healthcheck_db_up":                               dto.MetricType_GAUGE,
		"healthcheck_db_pool_open_connections":            dto.MetricType_GAUGE,
		"healthcheck_db_pool_max_open_connections":        dto.MetricType_GAUGE,
		"healthcheck_db_pool_wait_count_total":            dto.MetricType_COUNTER,
		"healthcheck_db_pool_wait_duration_seconds_total": dto.MetricType_COUNTER,
		"healthcheck_last_completed_timestamp_seconds":    dto.MetricType_GAUGE,
		"healthcheck_enabled_endpoints":                   dto.MetricType_GAUGE,
		"healthcheck_worker_panics_total":                 dto.MetricType_COUNTER,
		"healthcheck_outbound_throttled_total":            dto.MetricType_COUNTER,
	}
	if len(families) != len(wantTypes) {
		t.Fatalf("metric families = %d, want %d", len(families), len(wantTypes))
	}
	seen := make(map[string]bool, len(families))
	for _, family := range families {
		name := family.GetName()
		wantType, ok := wantTypes[name]
		if !ok {
			t.Fatalf("unexpected metric family %q", name)
		}
		if seen[name] {
			t.Fatalf("duplicate metric family %q", name)
		}
		seen[name] = true
		if family.GetType() != wantType {
			t.Fatalf("metric %s type = %s, want %s", name, family.GetType(), wantType)
		}
		if family.GetHelp() == "" {
			t.Fatalf("metric %s has empty help", name)
		}
	}

	checks := findMetricFamily(t, families, "healthcheck_checks_total")
	if len(checks.Metric) != 7 {
		t.Fatalf("check series = %d, want bounded cardinality 7", len(checks.Metric))
	}
	var pairs []string
	for _, metric := range checks.Metric {
		values := map[string]string{}
		for _, label := range metric.Label {
			values[label.GetName()] = label.GetValue()
		}
		if len(values) != 2 {
			t.Fatalf("labels = %#v, want exactly outcome/error_type", values)
		}
		pairs = append(pairs, values["outcome"]+"/"+values["error_type"])
	}
	sort.Strings(pairs)
	wantPairs := []string{"error/connection", "error/dns", "error/internal", "error/timeout", "error/tls", "healthy/none", "unhealthy/none"}
	if fmtSprint(pairs) != fmtSprint(wantPairs) {
		t.Fatalf("check labels = %v, want %v", pairs, wantPairs)
	}
	healthy := metricForLabels(t, checks, map[string]string{"outcome": "healthy", "error_type": "none"})
	if healthy.GetCounter().GetValue() != 1 {
		t.Fatalf("healthy count = %v, want 1 (negative duration must be rejected)", healthy.GetCounter().GetValue())
	}
	leaseExpired := findMetricFamily(t, families, "healthcheck_lease_expired_total")
	if len(leaseExpired.Metric) != 1 || leaseExpired.Metric[0].GetCounter().GetValue() != 2 {
		t.Fatalf("lease-expired count = %#v, want reclaimed 2 only", leaseExpired.Metric)
	}
}

func TestMetricsRejectNilAndDuplicateRegistrationWithoutPanic(t *testing.T) {
	if metrics, err := NewMetrics(nil); err == nil || metrics != nil {
		t.Fatalf("NewMetrics(nil) = (%v, %v), want (nil, error)", metrics, err)
	}
	var typedNil *prometheus.Registry
	if metrics, err := NewMetrics(typedNil); err == nil || metrics != nil {
		t.Fatalf("NewMetrics(typed nil) = (%v, %v), want (nil, error)", metrics, err)
	}
	registry := prometheus.NewRegistry()
	first, err := NewMetrics(registry)
	if err != nil || first == nil {
		t.Fatalf("first NewMetrics() = (%v, %v)", first, err)
	}
	second, err := NewMetrics(registry)
	if err == nil || second != nil {
		t.Fatalf("duplicate NewMetrics() = (%v, %v), want (nil, deterministic error)", second, err)
	}
}

func TestMetricsRegistrationFailureRollsBackOnlyThisConstructor(t *testing.T) {
	registry := prometheus.NewRegistry()
	seeded := prometheus.NewGauge(prometheus.GaugeOpts{Name: "healthcheck_worker_capacity", Help: "Configured worker-pool capacity."})
	if err := registry.Register(seeded); err != nil {
		t.Fatal(err)
	}
	if metrics, err := NewMetrics(registry); err == nil || metrics != nil {
		t.Fatalf("conflicting NewMetrics() = (%v, %v), want (nil, error)", metrics, err)
	}
	if !registry.Unregister(seeded) {
		t.Fatal("constructor removed the seeded collector it did not own")
	}
	metrics, err := NewMetrics(registry)
	if err != nil || metrics == nil {
		t.Fatalf("retry after removing seeded conflict = (%v, %v), want clean success", metrics, err)
	}
}

type panickingRegisterer struct {
	registry *prometheus.Registry
	mu       sync.Mutex
	calls    int
	panicAt  int
}

func (r *panickingRegisterer) Register(collector prometheus.Collector) error {
	r.mu.Lock()
	r.calls++
	call := r.calls
	panicAt := r.panicAt
	r.mu.Unlock()
	if call == panicAt {
		panic("sentinel register panic")
	}
	return r.registry.Register(collector)
}
func (r *panickingRegisterer) MustRegister(collectors ...prometheus.Collector) {
	for _, collector := range collectors {
		if err := r.Register(collector); err != nil {
			panic(err)
		}
	}
}
func (r *panickingRegisterer) Unregister(collector prometheus.Collector) bool {
	return r.registry.Unregister(collector)
}

func TestMetricsRegistrationPanicRollsBackForCleanRetry(t *testing.T) {
	registerer := &panickingRegisterer{registry: prometheus.NewRegistry(), panicAt: 5}
	if metrics, err := NewMetrics(registerer); err == nil || metrics != nil {
		t.Fatalf("panicking NewMetrics() = (%v, %v), want (nil, error)", metrics, err)
	}
	registerer.mu.Lock()
	registerer.calls = 0
	registerer.panicAt = 0
	registerer.mu.Unlock()
	metrics, err := NewMetrics(registerer)
	if err != nil || metrics == nil {
		t.Fatalf("retry after registration panic = (%v, %v), want clean success", metrics, err)
	}
}

func TestMetricsConcurrentUpdatesKeepCheckCardinalityBounded(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	labels := [][2]string{{"healthy", "none"}, {"unhealthy", "none"}, {"error", "timeout"}, {"error", "dns"}, {"error", "connection"}, {"error", "tls"}, {"error", "internal"}}
	var workers sync.WaitGroup
	for i := range 128 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			pair := labels[i%len(labels)]
			metrics.ObserveCheck(pair[0], pair[1], time.Millisecond)
			metrics.SetPoolState(i%21, 20)
			metrics.SetSchedulerSnapshot(time.Duration(i)*time.Millisecond, i)
			metrics.ObserveDBStats(sql.DBStats{OpenConnections: i % 26, MaxOpenConnections: 25, WaitCount: int64(i), WaitDuration: time.Duration(i) * time.Millisecond})
			metrics.OutboundThrottled()
		}()
	}
	workers.Wait()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if got := len(findMetricFamily(t, families, "healthcheck_checks_total").Metric); got != 7 {
		t.Fatalf("concurrent check series = %d, want 7", got)
	}
}

func TestMetricsDBStatsNeverMoveMonotonicCountersBackward(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	metrics.ObserveDBStats(sql.DBStats{OpenConnections: 4, MaxOpenConnections: 25, WaitCount: 5, WaitDuration: 2 * time.Second})
	metrics.ObserveDBStats(sql.DBStats{OpenConnections: 0, MaxOpenConnections: 0, WaitCount: 3, WaitDuration: time.Second})
	metrics.ObserveDBStats(sql.DBStats{OpenConnections: 1, MaxOpenConnections: 10, WaitCount: 4, WaitDuration: 1500 * time.Millisecond})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if got := scalarMetric(t, families, "healthcheck_db_pool_wait_count_total"); got != 6 {
		t.Fatalf("wait count = %v, want 6", got)
	}
	if got := scalarMetric(t, families, "healthcheck_db_pool_wait_duration_seconds_total"); got != 2.5 {
		t.Fatalf("wait duration = %v, want 2.5", got)
	}
	if got := scalarMetric(t, families, "healthcheck_db_pool_open_connections"); got != 1 {
		t.Fatalf("open connections = %v, want 1", got)
	}
	if got := scalarMetric(t, families, "healthcheck_db_pool_max_open_connections"); got != 10 {
		t.Fatalf("max connections = %v, want 10", got)
	}
}

func TestMetricsLastCompletedTimestampNeverMovesBackward(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	later := time.Date(2026, 8, 15, 10, 0, 2, 0, time.UTC)
	metrics.SetLastCompleted(later)
	metrics.SetLastCompleted(later.Add(-time.Second))
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if got := scalarMetric(t, families, "healthcheck_last_completed_timestamp_seconds"); got != float64(later.Unix()) {
		t.Fatalf("last completed timestamp = %v, want %v", got, later.Unix())
	}
}

func metricForLabels(t *testing.T, family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	t.Helper()
	for _, metric := range family.Metric {
		match := len(metric.Label) == len(labels)
		for _, label := range metric.Label {
			match = match && labels[label.GetName()] == label.GetValue()
		}
		if match {
			return metric
		}
	}
	t.Fatalf("labels %#v not found in %s", labels, family.GetName())
	return nil
}

func scalarMetric(t *testing.T, families []*dto.MetricFamily, name string) float64 {
	t.Helper()
	metric := findMetricFamily(t, families, name).Metric[0]
	if metric.Gauge != nil {
		return metric.Gauge.GetValue()
	}
	return metric.Counter.GetValue()
}

func fmtSprint(value any) string { return fmt.Sprint(value) }

func assertCounterValue(t *testing.T, registry *prometheus.Registry, name string, want float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	family := findMetricFamily(t, families, name)
	if len(family.Metric) != 1 || family.Metric[0].GetCounter().GetValue() != want {
		t.Fatalf("%s = %#v, want counter %v", name, family.Metric, want)
	}
}

func TestOutboundThrottledCounterIncrements(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	metrics.OutboundThrottled()
	metrics.OutboundThrottled()
	assertCounterValue(t, registry, "healthcheck_outbound_throttled_total", 2)
}

package observability

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

type schedulerSnapshotResult struct {
	snapshot store.SchedulerSnapshot
	err      error
}

type schedulerSnapshotSourceFake struct {
	results []schedulerSnapshotResult
	block   bool
}

func (s *schedulerSnapshotSourceFake) SchedulerSnapshot(ctx context.Context) (store.SchedulerSnapshot, error) {
	if s.block {
		<-ctx.Done()
		return store.SchedulerSnapshot{}, ctx.Err()
	}
	if len(s.results) == 0 {
		return store.SchedulerSnapshot{}, errors.New("unscripted scheduler snapshot")
	}
	result := s.results[0]
	s.results = s.results[1:]
	return result.snapshot, result.err
}

func TestSchedulerSamplerPublishesAuthoritativeBacklogBeyondCapacityAndZeroTransition(t *testing.T) {
	now := time.Date(2026, 8, 16, 10, 0, 0, 0, time.UTC)
	oldest := now.Add(-90 * time.Second)
	source := &schedulerSnapshotSourceFake{results: []schedulerSnapshotResult{
		{snapshot: store.SchedulerSnapshot{EnabledEndpoints: 50_000, DueEndpoints: 731, OldestDueAt: &oldest}},
		{snapshot: store.SchedulerSnapshot{}},
	}}
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := NewSchedulerSampler(source, metrics, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	sampler.now = func() time.Time { return now }

	if err := sampler.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertGaugeValue(t, registry, "healthcheck_enabled_endpoints", 50_000)
	assertGaugeValue(t, registry, "healthcheck_due_endpoints", 731)
	assertGaugeValue(t, registry, "healthcheck_scheduler_lag_seconds", 90)

	if err := sampler.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertGaugeValue(t, registry, "healthcheck_enabled_endpoints", 0)
	assertGaugeValue(t, registry, "healthcheck_due_endpoints", 0)
	assertGaugeValue(t, registry, "healthcheck_scheduler_lag_seconds", 0)
}

func TestSchedulerSamplerErrorDoesNotOverwriteLastAuthoritativeSnapshot(t *testing.T) {
	now := time.Date(2026, 8, 16, 10, 0, 0, 0, time.UTC)
	oldest := now.Add(-12 * time.Second)
	source := &schedulerSnapshotSourceFake{results: []schedulerSnapshotResult{
		{snapshot: store.SchedulerSnapshot{EnabledEndpoints: 40, DueEndpoints: 17, OldestDueAt: &oldest}},
		{err: errors.New("database unavailable")},
	}}
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := NewSchedulerSampler(source, metrics, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	sampler.now = func() time.Time { return now }
	if err := sampler.Sample(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := sampler.Sample(context.Background()); err == nil {
		t.Fatal("Sample() error = nil, want source error")
	}

	assertGaugeValue(t, registry, "healthcheck_enabled_endpoints", 40)
	assertGaugeValue(t, registry, "healthcheck_due_endpoints", 17)
	assertGaugeValue(t, registry, "healthcheck_scheduler_lag_seconds", 12)
}

func TestSchedulerSamplerBoundsRepositoryCallByContext(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := NewMetrics(registry)
	if err != nil {
		t.Fatal(err)
	}
	sampler, err := NewSchedulerSampler(&schedulerSnapshotSourceFake{block: true}, metrics, 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	err = sampler.Sample(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Sample() error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("bounded Sample() elapsed = %v, want <= 1s", elapsed)
	}
}

func assertGaugeValue(t *testing.T, registry *prometheus.Registry, name string, want float64) {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	family := findMetricFamily(t, families, name)
	if len(family.Metric) != 1 || family.Metric[0].GetGauge().GetValue() != want {
		t.Fatalf("%s = %#v, want gauge %v", name, family.Metric, want)
	}
}

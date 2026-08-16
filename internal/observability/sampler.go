package observability

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sudheerpailu/health-check-service/internal/store"
)

type SchedulerSampler struct {
	source  store.SchedulerSnapshotStore
	metrics *Metrics
	timeout time.Duration
	now     func() time.Time
}

func NewSchedulerSampler(source store.SchedulerSnapshotStore, metrics *Metrics, timeout time.Duration) (*SchedulerSampler, error) {
	if nilInterface(source) {
		return nil, errors.New("scheduler snapshot source is required")
	}
	if metrics == nil {
		return nil, errors.New("scheduler snapshot metrics are required")
	}
	if timeout <= 0 {
		return nil, errors.New("scheduler snapshot timeout must be positive")
	}
	return &SchedulerSampler{source: source, metrics: metrics, timeout: timeout, now: time.Now}, nil
}

func (s *SchedulerSampler) Sample(parent context.Context) error {
	if parent == nil {
		return errors.New("scheduler snapshot context is required")
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	snapshot, err := s.source.SchedulerSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("read scheduler snapshot: %w", err)
	}
	if snapshot.EnabledEndpoints < 0 || snapshot.DueEndpoints < 0 || snapshot.DueEndpoints > snapshot.EnabledEndpoints {
		return errors.New("scheduler snapshot counts are invalid")
	}
	if snapshot.DueEndpoints == 0 && snapshot.OldestDueAt != nil || snapshot.DueEndpoints > 0 && snapshot.OldestDueAt == nil {
		return errors.New("scheduler snapshot oldest-due timestamp is inconsistent")
	}
	lag := time.Duration(0)
	if snapshot.OldestDueAt != nil {
		lag = s.now().Sub(*snapshot.OldestDueAt)
		if lag < 0 {
			lag = 0
		}
	}
	s.metrics.SetEnabledEndpoints(snapshot.EnabledEndpoints)
	s.metrics.SetSchedulerSnapshot(lag, snapshot.DueEndpoints)
	return nil
}

package store

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
)

type Store interface {
	CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error)
	ListEndpoints(context.Context, int) ([]domain.Endpoint, error)
	GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error)
	DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error)
	EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error)
	DeleteEndpoint(context.Context, uuid.UUID) error
	ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error)
	ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error)
	ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error)
	CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error
	Probe(context.Context) error
	VerifySchema(context.Context) error
}

// ClaimBatch carries bounded facts produced at the same atomic claim boundary.
// ClaimDue remains on Store so existing API and worker fakes need not implement
// scheduler-only metadata.
type ClaimBatch struct {
	Jobs []domain.CheckJob
	// ExpiredLeaseReclaims is always between zero and len(Jobs).
	ExpiredLeaseReclaims int
}

type ClaimMetadataStore interface {
	ClaimDueWithMetadata(context.Context, string, int, time.Duration) (ClaimBatch, error)
}

// SchedulerSnapshot is an authoritative, point-in-time view used for bounded
// periodic observability. OldestDueAt is nil when no endpoint is claimable.
type SchedulerSnapshot struct {
	EnabledEndpoints int
	DueEndpoints     int
	OldestDueAt      *time.Time
}

type SchedulerSnapshotStore interface {
	SchedulerSnapshot(context.Context) (SchedulerSnapshot, error)
}

type Checker interface {
	Check(context.Context, domain.CheckJob) domain.CheckResult
}

//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

func TestConcurrentClaimsAreDisjointAndExhaustDueRows(t *testing.T) {
	fx := newSchedulingFixture(t)
	fx.seedDueEndpoints(100, 30)

	type claimResult struct {
		jobs []domain.CheckJob
		err  error
	}
	claimed := make(chan claimResult, len(fx.repos))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range fx.repos {
		wg.Add(1)
		go func(owner string, repositoryIndex int) {
			defer wg.Done()
			<-start
			jobs, err := fx.claimDue(ctx, fx.repos[repositoryIndex], owner, 20, 15*time.Second)
			claimed <- claimResult{jobs: jobs, err: err}
		}(fmt.Sprintf("pod-%d", i), i)
	}
	close(start)
	wg.Wait()
	close(claimed)

	unique := make(map[uuid.UUID]string, 100)
	for result := range claimed {
		if result.err != nil {
			t.Fatalf("ClaimDue() error = %v", result.err)
		}
		if len(result.jobs) != 20 {
			t.Fatalf("ClaimDue() jobs = %d, want 20", len(result.jobs))
		}
		for _, job := range result.jobs {
			if priorOwner, duplicate := unique[job.EndpointID]; duplicate {
				t.Errorf("endpoint %s claimed by both %q and %q", job.EndpointID, priorOwner, job.LeaseOwner)
			}
			unique[job.EndpointID] = job.LeaseOwner
		}
	}
	if len(unique) != 100 {
		t.Fatalf("unique claimed endpoints = %d, want 100", len(unique))
	}

	remaining, err := fx.claimDue(ctx, fx.repo, "pod-after-exhaustion", 20, 15*time.Second)
	if err != nil {
		t.Fatalf("post-exhaustion ClaimDue() error = %v", err)
	}
	if len(remaining) != 0 {
		t.Errorf("post-exhaustion ClaimDue() jobs = %d, want 0", len(remaining))
	}
}

func TestConcurrentExpiredLeaseReclaimIsReportedExactlyOnce(t *testing.T) {
	fx := newSchedulingFixture(t)
	expired := fx.seedExpiredLease("pod-crashed")

	type claimResult struct {
		batch store.ClaimBatch
		err   error
	}
	results := make(chan claimResult, 2)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 2; i++ {
		workers.Add(1)
		go func(index int) {
			defer workers.Done()
			<-start
			batch, err := fx.claimDueWithMetadata(context.Background(), fx.repos[index], fmt.Sprintf("survivor-%d", index), 1, 15*time.Second)
			results <- claimResult{batch: batch, err: err}
		}(i)
	}
	close(start)
	workers.Wait()
	close(results)

	claimed := 0
	reclaims := 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("ClaimDueWithMetadata() error = %v", result.err)
		}
		claimed += len(result.batch.Jobs)
		reclaims += result.batch.ExpiredLeaseReclaims
		for _, job := range result.batch.Jobs {
			if job.EndpointID != expired.ID {
				t.Errorf("claimed endpoint = %s, want expired endpoint %s", job.EndpointID, expired.ID)
			}
		}
	}
	if claimed != 1 || reclaims != 1 {
		t.Fatalf("concurrent reclaim totals = jobs %d, expired reclaims %d; want 1, 1", claimed, reclaims)
	}
}

func TestSchedulerSnapshotReturnsAuthoritativeCountsOldestAndZeroTransition(t *testing.T) {
	fx := newSchedulingFixture(t)
	now := fx.databaseNow().Truncate(time.Microsecond)
	oldest := now.Add(-2 * time.Minute)
	fx.seedScheduledEndpoint(uuid.New(), oldest, true, 30, domain.HealthUnknown)
	for i := 0; i < 6; i++ {
		fx.seedScheduledEndpoint(uuid.New(), oldest.Add(time.Duration(i+1)*time.Second), true, 30, domain.HealthUnknown)
	}
	fx.seedExpiredLease("pod-crashed")
	fx.seedActiveLease("pod-active")
	fx.seedScheduledEndpoint(uuid.New(), now.Add(time.Hour), true, 30, domain.HealthUnknown)
	fx.seedScheduledEndpoint(uuid.New(), now.Add(-time.Minute), false, 30, domain.HealthUnknown)

	snapshot, err := fx.schedulerSnapshot(context.Background())
	if err != nil {
		t.Fatalf("SchedulerSnapshot() error = %v", err)
	}
	if snapshot.EnabledEndpoints != 10 || snapshot.DueEndpoints != 8 {
		t.Fatalf("SchedulerSnapshot() counts = enabled %d, due %d; want 10, 8", snapshot.EnabledEndpoints, snapshot.DueEndpoints)
	}
	if snapshot.OldestDueAt == nil || !snapshot.OldestDueAt.Equal(oldest) || snapshot.OldestDueAt.Location() != time.UTC {
		t.Fatalf("SchedulerSnapshot() oldest due = %v, want %v UTC", snapshot.OldestDueAt, oldest)
	}

	if _, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints
		SET enabled = false, disabled_at = now(),
			lease_owner = NULL, lease_token = NULL, lease_until = NULL`); err != nil {
		t.Fatalf("disable snapshot endpoints: %v", err)
	}
	snapshot, err = fx.schedulerSnapshot(context.Background())
	if err != nil {
		t.Fatalf("zero SchedulerSnapshot() error = %v", err)
	}
	if snapshot.EnabledEndpoints != 0 || snapshot.DueEndpoints != 0 || snapshot.OldestDueAt != nil {
		t.Fatalf("zero SchedulerSnapshot() = %#v, want all zero/nil", snapshot)
	}
}

func TestClaimDueReturnsOrderedEndpointFieldsAndDatabaseLeaseTimes(t *testing.T) {
	fx := newSchedulingFixture(t)
	base := fx.databaseNow().Add(-2 * time.Minute).Truncate(time.Microsecond)
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000003"),
		uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		uuid.MustParse("00000000-0000-0000-0000-000000000002"),
	}
	fx.seedScheduledEndpoint(ids[0], base.Add(time.Second), true, 31, domain.HealthUnknown)
	first := fx.seedScheduledEndpoint(ids[1], base, true, 32, domain.HealthUnknown)
	second := fx.seedScheduledEndpoint(ids[2], base, true, 33, domain.HealthUnknown)
	before := fx.databaseNow()

	jobs, err := fx.claimDue(context.Background(), fx.repo, "pod-exact", 3, 15*time.Second)
	after := fx.databaseNow()
	if err != nil {
		t.Fatalf("ClaimDue() error = %v", err)
	}
	if len(jobs) != 3 {
		t.Fatalf("ClaimDue() jobs = %d, want 3", len(jobs))
	}
	wantOrder := []uuid.UUID{first.ID, second.ID, ids[0]}
	for i, job := range jobs {
		if job.EndpointID != wantOrder[i] {
			t.Errorf("ClaimDue() job[%d].EndpointID = %s, want %s", i, job.EndpointID, wantOrder[i])
		}
		endpoint := fx.getEndpoint(job.EndpointID)
		if job.URL != endpoint.URL || job.ExpectedStatusCode != endpoint.ExpectedStatusCode || job.IntervalSeconds != endpoint.IntervalSeconds {
			t.Errorf("ClaimDue() job[%d] endpoint fields = %#v, endpoint = %#v", i, job, endpoint)
		}
		if !job.ScheduledFor.Equal(map[uuid.UUID]time.Time{ids[0]: base.Add(time.Second), ids[1]: base, ids[2]: base}[job.EndpointID]) {
			t.Errorf("ClaimDue() job[%d].ScheduledFor = %v", i, job.ScheduledFor)
		}
		if job.LeaseOwner != "pod-exact" || job.LeaseToken == uuid.Nil {
			t.Errorf("ClaimDue() job[%d] owner/token = (%q, %s)", i, job.LeaseOwner, job.LeaseToken)
		}
		if job.ScheduledFor.Location() != time.UTC || job.LeaseUntil.Location() != time.UTC {
			t.Errorf("ClaimDue() job[%d] timestamps not UTC: (%v, %v)", i, job.ScheduledFor.Location(), job.LeaseUntil.Location())
		}
		if job.LeaseUntil.Before(before.Add(15*time.Second)) || job.LeaseUntil.After(after.Add(15*time.Second)) {
			t.Errorf("ClaimDue() job[%d].LeaseUntil = %v, want between %v and %v", i, job.LeaseUntil, before.Add(15*time.Second), after.Add(15*time.Second))
		}
	}
}

func TestClaimDueHonorsEligibilityAndLeavesActiveLeaseUntouched(t *testing.T) {
	fx := newSchedulingFixture(t)
	now := fx.databaseNow().Truncate(time.Microsecond)
	disabled := fx.seedScheduledEndpoint(uuid.New(), now.Add(-time.Minute), false, 30, domain.HealthUnknown)
	future := fx.seedScheduledEndpoint(uuid.New(), now.Add(time.Hour), true, 30, domain.HealthUnknown)
	active := fx.seedActiveLease("pod-active")
	activeLease := fx.currentLease(active.ID)
	expired := fx.seedExpiredLease("pod-expired")
	clear := fx.seedDueEndpoints(1, 30)[0]

	jobs, err := fx.claimDue(context.Background(), fx.repo, "pod-new", 10, 15*time.Second)
	if err != nil {
		t.Fatalf("ClaimDue() error = %v", err)
	}
	got := make(map[uuid.UUID]domain.CheckJob, len(jobs))
	for _, job := range jobs {
		got[job.EndpointID] = job
	}
	if len(got) != 2 {
		t.Fatalf("ClaimDue() unique jobs = %d, want expired and clear rows", len(got))
	}
	if _, ok := got[expired.ID]; !ok {
		t.Errorf("expired endpoint %s was not reclaimed", expired.ID)
	}
	if _, ok := got[clear.ID]; !ok {
		t.Errorf("unleased due endpoint %s was not claimed", clear.ID)
	}
	for _, id := range []uuid.UUID{disabled.ID, future.ID, active.ID} {
		if _, ok := got[id]; ok {
			t.Errorf("ineligible endpoint %s was claimed", id)
		}
	}
	if expired.LeaseToken == nil || got[expired.ID].LeaseToken == *expired.LeaseToken || got[expired.ID].LeaseOwner != "pod-new" {
		t.Errorf("expired lease was not replaced: old %#v, job %#v", expired.LeaseToken, got[expired.ID])
	}
	if lease := fx.currentLease(active.ID); !reflect.DeepEqual(lease, activeLease) {
		t.Errorf("active lease changed from %#v to %#v", activeLease, lease)
	}
}

func TestClaimDueSkipsRowsLockedByAnotherTransaction(t *testing.T) {
	fx := newSchedulingFixture(t)
	first := fx.seedDueEndpoints(1, 30)[0]
	second := fx.seedDueEndpoints(1, 30)[0]
	tx, err := fx.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin lock transaction: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var locked uuid.UUID
	if err := tx.QueryRowContext(context.Background(), `SELECT id FROM endpoints WHERE id = $1 FOR UPDATE`, first.ID).Scan(&locked); err != nil {
		t.Fatalf("lock due endpoint: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	jobs, err := fx.claimDue(ctx, fx.repo, "pod-skip", 2, 15*time.Second)
	if err != nil {
		t.Fatalf("ClaimDue() error = %v", err)
	}
	if len(jobs) != 1 || jobs[0].EndpointID != second.ID {
		t.Errorf("ClaimDue() jobs = %#v, want only unlocked endpoint %s", jobs, second.ID)
	}
	if lease := fx.currentLease(first.ID); lease.owner != nil || lease.token != nil || lease.until != nil {
		t.Errorf("locked endpoint lease changed: %#v", lease)
	}
}

func TestClaimDueValidatesInputsWithoutMutation(t *testing.T) {
	tests := []struct {
		name     string
		owner    string
		count    int
		duration time.Duration
	}{
		{name: "empty owner", owner: "", count: 1, duration: 15 * time.Second},
		{name: "blank owner", owner: "\u2003\t", count: 1, duration: 15 * time.Second},
		{name: "zero count", owner: "pod", count: 0, duration: 15 * time.Second},
		{name: "negative count", owner: "pod", count: -1, duration: 15 * time.Second},
		{name: "zero duration", owner: "pod", count: 1, duration: 0},
		{name: "negative duration", owner: "pod", count: 1, duration: -time.Second},
		{name: "subsecond duration", owner: "pod", count: 1, duration: 500 * time.Millisecond},
		{name: "fractional duration", owner: "pod", count: 1, duration: time.Second + time.Nanosecond},
		{name: "maximum duration with fractional overflow edge", owner: "pod", count: 1, duration: time.Duration(math.MaxInt64)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newSchedulingFixture(t)
			endpoint := fx.seedDueEndpoints(1, 30)[0]
			jobs, err := fx.claimDue(context.Background(), fx.repo, tt.owner, tt.count, tt.duration)
			if err == nil {
				t.Fatalf("ClaimDue() error = nil, jobs = %#v", jobs)
			}
			if lease := fx.currentLease(endpoint.ID); lease.owner != nil || lease.token != nil || lease.until != nil {
				t.Errorf("invalid ClaimDue() mutated lease: %#v", lease)
			}
		})
	}
}

func TestLateCompletionReturnsLeaseLostWithoutMutation(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-a")
	before := fx.getEndpoint(job.EndpointID)
	fx.replaceLease(job.EndpointID, "pod-b", uuid.New(), 15*time.Second)
	replaced := fx.getEndpoint(job.EndpointID)

	err := fx.completeCheck(context.Background(), job, healthyResult(200, 50*time.Millisecond))

	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("CompleteCheck() error = %v, want ErrLeaseLost", err)
	}
	if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
		t.Error("late completion persisted a result or transition")
	}
	if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, replaced) {
		t.Errorf("late completion mutated endpoint from %#v to %#v (original %#v)", replaced, got, before)
	}
}

func TestLateCompletionBlockedPastExpiryReturnsLeaseLost(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-a")
	tx, err := fx.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("begin lease-expiry barrier: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var leaseUntil time.Time
	if err := tx.QueryRowContext(context.Background(), `
		UPDATE endpoints
		SET lease_until = clock_timestamp() + interval '250 milliseconds'
		WHERE id = $1
		RETURNING lease_until`, job.EndpointID).Scan(&leaseUntil); err != nil {
		t.Fatalf("shorten locked lease: %v", err)
	}

	completed := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		completer, ok := any(fx.repos[1]).(completeCheckRepository)
		if !ok {
			completed <- errors.New("CompleteCheck is not implemented")
			return
		}
		completed <- completer.CompleteCheck(ctx, job, healthyResult(200, time.Millisecond))
	}()

	fx.waitForCompletionLockWaiter(fx.apps[1])
	fx.waitForDatabaseTime(leaseUntil)
	if err := tx.Commit(); err != nil {
		t.Fatalf("release expired lease barrier: %v", err)
	}
	err = receiveWithin(t, completed)
	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("post-wait CompleteCheck() error = %v, want ErrLeaseLost", err)
	}
	if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
		t.Error("post-expiry completion persisted a result or transition")
	}
	lease := fx.currentLease(job.EndpointID)
	if lease.owner == nil || *lease.owner != job.LeaseOwner || lease.token == nil || *lease.token != job.LeaseToken || lease.until == nil || !lease.until.Equal(leaseUntil) {
		t.Errorf("post-expiry completion mutated lease: %#v", lease)
	}
}

func TestCompletionCreatesOneAuthoritativeResult(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-a")
	result := healthyResult(200, 50*time.Millisecond)
	if err := fx.completeCheck(context.Background(), job, result); err != nil {
		t.Fatalf("first CompleteCheck() error = %v", err)
	}

	err := fx.completeCheck(context.Background(), job, result)

	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("replayed CompleteCheck() error = %v, want ErrLeaseLost", err)
	}
	if count := fx.resultCount(job.EndpointID, job.ScheduledFor); count != 1 {
		t.Errorf("authoritative result count = %d, want 1", count)
	}
}

func TestConcurrentAuthoritativeCompletionPersistsExactlyOnce(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-a")
	result := healthyResult(200, 25*time.Millisecond)

	errs := make(chan error, 2)
	start := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(repositoryIndex int) {
			defer wg.Done()
			<-start
			completer, ok := any(fx.repos[repositoryIndex]).(completeCheckRepository)
			if !ok {
				errs <- errors.New("CompleteCheck is not implemented")
				return
			}
			errs <- completer.CompleteCheck(ctx, job, result)
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	var succeeded, leaseLost int
	for err := range errs {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, domain.ErrLeaseLost):
			leaseLost++
		default:
			t.Fatalf("concurrent CompleteCheck() error = %v", err)
		}
	}
	if succeeded != 1 || leaseLost != 1 {
		t.Errorf("concurrent completions = %d success, %d lease lost; want 1 and 1", succeeded, leaseLost)
	}
	if count := fx.resultCount(job.EndpointID, job.ScheduledFor); count != 1 {
		t.Errorf("authoritative result count = %d, want 1", count)
	}
}

func TestCompletionUsesScheduledTimeWithoutDriftAndClearsLease(t *testing.T) {
	fx := newSchedulingFixture(t)
	scheduled := fx.databaseNow().Add(-time.Minute).Truncate(time.Microsecond)
	job := fx.claimAt("pod-a", scheduled, 30)
	checkedAt := scheduled.Add(4 * time.Second)
	result := healthyResultAt(checkedAt, 200, 4*time.Second)

	if err := fx.completeCheck(context.Background(), job, result); err != nil {
		t.Fatalf("CompleteCheck() error = %v", err)
	}

	endpoint := fx.getEndpoint(job.EndpointID)
	if !endpoint.NextCheckAt.Equal(scheduled.Add(30 * time.Second)) {
		t.Errorf("NextCheckAt = %v, want %v", endpoint.NextCheckAt, scheduled.Add(30*time.Second))
	}
	if endpoint.LastCheckedAt == nil || !endpoint.LastCheckedAt.Equal(checkedAt) || endpoint.CurrentState != domain.HealthHealthy {
		t.Errorf("endpoint state/last check = (%q, %v), want (healthy, %v)", endpoint.CurrentState, endpoint.LastCheckedAt, checkedAt)
	}
	if endpoint.LeaseOwner != nil || endpoint.LeaseToken != nil || endpoint.LeaseUntil != nil {
		t.Errorf("completed endpoint lease tuple = (%v, %v, %v), want nil", endpoint.LeaseOwner, endpoint.LeaseToken, endpoint.LeaseUntil)
	}
	persisted := fx.readResult(job.EndpointID, job.ScheduledFor)
	if !persisted.checkedAt.Equal(checkedAt) || persisted.latencyMS != 4000 || persisted.state != domain.HealthHealthy || persisted.statusCode == nil || *persisted.statusCode != 200 || persisted.errorType != "" {
		t.Errorf("persisted result = %#v", persisted)
	}
}

func TestCompletionCreatesTransitionsOnlyWhenStateChanges(t *testing.T) {
	tests := []struct {
		name      string
		from, to  domain.HealthState
		wantCount int
		status    *int
		errorType string
	}{
		{name: "unknown to healthy", from: domain.HealthUnknown, to: domain.HealthHealthy, wantCount: 1, status: intPointer(200)},
		{name: "unknown to unhealthy", from: domain.HealthUnknown, to: domain.HealthUnhealthy, wantCount: 1, errorType: "timeout"},
		{name: "healthy to unhealthy", from: domain.HealthHealthy, to: domain.HealthUnhealthy, wantCount: 1, status: intPointer(503), errorType: "none"},
		{name: "healthy no-op", from: domain.HealthHealthy, to: domain.HealthHealthy, wantCount: 0, status: intPointer(200)},
		{name: "unhealthy no-op", from: domain.HealthUnhealthy, to: domain.HealthUnhealthy, wantCount: 0, errorType: "timeout"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newSchedulingFixture(t)
			scheduled := fx.databaseNow().Add(-time.Minute).Truncate(time.Microsecond)
			endpoint := fx.seedScheduledEndpoint(uuid.New(), scheduled, true, 30, tt.from)
			jobs, err := fx.claimDue(context.Background(), fx.repo, "pod-transition", 1, 15*time.Second)
			if err != nil || len(jobs) != 1 {
				t.Fatalf("ClaimDue() jobs/error = (%d, %v)", len(jobs), err)
			}
			checkedAt := scheduled.Add(2 * time.Second)
			result := domain.CheckResult{CheckedAt: checkedAt, StatusCode: tt.status, Latency: 20 * time.Millisecond, State: tt.to, ErrorType: tt.errorType}
			if err := fx.completeCheck(context.Background(), jobs[0], result); err != nil {
				t.Fatalf("CompleteCheck() error = %v", err)
			}
			if count := fx.transitionCount(endpoint.ID, scheduled); count != tt.wantCount {
				t.Fatalf("transition count = %d, want %d", count, tt.wantCount)
			}
			if tt.wantCount == 1 {
				transition := fx.readTransition(endpoint.ID, scheduled)
				if transition.fromState != tt.from || transition.toState != tt.to || !transition.scheduledFor.Equal(scheduled) || !transition.transitionedAt.Equal(checkedAt) {
					t.Errorf("transition = %#v, want %q -> %q at %v", transition, tt.from, tt.to, checkedAt)
				}
			}
		})
	}
}

func TestCompletionPreservesNullableStatusAndErrorType(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-error")
	checkedAt := job.ScheduledFor.Add(time.Second)
	result := domain.CheckResult{
		CheckedAt:  checkedAt,
		StatusCode: nil,
		Latency:    1234 * time.Microsecond,
		State:      domain.HealthUnhealthy,
		ErrorType:  "timeout",
	}
	if err := fx.completeCheck(context.Background(), job, result); err != nil {
		t.Fatalf("CompleteCheck() error = %v", err)
	}
	persisted := fx.readResult(job.EndpointID, job.ScheduledFor)
	if persisted.statusCode != nil || persisted.errorType != "timeout" || persisted.latencyMS != 1 {
		t.Errorf("persisted nullable result = %#v, want nil status, timeout, 1ms", persisted)
	}
}

func TestCompletionFencesMismatchExpiryDisableAndDeleteWithoutMutation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*schedulingFixture, *domain.CheckJob)
	}{
		{name: "wrong owner", mutate: func(_ *schedulingFixture, job *domain.CheckJob) { job.LeaseOwner = "pod-other" }},
		{name: "wrong token", mutate: func(_ *schedulingFixture, job *domain.CheckJob) { job.LeaseToken = uuid.New() }},
		{name: "wrong scheduled time", mutate: func(_ *schedulingFixture, job *domain.CheckJob) { job.ScheduledFor = job.ScheduledFor.Add(time.Second) }},
		{name: "stale schema-valid interval", mutate: func(_ *schedulingFixture, job *domain.CheckJob) { job.IntervalSeconds = 31 }},
		{name: "expired", mutate: func(fx *schedulingFixture, job *domain.CheckJob) { fx.expireLease(job.EndpointID) }},
		{name: "disabled", mutate: func(fx *schedulingFixture, job *domain.CheckJob) {
			if _, err := fx.repo.DisableEndpoint(context.Background(), job.EndpointID); err != nil {
				fx.t.Fatalf("disable claimed endpoint: %v", err)
			}
		}},
		{name: "deleted", mutate: func(fx *schedulingFixture, job *domain.CheckJob) {
			if _, err := fx.repo.DisableEndpoint(context.Background(), job.EndpointID); err != nil {
				fx.t.Fatalf("disable claimed endpoint: %v", err)
			}
			if err := fx.repo.DeleteEndpoint(context.Background(), job.EndpointID); err != nil {
				fx.t.Fatalf("delete claimed endpoint: %v", err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newSchedulingFixture(t)
			job := fx.claimOne("pod-a")
			tt.mutate(fx, &job)
			var before *domain.Endpoint
			if tt.name != "deleted" {
				endpoint := fx.getEndpoint(job.EndpointID)
				before = &endpoint
			}
			err := fx.completeCheck(context.Background(), job, healthyResult(200, 10*time.Millisecond))
			if !errors.Is(err, domain.ErrLeaseLost) {
				t.Fatalf("CompleteCheck() error = %v, want ErrLeaseLost", err)
			}
			if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
				t.Error("fenced completion persisted a result or transition")
			}
			if before != nil {
				if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, *before) {
					t.Errorf("fenced completion mutated endpoint from %#v to %#v", *before, got)
				}
			}
		})
	}
}

func TestCompletionValidatesInputsBeforeSQLWithoutMutation(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-validation")
	validResult := healthyResultAt(job.ScheduledFor.Add(time.Second), 200, time.Millisecond)

	tests := []struct {
		name   string
		mutate func(*domain.CheckJob, *domain.CheckResult)
	}{
		{name: "nil endpoint ID", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.EndpointID = uuid.Nil }},
		{name: "blank owner", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.LeaseOwner = "\u2003" }},
		{name: "nil token", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.LeaseToken = uuid.Nil }},
		{name: "zero scheduled time", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.ScheduledFor = time.Time{} }},
		{name: "zero lease time", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.LeaseUntil = time.Time{} }},
		{name: "blank URL", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.URL = " " }},
		{name: "invalid expected status", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.ExpectedStatusCode = 99 }},
		{name: "invalid interval", mutate: func(job *domain.CheckJob, _ *domain.CheckResult) { job.IntervalSeconds = 4 }},
		{name: "zero checked time", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.CheckedAt = time.Time{} }},
		{name: "negative latency", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.Latency = -time.Nanosecond }},
		{name: "unknown state", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.State = domain.HealthUnknown }},
		{name: "invalid state", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.State = domain.HealthState("degraded") }},
		{name: "status below range", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.StatusCode = intPointer(99) }},
		{name: "status above range", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.StatusCode = intPointer(600) }},
		{name: "healthy without status", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.StatusCode = nil }},
		{name: "healthy with error", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) { result.ErrorType = "timeout" }},
		{name: "unhealthy without status or error", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) {
			result.State = domain.HealthUnhealthy
			result.StatusCode = nil
		}},
		{name: "unhealthy response without none error", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) {
			result.State = domain.HealthUnhealthy
			result.StatusCode = intPointer(503)
			result.ErrorType = ""
		}},
		{name: "NUL error type", mutate: func(_ *domain.CheckJob, result *domain.CheckResult) {
			result.State = domain.HealthUnhealthy
			result.StatusCode = nil
			result.ErrorType = "time\x00out"
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			badJob, badResult := job, validResult
			tt.mutate(&badJob, &badResult)
			before := fx.getEndpoint(job.EndpointID)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := fx.completeCheck(ctx, badJob, badResult)
			if err == nil || errors.Is(err, context.Canceled) {
				t.Fatalf("invalid CompleteCheck() error = %v, want pre-SQL validation error", err)
			}
			if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
				t.Error("invalid completion persisted a result or transition")
			}
			if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, before) {
				t.Errorf("invalid completion mutated endpoint from %#v to %#v", before, got)
			}
		})
	}
}

func TestCompletionContextCancellationAndConstraintFailureRollBack(t *testing.T) {
	t.Run("canceled context", func(t *testing.T) {
		fx := newSchedulingFixture(t)
		job := fx.claimOne("pod-canceled")
		before := fx.getEndpoint(job.EndpointID)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := fx.completeCheck(ctx, job, healthyResult(200, time.Millisecond))
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CompleteCheck() error = %v, want context.Canceled", err)
		}
		if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
			t.Error("canceled completion persisted a result or transition")
		}
		if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, before) {
			t.Errorf("canceled completion mutated endpoint from %#v to %#v", before, got)
		}
	})

	t.Run("constraint failure", func(t *testing.T) {
		fx := newSchedulingFixture(t)
		job := fx.claimOne("pod-constraint")
		before := fx.getEndpoint(job.EndpointID)
		if _, err := fx.db.Exec(`ALTER TABLE check_results ADD CONSTRAINT task5_forced_error CHECK (error_type <> 'forced')`); err != nil {
			t.Fatalf("add forced test constraint: %v", err)
		}
		result := domain.CheckResult{
			CheckedAt: job.ScheduledFor.Add(time.Second),
			Latency:   time.Millisecond,
			State:     domain.HealthUnhealthy,
			ErrorType: "forced",
		}
		err := fx.completeCheck(context.Background(), job, result)
		if err == nil || errors.Is(err, domain.ErrLeaseLost) {
			t.Fatalf("constraint-failing CompleteCheck() error = %v", err)
		}
		if fx.resultCount(job.EndpointID, job.ScheduledFor) != 0 || fx.transitionCount(job.EndpointID, job.ScheduledFor) != 0 {
			t.Error("constraint-failing completion persisted a result or transition")
		}
		if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, before) {
			t.Errorf("constraint-failing completion mutated endpoint from %#v to %#v", before, got)
		}
	})
}

func TestCompletionRejectsPreexistingAuthoritativeResultAndRollsBack(t *testing.T) {
	fx := newSchedulingFixture(t)
	job := fx.claimOne("pod-preexisting")
	before := fx.getEndpoint(job.EndpointID)
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO check_results (
			endpoint_id, scheduled_for, checked_at, status_code,
			latency_ms, state, error_type
		) VALUES ($1, $2, $3, 200, 1, 'healthy', '')`,
		job.EndpointID, job.ScheduledFor, job.ScheduledFor.Add(time.Millisecond))
	if err != nil {
		t.Fatalf("seed authoritative result: %v", err)
	}

	err = fx.completeCheck(context.Background(), job, healthyResult(200, time.Millisecond))

	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("CompleteCheck() error = %v, want ErrLeaseLost", err)
	}
	if count := fx.resultCount(job.EndpointID, job.ScheduledFor); count != 1 {
		t.Errorf("authoritative result count = %d, want 1", count)
	}
	if got := fx.getEndpoint(job.EndpointID); !reflect.DeepEqual(got, before) {
		t.Errorf("conflicting completion mutated endpoint from %#v to %#v", before, got)
	}
}

func healthyResult(statusCode int, latency time.Duration) domain.CheckResult {
	return healthyResultAt(time.Date(2026, 8, 15, 10, 0, 1, 0, time.UTC), statusCode, latency)
}

func healthyResultAt(checkedAt time.Time, statusCode int, latency time.Duration) domain.CheckResult {
	return domain.CheckResult{
		CheckedAt:  checkedAt.UTC(),
		StatusCode: intPointer(statusCode),
		Latency:    latency,
		State:      domain.HealthHealthy,
		ErrorType:  "",
	}
}

func intPointer(value int) *int { return &value }

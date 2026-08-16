//go:build integration

package integration

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"github.com/sudheerpailu/health-check-service/internal/store/postgres"
)

type endpointRepositoryFixture struct {
	t    *testing.T
	db   *sql.DB
	repo *postgres.Repository
	app  string
}

type schedulingFixture struct {
	t     *testing.T
	db    *sql.DB
	repo  *postgres.Repository
	repos []*postgres.Repository
	apps  []string
}

type claimDueRepository interface {
	ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error)
}

type claimDueMetadataRepository interface {
	ClaimDueWithMetadata(context.Context, string, int, time.Duration) (store.ClaimBatch, error)
}

type schedulerSnapshotRepository interface {
	SchedulerSnapshot(context.Context) (store.SchedulerSnapshot, error)
}

type completeCheckRepository interface {
	CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error
}

type leaseSnapshot struct {
	owner *string
	token *uuid.UUID
	until *time.Time
}

type persistedResult struct {
	checkedAt  time.Time
	statusCode *int
	latencyMS  int64
	state      domain.HealthState
	errorType  string
}

type persistedTransition struct {
	scheduledFor   time.Time
	transitionedAt time.Time
	fromState      domain.HealthState
	toState        domain.HealthState
}

func newSchedulingFixture(t *testing.T) *schedulingFixture {
	t.Helper()

	db, databaseURL := OpenCleanDatabaseURL(t)
	ApplyNumberedSQLScripts(t, db, filepath.Join("..", "..", "migrations"))

	fx := &schedulingFixture{t: t, db: db}
	t.Cleanup(func() {
		for i := len(fx.repos) - 1; i >= 0; i-- {
			if err := fx.repos[i].Close(); err != nil {
				t.Errorf("close scheduling repository %d: %v", i, err)
			}
		}
	})
	for i := 0; i < 5; i++ {
		parsedURL, err := url.Parse(databaseURL)
		if err != nil {
			t.Fatalf("parse isolated scheduling repository URL: %v", err)
		}
		query := parsedURL.Query()
		app := "hc_task5_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		query.Set("application_name", app)
		parsedURL.RawQuery = query.Encode()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		repository, err := postgres.Open(ctx, struct {
			URL                                    string
			MaxOpenConnections, MaxIdleConnections int
		}{
			URL:                parsedURL.String(),
			MaxOpenConnections: 1,
			MaxIdleConnections: 1,
		})
		cancel()
		if err != nil {
			t.Fatalf("open scheduling repository %d: %v", i, err)
		}
		fx.repos = append(fx.repos, repository)
		fx.apps = append(fx.apps, app)
	}
	fx.repo = fx.repos[0]
	return fx
}

func (fx *schedulingFixture) claimDue(ctx context.Context, repository *postgres.Repository, owner string, count int, leaseDuration time.Duration) ([]domain.CheckJob, error) {
	fx.t.Helper()
	claimer, ok := any(repository).(claimDueRepository)
	if !ok {
		return nil, errors.New("ClaimDue is not implemented")
	}
	return claimer.ClaimDue(ctx, owner, count, leaseDuration)
}

func (fx *schedulingFixture) claimDueWithMetadata(ctx context.Context, repository *postgres.Repository, owner string, count int, leaseDuration time.Duration) (store.ClaimBatch, error) {
	fx.t.Helper()
	claimer, ok := any(repository).(claimDueMetadataRepository)
	if !ok {
		return store.ClaimBatch{}, errors.New("ClaimDueWithMetadata is not implemented")
	}
	return claimer.ClaimDueWithMetadata(ctx, owner, count, leaseDuration)
}

func (fx *schedulingFixture) schedulerSnapshot(ctx context.Context) (store.SchedulerSnapshot, error) {
	fx.t.Helper()
	source, ok := any(fx.repo).(schedulerSnapshotRepository)
	if !ok {
		return store.SchedulerSnapshot{}, errors.New("SchedulerSnapshot is not implemented")
	}
	return source.SchedulerSnapshot(ctx)
}

func (fx *schedulingFixture) completeCheck(ctx context.Context, job domain.CheckJob, result domain.CheckResult) error {
	fx.t.Helper()
	completer, ok := any(fx.repo).(completeCheckRepository)
	if !ok {
		return errors.New("CompleteCheck is not implemented")
	}
	return completer.CompleteCheck(ctx, job, result)
}

func (fx *schedulingFixture) seedDueEndpoints(count, intervalSeconds int) []domain.Endpoint {
	fx.t.Helper()
	if count < 0 {
		fx.t.Fatalf("negative due endpoint count: %d", count)
	}

	scheduledFor := fx.databaseNow().Add(-time.Minute).Truncate(time.Microsecond)
	endpoints := make([]domain.Endpoint, 0, count)
	for i := 0; i < count; i++ {
		endpoints = append(endpoints, fx.seedScheduledEndpoint(uuid.New(), scheduledFor, true, intervalSeconds, domain.HealthUnknown))
	}
	return endpoints
}

func (fx *schedulingFixture) seedScheduledEndpoint(id uuid.UUID, scheduledFor time.Time, enabled bool, intervalSeconds int, state domain.HealthState) domain.Endpoint {
	fx.t.Helper()
	endpointURL := "https://" + id.String() + ".scheduling.example/health"
	var disabledAt any
	if !enabled {
		disabledAt = scheduledFor.Add(-time.Second)
	}
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO endpoints (
			id, name, url, normalized_url, interval_seconds,
			expected_status_code, enabled, disabled_at, current_state,
			next_check_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 204, $6, $7, $8, $9, $10, $10)`,
		id, "scheduled fixture", endpointURL, endpointURL, intervalSeconds,
		enabled, disabledAt, state, scheduledFor.UTC(), scheduledFor.Add(-time.Hour).UTC(),
	)
	if err != nil {
		fx.t.Fatalf("seed scheduled endpoint: %v", err)
	}
	return fx.getEndpoint(id)
}

func (fx *schedulingFixture) seedExpiredLease(owner string) domain.Endpoint {
	fx.t.Helper()
	endpoint := fx.seedDueEndpoints(1, 30)[0]
	token := uuid.New()
	_, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints
		SET lease_owner = $2, lease_token = $3,
			lease_until = now() - interval '1 second'
		WHERE id = $1`, endpoint.ID, owner, token)
	if err != nil {
		fx.t.Fatalf("seed expired lease: %v", err)
	}
	return fx.getEndpoint(endpoint.ID)
}

func (fx *schedulingFixture) seedActiveLease(owner string) domain.Endpoint {
	fx.t.Helper()
	endpoint := fx.seedDueEndpoints(1, 30)[0]
	fx.replaceLease(endpoint.ID, owner, uuid.New(), 15*time.Second)
	return fx.getEndpoint(endpoint.ID)
}

func (fx *schedulingFixture) claimOne(owner string) domain.CheckJob {
	fx.t.Helper()
	fx.seedDueEndpoints(1, 30)
	jobs, err := fx.claimDue(context.Background(), fx.repo, owner, 1, 15*time.Second)
	if err != nil {
		fx.t.Fatalf("claim one endpoint: %v", err)
	}
	if len(jobs) != 1 {
		fx.t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func (fx *schedulingFixture) claimAt(owner string, scheduledFor time.Time, intervalSeconds int) domain.CheckJob {
	fx.t.Helper()
	fx.seedScheduledEndpoint(uuid.New(), scheduledFor.UTC(), true, intervalSeconds, domain.HealthUnknown)
	jobs, err := fx.claimDue(context.Background(), fx.repo, owner, 1, 15*time.Second)
	if err != nil {
		fx.t.Fatalf("claim scheduled endpoint: %v", err)
	}
	if len(jobs) != 1 {
		fx.t.Fatalf("claimed %d scheduled jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func (fx *schedulingFixture) replaceLease(endpointID uuid.UUID, owner string, token uuid.UUID, duration time.Duration) {
	fx.t.Helper()
	seconds := int64(duration / time.Second)
	result, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints
		SET lease_owner = $2, lease_token = $3,
			lease_until = now() + make_interval(secs => $4)
		WHERE id = $1`, endpointID, owner, token, seconds)
	if err != nil {
		fx.t.Fatalf("replace lease: %v", err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 1 {
		fx.t.Fatalf("replace lease affected %d rows, error %v", affected, err)
	}
}

func (fx *schedulingFixture) expireLease(endpointID uuid.UUID) {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints SET lease_until = now() - interval '1 second' WHERE id = $1`, endpointID)
	if err != nil {
		fx.t.Fatalf("expire lease: %v", err)
	}
}

func (fx *schedulingFixture) currentLease(endpointID uuid.UUID) leaseSnapshot {
	fx.t.Helper()
	var lease leaseSnapshot
	if err := fx.db.QueryRowContext(context.Background(), `
		SELECT lease_owner, lease_token, lease_until FROM endpoints WHERE id = $1`, endpointID).
		Scan(&lease.owner, &lease.token, &lease.until); err != nil {
		fx.t.Fatalf("read current lease: %v", err)
	}
	if lease.until != nil {
		utc := lease.until.UTC()
		lease.until = &utc
	}
	return lease
}

func (fx *schedulingFixture) currentLeaseToken(endpointID uuid.UUID) *uuid.UUID {
	fx.t.Helper()
	return fx.currentLease(endpointID).token
}

func (fx *schedulingFixture) resultCount(endpointID uuid.UUID, scheduledFor time.Time) int {
	fx.t.Helper()
	var count int
	if err := fx.db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM check_results
		WHERE endpoint_id = $1 AND scheduled_for = $2`, endpointID, scheduledFor.UTC()).Scan(&count); err != nil {
		fx.t.Fatalf("count scheduled results: %v", err)
	}
	return count
}

func (fx *schedulingFixture) transitionCount(endpointID uuid.UUID, scheduledFor time.Time) int {
	fx.t.Helper()
	var count int
	if err := fx.db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM state_transitions
		WHERE endpoint_id = $1 AND scheduled_for = $2`, endpointID, scheduledFor.UTC()).Scan(&count); err != nil {
		fx.t.Fatalf("count scheduled transitions: %v", err)
	}
	return count
}

func (fx *schedulingFixture) getEndpoint(endpointID uuid.UUID) domain.Endpoint {
	fx.t.Helper()
	endpoint, err := fx.repo.GetEndpoint(context.Background(), endpointID)
	if err != nil {
		fx.t.Fatalf("get scheduling endpoint: %v", err)
	}
	return endpoint
}

func (fx *schedulingFixture) readResult(endpointID uuid.UUID, scheduledFor time.Time) persistedResult {
	fx.t.Helper()
	var result persistedResult
	if err := fx.db.QueryRowContext(context.Background(), `
		SELECT checked_at, status_code, latency_ms, state, error_type
		FROM check_results WHERE endpoint_id = $1 AND scheduled_for = $2`,
		endpointID, scheduledFor.UTC(),
	).Scan(&result.checkedAt, &result.statusCode, &result.latencyMS, &result.state, &result.errorType); err != nil {
		fx.t.Fatalf("read persisted result: %v", err)
	}
	result.checkedAt = result.checkedAt.UTC()
	return result
}

func (fx *schedulingFixture) readTransition(endpointID uuid.UUID, scheduledFor time.Time) persistedTransition {
	fx.t.Helper()
	var transition persistedTransition
	if err := fx.db.QueryRowContext(context.Background(), `
		SELECT scheduled_for, transitioned_at, from_state, to_state
		FROM state_transitions WHERE endpoint_id = $1 AND scheduled_for = $2`,
		endpointID, scheduledFor.UTC(),
	).Scan(
		&transition.scheduledFor, &transition.transitionedAt,
		&transition.fromState, &transition.toState,
	); err != nil {
		fx.t.Fatalf("read persisted transition: %v", err)
	}
	transition.scheduledFor = transition.scheduledFor.UTC()
	transition.transitionedAt = transition.transitionedAt.UTC()
	return transition
}

func (fx *schedulingFixture) databaseNow() time.Time {
	fx.t.Helper()
	var now time.Time
	if err := fx.db.QueryRowContext(context.Background(), `SELECT now()`).Scan(&now); err != nil {
		fx.t.Fatalf("read scheduling PostgreSQL clock: %v", err)
	}
	return now.UTC()
}

func (fx *schedulingFixture) waitForCompletionLockWaiter(applicationName string) {
	fx.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		var waiting bool
		err := fx.db.QueryRowContext(ctx, `
			SELECT EXISTS (
				SELECT 1
				FROM pg_catalog.pg_stat_activity
				WHERE application_name = $1
				  AND wait_event_type = 'Lock'
			)`, applicationName).Scan(&waiting)
		if err != nil {
			fx.t.Fatalf("inspect completion lock waiter: %v", err)
		}
		if waiting {
			return
		}

		select {
		case <-ctx.Done():
			fx.t.Fatalf("completion did not wait for endpoint lock: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func (fx *schedulingFixture) waitForDatabaseTime(target time.Time) {
	fx.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		var reached bool
		if err := fx.db.QueryRowContext(ctx, `SELECT clock_timestamp() >= $1`, target.UTC()).Scan(&reached); err != nil {
			fx.t.Fatalf("compare PostgreSQL clock: %v", err)
		}
		if reached {
			return
		}

		select {
		case <-ctx.Done():
			fx.t.Fatalf("PostgreSQL clock did not reach %v: %v", target, ctx.Err())
		case <-ticker.C:
		}
	}
}

func newEndpointRepositoryFixture(t *testing.T) *endpointRepositoryFixture {
	t.Helper()

	db, databaseURL := OpenCleanDatabaseURL(t)
	ApplyNumberedSQLScripts(t, db, filepath.Join("..", "..", "migrations"))
	app := "hc_task4_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	parsedURL, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatalf("parse isolated repository URL: %v", err)
	}
	query := parsedURL.Query()
	query.Set("application_name", app)
	parsedURL.RawQuery = query.Encode()
	databaseURL = parsedURL.String()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	repository, err := postgres.Open(ctx, struct {
		URL                                    string
		MaxOpenConnections, MaxIdleConnections int
	}{
		URL:                databaseURL,
		MaxOpenConnections: 5,
		MaxIdleConnections: 2,
	})
	if err != nil {
		t.Fatalf("open endpoint repository: %v", err)
	}
	t.Cleanup(func() {
		if err := repository.Close(); err != nil {
			t.Errorf("close endpoint repository: %v", err)
		}
	})

	return &endpointRepositoryFixture{t: t, db: db, repo: repository, app: app}
}

func (fx *endpointRepositoryFixture) seedEndpoint(enabled bool) domain.Endpoint {
	fx.t.Helper()
	return fx.seedEndpointWithState(enabled, domain.HealthUnknown, time.Time{})
}

func (fx *endpointRepositoryFixture) seedEndpointWithState(enabled bool, state domain.HealthState, checkedAt time.Time) domain.Endpoint {
	fx.t.Helper()
	return fx.seedEndpointRecord(uuid.New(), time.Date(2026, 8, 15, 9, 0, 0, 0, time.UTC), enabled, state, checkedAt)
}

func (fx *endpointRepositoryFixture) seedEndpointAt(id uuid.UUID, createdAt time.Time) domain.Endpoint {
	fx.t.Helper()
	return fx.seedEndpointRecord(id, createdAt.UTC(), true, domain.HealthUnknown, time.Time{})
}

func (fx *endpointRepositoryFixture) seedEndpointRecord(id uuid.UUID, createdAt time.Time, enabled bool, state domain.HealthState, checkedAt time.Time) domain.Endpoint {
	fx.t.Helper()

	url := "https://" + id.String() + ".example.com/health"
	var disabledAt any
	if !enabled {
		disabled := createdAt.Add(time.Minute)
		disabledAt = disabled
	}
	var lastCheckedAt any
	if !checkedAt.IsZero() {
		lastCheckedAt = checkedAt.UTC()
	}

	var endpoint domain.Endpoint
	err := fx.db.QueryRowContext(context.Background(), `
		INSERT INTO endpoints (
			id, name, url, normalized_url, interval_seconds,
			expected_status_code, enabled, disabled_at, current_state,
			next_check_at, last_checked_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		RETURNING id, name, url, normalized_url, interval_seconds,
			expected_status_code, enabled, disabled_at, current_state,
			next_check_at, last_checked_at, lease_owner, lease_token,
			lease_until, created_at, updated_at`,
		id, "fixture", url, url, 30, 200, enabled, disabledAt, state,
		createdAt.Add(30*time.Second), lastCheckedAt, createdAt, createdAt,
	).Scan(
		&endpoint.ID, &endpoint.Name, &endpoint.URL, &endpoint.NormalizedURL,
		&endpoint.IntervalSeconds, &endpoint.ExpectedStatusCode,
		&endpoint.Enabled, &endpoint.DisabledAt, &endpoint.CurrentState,
		&endpoint.NextCheckAt, &endpoint.LastCheckedAt, &endpoint.LeaseOwner,
		&endpoint.LeaseToken, &endpoint.LeaseUntil, &endpoint.CreatedAt,
		&endpoint.UpdatedAt,
	)
	if err != nil {
		fx.t.Fatalf("seed endpoint: %v", err)
	}
	return endpoint
}

func (fx *endpointRepositoryFixture) seedResult(endpointID uuid.UUID) {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO check_results (
			id, endpoint_id, scheduled_for, checked_at, status_code,
			latency_ms, state, error_type
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		uuid.New(), endpointID,
		time.Date(2026, 8, 15, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 8, 15, 9, 0, 1, 0, time.UTC),
		200, 25, domain.HealthHealthy, "",
	)
	if err != nil {
		fx.t.Fatalf("seed result: %v", err)
	}
}

func (fx *endpointRepositoryFixture) seedTransition(endpointID uuid.UUID) {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO state_transitions (
			id, endpoint_id, scheduled_for, transitioned_at, from_state, to_state
		) VALUES ($1, $2, $3, $4, $5, $6)`,
		uuid.New(), endpointID,
		time.Date(2026, 8, 15, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 8, 15, 9, 0, 1, 0, time.UTC),
		domain.HealthUnknown, domain.HealthHealthy,
	)
	if err != nil {
		fx.t.Fatalf("seed transition: %v", err)
	}
}

func (fx *endpointRepositoryFixture) seedLease(endpointID uuid.UUID, owner string, leaseUntil time.Time) {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints
		SET lease_owner = $2, lease_token = $3, lease_until = $4
		WHERE id = $1`, endpointID, owner, uuid.New(), leaseUntil.UTC())
	if err != nil {
		fx.t.Fatalf("seed lease: %v", err)
	}
}

func (fx *endpointRepositoryFixture) countRows(table string, endpointID uuid.UUID) int {
	fx.t.Helper()

	queries := map[string]string{
		"endpoints":         `SELECT count(*) FROM endpoints WHERE id = $1`,
		"check_results":     `SELECT count(*) FROM check_results WHERE endpoint_id = $1`,
		"state_transitions": `SELECT count(*) FROM state_transitions WHERE endpoint_id = $1`,
	}
	query, ok := queries[table]
	if !ok {
		fx.t.Fatalf("unsupported row-count table %q", table)
	}

	var count int
	if err := fx.db.QueryRowContext(context.Background(), query, endpointID).Scan(&count); err != nil {
		fx.t.Fatalf("count %s rows: %v", table, err)
	}
	return count
}

func (fx *endpointRepositoryFixture) countTransitions(endpointID uuid.UUID) int {
	fx.t.Helper()
	return fx.countRows("state_transitions", endpointID)
}

func (fx *endpointRepositoryFixture) databaseNow() time.Time {
	fx.t.Helper()
	var now time.Time
	if err := fx.db.QueryRowContext(context.Background(), `SELECT now()`).Scan(&now); err != nil {
		fx.t.Fatalf("read PostgreSQL clock: %v", err)
	}
	return now.UTC()
}

func (fx *endpointRepositoryFixture) countAllEndpoints() int {
	fx.t.Helper()
	var count int
	if err := fx.db.QueryRowContext(context.Background(), `SELECT count(*) FROM endpoints`).Scan(&count); err != nil {
		fx.t.Fatalf("count all endpoints: %v", err)
	}
	return count
}

func (fx *endpointRepositoryFixture) lockEndpoint(endpointID uuid.UUID) *sql.Tx {
	fx.t.Helper()
	tx, err := fx.db.BeginTx(context.Background(), nil)
	if err != nil {
		fx.t.Fatalf("begin endpoint lock barrier: %v", err)
	}
	var lockedID uuid.UUID
	if err := tx.QueryRowContext(context.Background(), `SELECT id FROM endpoints WHERE id = $1 FOR UPDATE`, endpointID).Scan(&lockedID); err != nil {
		_ = tx.Rollback()
		fx.t.Fatalf("lock endpoint barrier row: %v", err)
	}
	fx.t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func (fx *endpointRepositoryFixture) waitForRepositoryLockWaiters(want int) {
	fx.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		var count int
		err := fx.db.QueryRowContext(ctx, `
			SELECT count(*)
			FROM pg_catalog.pg_stat_activity
			WHERE application_name = $1
			  AND wait_event_type = 'Lock'`, fx.app).Scan(&count)
		if err != nil {
			fx.t.Fatalf("inspect repository lock waiters: %v", err)
		}
		if count >= want {
			return
		}

		select {
		case <-ctx.Done():
			fx.t.Fatalf("repository lock waiters = %d, want at least %d: %v", count, want, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (fx *endpointRepositoryFixture) setScheduleAndLease(endpointID uuid.UUID, nextCheckAt time.Time, owner string, token uuid.UUID, leaseUntil time.Time) {
	fx.t.Helper()
	result, err := fx.db.ExecContext(context.Background(), `
		UPDATE endpoints
		SET next_check_at = $2, lease_owner = $3, lease_token = $4, lease_until = $5
		WHERE id = $1`, endpointID, nextCheckAt.UTC(), owner, token, leaseUntil.UTC())
	if err != nil {
		fx.t.Fatalf("set endpoint schedule and lease: %v", err)
	}
	if affected, err := result.RowsAffected(); err != nil || affected != 1 {
		fx.t.Fatalf("set endpoint schedule and lease affected %d rows, error %v", affected, err)
	}
}

func receiveWithin[T any](t *testing.T, values <-chan T) T {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case value := <-values:
		return value
	case <-timer.C:
		t.Fatal("timed out waiting for concurrent repository result")
		var zero T
		return zero
	}
}

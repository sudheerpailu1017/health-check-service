package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

const maxClaimCount = math.MaxInt32

// ClaimDue atomically leases up to count enabled, due endpoints. Competing
// repository instances skip rows already locked by another claimant.
func (r *Repository) ClaimDue(ctx context.Context, owner string, count int, leaseDuration time.Duration) ([]domain.CheckJob, error) {
	batch, err := r.ClaimDueWithMetadata(ctx, owner, count, leaseDuration)
	return batch.Jobs, err
}

// ClaimDueWithMetadata preserves the expired-lease fact inside the same
// locking statement that replaces the lease, so competing claimants cannot
// both report the same reclaim.
func (r *Repository) ClaimDueWithMetadata(ctx context.Context, owner string, count int, leaseDuration time.Duration) (store.ClaimBatch, error) {
	leaseSeconds, err := validateClaimInput(owner, count, leaseDuration)
	if err != nil {
		return store.ClaimBatch{}, err
	}

	rows, err := r.db.QueryContext(ctx, `
		WITH due AS (
			SELECT id, next_check_at AS scheduled_for,
				lease_until IS NOT NULL AND lease_until <= now() AS reclaimed_expired
			FROM endpoints
			WHERE enabled = true
			  AND next_check_at <= now()
			  AND (lease_until IS NULL OR lease_until <= now())
			ORDER BY next_check_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE endpoints AS e
			SET lease_owner = $2,
				lease_token = gen_random_uuid(),
				lease_until = now() + make_interval(secs => $3),
				updated_at = now()
			FROM due
			WHERE e.id = due.id
			RETURNING e.id, e.url, e.expected_status_code,
				due.scheduled_for, e.interval_seconds,
				e.lease_owner, e.lease_token, e.lease_until,
				due.reclaimed_expired
		)
		SELECT id, url, expected_status_code, scheduled_for,
			interval_seconds, lease_owner, lease_token, lease_until,
			reclaimed_expired
		FROM claimed
		ORDER BY scheduled_for, id`, count, owner, leaseSeconds)
	if err != nil {
		return store.ClaimBatch{}, fmt.Errorf("claim due endpoints: %w", err)
	}
	defer rows.Close()

	jobs := make([]domain.CheckJob, 0)
	expiredLeaseReclaims := 0
	for rows.Next() {
		var job domain.CheckJob
		var reclaimedExpired bool
		if err := rows.Scan(
			&job.EndpointID, &job.URL, &job.ExpectedStatusCode,
			&job.ScheduledFor, &job.IntervalSeconds, &job.LeaseOwner,
			&job.LeaseToken, &job.LeaseUntil, &reclaimedExpired,
		); err != nil {
			return store.ClaimBatch{}, fmt.Errorf("scan claimed endpoint: %w", err)
		}
		job.ScheduledFor = job.ScheduledFor.UTC()
		job.LeaseUntil = job.LeaseUntil.UTC()
		jobs = append(jobs, job)
		if reclaimedExpired {
			expiredLeaseReclaims++
		}
	}
	if err := rows.Err(); err != nil {
		return store.ClaimBatch{}, fmt.Errorf("iterate claimed endpoints: %w", err)
	}
	if err := rows.Close(); err != nil {
		return store.ClaimBatch{}, fmt.Errorf("close claimed endpoints: %w", err)
	}
	return store.ClaimBatch{Jobs: jobs, ExpiredLeaseReclaims: expiredLeaseReclaims}, nil
}

// SchedulerSnapshot reads one authoritative scheduler view. Each subquery is
// supported by endpoints_due_idx's enabled partial predicate; the oldest-due
// lookup also follows that index's (next_check_at, id) ordering.
func (r *Repository) SchedulerSnapshot(ctx context.Context) (store.SchedulerSnapshot, error) {
	var (
		enabledCount int64
		dueCount     int64
		oldestDue    sql.NullTime
	)
	err := r.db.QueryRowContext(ctx, `
		SELECT
			(SELECT count(*) FROM endpoints WHERE enabled = true),
			(SELECT count(*)
			 FROM endpoints
			 WHERE enabled = true
			   AND next_check_at <= now()
			   AND (lease_until IS NULL OR lease_until <= now())),
			(SELECT next_check_at
			 FROM endpoints
			 WHERE enabled = true
			   AND next_check_at <= now()
			   AND (lease_until IS NULL OR lease_until <= now())
			 ORDER BY next_check_at, id
			 LIMIT 1)`).Scan(&enabledCount, &dueCount, &oldestDue)
	if err != nil {
		return store.SchedulerSnapshot{}, fmt.Errorf("read scheduler snapshot: %w", err)
	}
	maxInt := int64(int(^uint(0) >> 1))
	if enabledCount < 0 || dueCount < 0 || enabledCount > maxInt || dueCount > maxInt {
		return store.SchedulerSnapshot{}, errors.New("scheduler snapshot count overflow")
	}
	snapshot := store.SchedulerSnapshot{
		EnabledEndpoints: int(enabledCount),
		DueEndpoints:     int(dueCount),
	}
	if oldestDue.Valid {
		oldest := oldestDue.Time.UTC()
		snapshot.OldestDueAt = &oldest
	}
	return snapshot, nil
}

// CompleteCheck persists one authoritative result while the caller still owns
// the exact, unexpired lease for the endpoint's current scheduled occurrence.
func (r *Repository) CompleteCheck(ctx context.Context, job domain.CheckJob, result domain.CheckResult) error {
	latencyMilliseconds, nextCheckAt, err := validateCompletionInput(job, result)
	if err != nil {
		return err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin check completion: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var (
		enabled         bool
		currentState    domain.HealthState
		nextScheduledAt time.Time
		intervalSeconds int
		leaseOwner      *string
		leaseToken      *uuid.UUID
		leaseActive     sql.NullBool
	)
	err = tx.QueryRowContext(ctx, `
		SELECT enabled, current_state, next_check_at, interval_seconds,
			lease_owner, lease_token, lease_until > clock_timestamp()
		FROM endpoints
		WHERE id = $1
		FOR UPDATE`, job.EndpointID).Scan(
		&enabled, &currentState, &nextScheduledAt, &intervalSeconds,
		&leaseOwner, &leaseToken, &leaseActive,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lock endpoint for check completion: %w", err)
	}
	if !enabled || leaseOwner == nil || *leaseOwner != job.LeaseOwner ||
		leaseToken == nil || *leaseToken != job.LeaseToken ||
		!leaseActive.Valid || !leaseActive.Bool ||
		!nextScheduledAt.Equal(job.ScheduledFor) || intervalSeconds != job.IntervalSeconds {
		return domain.ErrLeaseLost
	}

	inserted, err := tx.ExecContext(ctx, `
		INSERT INTO check_results (
			endpoint_id, scheduled_for, checked_at, status_code,
			latency_ms, state, error_type
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (endpoint_id, scheduled_for) DO NOTHING`,
		job.EndpointID, job.ScheduledFor.UTC(), result.CheckedAt.UTC(),
		result.StatusCode, latencyMilliseconds, result.State, result.ErrorType,
	)
	if err != nil {
		return fmt.Errorf("insert authoritative check result: %w", err)
	}
	insertedCount, err := inserted.RowsAffected()
	if err != nil {
		return fmt.Errorf("read authoritative check result count: %w", err)
	}
	if insertedCount != 1 {
		return domain.ErrLeaseLost
	}

	if currentState != result.State {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO state_transitions (
				endpoint_id, scheduled_for, transitioned_at, from_state, to_state
			) VALUES ($1, $2, $3, $4, $5)`,
			job.EndpointID, job.ScheduledFor.UTC(), result.CheckedAt.UTC(),
			currentState, result.State,
		); err != nil {
			return fmt.Errorf("insert check state transition: %w", err)
		}
	}

	updated, err := tx.ExecContext(ctx, `
		UPDATE endpoints
		SET current_state = $2,
			last_checked_at = $3,
			next_check_at = $4,
			lease_owner = NULL,
			lease_token = NULL,
			lease_until = NULL,
			updated_at = now()
		WHERE id = $1`,
		job.EndpointID, result.State, result.CheckedAt.UTC(), nextCheckAt,
	)
	if err != nil {
		return fmt.Errorf("update completed endpoint: %w", err)
	}
	updatedCount, err := updated.RowsAffected()
	if err != nil {
		return fmt.Errorf("read completed endpoint count: %w", err)
	}
	if updatedCount != 1 {
		return domain.ErrLeaseLost
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit check completion: %w", err)
	}
	committed = true
	return nil
}

func validateClaimInput(owner string, count int, leaseDuration time.Duration) (int64, error) {
	if strings.TrimSpace(owner) == "" {
		return 0, fmt.Errorf("claim owner must be nonblank")
	}
	if count <= 0 || int64(count) > maxClaimCount {
		return 0, fmt.Errorf("claim count must be between 1 and %d", maxClaimCount)
	}
	if leaseDuration <= 0 {
		return 0, fmt.Errorf("claim lease duration must be positive")
	}
	if leaseDuration%time.Second != 0 {
		return 0, fmt.Errorf("claim lease duration must contain only whole seconds")
	}
	leaseSeconds := int64(leaseDuration / time.Second)
	if leaseSeconds <= 0 || time.Duration(leaseSeconds)*time.Second != leaseDuration {
		return 0, fmt.Errorf("claim lease duration seconds overflow")
	}
	return leaseSeconds, nil
}

func validateCompletionInput(job domain.CheckJob, result domain.CheckResult) (int64, time.Time, error) {
	if job.EndpointID == uuid.Nil {
		return 0, time.Time{}, fmt.Errorf("completion endpoint ID must be non-zero")
	}
	if strings.TrimSpace(job.LeaseOwner) == "" {
		return 0, time.Time{}, fmt.Errorf("completion lease owner must be nonblank")
	}
	if job.LeaseToken == uuid.Nil {
		return 0, time.Time{}, fmt.Errorf("completion lease token must be non-zero")
	}
	if job.ScheduledFor.IsZero() || !validDatabaseTime(job.ScheduledFor) {
		return 0, time.Time{}, fmt.Errorf("completion scheduled time must be a valid non-zero timestamp")
	}
	if job.LeaseUntil.IsZero() || !validDatabaseTime(job.LeaseUntil) {
		return 0, time.Time{}, fmt.Errorf("completion lease-until time must be a valid non-zero timestamp")
	}
	if strings.TrimSpace(job.URL) == "" {
		return 0, time.Time{}, fmt.Errorf("completion endpoint URL must be nonblank")
	}
	if job.ExpectedStatusCode < 100 || job.ExpectedStatusCode > 599 {
		return 0, time.Time{}, fmt.Errorf("completion expected status code must be between 100 and 599")
	}
	if job.IntervalSeconds < 5 || job.IntervalSeconds > 86400 {
		return 0, time.Time{}, fmt.Errorf("completion interval seconds must be between 5 and 86400")
	}
	if result.CheckedAt.IsZero() || !validDatabaseTime(result.CheckedAt) {
		return 0, time.Time{}, fmt.Errorf("completion checked time must be a valid non-zero timestamp")
	}
	if result.Latency < 0 {
		return 0, time.Time{}, fmt.Errorf("completion latency must not be negative")
	}
	if result.State != domain.HealthHealthy && result.State != domain.HealthUnhealthy {
		return 0, time.Time{}, fmt.Errorf("completion state must be healthy or unhealthy")
	}
	if result.StatusCode != nil && (*result.StatusCode < 100 || *result.StatusCode > 599) {
		return 0, time.Time{}, fmt.Errorf("completion status code must be nil or between 100 and 599")
	}
	if strings.ContainsRune(result.ErrorType, '\x00') {
		return 0, time.Time{}, fmt.Errorf("completion error type must not contain NUL")
	}
	if result.State == domain.HealthHealthy && (result.StatusCode == nil || result.ErrorType != "") {
		return 0, time.Time{}, fmt.Errorf("healthy completion requires a status code and empty error type")
	}
	if result.State == domain.HealthUnhealthy {
		if result.StatusCode == nil && (strings.TrimSpace(result.ErrorType) == "" || result.ErrorType == "none") {
			return 0, time.Time{}, fmt.Errorf("unhealthy transport completion requires a nonempty error type")
		}
		if result.StatusCode != nil && result.ErrorType != "none" {
			return 0, time.Time{}, fmt.Errorf("unhealthy HTTP completion requires error type none")
		}
	}

	interval := time.Duration(job.IntervalSeconds) * time.Second
	nextCheckAt := job.ScheduledFor.Add(interval).UTC()
	if !validDatabaseTime(nextCheckAt) || !nextCheckAt.After(job.ScheduledFor) {
		return 0, time.Time{}, fmt.Errorf("completion next-check time overflow")
	}
	latencyMilliseconds := int64(result.Latency / time.Millisecond)
	if latencyMilliseconds < 0 {
		return 0, time.Time{}, fmt.Errorf("completion latency milliseconds overflow")
	}
	return latencyMilliseconds, nextCheckAt, nil
}

func validDatabaseTime(value time.Time) bool {
	year := value.Year()
	return year >= 1 && year <= 9999
}

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
)

const historyPageQuery = `
	WITH target AS (
		SELECT id FROM endpoints WHERE id = $1
	), page AS (
		SELECT result.id, result.endpoint_id, result.scheduled_for,
			result.checked_at, result.status_code, result.latency_ms,
			result.state::text, result.error_type
		FROM check_results AS result
		JOIN target ON target.id = result.endpoint_id
		WHERE result.checked_at >= $2
		  AND result.checked_at < $3
		  AND (NOT $4 OR (result.checked_at, result.id) < ($5, $6))
		ORDER BY result.checked_at DESC, result.id DESC
		LIMIT $7
	)
	SELECT 0 AS row_kind, true AS endpoint_exists,
		id, endpoint_id, scheduled_for, checked_at,
		status_code, latency_ms, state, error_type
	FROM page
	UNION ALL
	SELECT 1, EXISTS(SELECT 1 FROM target),
		NULL::uuid, NULL::uuid, NULL::timestamptz, NULL::timestamptz,
		NULL::integer, NULL::bigint, NULL::text, NULL::text
	WHERE NOT EXISTS(SELECT 1 FROM page)
	ORDER BY row_kind, checked_at DESC NULLS LAST, id DESC NULLS LAST`

const transitionPageQuery = `
	WITH target AS (
		SELECT id FROM endpoints WHERE id = $1
	), page AS (
		SELECT transition.id, transition.endpoint_id,
			transition.scheduled_for, transition.transitioned_at,
			transition.from_state::text, transition.to_state::text
		FROM state_transitions AS transition
		JOIN target ON target.id = transition.endpoint_id
		WHERE transition.transitioned_at >= $2
		  AND transition.transitioned_at < $3
		  AND (NOT $4 OR (transition.transitioned_at, transition.id) < ($5, $6))
		ORDER BY transition.transitioned_at DESC, transition.id DESC
		LIMIT $7
	)
	SELECT 0 AS row_kind, true AS endpoint_exists,
		id, endpoint_id, scheduled_for, transitioned_at, from_state, to_state
	FROM page
	UNION ALL
	SELECT 1, EXISTS(SELECT 1 FROM target),
		NULL::uuid, NULL::uuid, NULL::timestamptz, NULL::timestamptz,
		NULL::text, NULL::text
	WHERE NOT EXISTS(SELECT 1 FROM page)
	ORDER BY row_kind, transitioned_at DESC NULLS LAST, id DESC NULLS LAST`

// ListHistory returns a stable descending keyset page of authoritative check
// results. Endpoint existence and page selection share one statement snapshot.
func (r *Repository) ListHistory(ctx context.Context, endpointID uuid.UUID, range_ domain.TimeRange, cursor domain.HistoryCursor, limit int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	hasCursor, err := validateHistoryInput(endpointID, range_, cursor, limit)
	if err != nil {
		return nil, nil, err
	}
	rows, err := r.db.QueryContext(ctx, historyPageQuery,
		endpointID, range_.From.UTC(), range_.To.UTC(), hasCursor,
		cursor.CheckedAt.UTC(), cursor.ID, limit+1,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("query history page: %w", err)
	}
	defer rows.Close()

	records := make([]domain.CheckRecord, 0, limit+1)
	for rows.Next() {
		var (
			rowKind, statusCode, latencyMS sql.NullInt64
			endpointExists                 bool
			id, rowEndpointID              uuid.NullUUID
			scheduledFor, checkedAt        sql.NullTime
			state, errorType               sql.NullString
		)
		if err := rows.Scan(
			&rowKind, &endpointExists, &id, &rowEndpointID,
			&scheduledFor, &checkedAt, &statusCode, &latencyMS,
			&state, &errorType,
		); err != nil {
			return nil, nil, fmt.Errorf("scan history page: %w", err)
		}
		if !endpointExists {
			return nil, nil, domain.ErrNotFound
		}
		if !id.Valid {
			continue
		}
		record, err := mapHistoryRow(endpointID, id, rowEndpointID, scheduledFor, checkedAt, statusCode, latencyMS, state, errorType)
		if err != nil {
			return nil, nil, err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate history page: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, fmt.Errorf("close history page: %w", err)
	}
	if len(records) <= limit {
		return records, nil, nil
	}
	last := records[limit-1]
	next := &domain.HistoryCursor{CheckedAt: last.CheckedAt.UTC(), ID: last.ID}
	return records[:limit], next, nil
}

// ListTransitions returns a stable descending keyset page of endpoint state
// changes. Endpoint existence and page selection share one statement snapshot.
func (r *Repository) ListTransitions(ctx context.Context, endpointID uuid.UUID, range_ domain.TimeRange, cursor domain.TransitionCursor, limit int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	hasCursor, err := validateTransitionInput(endpointID, range_, cursor, limit)
	if err != nil {
		return nil, nil, err
	}
	rows, err := r.db.QueryContext(ctx, transitionPageQuery,
		endpointID, range_.From.UTC(), range_.To.UTC(), hasCursor,
		cursor.TransitionedAt.UTC(), cursor.ID, limit+1,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("query transition page: %w", err)
	}
	defer rows.Close()

	transitions := make([]domain.StateTransition, 0, limit+1)
	for rows.Next() {
		var (
			rowKind                      sql.NullInt64
			endpointExists               bool
			id, rowEndpointID            uuid.NullUUID
			scheduledFor, transitionedAt sql.NullTime
			fromStateText, toStateText   sql.NullString
		)
		if err := rows.Scan(
			&rowKind, &endpointExists, &id, &rowEndpointID,
			&scheduledFor, &transitionedAt, &fromStateText, &toStateText,
		); err != nil {
			return nil, nil, fmt.Errorf("scan transition page: %w", err)
		}
		if !endpointExists {
			return nil, nil, domain.ErrNotFound
		}
		if !id.Valid {
			continue
		}
		transition, err := mapTransitionRow(endpointID, id, rowEndpointID, scheduledFor, transitionedAt, fromStateText, toStateText)
		if err != nil {
			return nil, nil, err
		}
		transitions = append(transitions, transition)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate transition page: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, fmt.Errorf("close transition page: %w", err)
	}
	if len(transitions) <= limit {
		return transitions, nil, nil
	}
	last := transitions[limit-1]
	next := &domain.TransitionCursor{TransitionedAt: last.TransitionedAt.UTC(), ID: last.ID}
	return transitions[:limit], next, nil
}

func validateHistoryInput(endpointID uuid.UUID, range_ domain.TimeRange, cursor domain.HistoryCursor, limit int) (bool, error) {
	if endpointID == uuid.Nil {
		return false, fmt.Errorf("history endpoint ID must be non-zero")
	}
	if err := validateReadRange(range_, "history"); err != nil {
		return false, err
	}
	if limit < 1 || limit > 200 {
		return false, fmt.Errorf("history limit must be between 1 and 200")
	}
	hasCursor := !cursor.CheckedAt.IsZero() || cursor.ID != uuid.Nil
	if hasCursor && (cursor.CheckedAt.IsZero() || cursor.ID == uuid.Nil) {
		return false, fmt.Errorf("history cursor timestamp and ID must both be non-zero")
	}
	if hasCursor && !validDatabaseTime(cursor.CheckedAt) {
		return false, fmt.Errorf("history cursor timestamp is outside the supported range")
	}
	return hasCursor, nil
}

func validateTransitionInput(endpointID uuid.UUID, range_ domain.TimeRange, cursor domain.TransitionCursor, limit int) (bool, error) {
	if endpointID == uuid.Nil {
		return false, fmt.Errorf("transition endpoint ID must be non-zero")
	}
	if err := validateReadRange(range_, "transition"); err != nil {
		return false, err
	}
	if limit < 1 || limit > 200 {
		return false, fmt.Errorf("transition limit must be between 1 and 200")
	}
	hasCursor := !cursor.TransitionedAt.IsZero() || cursor.ID != uuid.Nil
	if hasCursor && (cursor.TransitionedAt.IsZero() || cursor.ID == uuid.Nil) {
		return false, fmt.Errorf("transition cursor timestamp and ID must both be non-zero")
	}
	if hasCursor && !validDatabaseTime(cursor.TransitionedAt) {
		return false, fmt.Errorf("transition cursor timestamp is outside the supported range")
	}
	return hasCursor, nil
}

func validateReadRange(range_ domain.TimeRange, operation string) error {
	if err := range_.Validate(); err != nil {
		return fmt.Errorf("%s range: %w", operation, err)
	}
	if !validDatabaseTime(range_.From) || !validDatabaseTime(range_.To) {
		return fmt.Errorf("%s range bounds are outside the supported range", operation)
	}
	return nil
}

func mapHistoryRow(
	wantEndpointID uuid.UUID,
	id, endpointID uuid.NullUUID,
	scheduledFor, checkedAt sql.NullTime,
	statusCode, latencyMS sql.NullInt64,
	stateText, errorType sql.NullString,
) (domain.CheckRecord, error) {
	if !id.Valid || id.UUID == uuid.Nil || !endpointID.Valid || endpointID.UUID != wantEndpointID ||
		!scheduledFor.Valid || scheduledFor.Time.IsZero() || !checkedAt.Valid || checkedAt.Time.IsZero() ||
		!latencyMS.Valid || !stateText.Valid || !errorType.Valid {
		return domain.CheckRecord{}, errors.New("map history page: invalid stored result fields")
	}
	if latencyMS.Int64 < 0 || latencyMS.Int64 > math.MaxInt64/int64(time.Millisecond) {
		return domain.CheckRecord{}, errors.New("map history page: stored latency is outside the supported range")
	}
	state := domain.HealthState(stateText.String)
	if !state.Valid() || state == domain.HealthUnknown {
		return domain.CheckRecord{}, errors.New("map history page: invalid stored result state")
	}
	var status *int
	if statusCode.Valid {
		if statusCode.Int64 < 100 || statusCode.Int64 > 599 {
			return domain.CheckRecord{}, errors.New("map history page: invalid stored status code")
		}
		value := int(statusCode.Int64)
		status = &value
	}
	if !validStoredHistoryOutcome(state, status != nil, errorType.String) {
		return domain.CheckRecord{}, errors.New("map history page: invalid stored result error category")
	}
	return domain.CheckRecord{
		ID: id.UUID, EndpointID: endpointID.UUID,
		ScheduledFor: scheduledFor.Time.UTC(), CheckedAt: checkedAt.Time.UTC(),
		StatusCode: status, Latency: time.Duration(latencyMS.Int64) * time.Millisecond,
		State: state, ErrorType: errorType.String,
	}, nil
}

func validStoredHistoryOutcome(state domain.HealthState, hasStatus bool, errorType string) bool {
	if state == domain.HealthHealthy {
		return hasStatus && errorType == ""
	}
	if hasStatus {
		return errorType == "none"
	}
	switch errorType {
	case "timeout", "dns", "connection", "tls", "internal":
		return true
	default:
		return false
	}
}

func mapTransitionRow(
	wantEndpointID uuid.UUID,
	id, endpointID uuid.NullUUID,
	scheduledFor, transitionedAt sql.NullTime,
	fromStateText, toStateText sql.NullString,
) (domain.StateTransition, error) {
	if !id.Valid || id.UUID == uuid.Nil || !endpointID.Valid || endpointID.UUID != wantEndpointID ||
		!scheduledFor.Valid || scheduledFor.Time.IsZero() || !transitionedAt.Valid || transitionedAt.Time.IsZero() ||
		!fromStateText.Valid || !toStateText.Valid {
		return domain.StateTransition{}, errors.New("map transition page: invalid stored transition fields")
	}
	fromState, toState := domain.HealthState(fromStateText.String), domain.HealthState(toStateText.String)
	if !fromState.Valid() || !toState.Valid() || fromState == toState {
		return domain.StateTransition{}, errors.New("map transition page: invalid stored transition state")
	}
	return domain.StateTransition{
		ID: id.UUID, EndpointID: endpointID.UUID,
		ScheduledFor: scheduledFor.Time.UTC(), TransitionedAt: transitionedAt.Time.UTC(),
		FromState: fromState, ToState: toState,
	}, nil
}

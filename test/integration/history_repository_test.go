//go:build integration

package integration

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"github.com/sudheerpailu/health-check-service/internal/store/postgres"
)

var _ store.Store = (*postgres.Repository)(nil)

type historyRepositoryFixture struct {
	*endpointRepositoryFixture
}

func newHistoryRepositoryFixture(t *testing.T) *historyRepositoryFixture {
	t.Helper()
	return &historyRepositoryFixture{endpointRepositoryFixture: newEndpointRepositoryFixture(t)}
}

func (fx *historyRepositoryFixture) seedHistory(
	endpointID, id uuid.UUID,
	scheduledFor, checkedAt time.Time,
	statusCode *int,
	latencyMS int64,
	state domain.HealthState,
	errorType string,
) domain.CheckRecord {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO check_results (
			id, endpoint_id, scheduled_for, checked_at, status_code,
			latency_ms, state, error_type
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		id, endpointID, scheduledFor, checkedAt, statusCode, latencyMS, state, errorType,
	)
	if err != nil {
		fx.t.Fatalf("seed history row: %v", err)
	}
	return domain.CheckRecord{
		ID: id, EndpointID: endpointID, ScheduledFor: scheduledFor.UTC(),
		CheckedAt: checkedAt.UTC(), StatusCode: statusCode,
		Latency: time.Duration(latencyMS) * time.Millisecond, State: state, ErrorType: errorType,
	}
}

func (fx *historyRepositoryFixture) seedTransitionRow(
	endpointID, id uuid.UUID,
	scheduledFor, transitionedAt time.Time,
	fromState, toState domain.HealthState,
) domain.StateTransition {
	fx.t.Helper()
	_, err := fx.db.ExecContext(context.Background(), `
		INSERT INTO state_transitions (
			id, endpoint_id, scheduled_for, transitioned_at, from_state, to_state
		) VALUES ($1, $2, $3, $4, $5, $6)`,
		id, endpointID, scheduledFor, transitionedAt, fromState, toState,
	)
	if err != nil {
		fx.t.Fatalf("seed transition row: %v", err)
	}
	return domain.StateTransition{
		ID: id, EndpointID: endpointID, ScheduledFor: scheduledFor.UTC(),
		TransitionedAt: transitionedAt.UTC(), FromState: fromState, ToState: toState,
	}
}

func allHistoryRange() domain.TimeRange {
	return domain.TimeRange{
		From: time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC),
	}
}

func TestHistoryRepositoryExistingEmptyAndMissingEndpoints(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	existing := fx.seedEndpoint(false)

	history, historyCursor, err := fx.repo.ListHistory(context.Background(), existing.ID, allHistoryRange(), domain.HistoryCursor{}, 50)
	if err != nil || history == nil || len(history) != 0 || historyCursor != nil {
		t.Fatalf("empty ListHistory() = (%#v, %#v, %v), want allocated empty page", history, historyCursor, err)
	}
	transitions, transitionCursor, err := fx.repo.ListTransitions(context.Background(), existing.ID, allHistoryRange(), domain.TransitionCursor{}, 50)
	if err != nil || transitions == nil || len(transitions) != 0 || transitionCursor != nil {
		t.Fatalf("empty ListTransitions() = (%#v, %#v, %v), want allocated empty page", transitions, transitionCursor, err)
	}

	missing := uuid.New()
	for name, call := range map[string]func() error{
		"history": func() error {
			_, _, err := fx.repo.ListHistory(context.Background(), missing, allHistoryRange(), domain.HistoryCursor{}, 50)
			return err
		},
		"transitions": func() error {
			_, _, err := fx.repo.ListTransitions(context.Background(), missing, allHistoryRange(), domain.TransitionCursor{}, 50)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(); !errors.Is(err, domain.ErrNotFound) {
				t.Fatalf("missing endpoint error = %v, want ErrNotFound", err)
			}
		})
	}

	deleted := fx.seedEndpoint(false)
	fx.seedHistory(deleted.ID, uuid.New(), time.Now().UTC(), time.Now().UTC(), nil, 1, domain.HealthUnhealthy, "timeout")
	fx.seedTransitionRow(deleted.ID, uuid.New(), time.Now().UTC(), time.Now().UTC(), domain.HealthUnknown, domain.HealthUnhealthy)
	if err := fx.repo.DeleteEndpoint(context.Background(), deleted.ID); err != nil {
		t.Fatalf("delete seeded endpoint: %v", err)
	}
	if _, _, err := fx.repo.ListHistory(context.Background(), deleted.ID, allHistoryRange(), domain.HistoryCursor{}, 50); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("history after delete error = %v, want ErrNotFound", err)
	}
	if _, _, err := fx.repo.ListTransitions(context.Background(), deleted.ID, allHistoryRange(), domain.TransitionCursor{}, 50); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("transitions after delete error = %v, want ErrNotFound", err)
	}
}

func TestHistoryRepositoryInclusiveExclusiveRangeAndExactMapping(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	location := time.FixedZone("fixture-offset", 5*60*60+30*60)
	from := time.Date(2026, 8, 15, 15, 30, 0, 123456000, location)
	to := from.Add(2 * time.Minute)
	status := 204
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000011"),
		uuid.MustParse("00000000-0000-0000-0000-000000000012"),
		uuid.MustParse("00000000-0000-0000-0000-000000000013"),
		uuid.MustParse("00000000-0000-0000-0000-000000000014"),
	}
	fx.seedHistory(endpoint.ID, ids[0], from.Add(-time.Microsecond), from.Add(-time.Microsecond), &status, 1, domain.HealthHealthy, "")
	wantOlder := fx.seedHistory(endpoint.ID, ids[1], from.Add(-time.Second), from, nil, 1234, domain.HealthUnhealthy, "timeout")
	wantNewer := fx.seedHistory(endpoint.ID, ids[2], from, from.Add(time.Minute), &status, 9876, domain.HealthHealthy, "")
	fx.seedHistory(endpoint.ID, ids[3], to, to, &status, 2, domain.HealthHealthy, "")

	got, next, err := fx.repo.ListHistory(context.Background(), endpoint.ID, domain.TimeRange{From: from, To: to}, domain.HistoryCursor{}, 10)
	if err != nil {
		t.Fatalf("ListHistory() error = %v", err)
	}
	if next != nil || len(got) != 2 || got[0].ID != wantNewer.ID || got[1].ID != wantOlder.ID {
		t.Fatalf("ListHistory() = (%#v, %#v), want descending in [from,to)", got, next)
	}
	if got[0].ID != wantNewer.ID || got[0].EndpointID != wantNewer.EndpointID ||
		!got[0].ScheduledFor.Equal(wantNewer.ScheduledFor) || !got[0].CheckedAt.Equal(wantNewer.CheckedAt) ||
		got[0].StatusCode == nil || *got[0].StatusCode != status || got[0].Latency != wantNewer.Latency ||
		got[0].State != wantNewer.State || got[0].ErrorType != wantNewer.ErrorType ||
		got[1].ID != wantOlder.ID || got[1].EndpointID != endpoint.ID ||
		!got[1].ScheduledFor.Equal(wantOlder.ScheduledFor) || !got[1].CheckedAt.Equal(wantOlder.CheckedAt) ||
		got[1].StatusCode != nil || got[1].Latency != 1234*time.Millisecond || got[1].State != domain.HealthUnhealthy || got[1].ErrorType != "timeout" {
		t.Fatalf("ListHistory() exact mapping = %#v", got)
	}
	for _, record := range got {
		if record.ScheduledFor.Location() != time.UTC || record.CheckedAt.Location() != time.UTC {
			t.Fatalf("history timestamps are not UTC: %#v", record)
		}
	}
}

func TestTransitionRepositoryInclusiveExclusiveRangeAndExactMapping(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	from := time.Date(2026, 8, 15, 10, 0, 0, 654321000, time.UTC)
	to := from.Add(2 * time.Minute)
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000021"),
		uuid.MustParse("00000000-0000-0000-0000-000000000022"),
		uuid.MustParse("00000000-0000-0000-0000-000000000023"),
		uuid.MustParse("00000000-0000-0000-0000-000000000024"),
	}
	fx.seedTransitionRow(endpoint.ID, ids[0], from.Add(-2*time.Second), from.Add(-time.Microsecond), domain.HealthUnknown, domain.HealthHealthy)
	wantOlder := fx.seedTransitionRow(endpoint.ID, ids[1], from.Add(-time.Second), from, domain.HealthUnknown, domain.HealthHealthy)
	wantNewer := fx.seedTransitionRow(endpoint.ID, ids[2], from, from.Add(time.Minute), domain.HealthHealthy, domain.HealthUnhealthy)
	fx.seedTransitionRow(endpoint.ID, ids[3], to, to, domain.HealthUnhealthy, domain.HealthHealthy)

	got, next, err := fx.repo.ListTransitions(context.Background(), endpoint.ID, domain.TimeRange{From: from, To: to}, domain.TransitionCursor{}, 10)
	if err != nil {
		t.Fatalf("ListTransitions() error = %v", err)
	}
	if next != nil || len(got) != 2 || got[0] != wantNewer || got[1] != wantOlder {
		t.Fatalf("ListTransitions() = (%#v, %#v), want exact descending [from,to) mapping", got, next)
	}
	for _, transition := range got {
		if transition.ScheduledFor.Location() != time.UTC || transition.TransitionedAt.Location() != time.UTC {
			t.Fatalf("transition timestamps are not UTC: %#v", transition)
		}
	}
}

func TestHistoryRepositoryStableKeysetPagesAtEqualTimestamps(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	at := time.Date(2026, 8, 15, 10, 0, 0, 123456000, time.UTC)
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000031"),
		uuid.MustParse("00000000-0000-0000-0000-000000000032"),
		uuid.MustParse("00000000-0000-0000-0000-000000000033"),
	}
	status := 200
	for index, id := range ids {
		fx.seedHistory(endpoint.ID, id, at.Add(time.Duration(index)*time.Second), at, &status, int64(index), domain.HealthHealthy, "")
	}

	var actual []uuid.UUID
	cursor := domain.HistoryCursor{}
	for {
		page, next, err := fx.repo.ListHistory(context.Background(), endpoint.ID, allHistoryRange(), cursor, 1)
		if err != nil || len(page) != 1 {
			t.Fatalf("ListHistory() page = (%#v, %#v, %v)", page, next, err)
		}
		actual = append(actual, page[0].ID)
		if next == nil {
			break
		}
		if next.CheckedAt != page[0].CheckedAt || next.ID != page[0].ID {
			t.Fatalf("next cursor = %#v, want final returned row %#v", next, page[0])
		}
		cursor = *next
	}
	want := []uuid.UUID{ids[2], ids[1], ids[0]}
	if len(actual) != len(want) {
		t.Fatalf("paginated IDs = %v, want %v", actual, want)
	}
	for index := range want {
		if actual[index] != want[index] {
			t.Fatalf("paginated IDs = %v, want %v", actual, want)
		}
	}
}

func TestTransitionRepositoryStableKeysetAndMaximumPage(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	at := time.Date(2026, 8, 15, 10, 0, 0, 123456000, time.UTC)
	for index := 1; index <= 201; index++ {
		id := uuid.MustParse("00000000-0000-0000-0000-" + leftPad12(index))
		fx.seedTransitionRow(endpoint.ID, id, at.Add(time.Duration(index)*time.Second), at, domain.HealthUnknown, domain.HealthHealthy)
	}

	page, next, err := fx.repo.ListTransitions(context.Background(), endpoint.ID, allHistoryRange(), domain.TransitionCursor{}, 200)
	if err != nil || len(page) != 200 || next == nil {
		t.Fatalf("ListTransitions(max page) = (%d, %#v, %v), want 200 and cursor", len(page), next, err)
	}
	if next.TransitionedAt != page[199].TransitionedAt || next.ID != page[199].ID {
		t.Fatalf("next cursor = %#v, want page tail %#v", next, page[199])
	}
	last, final, err := fx.repo.ListTransitions(context.Background(), endpoint.ID, allHistoryRange(), *next, 200)
	if err != nil || len(last) != 1 || final != nil {
		t.Fatalf("ListTransitions(final page) = (%#v, %#v, %v)", last, final, err)
	}
}

func leftPad12(value int) string {
	text := strings.Repeat("0", 12) + stringValue(value)
	return text[len(text)-12:]
}

func stringValue(value int) string {
	if value == 0 {
		return "0"
	}
	var digits [20]byte
	position := len(digits)
	for value > 0 {
		position--
		digits[position] = byte('0' + value%10)
		value /= 10
	}
	return string(digits[position:])
}

func TestHistoryRepositoryValidatesDirectInputBeforeSQL(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	validRange := allHistoryRange()
	validHistoryCursor := domain.HistoryCursor{CheckedAt: time.Now().UTC(), ID: uuid.New()}
	validTransitionCursor := domain.TransitionCursor{TransitionedAt: time.Now().UTC(), ID: uuid.New()}

	historyCases := []struct {
		name   string
		id     uuid.UUID
		range_ domain.TimeRange
		cursor domain.HistoryCursor
		limit  int
	}{
		{name: "nil endpoint ID", id: uuid.Nil, range_: validRange, limit: 1},
		{name: "zero from", id: endpoint.ID, range_: domain.TimeRange{To: validRange.To}, limit: 1},
		{name: "equal range", id: endpoint.ID, range_: domain.TimeRange{From: validRange.From, To: validRange.From}, limit: 1},
		{name: "limit zero", id: endpoint.ID, range_: validRange, limit: 0},
		{name: "limit above maximum", id: endpoint.ID, range_: validRange, limit: 201},
		{name: "partial cursor timestamp", id: endpoint.ID, range_: validRange, cursor: domain.HistoryCursor{CheckedAt: validHistoryCursor.CheckedAt}, limit: 1},
		{name: "partial cursor UUID", id: endpoint.ID, range_: validRange, cursor: domain.HistoryCursor{ID: validHistoryCursor.ID}, limit: 1},
	}
	for _, test := range historyCases {
		t.Run("history "+test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, _, err := fx.repo.ListHistory(ctx, test.id, test.range_, test.cursor, test.limit)
			if err == nil || errors.Is(err, context.Canceled) || len(err.Error()) > 200 {
				t.Fatalf("invalid ListHistory() error = %v, want bounded pre-SQL validation", err)
			}
		})
	}
	transitionCases := []domain.TransitionCursor{
		{TransitionedAt: validTransitionCursor.TransitionedAt},
		{ID: validTransitionCursor.ID},
	}
	for _, cursor := range transitionCases {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := fx.repo.ListTransitions(ctx, endpoint.ID, validRange, cursor, 1)
		if err == nil || errors.Is(err, context.Canceled) || len(err.Error()) > 200 {
			t.Fatalf("invalid ListTransitions() error = %v, want bounded pre-SQL validation", err)
		}
	}
	for _, limit := range []int{0, 201} {
		if _, _, err := fx.repo.ListTransitions(context.Background(), endpoint.ID, validRange, domain.TransitionCursor{}, limit); err == nil {
			t.Fatalf("ListTransitions(limit=%d) error = nil", limit)
		}
	}
	if fx.countRows("endpoints", endpoint.ID) != 1 {
		t.Fatal("invalid read input mutated endpoint")
	}
}

func TestHistoryRepositoryRejectsUnsafeLatencyConversion(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	at := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	fx.seedHistory(endpoint.ID, uuid.New(), at, at, nil, math.MaxInt64, domain.HealthUnhealthy, "timeout")

	_, _, err := fx.repo.ListHistory(context.Background(), endpoint.ID, allHistoryRange(), domain.HistoryCursor{}, 1)
	if err == nil || !strings.Contains(err.Error(), "latency") || len(err.Error()) > 200 {
		t.Fatalf("unsafe latency error = %v, want bounded contextual rejection", err)
	}
}

func TestHistoryRepositoryRejectsUnboundedStoredErrorType(t *testing.T) {
	fx := newHistoryRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)
	at := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	fx.seedHistory(endpoint.ID, uuid.New(), at, at, nil, 1, domain.HealthUnhealthy, "postgres://private-user:secret@database/raw-error")

	_, _, err := fx.repo.ListHistory(context.Background(), endpoint.ID, allHistoryRange(), domain.HistoryCursor{}, 1)
	if err == nil || strings.Contains(err.Error(), "private-user") || strings.Contains(err.Error(), "secret") || len(err.Error()) > 200 {
		t.Fatalf("unbounded error-type result = %v, want bounded redacted rejection", err)
	}
}

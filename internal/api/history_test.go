package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type historyStoreFake struct {
	*endpointStoreFake
	history     map[uuid.UUID][]domain.CheckRecord
	transitions map[uuid.UUID][]domain.StateTransition

	historyErr, transitionErr     error
	historyCalls, transitionCalls int
	lastHistoryID                 uuid.UUID
	lastHistoryRange              domain.TimeRange
	lastHistoryCursor             domain.HistoryCursor
	lastHistoryLimit              int
	lastTransitionID              uuid.UUID
	lastTransitionRange           domain.TimeRange
	lastTransitionCursor          domain.TransitionCursor
	lastTransitionLimit           int
	historyNextOverride           *domain.HistoryCursor
	transitionNextOverride        *domain.TransitionCursor
}

var _ store.Store = (*historyStoreFake)(nil)

func newHistoryStoreFake() *historyStoreFake {
	return &historyStoreFake{
		endpointStoreFake: newEndpointStoreFake(),
		history:           make(map[uuid.UUID][]domain.CheckRecord),
		transitions:       make(map[uuid.UUID][]domain.StateTransition),
	}
}

func (s *historyStoreFake) ListHistory(_ context.Context, id uuid.UUID, range_ domain.TimeRange, cursor domain.HistoryCursor, limit int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.historyCalls++
	s.lastHistoryID, s.lastHistoryRange, s.lastHistoryCursor, s.lastHistoryLimit = id, range_, cursor, limit
	if s.historyErr != nil {
		return nil, nil, s.historyErr
	}
	if _, ok := s.endpoints[id]; !ok {
		return nil, nil, domain.ErrNotFound
	}
	filtered := make([]domain.CheckRecord, 0, len(s.history[id]))
	for _, record := range s.history[id] {
		if record.CheckedAt.Before(range_.From) || !record.CheckedAt.Before(range_.To) {
			continue
		}
		if !cursor.CheckedAt.IsZero() && (record.CheckedAt.After(cursor.CheckedAt) || record.CheckedAt.Equal(cursor.CheckedAt) && record.ID.String() >= cursor.ID.String()) {
			continue
		}
		filtered = append(filtered, cloneCheckRecord(record))
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].CheckedAt.Equal(filtered[j].CheckedAt) {
			return filtered[i].ID.String() > filtered[j].ID.String()
		}
		return filtered[i].CheckedAt.After(filtered[j].CheckedAt)
	})
	if s.historyNextOverride != nil {
		next := *s.historyNextOverride
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		return filtered, &next, nil
	}
	if len(filtered) <= limit {
		return filtered, nil, nil
	}
	filtered = filtered[:limit]
	last := filtered[len(filtered)-1]
	return filtered, &domain.HistoryCursor{CheckedAt: last.CheckedAt, ID: last.ID}, nil
}

func (s *historyStoreFake) ListTransitions(_ context.Context, id uuid.UUID, range_ domain.TimeRange, cursor domain.TransitionCursor, limit int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transitionCalls++
	s.lastTransitionID, s.lastTransitionRange, s.lastTransitionCursor, s.lastTransitionLimit = id, range_, cursor, limit
	if s.transitionErr != nil {
		return nil, nil, s.transitionErr
	}
	if _, ok := s.endpoints[id]; !ok {
		return nil, nil, domain.ErrNotFound
	}
	filtered := make([]domain.StateTransition, 0, len(s.transitions[id]))
	for _, transition := range s.transitions[id] {
		if transition.TransitionedAt.Before(range_.From) || !transition.TransitionedAt.Before(range_.To) {
			continue
		}
		if !cursor.TransitionedAt.IsZero() && (transition.TransitionedAt.After(cursor.TransitionedAt) || transition.TransitionedAt.Equal(cursor.TransitionedAt) && transition.ID.String() >= cursor.ID.String()) {
			continue
		}
		filtered = append(filtered, transition)
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].TransitionedAt.Equal(filtered[j].TransitionedAt) {
			return filtered[i].ID.String() > filtered[j].ID.String()
		}
		return filtered[i].TransitionedAt.After(filtered[j].TransitionedAt)
	})
	if s.transitionNextOverride != nil {
		next := *s.transitionNextOverride
		if len(filtered) > limit {
			filtered = filtered[:limit]
		}
		return filtered, &next, nil
	}
	if len(filtered) <= limit {
		return filtered, nil, nil
	}
	filtered = filtered[:limit]
	last := filtered[len(filtered)-1]
	return filtered, &domain.TransitionCursor{TransitionedAt: last.TransitionedAt, ID: last.ID}, nil
}

func cloneCheckRecord(record domain.CheckRecord) domain.CheckRecord {
	clone := record
	if record.StatusCode != nil {
		status := *record.StatusCode
		clone.StatusCode = &status
	}
	return clone
}

func (s *historyStoreFake) seedResults(endpointID uuid.UUID, checkedTimes ...time.Time) []domain.CheckRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	seeded := make([]domain.CheckRecord, 0, len(checkedTimes))
	for index, checkedAt := range checkedTimes {
		status := 200 + index%10
		record := domain.CheckRecord{
			ID: uuid.New(), EndpointID: endpointID,
			ScheduledFor: checkedAt.Add(-time.Second), CheckedAt: checkedAt,
			StatusCode: &status, Latency: time.Duration(index+1) * time.Millisecond,
			State: domain.HealthHealthy,
		}
		s.history[endpointID] = append(s.history[endpointID], record)
		seeded = append(seeded, cloneCheckRecord(record))
	}
	return seeded
}

func (s *historyStoreFake) seedResultCount(endpointID uuid.UUID, count int) {
	base := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	times := make([]time.Time, count)
	for index := range count {
		times[index] = base.Add(time.Duration(index) * time.Second)
	}
	s.seedResults(endpointID, times...)
}

func (s *historyStoreFake) seedTransitions(endpointID uuid.UUID, transitionedTimes ...time.Time) []domain.StateTransition {
	s.mu.Lock()
	defer s.mu.Unlock()
	seeded := make([]domain.StateTransition, 0, len(transitionedTimes))
	for index, transitionedAt := range transitionedTimes {
		from, to := domain.HealthUnknown, domain.HealthHealthy
		if index%2 == 1 {
			from, to = domain.HealthHealthy, domain.HealthUnhealthy
		}
		transition := domain.StateTransition{
			ID: uuid.New(), EndpointID: endpointID,
			ScheduledFor: transitionedAt.Add(-time.Second), TransitionedAt: transitionedAt,
			FromState: from, ToState: to,
		}
		s.transitions[endpointID] = append(s.transitions[endpointID], transition)
		seeded = append(seeded, transition)
	}
	return seeded
}

func (s *historyStoreFake) seedTransitionCount(endpointID uuid.UUID, count int) {
	base := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	times := make([]time.Time, count)
	for index := range count {
		times[index] = base.Add(time.Duration(index) * time.Second)
	}
	s.seedTransitions(endpointID, times...)
}

type historyStoreSnapshot struct {
	historyCalls, transitionCalls int
	lastHistoryID                 uuid.UUID
	lastHistoryRange              domain.TimeRange
	lastHistoryCursor             domain.HistoryCursor
	lastHistoryLimit              int
	lastTransitionID              uuid.UUID
	lastTransitionRange           domain.TimeRange
	lastTransitionCursor          domain.TransitionCursor
	lastTransitionLimit           int
}

func (s *historyStoreFake) historySnapshot() historyStoreSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return historyStoreSnapshot{
		historyCalls: s.historyCalls, transitionCalls: s.transitionCalls,
		lastHistoryID: s.lastHistoryID, lastHistoryRange: s.lastHistoryRange,
		lastHistoryCursor: s.lastHistoryCursor, lastHistoryLimit: s.lastHistoryLimit,
		lastTransitionID: s.lastTransitionID, lastTransitionRange: s.lastTransitionRange,
		lastTransitionCursor: s.lastTransitionCursor, lastTransitionLimit: s.lastTransitionLimit,
	}
}

type historyAPIFixture struct {
	router http.Handler
	store  *historyStoreFake
	logs   *observer.ObservedLogs
	token  string
}

func newHistoryAPIFixture(t *testing.T) *historyAPIFixture {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	f := &historyAPIFixture{store: newHistoryStoreFake(), logs: logs, token: testBearerToken}
	f.router = NewRouter(Dependencies{
		Store: f.store, BearerToken: f.token, Logger: logger,
		ValidateEndpointURL: func(context.Context, string) error { return nil },
	})
	t.Cleanup(func() {
		f.store.reset()
		_ = logger.Sync()
	})
	return f
}

func (f *historyAPIFixture) get(target string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return rec
}

type apiHistoryItem struct {
	ID           uuid.UUID          `json:"id"`
	ScheduledFor time.Time          `json:"scheduled_for"`
	CheckedAt    time.Time          `json:"checked_at"`
	StatusCode   *int               `json:"status_code"`
	LatencyMS    int64              `json:"latency_ms"`
	State        domain.HealthState `json:"state"`
	ErrorType    string             `json:"error_type"`
}

type apiHistoryPage struct {
	Items      []apiHistoryItem `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type apiTransitionItem struct {
	ID             uuid.UUID          `json:"id"`
	ScheduledFor   time.Time          `json:"scheduled_for"`
	TransitionedAt time.Time          `json:"transitioned_at"`
	FromState      domain.HealthState `json:"from_state"`
	ToState        domain.HealthState `json:"to_state"`
}

type apiTransitionPage struct {
	Items      []apiTransitionItem `json:"items"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

func decodeHistoryPage(t *testing.T, body io.Reader) apiHistoryPage {
	t.Helper()
	var page apiHistoryPage
	if err := json.NewDecoder(body).Decode(&page); err != nil {
		t.Fatalf("decode history page: %v", err)
	}
	return page
}

func decodeTransitionPage(t *testing.T, body io.Reader) apiTransitionPage {
	t.Helper()
	var page apiTransitionPage
	if err := json.NewDecoder(body).Decode(&page); err != nil {
		t.Fatalf("decode transition page: %v", err)
	}
	return page
}

func decodeRawItems(t *testing.T, body io.Reader) []json.RawMessage {
	t.Helper()
	var page struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.NewDecoder(body).Decode(&page); err != nil {
		t.Fatalf("decode raw page: %v", err)
	}
	return page.Items
}

func TestHistoryUsesInclusiveFromExclusiveToAndForwardsExactQuery(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	from := time.Date(2026, 8, 15, 10, 0, 0, 123456789, time.UTC)
	to := from.Add(2 * time.Minute)
	f.store.seedResults(endpoint.ID, from.Add(-time.Nanosecond), from, from.Add(time.Minute), to)
	cursor := domain.HistoryCursor{CheckedAt: to, ID: uuid.New()}
	target := fmt.Sprintf("/api/v1/endpoints/%s/history?from=%s&to=%s&cursor=%s&limit=2",
		endpoint.ID, url.QueryEscape(from.Format(time.RFC3339Nano)), url.QueryEscape(to.Format(time.RFC3339Nano)), url.QueryEscape(cursor.Encode()))
	rec := f.get(target)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	page := decodeHistoryPage(t, rec.Body)
	if len(page.Items) != 2 || !page.Items[0].CheckedAt.Equal(from.Add(time.Minute)) || !page.Items[1].CheckedAt.Equal(from) {
		t.Fatalf("history times = %#v, want inclusive from and exclusive to", page.Items)
	}
	snapshot := f.store.historySnapshot()
	if snapshot.historyCalls != 1 || snapshot.lastHistoryID != endpoint.ID || snapshot.lastHistoryRange != (domain.TimeRange{From: from, To: to}) || snapshot.lastHistoryCursor != cursor || snapshot.lastHistoryLimit != 2 {
		t.Fatalf("history Store args = %#v", snapshot)
	}
}

func TestHistoryAndTransitionOmittedBoundsUseStableAllHistoryDefaults(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	for _, child := range []string{"history", "transitions"} {
		rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/" + child)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", child, rec.Code, rec.Body.String())
		}
	}
	snapshot := f.store.historySnapshot()
	wantFrom := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	wantTo := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	if snapshot.lastHistoryRange.From != wantFrom || snapshot.lastHistoryRange.To != wantTo || snapshot.lastHistoryLimit != 50 ||
		snapshot.lastTransitionRange.From != wantFrom || snapshot.lastTransitionRange.To != wantTo || snapshot.lastTransitionLimit != 50 {
		t.Fatalf("default ranges/limits = %#v", snapshot)
	}

	suppliedFrom := time.Date(2026, 1, 2, 3, 4, 5, 6, time.FixedZone("offset", 2*60*60))
	rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/history?from=" + url.QueryEscape(suppliedFrom.Format(time.RFC3339Nano)))
	if rec.Code != http.StatusOK {
		t.Fatalf("single-bound status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := f.store.historySnapshot().lastHistoryRange; got.From != suppliedFrom.UTC() || got.To != wantTo {
		t.Fatalf("single-bound range=%#v", got)
	}
}

func TestHistoryAndTransitionsRejectStrictInvalidQueriesBeforeStore(t *testing.T) {
	queries := []string{
		"from=", "to=", "cursor=", "limit=", "from=not-time",
		"from=2026-08-16T00%3A00%3A00Z&to=2026-08-15T00%3A00%3A00Z",
		"cursor=not-base64", "limit=0", "limit=201", "limit=-1", "limit=%2B1", "limit=01", "limit=1.0",
		"limit=1&limit=2", "from=2026-08-15T00%3A00%3A00Z&from=2026-08-15T01%3A00%3A00Z",
		"offset=1", "unknown=x", "limit=1;offset=2", "cursor=%zz",
	}
	for _, child := range []string{"history", "transitions"} {
		for _, query := range queries {
			t.Run(child+"/"+query, func(t *testing.T) {
				f := newHistoryAPIFixture(t)
				endpoint := f.store.seedEndpoint(false)
				rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/" + child + "?" + query)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
				}
				assertErrorCode(t, rec.Body.Bytes(), "invalid_query")
				snapshot := f.store.historySnapshot()
				if snapshot.historyCalls+snapshot.transitionCalls != 0 {
					t.Fatalf("Store called for invalid query: %#v", snapshot)
				}
			})
		}
	}
}

func TestHistoryAndTransitionsRejectMalformedAndNilUUIDBeforeStore(t *testing.T) {
	for _, id := range []string{"not-a-uuid", uuid.Nil.String()} {
		for _, child := range []string{"history", "transitions"} {
			f := newHistoryAPIFixture(t)
			rec := f.get("/api/v1/endpoints/" + id + "/" + child)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s/%s status=%d body=%s", id, child, rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_endpoint_id")
			if snapshot := f.store.historySnapshot(); snapshot.historyCalls+snapshot.transitionCalls != 0 {
				t.Fatalf("Store called for invalid ID: %#v", snapshot)
			}
		}
	}
}

func TestHistoryResponseExactFieldsPrivacyNullAndUTCMapping(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	offset := time.FixedZone("private-zone", 5*60*60+30*60)
	checkedAt := time.Date(2026, 8, 15, 15, 30, 0, 123456789, offset)
	scheduledFor := checkedAt.Add(-time.Second)
	f.store.mu.Lock()
	f.store.history[endpoint.ID] = []domain.CheckRecord{{
		ID: uuid.New(), EndpointID: endpoint.ID, ScheduledFor: scheduledFor, CheckedAt: checkedAt,
		StatusCode: nil, Latency: 1234 * time.Millisecond, State: domain.HealthUnhealthy, ErrorType: "timeout",
	}}
	f.store.mu.Unlock()

	rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/history")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var page struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || len(page.Items[0]) != 7 {
		t.Fatalf("history response fields=%s", rec.Body.String())
	}
	for _, required := range []string{"id", "scheduled_for", "checked_at", "status_code", "latency_ms", "state", "error_type"} {
		if _, ok := page.Items[0][required]; !ok {
			t.Fatalf("missing %s in %s", required, rec.Body.String())
		}
	}
	if string(page.Items[0]["status_code"]) != "null" || strings.Contains(rec.Body.String(), endpoint.ID.String()) {
		t.Fatalf("nullable status/privacy response=%s", rec.Body.String())
	}
	decoded := decodeHistoryPage(t, strings.NewReader(rec.Body.String()))
	if decoded.Items[0].ScheduledFor.Location() != time.UTC || decoded.Items[0].CheckedAt.Location() != time.UTC || decoded.Items[0].LatencyMS != 1234 {
		t.Fatalf("mapped item=%#v", decoded.Items[0])
	}
}

func TestTransitionResponseExactFieldsPrivacyAndUTCMapping(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	offset := time.FixedZone("private-zone", -7*60*60)
	at := time.Date(2026, 8, 15, 3, 0, 0, 987654321, offset)
	f.store.seedTransitions(endpoint.ID, at)
	rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/transitions")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var page struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || len(page.Items[0]) != 5 || strings.Contains(rec.Body.String(), endpoint.ID.String()) {
		t.Fatalf("transition privacy/fields=%s", rec.Body.String())
	}
	decoded := decodeTransitionPage(t, strings.NewReader(rec.Body.String()))
	if decoded.Items[0].ScheduledFor.Location() != time.UTC || decoded.Items[0].TransitionedAt.Location() != time.UTC {
		t.Fatalf("mapped transition=%#v", decoded.Items[0])
	}
}

func TestHistoryAndTransitionPaginationLimitsAndEqualTimestampKeysets(t *testing.T) {
	for _, child := range []string{"history", "transitions"} {
		t.Run(child, func(t *testing.T) {
			f := newHistoryAPIFixture(t)
			endpoint := f.store.seedEndpoint(false)
			at := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
			if child == "history" {
				f.store.seedResults(endpoint.ID, at, at, at)
			} else {
				f.store.seedTransitions(endpoint.ID, at, at, at)
			}
			path := "/api/v1/endpoints/" + endpoint.ID.String() + "/" + child + "?limit=1"
			seen := make(map[uuid.UUID]struct{})
			for pageNumber := 0; path != ""; pageNumber++ {
				if pageNumber > 3 {
					t.Fatal("pagination did not terminate")
				}
				rec := f.get(path)
				if rec.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
				}
				if child == "history" {
					page := decodeHistoryPage(t, rec.Body)
					if len(page.Items) != 1 {
						t.Fatalf("items=%d", len(page.Items))
					}
					seen[page.Items[0].ID] = struct{}{}
					if page.NextCursor == "" {
						path = ""
					} else {
						path = "/api/v1/endpoints/" + endpoint.ID.String() + "/history?limit=1&cursor=" + url.QueryEscape(page.NextCursor)
					}
				} else {
					page := decodeTransitionPage(t, rec.Body)
					if len(page.Items) != 1 {
						t.Fatalf("items=%d", len(page.Items))
					}
					seen[page.Items[0].ID] = struct{}{}
					if page.NextCursor == "" {
						path = ""
					} else {
						path = "/api/v1/endpoints/" + endpoint.ID.String() + "/transitions?limit=1&cursor=" + url.QueryEscape(page.NextCursor)
					}
				}
			}
			if len(seen) != 3 {
				t.Fatalf("unique IDs=%d, want 3", len(seen))
			}
		})
	}

	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	f.store.seedResultCount(endpoint.ID, 201)
	f.store.seedTransitionCount(endpoint.ID, 201)
	for _, child := range []string{"history", "transitions"} {
		if got := len(decodeRawItems(t, f.get("/api/v1/endpoints/"+endpoint.ID.String()+"/"+child).Body)); got != 50 {
			t.Fatalf("%s default items=%d, want 50", child, got)
		}
		if got := len(decodeRawItems(t, f.get("/api/v1/endpoints/"+endpoint.ID.String()+"/"+child+"?limit=200").Body)); got != 200 {
			t.Fatalf("%s max items=%d, want 200", child, got)
		}
	}
}

func TestHistoryAndTransitionsMapMissingAndRedactStoreErrors(t *testing.T) {
	for _, child := range []string{"history", "transitions"} {
		t.Run(child+" missing", func(t *testing.T) {
			f := newHistoryAPIFixture(t)
			rec := f.get("/api/v1/endpoints/" + uuid.NewString() + "/" + child)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "endpoint_not_found")
		})
		t.Run(child+" error", func(t *testing.T) {
			f := newHistoryAPIFixture(t)
			endpoint := f.store.seedEndpoint(false)
			if child == "history" {
				f.store.historyErr = errors.New("sentinel-history-database-secret")
			} else {
				f.store.transitionErr = errors.New("sentinel-transition-database-secret")
			}
			rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/" + child)
			if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "sentinel") {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "internal_error")
		})
	}
}

func TestHistoryAndTransitionsNilResultsSerializeEmptyAndInvalidStoreValuesFailClosed(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	for _, child := range []string{"history", "transitions"} {
		rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/" + child)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"items":[]`) {
			t.Fatalf("%s status=%d body=%s", child, rec.Code, rec.Body.String())
		}
	}

	f.store.mu.Lock()
	f.store.history[endpoint.ID] = []domain.CheckRecord{{
		ID: uuid.New(), EndpointID: endpoint.ID, ScheduledFor: time.Now(), CheckedAt: time.Now(),
		Latency: 1500 * time.Microsecond, State: domain.HealthHealthy,
	}}
	f.store.historyNextOverride = &domain.HistoryCursor{}
	f.store.mu.Unlock()
	rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/history")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("invalid Store page status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "internal_error")
}

func TestHistoryRejectsUnboundedDirectStoreErrorTypeWithoutDisclosure(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	at := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	f.store.mu.Lock()
	f.store.history[endpoint.ID] = []domain.CheckRecord{{
		ID: uuid.New(), EndpointID: endpoint.ID, ScheduledFor: at, CheckedAt: at,
		Latency: time.Millisecond, State: domain.HealthUnhealthy,
		ErrorType: "postgres://private-user:secret@database/raw-error",
	}}
	f.store.mu.Unlock()

	rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/history")
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "private-user") || strings.Contains(rec.Body.String(), "secret") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "internal_error")
}

func TestHistoryRoutesAuthenticationMethodAllowAndBoundedTemplates(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	for _, child := range []string{"history", "transitions"} {
		path := "/api/v1/endpoints/" + endpoint.ID.String() + "/" + child
		unauthorized := httptest.NewRecorder()
		f.router.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, path, nil))
		if unauthorized.Code != http.StatusUnauthorized || unauthorized.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("%s unauthenticated status=%d headers=%v", child, unauthorized.Code, unauthorized.Header())
		}
		before := f.logs.Len()
		req := httptest.NewRequest(http.MethodPost, path+"?private=sentinel", nil)
		req.Header.Set("Authorization", "Bearer "+f.token)
		rec := httptest.NewRecorder()
		f.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET" {
			t.Fatalf("%s method status=%d Allow=%q", child, rec.Code, rec.Header().Get("Allow"))
		}
		entries := f.logs.AllUntimed()
		wantRoute := "/api/v1/endpoints/{id}/" + child
		if len(entries) != before+1 || entries[len(entries)-1].ContextMap()["route"] != wantRoute {
			t.Fatalf("%s route log=%#v", child, entries[len(entries)-1].ContextMap())
		}
		encoded, _ := json.Marshal(entries[len(entries)-1])
		if strings.Contains(string(encoded), endpoint.ID.String()) || strings.Contains(string(encoded), "sentinel") {
			t.Fatalf("route log leaked request detail: %s", encoded)
		}
	}
}

func TestHistoryHandlersConcurrentAccessIsSynchronizedAndRedacted(t *testing.T) {
	f := newHistoryAPIFixture(t)
	endpoint := f.store.seedEndpoint(false)
	f.store.seedResultCount(endpoint.ID, 10)
	f.store.seedTransitionCount(endpoint.ID, 10)
	f.store.historyErr = errors.New("sentinel-concurrent-history-secret")
	const requests = 64
	var wait sync.WaitGroup
	failures := make(chan string, requests)
	for index := range requests {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			child := "history"
			if index%2 == 1 {
				child = "transitions"
			}
			rec := f.get("/api/v1/endpoints/" + endpoint.ID.String() + "/" + child + "?limit=1")
			if rec.Code != http.StatusOK && rec.Code != http.StatusInternalServerError {
				failures <- fmt.Sprintf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "sentinel") {
				failures <- "response leaked Store error"
			}
		}(index)
	}
	wait.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	encoded, err := json.Marshal(f.logs.AllUntimed())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "sentinel-concurrent-history-secret") {
		t.Fatalf("logs leaked Store error: %s", encoded)
	}
}

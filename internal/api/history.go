package api

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

const (
	defaultHistoryPageLimit = 50
	maximumHistoryPageLimit = 200
)

var (
	allHistoryFrom = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	allHistoryTo   = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
)

type historyItem struct {
	ID           uuid.UUID          `json:"id"`
	ScheduledFor time.Time          `json:"scheduled_for"`
	CheckedAt    time.Time          `json:"checked_at"`
	StatusCode   *int               `json:"status_code"`
	LatencyMS    int64              `json:"latency_ms"`
	State        domain.HealthState `json:"state"`
	ErrorType    string             `json:"error_type"`
}

type historyPage struct {
	Items      []historyItem `json:"items"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

type transitionItem struct {
	ID             uuid.UUID          `json:"id"`
	ScheduledFor   time.Time          `json:"scheduled_for"`
	TransitionedAt time.Time          `json:"transitioned_at"`
	FromState      domain.HealthState `json:"from_state"`
	ToState        domain.HealthState `json:"to_state"`
}

type transitionPage struct {
	Items      []transitionItem `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type historyHandlers struct {
	store store.Store
}

type historyQuery struct {
	range_ domain.TimeRange
	cursor string
	limit  int
}

func newHistoryHandlers(storeDependency store.Store) *historyHandlers {
	return &historyHandlers{store: storeDependency}
}

func (h *historyHandlers) history(w http.ResponseWriter, r *http.Request) {
	endpointID, ok := endpointID(w, r)
	if !ok {
		return
	}
	query, err := parseHistoryQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, invalidQueryError)
		return
	}
	var cursor domain.HistoryCursor
	if query.cursor != "" {
		cursor, err = domain.DecodeHistoryCursor(query.cursor)
		if err != nil {
			writeError(w, invalidQueryError)
			return
		}
	}
	records, next, err := h.store.ListHistory(r.Context(), endpointID, query.range_, cursor, query.limit)
	if err != nil {
		writeHistoryStoreError(w, err)
		return
	}
	items := make([]historyItem, 0, len(records))
	for _, record := range records {
		item, ok := mapHistoryItem(endpointID, record)
		if !ok {
			writeError(w, internalError)
			return
		}
		items = append(items, item)
	}
	page := historyPage{Items: items}
	if next != nil {
		page.NextCursor = next.Encode()
		if page.NextCursor == "" {
			writeError(w, internalError)
			return
		}
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *historyHandlers) transitions(w http.ResponseWriter, r *http.Request) {
	endpointID, ok := endpointID(w, r)
	if !ok {
		return
	}
	query, err := parseHistoryQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, invalidQueryError)
		return
	}
	var cursor domain.TransitionCursor
	if query.cursor != "" {
		cursor, err = domain.DecodeTransitionCursor(query.cursor)
		if err != nil {
			writeError(w, invalidQueryError)
			return
		}
	}
	transitions, next, err := h.store.ListTransitions(r.Context(), endpointID, query.range_, cursor, query.limit)
	if err != nil {
		writeHistoryStoreError(w, err)
		return
	}
	items := make([]transitionItem, 0, len(transitions))
	for _, transition := range transitions {
		item, ok := mapTransitionItem(endpointID, transition)
		if !ok {
			writeError(w, internalError)
			return
		}
		items = append(items, item)
	}
	page := transitionPage{Items: items}
	if next != nil {
		page.NextCursor = next.Encode()
		if page.NextCursor == "" {
			writeError(w, internalError)
			return
		}
	}
	writeJSON(w, http.StatusOK, page)
}

func parseHistoryQuery(rawQuery string) (historyQuery, error) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return historyQuery{}, ErrInvalidQuery
	}
	for key, entries := range values {
		if (key != "from" && key != "to" && key != "cursor" && key != "limit") || len(entries) != 1 || entries[0] == "" {
			return historyQuery{}, ErrInvalidQuery
		}
	}

	parsed := historyQuery{
		range_: domain.TimeRange{From: allHistoryFrom, To: allHistoryTo},
		limit:  defaultHistoryPageLimit,
	}
	if entries, ok := values["from"]; ok {
		parsed.range_.From, err = time.Parse(time.RFC3339Nano, entries[0])
		if err != nil {
			return historyQuery{}, ErrInvalidQuery
		}
		parsed.range_.From = parsed.range_.From.UTC()
	}
	if entries, ok := values["to"]; ok {
		parsed.range_.To, err = time.Parse(time.RFC3339Nano, entries[0])
		if err != nil {
			return historyQuery{}, ErrInvalidQuery
		}
		parsed.range_.To = parsed.range_.To.UTC()
	}
	if err := parsed.range_.Validate(); err != nil {
		return historyQuery{}, ErrInvalidQuery
	}
	if entries, ok := values["cursor"]; ok {
		parsed.cursor = entries[0]
	}
	if entries, ok := values["limit"]; ok {
		if !canonicalPositiveInteger(entries[0]) {
			return historyQuery{}, ErrInvalidQuery
		}
		parsed.limit, err = strconv.Atoi(entries[0])
		if err != nil || parsed.limit < 1 || parsed.limit > maximumHistoryPageLimit {
			return historyQuery{}, ErrInvalidQuery
		}
	}
	return parsed, nil
}

func canonicalPositiveInteger(value string) bool {
	if value == "" || value[0] < '1' || value[0] > '9' {
		return false
	}
	for index := 1; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return false
		}
	}
	return true
}

func writeHistoryStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, endpointNotFoundError)
		return
	}
	writeError(w, internalError)
}

func mapHistoryItem(endpointID uuid.UUID, record domain.CheckRecord) (historyItem, bool) {
	if record.ID == uuid.Nil || record.EndpointID != endpointID || record.ScheduledFor.IsZero() || record.CheckedAt.IsZero() ||
		record.Latency < 0 || record.Latency%time.Millisecond != 0 || !record.State.Valid() || record.State == domain.HealthUnknown {
		return historyItem{}, false
	}
	if record.StatusCode != nil && (*record.StatusCode < 100 || *record.StatusCode > 599) {
		return historyItem{}, false
	}
	if !validHistoryOutcome(record.State, record.StatusCode != nil, record.ErrorType) {
		return historyItem{}, false
	}
	latencyMS := int64(record.Latency / time.Millisecond)
	if time.Duration(latencyMS)*time.Millisecond != record.Latency {
		return historyItem{}, false
	}
	return historyItem{
		ID: record.ID, ScheduledFor: record.ScheduledFor.UTC(), CheckedAt: record.CheckedAt.UTC(),
		StatusCode: record.StatusCode, LatencyMS: latencyMS, State: record.State, ErrorType: record.ErrorType,
	}, true
}

func validHistoryOutcome(state domain.HealthState, hasStatus bool, errorType string) bool {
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

func mapTransitionItem(endpointID uuid.UUID, transition domain.StateTransition) (transitionItem, bool) {
	if transition.ID == uuid.Nil || transition.EndpointID != endpointID || transition.ScheduledFor.IsZero() || transition.TransitionedAt.IsZero() ||
		!transition.FromState.Valid() || !transition.ToState.Valid() || transition.FromState == transition.ToState {
		return transitionItem{}, false
	}
	return transitionItem{
		ID: transition.ID, ScheduledFor: transition.ScheduledFor.UTC(), TransitionedAt: transition.TransitionedAt.UTC(),
		FromState: transition.FromState, ToState: transition.ToState,
	}, true
}

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
)

const (
	maximumEndpointRequestBytes = 1 << 20
	defaultEndpointPageLimit    = 50
	maximumEndpointPageLimit    = 200
)

type createEndpointRequest struct {
	Name               string `json:"name,omitempty"`
	URL                string `json:"url"`
	IntervalSeconds    int    `json:"interval_seconds"`
	ExpectedStatusCode int    `json:"expected_status_code"`
}

type endpointResponse struct {
	ID                 uuid.UUID          `json:"id"`
	Name               string             `json:"name,omitempty"`
	URL                string             `json:"url"`
	IntervalSeconds    int                `json:"interval_seconds"`
	ExpectedStatusCode int                `json:"expected_status_code"`
	Enabled            bool               `json:"enabled"`
	DisabledAt         *time.Time         `json:"disabled_at,omitempty"`
	LastCheckedAt      *time.Time         `json:"last_checked_at,omitempty"`
	CurrentState       domain.HealthState `json:"current_state"`
	NextCheckAt        time.Time          `json:"next_check_at"`
	CreatedAt          time.Time          `json:"created_at"`
	UpdatedAt          time.Time          `json:"updated_at"`
}

type endpointPage struct {
	Items []endpointResponse `json:"items"`
}

type endpointHandlers struct {
	store       store.Store
	validateURL func(context.Context, string) error
}

func newEndpointHandlers(storeDependency store.Store, validateURL func(context.Context, string) error) *endpointHandlers {
	return &endpointHandlers{store: storeDependency, validateURL: validateURL}
}

func (h *endpointHandlers) create(w http.ResponseWriter, r *http.Request) {
	request, err := decodeCreateEndpointRequest(w, r)
	if err != nil {
		writeError(w, invalidRequestError)
		return
	}

	request.Name = strings.TrimSpace(request.Name)
	if utf8.RuneCountInString(request.Name) > 120 || strings.TrimSpace(request.URL) == "" ||
		request.IntervalSeconds < 5 || request.IntervalSeconds > 86400 ||
		request.ExpectedStatusCode < 100 || request.ExpectedStatusCode > 599 {
		writeError(w, invalidRequestError)
		return
	}
	if err := h.validateURL(r.Context(), request.URL); err != nil {
		writeError(w, invalidRequestError)
		return
	}

	endpoint, err := h.store.CreateEndpoint(r.Context(), domain.CreateEndpointParams{
		Name: request.Name, URL: request.URL, IntervalSeconds: request.IntervalSeconds,
		ExpectedStatusCode: request.ExpectedStatusCode,
	})
	if err != nil {
		if errors.Is(err, domain.ErrConflict) {
			writeError(w, endpointAlreadyExistsError)
			return
		}
		writeError(w, internalError)
		return
	}
	w.Header().Set("Location", "/api/v1/endpoints/"+endpoint.ID.String())
	writeJSON(w, http.StatusCreated, mapEndpointResponse(endpoint))
}

func decodeCreateEndpointRequest(w http.ResponseWriter, r *http.Request) (*createEndpointRequest, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, ErrInvalidRequest
	}
	mediaType, parameters, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return nil, ErrInvalidRequest
	}
	for name, value := range parameters {
		if name != "charset" || !strings.EqualFold(value, "utf-8") {
			return nil, ErrInvalidRequest
		}
	}
	reader := http.MaxBytesReader(w, r.Body, maximumEndpointRequestBytes)
	encoded, err := io.ReadAll(reader)
	if err != nil || len(encoded) == 0 || !utf8.Valid(encoded) {
		return nil, ErrInvalidRequest
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var request *createEndpointRequest
	if err := decoder.Decode(&request); err != nil || request == nil {
		return nil, ErrInvalidRequest
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, ErrInvalidRequest
	}
	return request, nil
}

func (h *endpointHandlers) list(w http.ResponseWriter, r *http.Request) {
	limit, err := endpointListLimit(r.URL.RawQuery)
	if err != nil {
		writeError(w, invalidQueryError)
		return
	}
	endpoints, err := h.store.ListEndpoints(r.Context(), limit)
	if err != nil {
		writeError(w, internalError)
		return
	}
	items := make([]endpointResponse, 0, len(endpoints))
	for _, endpoint := range endpoints {
		items = append(items, mapEndpointResponse(endpoint))
	}
	writeJSON(w, http.StatusOK, endpointPage{Items: items})
}

func endpointListLimit(rawQuery string) (int, error) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return 0, ErrInvalidQuery
	}
	for key, entries := range values {
		if key != "limit" || len(entries) != 1 {
			return 0, ErrInvalidQuery
		}
	}

	limit := defaultEndpointPageLimit
	if entries, ok := values["limit"]; ok {
		parsed, err := strconv.Atoi(entries[0])
		if err != nil || parsed < 1 || parsed > maximumEndpointPageLimit {
			return 0, ErrInvalidQuery
		}
		limit = parsed
	}
	return limit, nil
}

func (h *endpointHandlers) get(w http.ResponseWriter, r *http.Request) {
	id, ok := endpointID(w, r)
	if !ok {
		return
	}
	endpoint, err := h.store.GetEndpoint(r.Context(), id)
	if err != nil {
		writeEndpointLookupError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mapEndpointResponse(endpoint))
}

func (h *endpointHandlers) disable(w http.ResponseWriter, r *http.Request) {
	id, ok := endpointID(w, r)
	if !ok {
		return
	}
	endpoint, err := h.store.DisableEndpoint(r.Context(), id)
	if err != nil {
		writeEndpointStateError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mapEndpointResponse(endpoint))
}

func (h *endpointHandlers) enable(w http.ResponseWriter, r *http.Request) {
	id, ok := endpointID(w, r)
	if !ok {
		return
	}
	endpoint, err := h.store.EnableEndpoint(r.Context(), id)
	if err != nil {
		writeEndpointStateError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, mapEndpointResponse(endpoint))
}

func (h *endpointHandlers) delete(w http.ResponseWriter, r *http.Request) {
	id, ok := endpointID(w, r)
	if !ok {
		return
	}
	if err := h.store.DeleteEndpoint(r.Context(), id); err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			writeError(w, endpointNotFoundError)
		case errors.Is(err, domain.ErrEndpointEnabled):
			writeError(w, endpointMustBeDisabledError)
		case errors.Is(err, domain.ErrConflict):
			writeError(w, endpointStateConflictError)
		default:
			writeError(w, internalError)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func endpointID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil || id == uuid.Nil {
		writeError(w, invalidEndpointIDError)
		return uuid.Nil, false
	}
	return id, true
}

func writeEndpointLookupError(w http.ResponseWriter, err error) {
	if errors.Is(err, domain.ErrNotFound) {
		writeError(w, endpointNotFoundError)
		return
	}
	writeError(w, internalError)
}

func writeEndpointStateError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, endpointNotFoundError)
	case errors.Is(err, domain.ErrConflict):
		writeError(w, endpointStateConflictError)
	default:
		writeError(w, internalError)
	}
}

func mapEndpointResponse(endpoint domain.Endpoint) endpointResponse {
	return endpointResponse{
		ID: endpoint.ID, Name: endpoint.Name, URL: endpoint.URL,
		IntervalSeconds: endpoint.IntervalSeconds, ExpectedStatusCode: endpoint.ExpectedStatusCode,
		Enabled: endpoint.Enabled, DisabledAt: utcTimePointer(endpoint.DisabledAt),
		LastCheckedAt: utcTimePointer(endpoint.LastCheckedAt), CurrentState: endpoint.CurrentState,
		NextCheckAt: endpoint.NextCheckAt.UTC(), CreatedAt: endpoint.CreatedAt.UTC(),
		UpdatedAt: endpoint.UpdatedAt.UTC(),
	}
}

func utcTimePointer(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	utc := value.UTC()
	return &utc
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		writeError(w, internalError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(encoded, '\n'))
}

package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/sudheerpailu/health-check-service/internal/domain"
)

var (
	// ErrInvalidRequest marks invalid JSON or client input for the stable API
	// mapper. Handlers in later tasks may wrap it with private diagnostics.
	ErrInvalidRequest = errors.New("invalid request")
	// ErrInvalidQuery marks invalid query parameters for the stable API mapper.
	ErrInvalidQuery = errors.New("invalid query")
)

type errorDefinition struct {
	status  int
	code    string
	message string
}

var (
	unauthorizedError           = errorDefinition{http.StatusUnauthorized, "unauthorized", "authentication required"}
	notFoundError               = errorDefinition{http.StatusNotFound, "not_found", "resource not found"}
	methodNotAllowedError       = errorDefinition{http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed"}
	notReadyError               = errorDefinition{http.StatusServiceUnavailable, "not_ready", "service is not ready"}
	invalidRequestError         = errorDefinition{http.StatusBadRequest, "invalid_request", "invalid request"}
	invalidQueryError           = errorDefinition{http.StatusBadRequest, "invalid_query", "invalid query"}
	invalidEndpointIDError      = errorDefinition{http.StatusBadRequest, "invalid_endpoint_id", "invalid endpoint ID"}
	endpointNotFoundError       = errorDefinition{http.StatusNotFound, "endpoint_not_found", "endpoint not found"}
	endpointAlreadyExistsError  = errorDefinition{http.StatusConflict, "endpoint_already_exists", "endpoint already exists"}
	endpointStateConflictError  = errorDefinition{http.StatusConflict, "endpoint_state_conflict", "endpoint state conflict"}
	endpointMustBeDisabledError = errorDefinition{http.StatusConflict, "endpoint_must_be_disabled", "endpoint must be disabled"}
	conflictError               = errorDefinition{http.StatusConflict, "conflict", "resource conflict"}
	internalError               = errorDefinition{http.StatusInternalServerError, "internal_error", "internal server error"}
)

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeMappedError(w http.ResponseWriter, err error) {
	definition := internalError
	switch {
	case errors.Is(err, domain.ErrNotFound):
		definition = notFoundError
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrEndpointEnabled):
		definition = conflictError
	case errors.Is(err, ErrInvalidRequest):
		definition = invalidRequestError
	case errors.Is(err, ErrInvalidQuery):
		definition = invalidQueryError
	}
	writeError(w, definition)
}

func writeError(w http.ResponseWriter, definition errorDefinition) {
	if responseStarted(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(definition.status)
	_ = json.NewEncoder(w).Encode(errorEnvelope{Error: errorBody{
		Code: definition.code, Message: definition.message,
	}})
}

func writeStatus(w http.ResponseWriter, status int, value string) {
	if responseStarted(w) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Status string `json:"status"`
	}{Status: value})
}

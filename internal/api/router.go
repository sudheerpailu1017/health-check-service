// Package api contains the service's HTTP routing boundary.
package api

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/checker"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
)

const (
	readinessProbeTimeout = time.Second
	maximumRequestIDBytes = 128
	unmatchedRoute        = "unmatched"
)

// Dependencies contains the external services needed by the Task 9 router.
// IsShuttingDown is expected to read lifecycle state without blocking.
type Dependencies struct {
	Store          store.Store
	BearerToken    string
	Logger         *zap.Logger
	EventLogger    *observability.Logger
	MetricsHandler http.Handler
	DBProbeResult  func(bool)
	IsShuttingDown func() bool
	// ValidateEndpointURL applies the context-aware checker destination policy.
	// NewRouter installs the production checker-backed implementation when nil.
	ValidateEndpointURL func(context.Context, string) error
}

type requestIDContextKey struct{}

// RequestIDFromContext returns the validated or generated request identifier
// installed by NewRouter.
func RequestIDFromContext(ctx context.Context) (string, bool) {
	requestID, ok := ctx.Value(requestIDContextKey{}).(string)
	return requestID, ok && requestID != ""
}

// NewRouter constructs the public probes and the authenticated API boundary.
// Its signature cannot return an error, so invalid security-critical inputs
// produce an inert handler which fails every request closed.
func NewRouter(deps Dependencies) http.Handler {
	storeDependency := deps.Store
	if isNil(storeDependency) || !validConfiguredToken(deps.BearerToken) {
		return failClosedHandler()
	}

	logger := deps.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	eventLogger := deps.EventLogger
	if eventLogger == nil {
		eventLogger = observability.NewLogger(logger)
	}
	metricsHandler := deps.MetricsHandler
	if isNil(metricsHandler) {
		metricsHandler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
	}
	dbProbeResult := deps.DBProbeResult
	if dbProbeResult == nil {
		dbProbeResult = func(bool) {}
	}
	isShuttingDown := deps.IsShuttingDown
	if isShuttingDown == nil {
		isShuttingDown = func() bool { return false }
	}
	validateEndpointURL := deps.ValidateEndpointURL
	if validateEndpointURL == nil {
		validateEndpointURL = func(ctx context.Context, rawURL string) error {
			return checker.ValidateURL(ctx, rawURL, net.DefaultResolver)
		}
	}

	expectedTokenDigest := tokenDigest(deps.BearerToken)
	router := chi.NewRouter()
	router.Use(requestMetadata)
	router.Use(requestCompletionLogger(eventLogger))
	router.Use(recoverPanics)

	registerRouteMethods(router, "/healthz", "/healthz", routeMethod{
		method: http.MethodGet,
		handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeStatus(w, http.StatusOK, "ok")
		}),
	})
	registerRouteMethods(router, "/readyz", "/readyz", routeMethod{
		method: http.MethodGet,
		handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isShuttingDown() {
				writeError(w, notReadyError)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), readinessProbeTimeout)
			defer cancel()
			if err := storeDependency.Probe(ctx); err != nil || ctx.Err() != nil || isShuttingDown() {
				dbProbeResult(false)
				writeError(w, notReadyError)
				return
			}
			dbProbeResult(true)
			writeStatus(w, http.StatusOK, "ready")
		}),
	})
	registerRouteMethods(router, "/metrics", "/metrics", routeMethod{method: http.MethodGet, handler: metricsHandler})

	apiRouter := chi.NewRouter()
	endpointAPI := newEndpointHandlers(storeDependency, validateEndpointURL)
	historyAPI := newHistoryHandlers(storeDependency)
	registerRouteMethods(apiRouter, "/endpoints", "/api/v1/endpoints",
		routeMethod{method: http.MethodGet, handler: http.HandlerFunc(endpointAPI.list)},
		routeMethod{method: http.MethodPost, handler: http.HandlerFunc(endpointAPI.create)},
	)
	registerRouteMethods(apiRouter, "/endpoints/{id}", "/api/v1/endpoints/{id}",
		routeMethod{method: http.MethodGet, handler: http.HandlerFunc(endpointAPI.get)},
		routeMethod{method: http.MethodDelete, handler: http.HandlerFunc(endpointAPI.delete)},
	)
	registerRouteMethods(apiRouter, "/endpoints/{id}/disable", "/api/v1/endpoints/{id}/disable",
		routeMethod{method: http.MethodPost, handler: http.HandlerFunc(endpointAPI.disable)},
	)
	registerRouteMethods(apiRouter, "/endpoints/{id}/enable", "/api/v1/endpoints/{id}/enable",
		routeMethod{method: http.MethodPost, handler: http.HandlerFunc(endpointAPI.enable)},
	)
	registerRouteMethods(apiRouter, "/endpoints/{id}/history", "/api/v1/endpoints/{id}/history",
		routeMethod{method: http.MethodGet, handler: http.HandlerFunc(historyAPI.history)},
	)
	registerRouteMethods(apiRouter, "/endpoints/{id}/transitions", "/api/v1/endpoints/{id}/transitions",
		routeMethod{method: http.MethodGet, handler: http.HandlerFunc(historyAPI.transitions)},
	)
	registerRouteMethods(apiRouter, "/", "/api/v1", routeMethod{
		method: http.MethodGet, handler: http.HandlerFunc(jsonNotFound),
	})
	apiRouter.NotFound(jsonNotFound)
	apiRouter.MethodNotAllowed(jsonMethodNotAllowed)
	router.Group(func(authenticated chi.Router) {
		authenticated.Use(bearerAuthentication(expectedTokenDigest))
		authenticated.Mount("/api/v1", apiRouter)
	})

	router.NotFound(jsonNotFound)
	router.MethodNotAllowed(jsonMethodNotAllowed)
	return router
}

func failClosedHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, internalError)
	})
}

func validConfiguredToken(token string) bool {
	return utf8.ValidString(token) && utf8.RuneCountInString(token) >= 32
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

func requestMetadata(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := ""
		values := r.Header.Values("X-Request-ID")
		if len(values) == 1 && validRequestID(values[0]) {
			requestID = values[0]
		}
		if requestID == "" {
			requestID = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", requestID)
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func validRequestID(requestID string) bool {
	if requestID == "" || len(requestID) > maximumRequestIDBytes {
		return false
	}
	for _, character := range []byte(requestID) {
		if character >= 'a' && character <= 'z' ||
			character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' ||
			character == '-' || character == '_' || character == '.' || character == ':' {
			continue
		}
		return false
	}
	return true
}

func requestCompletionLogger(logger *observability.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started := time.Now()
			wrapped := newTrackedResponseWriter(chimiddleware.NewWrapResponseWriter(w, r.ProtoMajor))
			defer func() {
				status := wrapped.Status()
				if status == 0 {
					status = http.StatusOK
				}
				route := wrapped.ExplicitRouteTemplate()
				if route == "" {
					route = chi.RouteContext(r.Context()).RoutePattern()
				}
				if route == "" || wrapped.RouteUnmatched() {
					route = unmatchedRoute
				}
				requestID, _ := RequestIDFromContext(r.Context())
				emitRequestCompletion(logger, requestID, r.Method, route, status, time.Since(started).Milliseconds())
			}()
			next.ServeHTTP(wrapped, r)
		})
	}
}

func emitRequestCompletion(logger *observability.Logger, requestID, method, route string, status int, durationMilliseconds int64) {
	logger.APIRequestCompleted(observability.APIRequestCompletedFields{RequestID: requestID, Method: method, Route: route, Status: status, Duration: time.Duration(durationMilliseconds) * time.Millisecond})
}

func recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recover() != nil && !responseStarted(w) {
				writeError(w, internalError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type trackedResponseWriter interface {
	chimiddleware.WrapResponseWriter
	Committed() bool
	ExplicitRouteTemplate() string
	MarkRouteUnmatched()
	RouteUnmatched() bool
	SetExplicitRouteTemplate(string)
}

type basicTrackedResponseWriter struct {
	chimiddleware.WrapResponseWriter
	committed      atomic.Bool
	routeUnmatched atomic.Bool
	routeTemplate  atomic.Pointer[string]
}

func (w *basicTrackedResponseWriter) WriteHeader(status int) {
	w.WrapResponseWriter.WriteHeader(status)
	if status < 100 || status >= 200 || status == http.StatusSwitchingProtocols {
		w.committed.Store(true)
	}
}

func (w *basicTrackedResponseWriter) Write(body []byte) (int, error) {
	w.committed.Store(true)
	return w.WrapResponseWriter.Write(body)
}

func (w *basicTrackedResponseWriter) Committed() bool { return w.committed.Load() }

func (w *basicTrackedResponseWriter) MarkRouteUnmatched() { w.routeUnmatched.Store(true) }

func (w *basicTrackedResponseWriter) RouteUnmatched() bool { return w.routeUnmatched.Load() }

func (w *basicTrackedResponseWriter) SetExplicitRouteTemplate(template string) {
	w.routeTemplate.Store(&template)
}

func (w *basicTrackedResponseWriter) ExplicitRouteTemplate() string {
	template := w.routeTemplate.Load()
	if template == nil {
		return ""
	}
	return *template
}

type flushTrackedResponseWriter struct{ *basicTrackedResponseWriter }

func (w *flushTrackedResponseWriter) Flush() {
	w.committed.Store(true)
	w.WrapResponseWriter.(http.Flusher).Flush()
}

type hijackTrackedResponseWriter struct{ *basicTrackedResponseWriter }

func (w *hijackTrackedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffered, err := w.WrapResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		w.committed.Store(true)
	}
	return connection, buffered, err
}

type flushHijackTrackedResponseWriter struct{ *basicTrackedResponseWriter }

func (w *flushHijackTrackedResponseWriter) Flush() {
	w.committed.Store(true)
	w.WrapResponseWriter.(http.Flusher).Flush()
}

func (w *flushHijackTrackedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffered, err := w.WrapResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		w.committed.Store(true)
	}
	return connection, buffered, err
}

type fancyTrackedResponseWriter struct{ *basicTrackedResponseWriter }

func (w *fancyTrackedResponseWriter) Flush() {
	w.committed.Store(true)
	w.WrapResponseWriter.(http.Flusher).Flush()
}

func (w *fancyTrackedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffered, err := w.WrapResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		w.committed.Store(true)
	}
	return connection, buffered, err
}

func (w *fancyTrackedResponseWriter) ReadFrom(reader io.Reader) (int64, error) {
	w.committed.Store(true)
	return w.WrapResponseWriter.(io.ReaderFrom).ReadFrom(reader)
}

type http2TrackedResponseWriter struct{ *basicTrackedResponseWriter }

func (w *http2TrackedResponseWriter) Flush() {
	w.committed.Store(true)
	w.WrapResponseWriter.(http.Flusher).Flush()
}

func (w *http2TrackedResponseWriter) Push(target string, options *http.PushOptions) error {
	return w.WrapResponseWriter.(http.Pusher).Push(target, options)
}

func newTrackedResponseWriter(w chimiddleware.WrapResponseWriter) trackedResponseWriter {
	basic := &basicTrackedResponseWriter{WrapResponseWriter: w}
	_, flusher := w.(http.Flusher)
	_, hijacker := w.(http.Hijacker)
	_, pusher := w.(http.Pusher)
	_, readerFrom := w.(io.ReaderFrom)
	switch {
	case flusher && hijacker && readerFrom:
		return &fancyTrackedResponseWriter{basic}
	case flusher && hijacker:
		return &flushHijackTrackedResponseWriter{basic}
	case hijacker:
		return &hijackTrackedResponseWriter{basic}
	case flusher && pusher:
		return &http2TrackedResponseWriter{basic}
	case flusher:
		return &flushTrackedResponseWriter{basic}
	default:
		return basic
	}
}

func responseStarted(w http.ResponseWriter) bool {
	state, ok := w.(trackedResponseWriter)
	return ok && state.Committed()
}

func jsonNotFound(w http.ResponseWriter, _ *http.Request) {
	if tracked, ok := w.(trackedResponseWriter); ok {
		tracked.MarkRouteUnmatched()
	}
	writeError(w, notFoundError)
}

func jsonMethodNotAllowed(w http.ResponseWriter, _ *http.Request) {
	writeError(w, methodNotAllowedError)
}

type routeMethod struct {
	method  string
	handler http.Handler
}

func registerRouteMethods(router chi.Router, pattern, logTemplate string, routes ...routeMethod) {
	handlers := make(map[string]http.Handler, len(routes))
	allowed := make([]string, 0, len(routes))
	for _, route := range routes {
		handlers[route.method] = route.handler
		allowed = append(allowed, route.method)
	}
	methodFallback := routeMethodNotAllowed(logTemplate, allowed)
	router.Handle(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler, ok := handlers[r.Method]; ok {
			handler.ServeHTTP(w, r)
			return
		}
		methodFallback.ServeHTTP(w, r)
	}))
}

func routeMethodNotAllowed(logTemplate string, allowed []string) http.Handler {
	allow := strings.Join(allowed, ", ")
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if tracked, ok := w.(trackedResponseWriter); ok {
			tracked.SetExplicitRouteTemplate(logTemplate)
		}
		w.Header().Set("Allow", allow)
		writeError(w, methodNotAllowedError)
	})
}

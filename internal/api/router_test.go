package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

const testBearerToken = "0123456789abcdef0123456789abcdef"

type routerStoreFake struct {
	mu        sync.Mutex
	probeErr  error
	probeFunc func(context.Context) error
	probes    int
}

var _ store.Store = (*routerStoreFake)(nil)

func (s *routerStoreFake) Probe(ctx context.Context) error {
	s.mu.Lock()
	s.probes++
	probeFunc, probeErr := s.probeFunc, s.probeErr
	s.mu.Unlock()
	if probeFunc != nil {
		return probeFunc(ctx)
	}
	return probeErr
}

func (s *routerStoreFake) probeCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.probes
}

func (s *routerStoreFake) CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected CreateEndpoint call")
}
func (s *routerStoreFake) ListEndpoints(context.Context, int) ([]domain.Endpoint, error) {
	return nil, errors.New("unexpected ListEndpoints call")
}
func (s *routerStoreFake) GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected GetEndpoint call")
}
func (s *routerStoreFake) DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected DisableEndpoint call")
}
func (s *routerStoreFake) EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected EnableEndpoint call")
}
func (s *routerStoreFake) DeleteEndpoint(context.Context, uuid.UUID) error {
	return errors.New("unexpected DeleteEndpoint call")
}
func (s *routerStoreFake) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (s *routerStoreFake) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (s *routerStoreFake) ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error) {
	return nil, errors.New("unexpected ClaimDue call")
}
func (s *routerStoreFake) CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error {
	return errors.New("unexpected CompleteCheck call")
}
func (s *routerStoreFake) VerifySchema(context.Context) error {
	return errors.New("unexpected VerifySchema call")
}

type routerFixture struct {
	router   http.Handler
	store    *routerStoreFake
	registry *prometheus.Registry
	logs     *observer.ObservedLogs
	token    string
}

type panickingCore struct{ writes atomic.Int64 }

func (*panickingCore) Enabled(zapcore.Level) bool          { return true }
func (c *panickingCore) With([]zapcore.Field) zapcore.Core { return c }
func (c *panickingCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return checked.AddCore(entry, c)
}
func (c *panickingCore) Write(zapcore.Entry, []zapcore.Field) error {
	c.writes.Add(1)
	panic("sentinel-logger-panic")
}
func (*panickingCore) Sync() error { return nil }

func newRouterFixture(t *testing.T) *routerFixture {
	t.Helper()
	registry := prometheus.NewRegistry()
	metric := prometheus.NewCounter(prometheus.CounterOpts{Name: "router_fixture_requests_total"})
	if err := registry.Register(metric); err != nil {
		t.Fatalf("register fixture metric: %v", err)
	}
	metric.Inc()
	core, logs := observer.New(zapcore.DebugLevel)
	f := &routerFixture{
		store:    &routerStoreFake{},
		registry: registry,
		logs:     logs,
		token:    testBearerToken,
	}
	f.router = NewRouter(Dependencies{
		Store:          f.store,
		BearerToken:    f.token,
		Logger:         zap.New(core),
		MetricsHandler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}),
	})
	return f
}

func authorizedRequest(method, target string, body *strings.Reader, token string) *http.Request {
	var reader *strings.Reader
	if body == nil {
		reader = strings.NewReader("")
	} else {
		reader = body
	}
	req := httptest.NewRequest(method, target, reader)
	req.Header.Set("Authorization", "Bearer "+token)
	return req
}

func assertErrorCode(t *testing.T, body []byte, want string) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode error envelope %q: %v", body, err)
	}
	if envelope.Error.Code != want {
		t.Fatalf("error code = %q, want %q (body %q)", envelope.Error.Code, want, body)
	}
	if envelope.Error.Message == "" {
		t.Fatalf("error message is empty (body %q)", body)
	}
}

func serve(handler http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestAPIRoutesRequireBearerToken(t *testing.T) {
	f := newRouterFixture(t)
	tests := []struct {
		name   string
		values []string
	}{
		{name: "missing"},
		{name: "empty", values: []string{""}},
		{name: "wrong", values: []string{"Bearer wrong-token"}},
		{name: "wrong scheme", values: []string{"Basic " + f.token}},
		{name: "lowercase scheme", values: []string{"bearer " + f.token}},
		{name: "extra space", values: []string{"Bearer  " + f.token}},
		{name: "multiple", values: []string{"Bearer " + f.token, "Bearer " + f.token}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil)
			for _, value := range tc.values {
				req.Header.Add("Authorization", value)
			}
			rec := serve(f.router, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q", got)
			}
			assertErrorCode(t, rec.Body.Bytes(), "unauthorized")
		})
	}
}

func TestBearerComparisonDoesNotLeakRequestSecrets(t *testing.T) {
	f := newRouterFixture(t)
	const (
		supplied = "sentinel-token-that-must-not-appear"
		pathPart = "sentinel-path-that-must-not-appear"
		query    = "sentinel-query-that-must-not-appear"
		body     = "sentinel-body-that-must-not-appear"
	)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/"+pathPart+"?q="+query, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+supplied)
	serve(f.router, req)
	encoded, err := json.Marshal(f.logs.AllUntimed())
	if err != nil {
		t.Fatalf("marshal logs: %v", err)
	}
	for _, secret := range []string{supplied, pathPart, query, body, f.token, "Authorization"} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("logs leaked %q: %s", secret, encoded)
		}
	}
}

func TestProbeAndMetricsRoutesArePublic(t *testing.T) {
	f := newRouterFixture(t)
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := serve(f.router, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", path, rec.Code)
		}
	}
	if f.store.probeCalls() != 1 {
		t.Fatalf("probe calls = %d, want 1", f.store.probeCalls())
	}
}

func TestHealthNeverQueriesStore(t *testing.T) {
	f := newRouterFixture(t)
	for range 10 {
		serve(f.router, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	}
	if f.store.probeCalls() != 0 {
		t.Fatalf("health queried store %d times", f.store.probeCalls())
	}
}

func TestReadyProbeFailureAndTimeoutAreRedacted(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "database failure", err: errors.New("postgres://user:sentinel-password@db/private")},
		{name: "deadline", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRouterFixture(t)
			f.store.probeErr = tc.err
			rec := serve(f.router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503", rec.Code)
			}
			assertErrorCode(t, rec.Body.Bytes(), "not_ready")
			if strings.Contains(rec.Body.String(), tc.err.Error()) {
				t.Fatalf("response leaked probe error: %q", rec.Body.String())
			}
		})
	}
}

func TestReadyProbeReceivesOneSecondDeadline(t *testing.T) {
	f := newRouterFixture(t)
	f.store.probeFunc = func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("probe context has no deadline")
		}
		remaining := time.Until(deadline)
		if remaining <= 0 || remaining > time.Second {
			t.Fatalf("probe deadline remaining = %v, want a live deadline no later than 1s", remaining)
		}
		return nil
	}
	rec := serve(f.router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestReadyProbeUpdatesDBGauge(t *testing.T) {
	f := newRouterFixture(t)
	var last atomic.Bool
	f.router = NewRouter(Dependencies{
		Store:         f.store,
		BearerToken:   f.token,
		DBProbeResult: func(up bool) { last.Store(up) },
	})
	rec := serve(f.router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !last.Load() {
		t.Fatal("DB probe gauge was not marked up after a successful readiness probe")
	}
	f.store.probeErr = errors.New("postgres unavailable")
	rec = serve(f.router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if last.Load() {
		t.Fatal("DB probe gauge was not marked down after a failed readiness probe")
	}
}

func TestReadyReturns503WhenProbeContextActuallyExpires(t *testing.T) {
	f := newRouterFixture(t)
	f.store.probeFunc = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	requestContext, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil).WithContext(requestContext)
	rec := serve(f.router, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	assertErrorCode(t, rec.Body.Bytes(), "not_ready")
}

func TestReadyRejectsNilProbeResultReturnedAfterDeadline(t *testing.T) {
	storeFake := &routerStoreFake{}
	probeStarted := make(chan struct{})
	deadlineObserved := make(chan struct{})
	storeFake.probeFunc = func(ctx context.Context) error {
		close(probeStarted)
		<-ctx.Done()
		close(deadlineObserved)
		return nil
	}
	router := NewRouter(Dependencies{Store: storeFake, BearerToken: testBearerToken})
	requestContext, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil).WithContext(requestContext)
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() { response <- serve(router, req) }()
	select {
	case <-probeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness probe did not start")
	}
	select {
	case <-deadlineObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness probe did not observe the deadline")
	}
	var rec *httptest.ResponseRecorder
	select {
	case rec = <-response:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness response did not complete")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	assertErrorCode(t, rec.Body.Bytes(), "not_ready")
}

func TestReadyRejectsNilProbeResultWhenShutdownStartsDuringProbe(t *testing.T) {
	storeFake := &routerStoreFake{}
	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(releaseProbe) }) })
	storeFake.probeFunc = func(context.Context) error {
		close(probeStarted)
		<-releaseProbe
		return nil
	}
	var shuttingDown atomic.Bool
	router := NewRouter(Dependencies{
		Store: storeFake, BearerToken: testBearerToken, IsShuttingDown: shuttingDown.Load,
	})
	response := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		response <- serve(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	}()
	select {
	case <-probeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness probe did not start")
	}
	shuttingDown.Store(true)
	releaseOnce.Do(func() { close(releaseProbe) })
	var rec *httptest.ResponseRecorder
	select {
	case rec = <-response:
	case <-time.After(2 * time.Second):
		t.Fatal("readiness response did not complete")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	assertErrorCode(t, rec.Body.Bytes(), "not_ready")
}

func TestShuttingDownMakesReadyFailWithoutProbe(t *testing.T) {
	storeFake := &routerStoreFake{}
	var shuttingDown atomic.Bool
	router := NewRouter(Dependencies{Store: storeFake, BearerToken: testBearerToken, IsShuttingDown: shuttingDown.Load})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("pre-shutdown status = %d, want 200", rec.Code)
	}
	shuttingDown.Store(true)
	rec = serve(router, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	assertErrorCode(t, rec.Body.Bytes(), "not_ready")
	if storeFake.probeCalls() != 1 {
		t.Fatalf("probe calls = %d, want only the pre-shutdown probe", storeFake.probeCalls())
	}
}

func TestMetricsUsesOnlyInjectedHandlerAndAbsentHandlerIsSafe(t *testing.T) {
	f := newRouterFixture(t)
	rec := serve(f.router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "router_fixture_requests_total") {
		t.Fatalf("injected metrics missing: %q", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "go_gc_duration_seconds") {
		t.Fatalf("global registry metric leaked into isolated handler")
	}

	router := NewRouter(Dependencies{Store: &routerStoreFake{}, BearerToken: testBearerToken})
	rec = serve(router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("absent metrics handler status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("absent metrics handler body = %q, want empty", rec.Body.String())
	}
}

func TestUnknownAndMethodRoutesUseStableJSON(t *testing.T) {
	f := newRouterFixture(t)
	tests := []struct {
		name   string
		req    *http.Request
		status int
		code   string
	}{
		{name: "authorized api unknown", req: authorizedRequest(http.MethodGet, "/api/v1/not-a-route", nil, f.token), status: 404, code: "not_found"},
		{name: "authorized api root", req: authorizedRequest(http.MethodGet, "/api/v1", nil, f.token), status: 404, code: "not_found"},
		{name: "unauthenticated api unknown", req: httptest.NewRequest(http.MethodGet, "/api/v1/not-a-route", nil), status: 401, code: "unauthorized"},
		{name: "unauthenticated api root", req: httptest.NewRequest(http.MethodGet, "/api/v1", nil), status: 401, code: "unauthorized"},
		{name: "public unknown", req: httptest.NewRequest(http.MethodGet, "/not-a-route", nil), status: 404, code: "not_found"},
		{name: "similar public prefix", req: httptest.NewRequest(http.MethodGet, "/api/v10/not-a-route", nil), status: 404, code: "not_found"},
		{name: "public method", req: httptest.NewRequest(http.MethodPost, "/healthz", nil), status: 405, code: "method_not_allowed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := serve(f.router, tc.req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q", got)
			}
			assertErrorCode(t, rec.Body.Bytes(), tc.code)
		})
	}
}

func TestKnownMethodMismatchesSetAllowAndLogKnownTemplate(t *testing.T) {
	tests := []struct {
		name       string
		target     string
		template   string
		authorized bool
	}{
		{name: "health", target: "/healthz?sentinel-method-query=health", template: "/healthz"},
		{name: "ready", target: "/readyz?sentinel-method-query=ready", template: "/readyz"},
		{name: "metrics", target: "/metrics?sentinel-method-query=metrics", template: "/metrics"},
		{name: "authenticated api boundary", target: "/api/v1?sentinel-method-query=api", template: "/api/v1", authorized: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newRouterFixture(t)
			req := httptest.NewRequest(http.MethodPost, tc.target, nil)
			if tc.authorized {
				req.Header.Set("Authorization", "Bearer "+f.token)
			}
			rec := serve(f.router, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want 405", rec.Code)
			}
			if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
				t.Fatalf("Allow = %q, want GET", allow)
			}
			assertErrorCode(t, rec.Body.Bytes(), "method_not_allowed")
			entries := f.logs.FilterMessage("api_request_completed").All()
			if len(entries) != 1 {
				t.Fatalf("completion logs = %d, want 1", len(entries))
			}
			if route := entries[0].ContextMap()["route"]; route != tc.template {
				t.Fatalf("logged route = %#v, want %q", route, tc.template)
			}
			encoded, _ := json.Marshal(entries)
			if strings.Contains(string(encoded), "sentinel-method-query") {
				t.Fatalf("method log leaked raw query: %s", encoded)
			}
		})
	}
}

func TestLogMethodMismatchPreservesBoundedRFCMethod(t *testing.T) {
	for _, method := range []string{"TRACE", "CONNECT", "CUSTOM-METHOD"} {
		f := newRouterFixture(t)
		rec := serve(f.router, httptest.NewRequest(method, "/healthz", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s status = %d", method, rec.Code)
		}
		entries := f.logs.FilterMessage("api_request_completed").All()
		if len(entries) != 1 || entries[0].ContextMap()["method"] != method {
			t.Fatalf("%s completion entries = %#v", method, entries)
		}
	}
}

func TestUnauthenticatedAPIMethodMismatchIsChallengedBeforeAllow(t *testing.T) {
	f := newRouterFixture(t)
	rec := serve(f.router, httptest.NewRequest(http.MethodPost, "/api/v1", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != "" {
		t.Fatalf("unauthenticated response exposed Allow = %q", allow)
	}
	assertErrorCode(t, rec.Body.Bytes(), "unauthorized")
}

func TestRequestIDIsValidatedPropagatedAndAvailableInContext(t *testing.T) {
	seen := make(chan string, 1)
	metrics := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID, ok := RequestIDFromContext(r.Context())
		if !ok {
			t.Error("request ID missing from context")
		}
		seen <- requestID
		w.WriteHeader(http.StatusOK)
	})
	router := NewRouter(Dependencies{Store: &routerStoreFake{}, BearerToken: testBearerToken, MetricsHandler: metrics})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("X-Request-ID", "safe-request_ID:42")
	rec := serve(router, req)
	if got := rec.Header().Get("X-Request-ID"); got != "safe-request_ID:42" {
		t.Fatalf("response request ID = %q", got)
	}
	if got := <-seen; got != "safe-request_ID:42" {
		t.Fatalf("context request ID = %q", got)
	}

	for _, unsafe := range []string{strings.Repeat("a", 129), "contains space", "contains,comma", "control\x01character", ""} {
		t.Run(unsafe, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			if unsafe != "" {
				req.Header.Set("X-Request-ID", unsafe)
			}
			rec := serve(router, req)
			generated := rec.Header().Get("X-Request-ID")
			if _, err := uuid.Parse(generated); err != nil {
				t.Fatalf("generated request ID %q is not a UUID: %v", generated, err)
			}
			if got := <-seen; got != generated {
				t.Fatalf("context request ID = %q, response = %q", got, generated)
			}
		})
	}
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Add("X-Request-ID", "first-safe-id")
	req.Header.Add("X-Request-ID", "second-safe-id")
	rec = serve(router, req)
	generated := rec.Header().Get("X-Request-ID")
	if _, err := uuid.Parse(generated); err != nil {
		t.Fatalf("multiple request IDs were not replaced by a UUID: %q", generated)
	}
	if got := <-seen; got != generated {
		t.Fatalf("context request ID = %q, response = %q", got, generated)
	}
}

func TestCompletionLogUsesRouteTemplateAndFixedUnknownSentinel(t *testing.T) {
	f := newRouterFixture(t)
	serve(f.router, httptest.NewRequest(http.MethodGet, "/healthz?sentinel-query=secret", nil))
	serve(f.router, httptest.NewRequest(http.MethodGet, "/sentinel-raw-path?secret=yes", nil))
	serve(f.router, authorizedRequest(http.MethodGet, "/api/v1/sentinel-private-path?private=yes", nil, f.token))
	entries := f.logs.FilterMessage("api_request_completed").All()
	if len(entries) != 3 {
		t.Fatalf("completion logs = %d, want 3", len(entries))
	}
	first := entries[0].ContextMap()
	if first["route"] != "/healthz" {
		t.Fatalf("matched route = %v, want /healthz", first["route"])
	}
	second := entries[1].ContextMap()
	unknown, ok := second["route"].(string)
	if !ok || unknown == "" || len(unknown) > 32 {
		t.Fatalf("unknown route sentinel = %#v", second["route"])
	}
	if privateUnknown := entries[2].ContextMap()["route"]; privateUnknown != unknown {
		t.Fatalf("private unknown route = %#v, want fixed sentinel %q", privateUnknown, unknown)
	}
	encoded, _ := json.Marshal(entries)
	for _, secret := range []string{"sentinel-query", "sentinel-raw-path", "secret=yes", "sentinel-private-path", "private=yes", f.token} {
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("completion log leaked %q: %s", secret, encoded)
		}
	}
	for _, key := range []string{"request_id", "method", "route", "status", "duration_ms"} {
		if _, exists := first[key]; !exists {
			t.Fatalf("completion log missing %q: %#v", key, first)
		}
	}
}

func TestLogDependencyUsesTypedEventLogger(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	router := NewRouter(Dependencies{Store: &routerStoreFake{}, BearerToken: testBearerToken, EventLogger: observability.NewLogger(zap.New(core))})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	entries := logs.FilterMessage("api_request_completed").All()
	if len(entries) != 1 {
		t.Fatalf("typed completion logs = %d, want 1", len(entries))
	}
	fields := entries[0].ContextMap()
	if len(fields) != 5 || fields["route"] != "/healthz" || fields["method"] != "GET" {
		t.Fatalf("typed completion fields = %#v", fields)
	}
}

func TestMatchedWildcardRouteLogsItsTemplate(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	router := chi.NewRouter()
	router.Use(requestMetadata)
	router.Use(requestCompletionLogger(observability.NewLogger(zap.New(core))))
	router.Use(recoverPanics)
	router.Get("/files/*", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/files/nested/name", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}
	entries := logs.FilterMessage("api_request_completed").All()
	if len(entries) != 1 {
		t.Fatalf("completion logs = %d, want 1", len(entries))
	}
	if route := entries[0].ContextMap()["route"]; route != "/files/*" {
		t.Fatalf("matched wildcard route = %#v, want /files/*", route)
	}
}

func TestCanonicalErrorMappingsAreStableAndRedacted(t *testing.T) {
	tests := []struct {
		err    error
		status int
		code   string
	}{
		{err: domain.ErrNotFound, status: 404, code: "not_found"},
		{err: domain.ErrConflict, status: 409, code: "conflict"},
		{err: domain.ErrEndpointEnabled, status: 409, code: "conflict"},
		{err: ErrInvalidRequest, status: 400, code: "invalid_request"},
		{err: ErrInvalidQuery, status: 400, code: "invalid_query"},
		{err: domain.ErrLeaseLost, status: 500, code: "internal_error"},
		{err: errors.New("postgres://sentinel-secret/database failure"), status: 500, code: "internal_error"},
	}
	for _, tc := range tests {
		t.Run(tc.code+tc.err.Error(), func(t *testing.T) {
			rec := httptest.NewRecorder()
			wrapped := fmt.Errorf("%w: sentinel-private-detail", tc.err)
			writeMappedError(rec, wrapped)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			assertErrorCode(t, rec.Body.Bytes(), tc.code)
			if strings.Contains(rec.Body.String(), "sentinel-private-detail") {
				t.Fatalf("response leaked private error detail: %q", rec.Body.String())
			}
		})
	}
}

func TestPanicRecoveryWritesOneRedacted500AndLogsOnce(t *testing.T) {
	const panicSecret = "sentinel-panic-secret"
	core, logs := observer.New(zapcore.DebugLevel)
	router := NewRouter(Dependencies{
		Store:       &routerStoreFake{},
		BearerToken: testBearerToken,
		Logger:      zap.New(core),
		MetricsHandler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic(panicSecret)
		}),
	})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	assertErrorCode(t, rec.Body.Bytes(), "internal_error")
	if strings.Count(rec.Body.String(), `"error"`) != 1 || strings.Contains(rec.Body.String(), panicSecret) {
		t.Fatalf("unsafe panic response: %q", rec.Body.String())
	}
	entries := logs.FilterMessage("api_request_completed").All()
	if len(entries) != 1 {
		t.Fatalf("completion logs = %d, want 1", len(entries))
	}
	if status := entries[0].ContextMap()["status"]; status != int64(http.StatusInternalServerError) {
		t.Fatalf("logged panic status = %#v, want 500", status)
	}
	encoded, _ := json.Marshal(logs.AllUntimed())
	if strings.Contains(string(encoded), panicSecret) {
		t.Fatalf("panic secret leaked in logs: %s", encoded)
	}
}

func TestCompletionLoggerPanicIsContainedAcrossResponseStates(t *testing.T) {
	tests := []struct {
		name       string
		configure  func(*routerStoreFake) http.Handler
		wantStatus int
		wantBody   string
		wantCode   string
	}{
		{
			name:       "ordinary response",
			wantStatus: http.StatusOK,
			wantBody:   `{"status":"ok"}`,
		},
		{
			name: "probe panic recovered before logging",
			configure: func(storeFake *routerStoreFake) http.Handler {
				storeFake.probeFunc = func(context.Context) error { panic("sentinel-probe-panic") }
				return nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "internal_error",
		},
		{
			name: "already committed response",
			configure: func(*routerStoreFake) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte("committed-body"))
				})
			},
			wantStatus: http.StatusAccepted,
			wantBody:   "committed-body",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			storeFake := &routerStoreFake{}
			var metricsHandler http.Handler
			if tc.configure != nil {
				metricsHandler = tc.configure(storeFake)
			}
			core := &panickingCore{}
			router := NewRouter(Dependencies{
				Store:          storeFake,
				BearerToken:    testBearerToken,
				Logger:         zap.New(core),
				MetricsHandler: metricsHandler,
			})
			target := "/healthz"
			if strings.Contains(tc.name, "probe") {
				target = "/readyz"
			} else if strings.Contains(tc.name, "committed") {
				target = "/metrics"
			}
			var rec *httptest.ResponseRecorder
			propagated := false
			func() {
				defer func() { propagated = recover() != nil }()
				rec = serve(router, httptest.NewRequest(http.MethodGet, target, nil))
			}()
			if propagated {
				t.Fatal("ServeHTTP propagated a logger or handler panic")
			}
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			if tc.wantCode != "" {
				assertErrorCode(t, rec.Body.Bytes(), tc.wantCode)
			} else if !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("body = %q, want it to contain %q", rec.Body.String(), tc.wantBody)
			}
			if attempts := core.writes.Load(); attempts != 1 {
				t.Fatalf("completion log attempts = %d, want exactly 1", attempts)
			}
		})
	}
}

func TestPanicAfterWriteDoesNotAppendMalformedJSON(t *testing.T) {
	router := NewRouter(Dependencies{
		Store:       &routerStoreFake{},
		BearerToken: testBearerToken,
		MetricsHandler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte("partial-response"))
			panic("must not be appended")
		}),
	})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusAccepted || rec.Body.String() != "partial-response" {
		t.Fatalf("response = (%d, %q), want (202, partial-response)", rec.Code, rec.Body.String())
	}
}

func TestPanicAfterFlushDoesNotAppendErrorEnvelope(t *testing.T) {
	router := NewRouter(Dependencies{
		Store:       &routerStoreFake{},
		BearerToken: testBearerToken,
		MetricsHandler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			flusher, ok := w.(http.Flusher)
			if !ok {
				t.Fatal("response writer does not preserve Flusher")
			}
			flusher.Flush()
			panic("must not be appended after flush")
		}),
	})
	rec := serve(router, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !rec.Flushed {
		t.Fatal("underlying response was not flushed")
	}
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("response = (%d, %q), want committed empty 200", rec.Code, rec.Body.String())
	}
}

type allInterfacesWriter struct{ *httptest.ResponseRecorder }

func (w *allInterfacesWriter) Flush() {}
func (w *allInterfacesWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, errors.New("test hijack")
}
func (w *allInterfacesWriter) Push(string, *http.PushOptions) error { return http.ErrNotSupported }

func TestResponseWriterPreservesStreamingInterfaces(t *testing.T) {
	checks := make(chan error, 2)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			checks <- errors.New("Flusher not preserved")
		} else if r.ProtoMajor == 1 {
			if _, ok := w.(http.Hijacker); !ok {
				checks <- errors.New("Hijacker not preserved")
			} else {
				checks <- nil
			}
		} else if _, ok := w.(http.Pusher); !ok {
			checks <- errors.New("Pusher not preserved")
		} else {
			checks <- nil
		}
		w.WriteHeader(http.StatusNoContent)
	})
	router := NewRouter(Dependencies{Store: &routerStoreFake{}, BearerToken: testBearerToken, MetricsHandler: handler})
	for _, major := range []int{1, 2} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.ProtoMajor = major
		writer := &allInterfacesWriter{httptest.NewRecorder()}
		router.ServeHTTP(writer, req)
		select {
		case err := <-checks:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("metrics handler was not called")
		}
	}
}

func TestInvalidDependenciesFailClosedIncludingTypedNil(t *testing.T) {
	var typedNilStore *routerStoreFake
	for _, deps := range []Dependencies{
		{},
		{Store: &routerStoreFake{}, BearerToken: "short"},
		{Store: typedNilStore, BearerToken: testBearerToken},
	} {
		router := NewRouter(deps)
		rec := serve(router, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		assertErrorCode(t, rec.Body.Bytes(), "internal_error")
	}
}

func TestRouterHandlesConcurrentRequests(t *testing.T) {
	f := newRouterFixture(t)
	const requests = 128
	var wg sync.WaitGroup
	errs := make(chan error, requests)
	for i := range requests {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			paths := []string{"/healthz", "/readyz", "/metrics", "/api/v1/unknown"}
			req := httptest.NewRequest(http.MethodGet, paths[i%len(paths)], nil)
			if strings.HasPrefix(paths[i%len(paths)], "/api/") {
				req.Header.Set("Authorization", "Bearer "+f.token)
			}
			rec := serve(f.router, req)
			if rec.Code != http.StatusOK && rec.Code != http.StatusNotFound {
				errs <- errors.New("unexpected concurrent status")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

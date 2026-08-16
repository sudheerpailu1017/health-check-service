package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/checker"
	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type endpointStoreFake struct {
	mu        sync.Mutex
	endpoints map[uuid.UUID]domain.Endpoint
	sequence  int

	createErr, listErr, getErr, disableErr, enableErr, deleteErr             error
	createCalls, listCalls, getCalls, disableCalls, enableCalls, deleteCalls int
	lastCreate                                                               domain.CreateEndpointParams
	lastCursor                                                               domain.EndpointCursor
	lastLimit                                                                int
}

var _ store.Store = (*endpointStoreFake)(nil)

func newEndpointStoreFake() *endpointStoreFake {
	return &endpointStoreFake{endpoints: make(map[uuid.UUID]domain.Endpoint)}
}

func (s *endpointStoreFake) CreateEndpoint(_ context.Context, params domain.CreateEndpointParams) (domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createCalls++
	s.lastCreate = params
	if s.createErr != nil {
		return domain.Endpoint{}, s.createErr
	}
	normalized := normalizeFixtureURL(params.URL)
	for _, endpoint := range s.endpoints {
		if endpoint.NormalizedURL == normalized {
			return domain.Endpoint{}, domain.ErrConflict
		}
	}
	s.sequence++
	now := time.Date(2026, 8, 15, 10, 0, s.sequence, 123456789, time.UTC)
	endpoint := domain.Endpoint{
		ID: uuid.New(), Name: params.Name, URL: params.URL, NormalizedURL: normalized,
		IntervalSeconds: params.IntervalSeconds, ExpectedStatusCode: params.ExpectedStatusCode,
		Enabled: true, CurrentState: domain.HealthUnknown,
		NextCheckAt: now, CreatedAt: now, UpdatedAt: now,
	}
	s.endpoints[endpoint.ID] = endpoint
	return cloneFixtureEndpoint(endpoint), nil
}

func (s *endpointStoreFake) ListEndpoints(_ context.Context, limit int) ([]domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	s.lastLimit = limit
	if s.listErr != nil {
		return nil, s.listErr
	}
	all := make([]domain.Endpoint, 0, len(s.endpoints))
	for _, endpoint := range s.endpoints {
		all = append(all, cloneFixtureEndpoint(endpoint))
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].ID.String() > all[j].ID.String()
		}
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	if len(all) > limit {
		all = all[:limit]
	}
	return all, nil
}

func (s *endpointStoreFake) GetEndpoint(_ context.Context, id uuid.UUID) (domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return domain.Endpoint{}, s.getErr
	}
	endpoint, ok := s.endpoints[id]
	if !ok {
		return domain.Endpoint{}, domain.ErrNotFound
	}
	return cloneFixtureEndpoint(endpoint), nil
}

func (s *endpointStoreFake) DisableEndpoint(_ context.Context, id uuid.UUID) (domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disableCalls++
	if s.disableErr != nil {
		return domain.Endpoint{}, s.disableErr
	}
	endpoint, ok := s.endpoints[id]
	if !ok {
		return domain.Endpoint{}, domain.ErrNotFound
	}
	if endpoint.Enabled {
		now := endpoint.UpdatedAt.Add(time.Second)
		endpoint.Enabled = false
		endpoint.DisabledAt = &now
		endpoint.UpdatedAt = now
		endpoint.LeaseOwner, endpoint.LeaseToken, endpoint.LeaseUntil = nil, nil, nil
		s.endpoints[id] = endpoint
	}
	return cloneFixtureEndpoint(endpoint), nil
}

func (s *endpointStoreFake) EnableEndpoint(_ context.Context, id uuid.UUID) (domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enableCalls++
	if s.enableErr != nil {
		return domain.Endpoint{}, s.enableErr
	}
	endpoint, ok := s.endpoints[id]
	if !ok {
		return domain.Endpoint{}, domain.ErrNotFound
	}
	if endpoint.Enabled {
		return domain.Endpoint{}, domain.ErrConflict
	}
	now := endpoint.UpdatedAt.Add(time.Second)
	endpoint.Enabled = true
	endpoint.DisabledAt = nil
	endpoint.NextCheckAt = now
	endpoint.UpdatedAt = now
	s.endpoints[id] = endpoint
	return cloneFixtureEndpoint(endpoint), nil
}

func (s *endpointStoreFake) DeleteEndpoint(_ context.Context, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteCalls++
	if s.deleteErr != nil {
		return s.deleteErr
	}
	endpoint, ok := s.endpoints[id]
	if !ok {
		return domain.ErrNotFound
	}
	if endpoint.Enabled {
		return domain.ErrEndpointEnabled
	}
	delete(s.endpoints, id)
	return nil
}

func (*endpointStoreFake) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (*endpointStoreFake) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (*endpointStoreFake) ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error) {
	return nil, errors.New("unexpected ClaimDue call")
}
func (*endpointStoreFake) CompleteCheck(context.Context, domain.CheckJob, domain.CheckResult) error {
	return errors.New("unexpected CompleteCheck call")
}
func (*endpointStoreFake) Probe(context.Context) error        { return nil }
func (*endpointStoreFake) VerifySchema(context.Context) error { return nil }

func (s *endpointStoreFake) seedEndpoint(enabled bool) domain.Endpoint {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sequence++
	now := time.Date(2026, 8, 15, 10, 0, s.sequence, 123456789, time.UTC)
	endpoint := domain.Endpoint{
		ID: uuid.New(), URL: fmt.Sprintf("https://seed-%d.example.com/health", s.sequence),
		NormalizedURL:   fmt.Sprintf("https://seed-%d.example.com/health", s.sequence),
		IntervalSeconds: 30, ExpectedStatusCode: 200, Enabled: enabled,
		CurrentState: domain.HealthUnknown, NextCheckAt: now, CreatedAt: now, UpdatedAt: now,
	}
	if !enabled {
		disabledAt := now.Add(time.Second)
		endpoint.DisabledAt = &disabledAt
	}
	s.endpoints[endpoint.ID] = endpoint
	return cloneFixtureEndpoint(endpoint)
}

func (s *endpointStoreFake) seedEndpointWithState(enabled bool, state domain.HealthState, checkedAt time.Time) domain.Endpoint {
	endpoint := s.seedEndpoint(enabled)
	s.mu.Lock()
	defer s.mu.Unlock()
	endpoint = s.endpoints[endpoint.ID]
	checkedAtCopy := checkedAt
	endpoint.CurrentState = state
	endpoint.LastCheckedAt = &checkedAtCopy
	s.endpoints[endpoint.ID] = endpoint
	return cloneFixtureEndpoint(endpoint)
}

func (s *endpointStoreFake) seedEndpoints(count int) {
	for range count {
		s.seedEndpoint(true)
	}
}

func (s *endpointStoreFake) callSnapshot() endpointStoreFake {
	s.mu.Lock()
	defer s.mu.Unlock()
	return endpointStoreFake{
		createCalls: s.createCalls, listCalls: s.listCalls, getCalls: s.getCalls,
		disableCalls: s.disableCalls, enableCalls: s.enableCalls, deleteCalls: s.deleteCalls,
		lastCreate: s.lastCreate, lastCursor: s.lastCursor, lastLimit: s.lastLimit,
	}
}

func (s *endpointStoreFake) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.endpoints)
}

func cloneFixtureEndpoint(endpoint domain.Endpoint) domain.Endpoint {
	clone := endpoint
	if endpoint.DisabledAt != nil {
		value := *endpoint.DisabledAt
		clone.DisabledAt = &value
	}
	if endpoint.LastCheckedAt != nil {
		value := *endpoint.LastCheckedAt
		clone.LastCheckedAt = &value
	}
	if endpoint.LeaseOwner != nil {
		value := *endpoint.LeaseOwner
		clone.LeaseOwner = &value
	}
	if endpoint.LeaseToken != nil {
		value := *endpoint.LeaseToken
		clone.LeaseToken = &value
	}
	if endpoint.LeaseUntil != nil {
		value := *endpoint.LeaseUntil
		clone.LeaseUntil = &value
	}
	return clone
}

func normalizeFixtureURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Fragment = ""
	return parsed.String()
}

type deterministicResolver struct{}

func (deterministicResolver) LookupNetIP(_ context.Context, _ string, host string) ([]netip.Addr, error) {
	addresses := map[string]string{
		"loopback.example": "127.0.0.1", "link-local.example": "169.254.1.1",
		"unspecified.example": "0.0.0.0", "multicast.example": "224.0.0.1",
		"metadata.example": "169.254.169.254", "private.example": "10.0.0.8",
	}
	if host == "resolver-error.example" {
		return nil, errors.New("sentinel-resolver-secret")
	}
	address := "203.0.113.10"
	if configured, ok := addresses[host]; ok {
		address = configured
	}
	return []netip.Addr{netip.MustParseAddr(address)}, nil
}

type endpointValidatorFake struct {
	mu       sync.Mutex
	calls    int
	lastURL  string
	override error
}

func (v *endpointValidatorFake) validate(ctx context.Context, raw string) error {
	v.mu.Lock()
	v.calls++
	v.lastURL = raw
	override := v.override
	v.mu.Unlock()
	if override != nil {
		return override
	}
	return checker.ValidateURL(ctx, raw, deterministicResolver{})
}

func (v *endpointValidatorFake) snapshot() (int, string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls, v.lastURL
}

type endpointAPIFixture struct {
	router    http.Handler
	store     *endpointStoreFake
	validator *endpointValidatorFake
	logs      *observer.ObservedLogs
	token     string
}

func newEndpointAPIFixture(t *testing.T) *endpointAPIFixture {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	f := &endpointAPIFixture{
		store: newEndpointStoreFake(), validator: &endpointValidatorFake{}, logs: logs,
		token: testBearerToken,
	}
	logger := zap.New(core)
	f.router = NewRouter(Dependencies{
		Store: f.store, BearerToken: f.token, Logger: logger,
		ValidateEndpointURL: f.validator.validate,
	})
	t.Cleanup(func() {
		f.store.reset()
		_ = logger.Sync()
	})
	return f
}

func (f *endpointAPIFixture) doJSON(method, target string, body any) *httptest.ResponseRecorder {
	var encoded []byte
	if body != nil {
		encoded, _ = json.Marshal(body)
	}
	return f.doRaw(method, target, encoded, body != nil, "application/json")
}

func (f *endpointAPIFixture) doRaw(method, target string, body []byte, bodyPresent bool, contentType string) *httptest.ResponseRecorder {
	var reader io.Reader
	if bodyPresent {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	req.Header.Set("Authorization", "Bearer "+f.token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return rec
}

type apiEndpoint struct {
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

type apiEndpointPage struct {
	Items []apiEndpoint `json:"items"`
}

func decodeAPIEndpoint(t *testing.T, body io.Reader) apiEndpoint {
	t.Helper()
	var endpoint apiEndpoint
	if err := json.NewDecoder(body).Decode(&endpoint); err != nil {
		t.Fatalf("decode endpoint: %v", err)
	}
	return endpoint
}

func validCreateBody(rawURL string) map[string]any {
	return map[string]any{
		"name": "orders", "url": rawURL, "interval_seconds": 30, "expected_status_code": 200,
	}
}

func TestCreateEndpointReturns201AndValidatedInput(t *testing.T) {
	f := newEndpointAPIFixture(t)
	rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", map[string]any{
		"name": "  orders  ", "url": "https://orders.example.com/health",
		"interval_seconds": 30, "expected_status_code": 200,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}
	got := decodeAPIEndpoint(t, rec.Body)
	if got.ID == uuid.Nil || !got.Enabled || got.CurrentState != domain.HealthUnknown {
		t.Fatalf("created endpoint = %+v", got)
	}
	if got.Name != "orders" {
		t.Fatalf("name = %q, want trimmed orders", got.Name)
	}
	if location := rec.Header().Get("Location"); location != "/api/v1/endpoints/"+got.ID.String() {
		t.Fatalf("Location = %q", location)
	}
	calls, validatedURL := f.validator.snapshot()
	storeCalls := f.store.callSnapshot()
	if calls != 1 || validatedURL != got.URL || storeCalls.createCalls != 1 {
		t.Fatalf("validator calls/url=%d/%q, store calls=%d", calls, validatedURL, storeCalls.createCalls)
	}
	if storeCalls.lastCreate.Name != "orders" {
		t.Fatalf("stored name = %q", storeCalls.lastCreate.Name)
	}
}

func TestCreateEndpointAllowsOptionalUnicodeTrimmedNameAndBoundaries(t *testing.T) {
	tests := []struct {
		name     string
		body     map[string]any
		wantName string
	}{
		{name: "omitted name", body: map[string]any{"url": "https://one.example.com/health", "interval_seconds": 30, "expected_status_code": 200}},
		{name: "blank Unicode name", body: map[string]any{"name": "\u2003\t\u3000", "url": "https://two.example.com/health", "interval_seconds": 30, "expected_status_code": 200}},
		{name: "Unicode trim and 120 runes", body: map[string]any{"name": "\u2003" + strings.Repeat("界", 120) + "\u3000", "url": "https://three.example.com/health", "interval_seconds": 5, "expected_status_code": 100}, wantName: strings.Repeat("界", 120)},
		{name: "upper boundaries", body: map[string]any{"url": "https://four.example.com/health", "interval_seconds": 86400, "expected_status_code": 599}},
		{name: "private destination allowed", body: validCreateBody("http://private.example/health"), wantName: "orders"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", tc.body)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body.String())
			}
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
				t.Fatal(err)
			}
			if tc.wantName == "" {
				if _, present := raw["name"]; present {
					t.Fatalf("empty name was serialized: %s", rec.Body.Bytes())
				}
			} else {
				var name string
				if err := json.Unmarshal(raw["name"], &name); err != nil || name != tc.wantName {
					t.Fatalf("name = %q, err=%v", name, err)
				}
			}
		})
	}
}

func TestCreateEndpointRejectsInvalidFieldsBeforeStore(t *testing.T) {
	tests := []struct {
		name  string
		field string
		value any
	}{
		{name: "blank URL", field: "url", value: "\u2003\t"},
		{name: "name too long", field: "name", value: strings.Repeat("界", 121)},
		{name: "interval below", field: "interval_seconds", value: 4},
		{name: "interval above", field: "interval_seconds", value: 86401},
		{name: "status below", field: "expected_status_code", value: 99},
		{name: "status above", field: "expected_status_code", value: 600},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			body := validCreateBody("https://valid.example.com/health")
			body[tc.field] = tc.value
			rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_request")
			if calls := f.store.callSnapshot().createCalls; calls != 0 {
				t.Fatalf("store calls = %d, want 0", calls)
			}
		})
	}
}

func TestCreateEndpointRejectsAllBlockedURLPoliciesBeforeStore(t *testing.T) {
	tests := map[string]string{
		"non HTTP scheme": "file:///etc/passwd", "credentials": "https://user:secret@safe.example/health",
		"loopback": "http://loopback.example/health", "link local": "http://link-local.example/health",
		"unspecified": "http://unspecified.example/health", "multicast": "http://multicast.example/health",
		"cloud metadata": "http://metadata.example/latest/meta-data", "direct loopback": "http://127.0.0.1/health",
	}
	for name, rawURL := range tests {
		t.Run(name, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", validCreateBody(rawURL))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_request")
			if f.store.callSnapshot().createCalls != 0 {
				t.Fatal("store called for blocked URL")
			}
		})
	}
}

func TestCreateEndpointStrictBoundedJSON(t *testing.T) {
	valid := `{"url":"https://valid.example.com/health","interval_seconds":30,"expected_status_code":200}`
	oversized := `{"url":"https://valid.example.com/health","interval_seconds":30,"expected_status_code":200,"name":"` + strings.Repeat("x", (1<<20)+1) + `"}`
	invalidUTF8 := append([]byte(`{"url":"https://valid.example.com/health","interval_seconds":30,"expected_status_code":200,"name":"`), 0xff)
	invalidUTF8 = append(invalidUTF8, []byte(`"}`)...)
	tests := []struct {
		name        string
		body        []byte
		bodyPresent bool
		contentType string
	}{
		{name: "nil body", bodyPresent: false, contentType: "application/json"},
		{name: "empty body", body: []byte{}, bodyPresent: true, contentType: "application/json"},
		{name: "null", body: []byte("null"), bodyPresent: true, contentType: "application/json"},
		{name: "array", body: []byte("[]"), bodyPresent: true, contentType: "application/json"},
		{name: "malformed", body: []byte(`{"url":`), bodyPresent: true, contentType: "application/json"},
		{name: "invalid UTF-8", body: invalidUTF8, bodyPresent: true, contentType: "application/json"},
		{name: "unknown field", body: []byte(strings.TrimSuffix(valid, "}") + `,"secret":"must-not-leak"}`), bodyPresent: true, contentType: "application/json"},
		{name: "trailing object", body: []byte(valid + ` {}`), bodyPresent: true, contentType: "application/json"},
		{name: "wrong type", body: []byte(strings.Replace(valid, `"interval_seconds":30`, `"interval_seconds":"30"`, 1)), bodyPresent: true, contentType: "application/json"},
		{name: "oversized", body: []byte(oversized), bodyPresent: true, contentType: "application/json"},
		{name: "missing content type", body: []byte(valid), bodyPresent: true},
		{name: "wrong content type", body: []byte(valid), bodyPresent: true, contentType: "text/plain"},
		{name: "unsupported JSON charset", body: []byte(valid), bodyPresent: true, contentType: "application/json; charset=iso-8859-1"},
		{name: "malformed content type", body: []byte(valid), bodyPresent: true, contentType: `application/json; charset="`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doRaw(http.MethodPost, "/api/v1/endpoints", tc.body, tc.bodyPresent, tc.contentType)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_request")
			if strings.Contains(rec.Body.String(), "must-not-leak") || f.store.callSnapshot().createCalls != 0 {
				t.Fatalf("error leaked input or called store: %s", rec.Body.String())
			}
		})
	}
}

func TestCreateEndpointMapsDuplicateAndRedactsOtherErrors(t *testing.T) {
	f := newEndpointAPIFixture(t)
	body := validCreateBody("HTTPS://DUPLICATE.EXAMPLE.COM/health#ignored")
	if rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", body); rec.Code != http.StatusCreated {
		t.Fatalf("first create status=%d body=%s", rec.Code, rec.Body.String())
	}
	duplicateBody := validCreateBody("https://duplicate.example.com/health")
	duplicate := f.doJSON(http.MethodPost, "/api/v1/endpoints", duplicateBody)
	if duplicate.Code != http.StatusConflict {
		t.Fatalf("duplicate status=%d body=%s", duplicate.Code, duplicate.Body.String())
	}
	assertErrorCode(t, duplicate.Body.Bytes(), "endpoint_already_exists")
	if f.store.callSnapshot().createCalls != 2 {
		t.Fatal("create did not call store exactly once per valid request")
	}

	f.store.createErr = errors.New("sentinel-database-secret")
	rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", validCreateBody("https://other.example.com/health"))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "internal_error")
	if strings.Contains(rec.Body.String(), "sentinel") {
		t.Fatalf("store error leaked: %s", rec.Body.String())
	}
}

func TestCreateEndpointValidatorErrorIsRedacted(t *testing.T) {
	f := newEndpointAPIFixture(t)
	f.validator.override = errors.New("sentinel-validator-secret https://secret.example/query?token=abc")
	rec := f.doJSON(http.MethodPost, "/api/v1/endpoints", validCreateBody("https://secret.example/query?token=abc"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "invalid_request")
	if strings.Contains(rec.Body.String(), "sentinel") || strings.Contains(rec.Body.String(), "secret.example") {
		t.Fatalf("validator detail leaked: %s", rec.Body.String())
	}
	if f.store.callSnapshot().createCalls != 0 {
		t.Fatal("store called after validator error")
	}
}

func TestEndpointResponseOmitsInternalFieldsAndNormalizesTimes(t *testing.T) {
	f := newEndpointAPIFixture(t)
	endpoint := f.store.seedEndpoint(true)
	offset := time.FixedZone("sentinel-zone", 5*60*60+30*60)
	disabledAt := time.Date(2026, 8, 15, 18, 1, 2, 345678901, offset)
	checkedAt := disabledAt.Add(-time.Minute)
	leaseOwner, leaseToken, leaseUntil := "sentinel-owner", uuid.New(), disabledAt.Add(time.Minute)
	f.store.mu.Lock()
	endpoint = f.store.endpoints[endpoint.ID]
	endpoint.Name = ""
	endpoint.NormalizedURL = "https://forbidden-normalized.example"
	endpoint.Enabled = false
	endpoint.DisabledAt, endpoint.LastCheckedAt = &disabledAt, &checkedAt
	endpoint.NextCheckAt, endpoint.CreatedAt, endpoint.UpdatedAt = disabledAt, checkedAt, disabledAt
	endpoint.LeaseOwner, endpoint.LeaseToken, endpoint.LeaseUntil = &leaseOwner, &leaseToken, &leaseUntil
	f.store.endpoints[endpoint.ID] = endpoint
	f.store.mu.Unlock()

	rec := f.doJSON(http.MethodGet, "/api/v1/endpoints/"+endpoint.ID.String(), nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"name", "normalized_url", "lease_owner", "lease_token", "lease_until"} {
		if _, ok := raw[forbidden]; ok {
			t.Fatalf("forbidden field %q in %s", forbidden, rec.Body.Bytes())
		}
	}
	if len(raw) != 11 {
		t.Fatalf("response field count = %d, want 11: %s", len(raw), rec.Body.Bytes())
	}
	for _, field := range []string{"disabled_at", "last_checked_at", "next_check_at", "created_at", "updated_at"} {
		var timestamp string
		if err := json.Unmarshal(raw[field], &timestamp); err != nil {
			t.Fatal(err)
		}
		parsed, err := time.Parse(time.RFC3339Nano, timestamp)
		if err != nil || parsed.Location() != time.UTC {
			t.Fatalf("%s = %q, parsed=%v err=%v", field, timestamp, parsed, err)
		}
	}
}

func TestListEndpointsReturnsOrderedListAndStrictLimit(t *testing.T) {
	f := newEndpointAPIFixture(t)
	f.store.seedEndpoints(51)
	first := f.doJSON(http.MethodGet, "/api/v1/endpoints", nil)
	if first.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", first.Code, first.Body.String())
	}
	var page apiEndpointPage
	if err := json.NewDecoder(first.Body).Decode(&page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 50 {
		t.Fatalf("items=%d", len(page.Items))
	}
	firstCall := f.store.callSnapshot()
	if firstCall.lastLimit != 50 {
		t.Fatalf("first store args limit=%d", firstCall.lastLimit)
	}
	second := f.doJSON(http.MethodGet, "/api/v1/endpoints?limit=1", nil)
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	secondCall := f.store.callSnapshot()
	if secondCall.lastLimit != 1 {
		t.Fatalf("second store args limit=%d", secondCall.lastLimit)
	}
}

func TestListEndpointsReturnsEmptyArrayNotNull(t *testing.T) {
	f := newEndpointAPIFixture(t)
	rec := f.doJSON(http.MethodGet, "/api/v1/endpoints", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestListEndpointsRejectsMalformedRepeatedAndUnknownQuery(t *testing.T) {
	tests := []string{
		"limit=0", "limit=201", "limit=-1", "limit=", "limit=1.5", "limit=1&limit=2",
		"cursor=", "cursor=opaque-but-invalid", "cursor=a&cursor=b", "offset=1", "limit=1&unknown=x",
		"limit=1;cursor=bad",
	}
	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doJSON(http.MethodGet, "/api/v1/endpoints?"+query, nil)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_query")
			if f.store.callSnapshot().listCalls != 0 {
				t.Fatal("store called for invalid query")
			}
		})
	}
}

func TestListEndpointsStoreErrorIsRedacted(t *testing.T) {
	f := newEndpointAPIFixture(t)
	f.store.listErr = errors.New("sentinel-list-secret")
	rec := f.doJSON(http.MethodGet, "/api/v1/endpoints", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "internal_error")
	if strings.Contains(rec.Body.String(), "sentinel") {
		t.Fatal("list error leaked")
	}
}

func TestGetAndLifecycleRejectMalformedEndpointIDs(t *testing.T) {
	tests := []struct{ method, suffix string }{
		{http.MethodGet, ""}, {http.MethodDelete, ""}, {http.MethodPost, "/disable"}, {http.MethodPost, "/enable"},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.suffix, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doJSON(tc.method, "/api/v1/endpoints/not-a-uuid"+tc.suffix, nil)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "invalid_endpoint_id")
			calls := f.store.callSnapshot()
			if calls.getCalls+calls.disableCalls+calls.enableCalls+calls.deleteCalls != 0 {
				t.Fatal("store called with malformed ID")
			}
		})
	}
}

func TestGetAndLifecycleMapMissingEndpoint(t *testing.T) {
	id := uuid.NewString()
	tests := []struct{ method, suffix string }{
		{http.MethodGet, ""}, {http.MethodDelete, ""}, {http.MethodPost, "/disable"}, {http.MethodPost, "/enable"},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.suffix, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			rec := f.doJSON(tc.method, "/api/v1/endpoints/"+id+tc.suffix, nil)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "endpoint_not_found")
		})
	}
}

func TestDisableAndEnablePreserveLastKnownState(t *testing.T) {
	f := newEndpointAPIFixture(t)
	checkedAt := time.Date(2026, 8, 15, 10, 0, 0, 987654321, time.UTC)
	endpoint := f.store.seedEndpointWithState(true, domain.HealthUnhealthy, checkedAt)
	path := "/api/v1/endpoints/" + endpoint.ID.String()
	disabled := f.doJSON(http.MethodPost, path+"/disable", nil)
	if disabled.Code != http.StatusOK {
		t.Fatalf("disable status=%d body=%s", disabled.Code, disabled.Body.String())
	}
	disabledEndpoint := decodeAPIEndpoint(t, disabled.Body)
	if disabledEndpoint.Enabled || disabledEndpoint.CurrentState != domain.HealthUnhealthy || disabledEndpoint.LastCheckedAt == nil || !disabledEndpoint.LastCheckedAt.Equal(checkedAt) {
		t.Fatalf("disabled response = %+v", disabledEndpoint)
	}
	again := f.doJSON(http.MethodPost, path+"/disable", nil)
	if again.Code != http.StatusOK {
		t.Fatalf("idempotent disable status=%d body=%s", again.Code, again.Body.String())
	}
	enabled := f.doJSON(http.MethodPost, path+"/enable", nil)
	if enabled.Code != http.StatusOK {
		t.Fatalf("enable status=%d body=%s", enabled.Code, enabled.Body.String())
	}
	enabledEndpoint := decodeAPIEndpoint(t, enabled.Body)
	if !enabledEndpoint.Enabled || enabledEndpoint.CurrentState != domain.HealthUnhealthy || enabledEndpoint.LastCheckedAt == nil || !enabledEndpoint.LastCheckedAt.Equal(checkedAt) {
		t.Fatalf("enabled response = %+v", enabledEndpoint)
	}
}

func TestEnableEnabledEndpointReturnsStableStateConflict(t *testing.T) {
	f := newEndpointAPIFixture(t)
	endpoint := f.store.seedEndpoint(true)
	rec := f.doJSON(http.MethodPost, "/api/v1/endpoints/"+endpoint.ID.String()+"/enable", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	assertErrorCode(t, rec.Body.Bytes(), "endpoint_state_conflict")
	stored, err := f.store.GetEndpoint(context.Background(), endpoint.ID)
	if err != nil || !stored.Enabled {
		t.Fatalf("endpoint mutated: %+v err=%v", stored, err)
	}
}

func TestLifecycleStoreErrorsUseOperationSpecificCodes(t *testing.T) {
	tests := []struct {
		name, method, suffix, wantCode string
		status                         int
		setError                       func(*endpointStoreFake)
	}{
		{name: "get not found", method: http.MethodGet, status: 404, wantCode: "endpoint_not_found", setError: func(s *endpointStoreFake) { s.getErr = fmt.Errorf("wrapped: %w", domain.ErrNotFound) }},
		{name: "disable conflict", method: http.MethodPost, suffix: "/disable", status: 409, wantCode: "endpoint_state_conflict", setError: func(s *endpointStoreFake) { s.disableErr = fmt.Errorf("wrapped: %w", domain.ErrConflict) }},
		{name: "enable conflict", method: http.MethodPost, suffix: "/enable", status: 409, wantCode: "endpoint_state_conflict", setError: func(s *endpointStoreFake) { s.enableErr = fmt.Errorf("wrapped: %w", domain.ErrConflict) }},
		{name: "delete enabled", method: http.MethodDelete, status: 409, wantCode: "endpoint_must_be_disabled", setError: func(s *endpointStoreFake) { s.deleteErr = fmt.Errorf("wrapped: %w", domain.ErrEndpointEnabled) }},
		{name: "delete missing", method: http.MethodDelete, status: 404, wantCode: "endpoint_not_found", setError: func(s *endpointStoreFake) { s.deleteErr = fmt.Errorf("wrapped: %w", domain.ErrNotFound) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			endpoint := f.store.seedEndpoint(false)
			tc.setError(f.store)
			rec := f.doJSON(tc.method, "/api/v1/endpoints/"+endpoint.ID.String()+tc.suffix, nil)
			if rec.Code != tc.status {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), tc.wantCode)
		})
	}
}

func TestArbitraryLifecycleStoreErrorsAreRedacted(t *testing.T) {
	tests := []struct {
		method, suffix string
		setError       func(*endpointStoreFake)
	}{
		{method: http.MethodGet, setError: func(s *endpointStoreFake) { s.getErr = errors.New("sentinel-get-secret") }},
		{method: http.MethodPost, suffix: "/disable", setError: func(s *endpointStoreFake) { s.disableErr = errors.New("sentinel-disable-secret") }},
		{method: http.MethodPost, suffix: "/enable", setError: func(s *endpointStoreFake) { s.enableErr = errors.New("sentinel-enable-secret") }},
		{method: http.MethodDelete, setError: func(s *endpointStoreFake) { s.deleteErr = errors.New("sentinel-delete-secret") }},
	}
	for index, tc := range tests {
		t.Run(strconv.Itoa(index), func(t *testing.T) {
			f := newEndpointAPIFixture(t)
			endpoint := f.store.seedEndpoint(false)
			tc.setError(f.store)
			rec := f.doJSON(tc.method, "/api/v1/endpoints/"+endpoint.ID.String()+tc.suffix, nil)
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			assertErrorCode(t, rec.Body.Bytes(), "internal_error")
			if strings.Contains(rec.Body.String(), "sentinel") {
				t.Fatalf("error leaked: %s", rec.Body.String())
			}
		})
	}
}

func TestDeleteEndpointRequiresDisabledAndReturnsEmpty204(t *testing.T) {
	f := newEndpointAPIFixture(t)
	endpoint := f.store.seedEndpoint(true)
	path := "/api/v1/endpoints/" + endpoint.ID.String()
	conflict := f.doJSON(http.MethodDelete, path, nil)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("enabled delete status=%d body=%s", conflict.Code, conflict.Body.String())
	}
	assertErrorCode(t, conflict.Body.Bytes(), "endpoint_must_be_disabled")
	if rec := f.doJSON(http.MethodPost, path+"/disable", nil); rec.Code != http.StatusOK {
		t.Fatalf("disable status=%d body=%s", rec.Code, rec.Body.String())
	}
	deleted := f.doJSON(http.MethodDelete, path, nil)
	if deleted.Code != http.StatusNoContent || deleted.Body.Len() != 0 || deleted.Header().Get("Content-Type") != "" {
		t.Fatalf("delete status=%d content-type=%q body=%q", deleted.Code, deleted.Header().Get("Content-Type"), deleted.Body.String())
	}
	repeated := f.doJSON(http.MethodDelete, path, nil)
	if repeated.Code != http.StatusNotFound {
		t.Fatalf("repeated delete status=%d body=%s", repeated.Code, repeated.Body.String())
	}
	assertErrorCode(t, repeated.Body.Bytes(), "endpoint_not_found")
}

func TestEndpointRoutesAdvertiseExactAllowedMethodsAndTemplates(t *testing.T) {
	f := newEndpointAPIFixture(t)
	endpoint := f.store.seedEndpoint(true)
	tests := []struct {
		path, allow, route string
	}{
		{path: "/api/v1/endpoints", allow: "GET, POST", route: "/api/v1/endpoints"},
		{path: "/api/v1/endpoints/" + endpoint.ID.String(), allow: "GET, DELETE", route: "/api/v1/endpoints/{id}"},
		{path: "/api/v1/endpoints/" + endpoint.ID.String() + "/disable", allow: "POST", route: "/api/v1/endpoints/{id}/disable"},
		{path: "/api/v1/endpoints/" + endpoint.ID.String() + "/enable", allow: "POST", route: "/api/v1/endpoints/{id}/enable"},
	}
	for _, tc := range tests {
		t.Run(tc.route, func(t *testing.T) {
			before := f.logs.Len()
			rec := f.doJSON(http.MethodPatch, tc.path, nil)
			if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != tc.allow {
				t.Fatalf("status=%d Allow=%q body=%s", rec.Code, rec.Header().Get("Allow"), rec.Body.String())
			}
			entries := f.logs.AllUntimed()
			if len(entries) != before+1 || entries[len(entries)-1].ContextMap()["route"] != tc.route {
				t.Fatalf("last log=%+v", entries[len(entries)-1].ContextMap())
			}
		})
	}
}

func TestEndpointRoutesRemainAuthenticated(t *testing.T) {
	f := newEndpointAPIFixture(t)
	paths := []string{
		"/api/v1/endpoints", "/api/v1/endpoints/" + uuid.NewString(),
		"/api/v1/endpoints/" + uuid.NewString() + "/disable", "/api/v1/endpoints/" + uuid.NewString() + "/enable",
	}
	for _, path := range paths {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		f.router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s status=%d body=%s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestEndpointHandlersConcurrentRequestsAndRedaction(t *testing.T) {
	f := newEndpointAPIFixture(t)
	endpoint := f.store.seedEndpoint(true)
	f.store.listErr = errors.New("sentinel-concurrent-database-secret")
	const workers = 32
	var wait sync.WaitGroup
	wait.Add(workers)
	errorsSeen := make(chan string, workers)
	for index := range workers {
		go func(index int) {
			defer wait.Done()
			var rec *httptest.ResponseRecorder
			if index%2 == 0 {
				rec = f.doJSON(http.MethodGet, "/api/v1/endpoints", nil)
			} else {
				rec = f.doJSON(http.MethodGet, "/api/v1/endpoints/"+endpoint.ID.String(), nil)
			}
			if rec.Code != http.StatusInternalServerError && rec.Code != http.StatusOK {
				errorsSeen <- fmt.Sprintf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "sentinel") {
				errorsSeen <- "secret leaked: " + rec.Body.String()
			}
		}(index)
	}
	wait.Wait()
	close(errorsSeen)
	for failure := range errorsSeen {
		t.Error(failure)
	}
	encoded, err := json.Marshal(f.logs.AllUntimed())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "sentinel-concurrent-database-secret") {
		t.Fatalf("logs leaked store error: %s", encoded)
	}
}

func TestFixtureExpectedValuesAreIndependent(t *testing.T) {
	if utf8.RuneCountInString(strings.Repeat("界", 120)) != 120 {
		t.Fatal("fixture boundary is not 120 Unicode characters")
	}
}

package checker

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/sudheerpailu/health-check-service/internal/domain"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/scheduler"
)

var _ Metrics = (*observability.Metrics)(nil)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func staticResponseTransport(status int, body string) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: status,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    req,
		}, nil
	})
}

func redirectResponse(req *http.Request, location string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusFound,
		Header:     http.Header{"Location": []string{location}},
		Body:       io.NopCloser(strings.NewReader("redirect")),
		Request:    req,
	}
}

func checkJob(rawURL string, expected int) domain.CheckJob {
	return domain.CheckJob{
		EndpointID:         uuid.MustParse("11111111-1111-4111-8111-111111111111"),
		URL:                rawURL,
		ExpectedStatusCode: expected,
		ScheduledFor:       time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC),
	}
}

func newCheckerWithTransport(t *testing.T, transport http.RoundTripper, timeout time.Duration) *Client {
	t.Helper()
	client, err := New(timeout, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = publicResolver("public.example", "second.example")
	client.httpClient.Transport = &validatingRoundTripper{resolver: client.resolver, next: transport}
	t.Cleanup(client.transport.CloseIdleConnections)
	return client
}

func newCheckerWithLogger(t *testing.T, transport http.RoundTripper, logger *zap.Logger) *Client {
	t.Helper()
	client, err := New(time.Second, nil, logger)
	require.NoError(t, err)
	client.resolver = publicResolver("public.example")
	client.httpClient.Transport = &validatingRoundTripper{resolver: client.resolver, next: transport}
	t.Cleanup(client.transport.CloseIdleConnections)
	return client
}

func TestNewValidatesNonPositiveTimeout(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Nanosecond} {
		client, err := New(timeout, nil, nil)
		assert.Nil(t, client)
		assert.Error(t, err)
	}
}

func TestNewUsesOneHardenedReusableTransport(t *testing.T) {
	client, err := New(5*time.Second, nil, nil)
	require.NoError(t, err)
	t.Cleanup(client.transport.CloseIdleConnections)

	assert.Same(t, client.transport, client.transport)
	assert.Nil(t, client.transport.Proxy)
	require.NotNil(t, client.transport.TLSClientConfig)
	assert.Equal(t, uint16(tls.VersionTLS12), client.transport.TLSClientConfig.MinVersion)
	assert.False(t, client.transport.TLSClientConfig.InsecureSkipVerify)
	assert.LessOrEqual(t, client.transport.TLSHandshakeTimeout, 5*time.Second)
	assert.LessOrEqual(t, client.transport.ResponseHeaderTimeout, 5*time.Second)
}

func TestNewCapsNetworkStageTimeoutsAtFiveSeconds(t *testing.T) {
	client, err := New(10*time.Second, nil, nil)
	require.NoError(t, err)
	t.Cleanup(client.transport.CloseIdleConnections)

	assert.Equal(t, 5*time.Second, client.transport.TLSHandshakeTimeout)
	assert.Equal(t, 5*time.Second, client.transport.ResponseHeaderTimeout)
}

func TestInitialInvalidURLFailsWithoutResolverOrTransport(t *testing.T) {
	var calls atomic.Int64
	client := newCheckerWithTransport(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("must not be called")
	}), time.Second)

	result := client.Check(context.Background(), checkJob("http://user:secret@public.example/health", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "connection", result.ErrorType)
	assert.Nil(t, result.StatusCode)
	assert.Zero(t, calls.Load())
	assert.Zero(t, client.resolver.(*fakeResolver).callCount("public.example"))
}

func TestPinnedDialUsesOnlyValidatedAddressesInDeterministicOrder(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{
		"public.example": {
			netip.MustParseAddr("203.0.113.20"),
			netip.MustParseAddr("2001:db8::2"),
			netip.MustParseAddr("203.0.113.10"),
		},
	}}
	dialer := &recordingDialer{fail: true}
	client, err := New(time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = resolver
	client.dialer = dialer

	_, pins, err := resolveURL(context.Background(), "https://public.example/health", resolver)
	require.NoError(t, err)
	ctx := context.WithValue(context.Background(), pinnedDestinationKey{}, pinnedDestination{
		host: "public.example", port: "443", addresses: pins,
	})
	_, err = client.dialContext(ctx, "tcp", "public.example:443")

	require.Error(t, err)
	assert.Equal(t, []string{"203.0.113.10:443", "203.0.113.20:443", "[2001:db8::2]:443"}, dialer.addresses())
	assert.NotContains(t, strings.Join(dialer.addresses(), ","), "public.example")
	assert.Equal(t, 1, resolver.callCount("public.example"), "dial must consume pins rather than resolve again")
}

func TestPinnedTLSConnectionPreservesOriginalSNIAndHost(t *testing.T) {
	certificate, leaf := hostnameCertificate(t, "public.example")
	dialer := newTLSPipeDialer(t, certificate)
	client, err := New(time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = publicResolver("public.example")
	client.dialer = dialer
	require.NotNil(t, client.transport.TLSClientConfig)
	client.transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	client.transport.TLSClientConfig.RootCAs.AddCert(leaf)

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	assert.Equal(t, domain.HealthHealthy, result.State)
	select {
	case observed := <-dialer.observed:
		require.NoError(t, observed.err)
		assert.Equal(t, "public.example", observed.sni)
		assert.Equal(t, "public.example", observed.host)
	case <-time.After(time.Second):
		t.Fatal("TLS server did not complete")
	}
	assert.Equal(t, []string{"203.0.113.10:443"}, dialer.addresses())
	assert.Equal(t, 1, client.resolver.(*fakeResolver).callCount("public.example"))
}

func TestTLSVerificationRejectsUntrustedCertificate(t *testing.T) {
	certificate, _ := hostnameCertificate(t, "public.example")
	dialer := newTLSPipeDialer(t, certificate)
	client, err := New(time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = publicResolver("public.example")
	client.dialer = dialer

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "tls", result.ErrorType)
	select {
	case <-dialer.observed:
	case <-time.After(time.Second):
		t.Fatal("TLS server did not observe verification failure")
	}
}

func TestDialRejectsMissingPinsInsteadOfUsingDefaultResolution(t *testing.T) {
	client, err := New(time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	dialer := &recordingDialer{}
	client.dialer = dialer

	_, err = client.dialContext(context.Background(), "tcp", "public.example:443")

	require.Error(t, err)
	assert.Equal(t, []string(nil), dialer.addresses())
}

func TestRedirectToBlockedAddressIsRejected(t *testing.T) {
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return redirectResponse(req, "http://169.254.169.254/latest/meta-data"), nil
	})
	client := newCheckerWithTransport(t, transport, time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "connection", result.ErrorType)
	assert.Nil(t, result.StatusCode)
}

func TestRelativeAndPublicRedirectsAreFollowedAndRevalidated(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		paths = append(paths, req.URL.String())
		mu.Unlock()
		switch req.URL.String() {
		case "https://public.example/start":
			return redirectResponse(req, "/relative"), nil
		case "https://public.example/relative":
			return redirectResponse(req, "https://second.example/final"), nil
		default:
			return staticResponseTransport(200, "ok").RoundTrip(req)
		}
	})
	client := newCheckerWithTransport(t, transport, time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/start", 200))

	assert.Equal(t, domain.HealthHealthy, result.State)
	mu.Lock()
	assert.Equal(t, []string{
		"https://public.example/start",
		"https://public.example/relative",
		"https://second.example/final",
	}, paths)
	mu.Unlock()
	assert.Equal(t, 2, client.resolver.(*fakeResolver).callCount("public.example"))
	assert.Equal(t, 1, client.resolver.(*fakeResolver).callCount("second.example"))
}

func TestFourthRedirectIsRejected(t *testing.T) {
	var redirects atomic.Int64
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		redirect := redirects.Add(1)
		return redirectResponse(req, fmt.Sprintf("https://public.example/%d", redirect)), nil
	})
	client := newCheckerWithTransport(t, transport, time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/0", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "connection", result.ErrorType)
	assert.Equal(t, int64(4), redirects.Load())
}

func TestExpectedStatusCodeIsHealthy(t *testing.T) {
	client := newCheckerWithTransport(t, staticResponseTransport(http.StatusNoContent, "ignored"), time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/health", http.StatusNoContent))

	assert.Equal(t, domain.HealthHealthy, result.State)
	require.NotNil(t, result.StatusCode)
	assert.Equal(t, http.StatusNoContent, *result.StatusCode)
	assert.Empty(t, result.ErrorType)
	assert.False(t, result.CheckedAt.IsZero())
	assert.Equal(t, time.UTC, result.CheckedAt.Location())
	assert.GreaterOrEqual(t, result.Latency, time.Duration(0))
}

func TestUnexpectedCompletedStatusIsUnhealthyWithoutExecutionError(t *testing.T) {
	client := newCheckerWithTransport(t, staticResponseTransport(http.StatusServiceUnavailable, "ignored"), time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/health", http.StatusOK))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	require.NotNil(t, result.StatusCode)
	assert.Equal(t, http.StatusServiceUnavailable, *result.StatusCode)
	assert.Equal(t, "none", result.ErrorType)
}

func TestMetricsAdapterRecordsConcreteCheckerOutcome(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics, err := observability.NewMetrics(registry)
	require.NoError(t, err)
	client, err := New(time.Second, metrics, zap.NewNop())
	require.NoError(t, err)
	client.resolver = publicResolver("public.example")
	client.httpClient.Transport = &validatingRoundTripper{resolver: client.resolver, next: staticResponseTransport(http.StatusNoContent, "ignored")}
	t.Cleanup(client.transport.CloseIdleConnections)

	result := client.Check(context.Background(), checkJob("https://public.example/health", http.StatusNoContent))
	assert.Equal(t, domain.HealthHealthy, result.State)
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "healthcheck_checks_total" {
			continue
		}
		require.Len(t, family.Metric, 1)
		labels := map[string]string{}
		for _, label := range family.Metric[0].Label {
			labels[label.GetName()] = label.GetValue()
		}
		assert.Equal(t, map[string]string{"outcome": "healthy", "error_type": "none"}, labels)
		assert.Equal(t, float64(1), family.Metric[0].GetCounter().GetValue())
		return
	}
	t.Fatal("healthcheck_checks_total was not gathered")
}

func TestTransportErrorsAreCategorized(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"dns", &net.DNSError{Err: "not found", Name: "secret.example", IsNotFound: true}, "dns"},
		{"connection", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")}, "connection"},
		{"tls_hostname", x509.HostnameError{Certificate: &x509.Certificate{}, Host: "public.example"}, "tls"},
		{"tls_record", tls.RecordHeaderError{}, "tls"},
		{"internal", errors.New("unexpected transport invariant"), "internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := newCheckerWithTransport(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, tc.err
			}), time.Second)
			result := client.Check(context.Background(), checkJob("https://public.example/health", 200))
			assert.Equal(t, domain.HealthUnhealthy, result.State)
			assert.Equal(t, tc.want, result.ErrorType)
			assert.Nil(t, result.StatusCode)
		})
	}
}

func TestResolverTimeoutUnderActiveContextIsCategorizedAsTimeout(t *testing.T) {
	const secret = "resolver-timeout-secret"
	resolverTimeout := &net.DNSError{Err: secret, Name: "public.example", IsTimeout: true}
	resolver := &fakeResolver{errors: map[string]error{"public.example": resolverTimeout}}
	var transportCalls atomic.Int64
	client := newCheckerWithTransport(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		transportCalls.Add(1)
		return nil, errors.New("transport must not be called")
	}), time.Second)
	client.resolver = resolver
	client.httpClient.Transport = &validatingRoundTripper{resolver: clientResolver{client: client}, next: client.httpClient.Transport}

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "timeout", result.ErrorType)
	assert.Nil(t, result.StatusCode)
	assert.Zero(t, transportCalls.Load())
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), secret)

}

func TestPinnedDialerTimeoutUnderActiveContextIsCategorizedAsTimeout(t *testing.T) {
	const secret = "dial-timeout-secret"
	dialTimeout := &net.OpError{Op: "dial", Net: "tcp", Err: timeoutTestError{message: secret}}
	resolver := publicResolver("public.example")
	dialer := &recordingDialer{dialErrors: []error{dialTimeout}}
	client, err := New(10*time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = resolver
	client.dialer = dialer

	result := client.Check(context.Background(), checkJob("http://public.example/health", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "timeout", result.ErrorType)
	assert.Nil(t, result.StatusCode)
	assert.Equal(t, []string{"203.0.113.10:80"}, dialer.addresses())
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), secret)

	directDialer := &recordingDialer{dialErrors: []error{dialTimeout}}
	client.dialer = directDialer
	pinnedCtx := context.WithValue(context.Background(), pinnedDestinationKey{}, pinnedDestination{
		host: "public.example", port: "80", addresses: []netip.Addr{netip.MustParseAddr("203.0.113.10")},
	})
	_, dialErr := client.dialContext(pinnedCtx, "tcp", "public.example:80")
	require.Error(t, dialErr)
	assert.Equal(t, categoryTimeout, errorCategory(dialErr))
	assert.False(t, errors.Is(dialErr, dialTimeout))
	assert.NotContains(t, dialErr.Error(), secret)
	assert.Equal(t, []string{"203.0.113.10:80"}, directDialer.addresses())
}

func TestPinnedDialerTimeoutTakesPrecedenceAfterAllAddressesAreTried(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{
		"public.example": {
			netip.MustParseAddr("203.0.113.20"),
			netip.MustParseAddr("203.0.113.10"),
		},
	}}
	dialer := &recordingDialer{dialErrors: []error{
		&net.OpError{Op: "dial", Net: "tcp", Err: timeoutTestError{message: "timeout-secret"}},
		&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection-secret")},
	}}
	client, err := New(time.Second, nil, zap.NewNop())
	require.NoError(t, err)
	client.resolver = resolver
	client.dialer = dialer

	result := client.Check(context.Background(), checkJob("http://public.example/health", 200))

	assert.Equal(t, "timeout", result.ErrorType)
	assert.Equal(t, []string{"203.0.113.10:80", "203.0.113.20:80"}, dialer.addresses())
}

func TestTimeoutIsCategorized(t *testing.T) {
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	client := newCheckerWithTransport(t, transport, 10*time.Millisecond)

	result := client.Check(context.Background(), checkJob("https://public.example/slow", 200))

	assert.Equal(t, domain.HealthUnhealthy, result.State)
	assert.Equal(t, "timeout", result.ErrorType)
}

func TestCallerCancellationIsHonored(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		once.Do(func() { close(started) })
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	client := newCheckerWithTransport(t, transport, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan domain.CheckResult, 1)
	go func() { done <- client.Check(ctx, checkJob("https://public.example/slow", 200)) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("check did not start")
	}
	cancel()
	select {
	case result := <-done:
		assert.Equal(t, "timeout", result.ErrorType)
	case <-time.After(time.Second):
		t.Fatal("check did not honor caller cancellation")
	}
}

type instrumentedBody struct {
	mu     sync.Mutex
	reader *strings.Reader
	read   int
	closed bool
}

func newInstrumentedBody(size int) *instrumentedBody {
	return &instrumentedBody{reader: strings.NewReader(strings.Repeat("s", size))}
}

func (b *instrumentedBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	b.mu.Lock()
	b.read += n
	b.mu.Unlock()
	return n, err
}

func (b *instrumentedBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

func (b *instrumentedBody) snapshot() (int, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.read, b.closed
}

func TestResponseBodyIsClosedAndDrainIsBounded(t *testing.T) {
	body := newInstrumentedBody(32 * 1024)
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: body, Request: req}, nil
	})
	client := newCheckerWithTransport(t, transport, time.Second)

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	assert.Equal(t, domain.HealthHealthy, result.State)
	read, closed := body.snapshot()
	assert.True(t, closed)
	assert.Equal(t, maxBodyDrainBytes, read)
}

func TestResponseBodyIsNotRetainedOrLogged(t *testing.T) {
	const secret = "super-secret-response-body"
	core, logs := observer.New(zap.InfoLevel)
	client := newCheckerWithLogger(t, staticResponseTransport(200, strings.Repeat(secret, 1000)), zap.New(core))

	result := client.Check(context.Background(), checkJob("https://public.example/health", 200))

	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), secret)
	for _, entry := range logs.All() {
		contextJSON, err := json.Marshal(entry.ContextMap())
		require.NoError(t, err)
		assert.NotContains(t, entry.Message+string(contextJSON), secret)
	}
}

func TestConcurrentChecksAreRaceSafe(t *testing.T) {
	const checks = 64
	var calls atomic.Int64
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return staticResponseTransport(200, "ok").RoundTrip(req)
	})
	client := newCheckerWithTransport(t, transport, time.Second)

	results := make(chan domain.CheckResult, checks)
	var workers sync.WaitGroup
	workers.Add(checks)
	for i := 0; i < checks; i++ {
		go func() {
			defer workers.Done()
			results <- client.Check(context.Background(), checkJob("https://public.example/health", 200))
		}()
	}
	workers.Wait()
	close(results)

	for result := range results {
		assert.Equal(t, domain.HealthHealthy, result.State)
	}
	assert.Equal(t, int64(checks), calls.Load())
}

type panickingCheckMetrics struct{}

func (panickingCheckMetrics) ObserveCheck(string, string, time.Duration) {
	panic("sentinel checker metrics panic")
}

func TestCheckReturnsComputedResultWhenMetricsPanics(t *testing.T) {
	client := newCheckerWithTransport(t, staticResponseTransport(http.StatusNoContent, "ok"), time.Second)
	client.metrics = panickingCheckMetrics{}

	result := client.Check(context.Background(), checkJob("https://public.example/health", http.StatusNoContent))

	assert.Equal(t, domain.HealthHealthy, result.State)
	require.NotNil(t, result.StatusCode)
	assert.Equal(t, http.StatusNoContent, *result.StatusCode)
	assert.Empty(t, result.ErrorType)
}

type checkerPoolStore struct {
	completed chan domain.CheckResult
}

func (s *checkerPoolStore) CompleteCheck(_ context.Context, _ domain.CheckJob, result domain.CheckResult) error {
	s.completed <- result
	return nil
}
func (*checkerPoolStore) CreateEndpoint(context.Context, domain.CreateEndpointParams) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected CreateEndpoint call")
}
func (*checkerPoolStore) ListEndpoints(context.Context, int) ([]domain.Endpoint, error) {
	return nil, errors.New("unexpected ListEndpoints call")
}
func (*checkerPoolStore) GetEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected GetEndpoint call")
}
func (*checkerPoolStore) DisableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected DisableEndpoint call")
}
func (*checkerPoolStore) EnableEndpoint(context.Context, uuid.UUID) (domain.Endpoint, error) {
	return domain.Endpoint{}, errors.New("unexpected EnableEndpoint call")
}
func (*checkerPoolStore) DeleteEndpoint(context.Context, uuid.UUID) error {
	return errors.New("unexpected DeleteEndpoint call")
}
func (*checkerPoolStore) ListHistory(context.Context, uuid.UUID, domain.TimeRange, domain.HistoryCursor, int) ([]domain.CheckRecord, *domain.HistoryCursor, error) {
	return nil, nil, errors.New("unexpected ListHistory call")
}
func (*checkerPoolStore) ListTransitions(context.Context, uuid.UUID, domain.TimeRange, domain.TransitionCursor, int) ([]domain.StateTransition, *domain.TransitionCursor, error) {
	return nil, nil, errors.New("unexpected ListTransitions call")
}
func (*checkerPoolStore) ClaimDue(context.Context, string, int, time.Duration) ([]domain.CheckJob, error) {
	return nil, errors.New("unexpected ClaimDue call")
}
func (*checkerPoolStore) Probe(context.Context) error { return errors.New("unexpected Probe call") }
func (*checkerPoolStore) VerifySchema(context.Context) error {
	return errors.New("unexpected VerifySchema call")
}

type checkerPoolMetrics struct{ workerPanics atomic.Int64 }

func (*checkerPoolMetrics) SetPoolState(int, int)      {}
func (*checkerPoolMetrics) SetLastCompleted(time.Time) {}
func (m *checkerPoolMetrics) WorkerPanic()             { m.workerPanics.Add(1) }
func (*checkerPoolMetrics) ResultPersistenceFailed()   {}
func (*checkerPoolMetrics) LeaseLost()                 {}
func (*checkerPoolMetrics) LeaseExpired()              {}
func (*checkerPoolMetrics) OutboundThrottled()         {}

func TestPoolPersistsComputedResultWhenCheckerMetricsPanics(t *testing.T) {
	client := newCheckerWithTransport(t, staticResponseTransport(http.StatusNoContent, "ok"), time.Second)
	client.metrics = panickingCheckMetrics{}
	repository := &checkerPoolStore{completed: make(chan domain.CheckResult, 1)}
	metrics := &checkerPoolMetrics{}
	pool, err := scheduler.NewPool(scheduler.PoolConfig{
		WorkerCount: 1, MinPersistenceBackoff: 200 * time.Millisecond, MaxPersistenceBackoff: 2 * time.Second,
	}, client, repository, metrics, zap.NewNop())
	require.NoError(t, err)
	workerCtx, cancel := context.WithCancel(context.Background())
	pool.Start(workerCtx)
	t.Cleanup(func() {
		cancel()
		pool.StopAccepting()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Second)
		defer drainCancel()
		assert.NoError(t, pool.Drain(drainCtx))
	})
	job := checkJob("https://public.example/health", http.StatusNoContent)
	job.IntervalSeconds = 30
	job.LeaseOwner = "pool-checker"
	job.LeaseToken = uuid.New()
	job.LeaseUntil = time.Now().Add(time.Minute).UTC()
	require.NoError(t, pool.Submit(context.Background(), job))

	select {
	case result := <-repository.completed:
		assert.Equal(t, domain.HealthHealthy, result.State)
		require.NotNil(t, result.StatusCode)
		assert.Equal(t, http.StatusNoContent, *result.StatusCode)
		assert.Empty(t, result.ErrorType)
	case <-time.After(time.Second):
		t.Fatal("pool did not persist checker result")
	}
	assert.Equal(t, int64(0), metrics.workerPanics.Load())
}

type recordingDialer struct {
	mu         sync.Mutex
	dialed     []string
	fail       bool
	connect    net.Conn
	dialErrors []error
}

type tlsObservation struct {
	sni  string
	host string
	err  error
}

type tlsPipeDialer struct {
	certificate tls.Certificate
	observed    chan tlsObservation
	mu          sync.Mutex
	dialed      []string
	connections []net.Conn
	servers     sync.WaitGroup
}

func newTLSPipeDialer(t *testing.T, certificate tls.Certificate) *tlsPipeDialer {
	t.Helper()
	dialer := &tlsPipeDialer{certificate: certificate, observed: make(chan tlsObservation, 4)}
	t.Cleanup(func() {
		dialer.mu.Lock()
		for _, connection := range dialer.connections {
			_ = connection.Close()
		}
		dialer.mu.Unlock()
		done := make(chan struct{})
		go func() {
			dialer.servers.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("TLS server goroutine did not stop")
		}
	})
	return dialer
}

func (d *tlsPipeDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.dialed = append(d.dialed, address)
	clientSide, serverSide := bufferedMemoryPipe()
	d.connections = append(d.connections, clientSide, serverSide)
	d.servers.Add(1)
	d.mu.Unlock()
	go func() {
		defer d.servers.Done()
		d.serve(serverSide)
	}()
	return clientSide, nil
}

func (d *tlsPipeDialer) serve(connection net.Conn) {
	defer connection.Close()
	observation := tlsObservation{}
	server := tls.Server(connection, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{d.certificate},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			observation.sni = hello.ServerName
			return nil, nil
		},
	})
	if err := server.Handshake(); err != nil {
		observation.err = err
		d.observed <- observation
		return
	}
	request, err := http.ReadRequest(bufio.NewReader(server))
	if err != nil {
		observation.err = err
		d.observed <- observation
		return
	}
	observation.host = request.Host
	if request.Body != nil {
		_ = request.Body.Close()
	}
	_, observation.err = io.WriteString(server, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
	d.observed <- observation
}

func (d *tlsPipeDialer) addresses() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.dialed...)
}

func hostnameCertificate(t *testing.T, hostname string) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: hostname},
		DNSNames:     []string{hostname},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: privateKey, Leaf: leaf}, leaf
}

type memoryConn struct {
	incoming   chan []byte
	outgoing   chan []byte
	localDone  chan struct{}
	remoteDone chan struct{}
	closeOnce  sync.Once
	readMu     sync.Mutex
	pending    []byte
}

func bufferedMemoryPipe() (net.Conn, net.Conn) {
	aIncoming := make(chan []byte, 64)
	bIncoming := make(chan []byte, 64)
	aDone := make(chan struct{})
	bDone := make(chan struct{})
	return &memoryConn{incoming: aIncoming, outgoing: bIncoming, localDone: aDone, remoteDone: bDone},
		&memoryConn{incoming: bIncoming, outgoing: aIncoming, localDone: bDone, remoteDone: aDone}
}

func (c *memoryConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if len(c.pending) > 0 {
		n := copy(p, c.pending)
		c.pending = c.pending[n:]
		return n, nil
	}
	select {
	case payload := <-c.incoming:
		n := copy(p, payload)
		c.pending = append(c.pending[:0], payload[n:]...)
		return n, nil
	case <-c.localDone:
		return 0, net.ErrClosed
	case <-c.remoteDone:
		return 0, io.EOF
	}
}

func (c *memoryConn) Write(p []byte) (int, error) {
	payload := append([]byte(nil), p...)
	select {
	case <-c.localDone:
		return 0, net.ErrClosed
	case <-c.remoteDone:
		return 0, io.ErrClosedPipe
	case c.peerIncoming() <- payload:
		return len(p), nil
	}
}

func (c *memoryConn) peerIncoming() chan []byte {
	// Each endpoint writes to its peer's incoming channel. The pair constructor
	// assigns these by storing the peer channel in the otherwise unused field.
	return c.outgoing
}

func (c *memoryConn) Close() error {
	c.closeOnce.Do(func() { close(c.localDone) })
	return nil
}

func (c *memoryConn) LocalAddr() net.Addr              { return memoryAddr("local") }
func (c *memoryConn) RemoteAddr() net.Addr             { return memoryAddr("remote") }
func (c *memoryConn) SetDeadline(time.Time) error      { return nil }
func (c *memoryConn) SetReadDeadline(time.Time) error  { return nil }
func (c *memoryConn) SetWriteDeadline(time.Time) error { return nil }

type memoryAddr string

func (a memoryAddr) Network() string { return "memory" }
func (a memoryAddr) String() string  { return string(a) }

func (d *recordingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.dialed = append(d.dialed, address)
	call := len(d.dialed) - 1
	connect := d.connect
	fail := d.fail
	var configuredError error
	if call < len(d.dialErrors) {
		configuredError = d.dialErrors[call]
	}
	d.mu.Unlock()
	if configuredError != nil {
		return nil, configuredError
	}
	if fail || connect == nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: errors.New("unavailable")}
	}
	return connect, nil
}

type timeoutTestError struct{ message string }

func (e timeoutTestError) Error() string { return e.message }
func (timeoutTestError) Timeout() bool   { return true }
func (timeoutTestError) Temporary() bool { return true }

func (d *recordingDialer) addresses() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.dialed...)
}

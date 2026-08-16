package checker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/sudheerpailu/health-check-service/internal/domain"
)

const (
	maxBodyDrainBytes = 4 * 1024
	maxRedirects      = 3
	maxStageTimeout   = 5 * time.Second
)

// Metrics is the smallest checker-owned observability boundary. Implementations
// must use bounded outcome/error vocabularies and be safe for concurrent calls.
type Metrics interface {
	ObserveCheck(string, string, time.Duration)
}

type contextDialer interface {
	DialContext(context.Context, string, string) (net.Conn, error)
}

type clientResolver struct{ client *Client }

func (r clientResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return r.client.resolver.LookupNetIP(ctx, network, host)
}

type Client struct {
	timeout    time.Duration
	metrics    Metrics
	logger     *zap.Logger
	resolver   Resolver
	dialer     contextDialer
	transport  *http.Transport
	httpClient *http.Client
}

type validatingRoundTripper struct {
	resolver Resolver
	next     http.RoundTripper
}

func (r *validatingRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	if request == nil || request.URL == nil || r.next == nil {
		return nil, safeError(categoryInternal)
	}
	parsed, addresses, err := resolveURL(request.Context(), request.URL.String(), r.resolver)
	if err != nil {
		return nil, err
	}
	port := parsed.Port()
	if port == "" {
		if strings.EqualFold(parsed.Scheme, "https") {
			port = "443"
		} else {
			port = "80"
		}
	}
	pins := pinnedDestination{
		host:      strings.ToLower(parsed.Hostname()),
		port:      port,
		addresses: append([]netip.Addr(nil), addresses...),
	}
	ctx := context.WithValue(request.Context(), pinnedDestinationKey{}, pins)
	return r.next.RoundTrip(request.Clone(ctx))
}

type pinnedDestinationKey struct{}

type pinnedDestination struct {
	host      string
	port      string
	addresses []netip.Addr
}

func New(timeout time.Duration, metrics Metrics, logger *zap.Logger) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("checker timeout must be positive")
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	client := &Client{
		timeout:  timeout,
		metrics:  metrics,
		logger:   logger,
		resolver: net.DefaultResolver,
		dialer: &net.Dialer{
			Timeout:   min(timeout, maxStageTimeout),
			KeepAlive: 30 * time.Second,
		},
	}
	stageTimeout := min(timeout, maxStageTimeout)
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           client.dialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   stageTimeout,
		ResponseHeaderTimeout: stageTimeout,
		ExpectContinueTimeout: min(timeout, time.Second),
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
	}
	client.transport = transport
	client.httpClient = &http.Client{
		Transport: &validatingRoundTripper{resolver: clientResolver{client: client}, next: transport},
		CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) > maxRedirects {
				return destinationError("redirect limit exceeded")
			}
			return nil
		},
	}
	return client, nil
}

func (c *Client) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	pins, ok := ctx.Value(pinnedDestinationKey{}).(pinnedDestination)
	if !ok || len(pins.addresses) == 0 || c.dialer == nil {
		return nil, safeError(categoryConnection)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || !strings.EqualFold(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), pins.host) || port != pins.port {
		return nil, safeError(categoryConnection)
	}

	sawTimeout := false
	for i, ip := range pins.addresses {
		if err := ctx.Err(); err != nil {
			return nil, &categorizedError{category: categoryTimeout, message: "request canceled", cause: err}
		}
		attemptCtx := ctx
		cancel := func() {}
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline && i < len(pins.addresses)-1 {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return nil, &categorizedError{category: categoryTimeout, message: "request deadline exceeded", cause: context.DeadlineExceeded}
			}
			attemptDeadline := time.Now().Add(remaining / time.Duration(len(pins.addresses)-i))
			attemptCtx, cancel = context.WithDeadline(ctx, attemptDeadline)
		}
		connection, dialErr := c.dialer.DialContext(attemptCtx, network, net.JoinHostPort(ip.String(), port))
		cancel()
		if dialErr == nil {
			return connection, nil
		}
		if isTimeoutError(dialErr) {
			sawTimeout = true
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, &categorizedError{category: categoryTimeout, message: "request canceled", cause: err}
	}
	if sawTimeout {
		return nil, safeError(categoryTimeout)
	}
	return nil, &categorizedError{category: categoryConnection, message: "connection failed"}
}

func (c *Client) Check(ctx context.Context, job domain.CheckJob) domain.CheckResult {
	started := time.Now()
	result := domain.CheckResult{State: domain.HealthUnhealthy, ErrorType: string(categoryInternal)}

	parsed, host, err := parseDestination(job.URL)
	if err == nil {
		if address, parseErr := netip.ParseAddr(host); parseErr == nil {
			err = validateAddress(address.Unmap())
		}
	}
	if err != nil {
		result.ErrorType = string(classifyExecutionError(err))
		return c.finish(started, result)
	}

	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		result.ErrorType = string(categoryInternal)
		return c.finish(started, result)
	}

	response, err := c.httpClient.Do(request)
	if err != nil {
		if response != nil && response.Body != nil {
			drainAndClose(response.Body)
		}
		result.ErrorType = string(classifyExecutionError(err))
		return c.finish(started, result)
	}
	if response == nil || response.Body == nil {
		result.ErrorType = string(categoryInternal)
		return c.finish(started, result)
	}

	drainAndClose(response.Body)
	status := response.StatusCode
	result.StatusCode = &status
	if status == job.ExpectedStatusCode {
		result.State = domain.HealthHealthy
		result.ErrorType = ""
	} else {
		result.ErrorType = "none"
	}
	return c.finish(started, result)
}

func (c *Client) finish(started time.Time, result domain.CheckResult) domain.CheckResult {
	result.CheckedAt = time.Now().UTC()
	result.Latency = time.Since(started)
	if result.Latency < 0 {
		result.Latency = 0
	}
	if c.metrics != nil {
		outcome := "error"
		errorType := result.ErrorType
		if result.StatusCode != nil {
			errorType = "none"
			if result.State == domain.HealthHealthy {
				outcome = "healthy"
			} else {
				outcome = "unhealthy"
			}
		}
		c.observeCheck(outcome, errorType, result.Latency)
	}
	return result
}

func (c *Client) observeCheck(outcome, errorType string, duration time.Duration) {
	defer func() { _ = recover() }()
	c.metrics.ObserveCheck(outcome, errorType, duration)
}

func (c *Client) CloseIdleConnections() {
	if c == nil || c.transport == nil {
		return
	}
	c.transport.CloseIdleConnections()
}

func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, int64(maxBodyDrainBytes)))
	_ = body.Close()
}

func classifyExecutionError(err error) failureCategory {
	if err == nil {
		return categoryInternal
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return categoryTimeout
	}
	if category := errorCategory(err); category != categoryInternal {
		return category
	}
	var requestFailure *url.Error
	if errors.As(err, &requestFailure) && requestFailure.Err != nil && requestFailure.Err != err {
		return classifyExecutionError(requestFailure.Err)
	}

	var dnsFailure *net.DNSError
	if errors.As(err, &dnsFailure) {
		if dnsFailure.Timeout() {
			return categoryTimeout
		}
		return categoryDNS
	}
	var certificateFailure *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameFailure x509.HostnameError
	var invalidCertificate x509.CertificateInvalidError
	var recordFailure tls.RecordHeaderError
	if errors.As(err, &certificateFailure) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameFailure) || errors.As(err, &invalidCertificate) ||
		errors.As(err, &recordFailure) || strings.Contains(strings.ToLower(err.Error()), "tls:") ||
		strings.Contains(strings.ToLower(err.Error()), "x509:") {
		return categoryTLS
	}
	var networkFailure net.Error
	if errors.As(err, &networkFailure) {
		if networkFailure.Timeout() {
			return categoryTimeout
		}
		return categoryConnection
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return categoryConnection
	}
	return categoryInternal
}

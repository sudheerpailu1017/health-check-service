package checker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

var assert testAssertions
var require testRequirements

type testAssertions struct{}
type testRequirements struct{}

func (testAssertions) Equal(t *testing.T, want, got any, message ...any) bool {
	t.Helper()
	if reflect.DeepEqual(want, got) {
		return true
	}
	t.Errorf("values differ: want=%#v got=%#v%s", want, got, testMessage(message))
	return false
}

func (testAssertions) Error(t *testing.T, err error, message ...any) bool {
	t.Helper()
	if err != nil {
		return true
	}
	t.Errorf("expected error%s", testMessage(message))
	return false
}

func (testAssertions) NoError(t *testing.T, err error, message ...any) bool {
	t.Helper()
	if err == nil {
		return true
	}
	t.Errorf("unexpected error: %v%s", err, testMessage(message))
	return false
}

func (testAssertions) True(t *testing.T, value bool, message ...any) bool {
	t.Helper()
	if value {
		return true
	}
	t.Errorf("expected true%s", testMessage(message))
	return false
}

func (a testAssertions) False(t *testing.T, value bool, message ...any) bool {
	t.Helper()
	return a.True(t, !value, message...)
}

func (testAssertions) Nil(t *testing.T, value any, message ...any) bool {
	t.Helper()
	if isNil(value) {
		return true
	}
	t.Errorf("expected nil, got %#v%s", value, testMessage(message))
	return false
}

func (testAssertions) NotNil(t *testing.T, value any, message ...any) bool {
	t.Helper()
	if !isNil(value) {
		return true
	}
	t.Errorf("expected non-nil%s", testMessage(message))
	return false
}

func (testAssertions) Zero(t *testing.T, value any, message ...any) bool {
	t.Helper()
	if reflect.ValueOf(value).IsZero() {
		return true
	}
	t.Errorf("expected zero, got %#v%s", value, testMessage(message))
	return false
}

func (testAssertions) Empty(t *testing.T, value string, message ...any) bool {
	t.Helper()
	if value == "" {
		return true
	}
	t.Errorf("expected empty, got %q%s", value, testMessage(message))
	return false
}

func (testAssertions) NotContains(t *testing.T, value, fragment string, message ...any) bool {
	t.Helper()
	if !strings.Contains(value, fragment) {
		return true
	}
	t.Errorf("%q unexpectedly contains %q%s", value, fragment, testMessage(message))
	return false
}

func (testAssertions) Same(t *testing.T, want, got any, message ...any) bool {
	t.Helper()
	if !isNil(want) && !isNil(got) && reflect.ValueOf(want).Pointer() == reflect.ValueOf(got).Pointer() {
		return true
	}
	t.Errorf("values do not reference the same object%s", testMessage(message))
	return false
}

func (testAssertions) LessOrEqual(t *testing.T, got, limit time.Duration, message ...any) bool {
	t.Helper()
	if got <= limit {
		return true
	}
	t.Errorf("%v exceeds %v%s", got, limit, testMessage(message))
	return false
}

func (testAssertions) GreaterOrEqual(t *testing.T, got, limit time.Duration, message ...any) bool {
	t.Helper()
	if got >= limit {
		return true
	}
	t.Errorf("%v is below %v%s", got, limit, testMessage(message))
	return false
}

func (testRequirements) NoError(t *testing.T, err error, message ...any) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v%s", err, testMessage(message))
	}
}

func (testRequirements) Error(t *testing.T, err error, message ...any) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error%s", testMessage(message))
	}
}

func (testRequirements) ErrorContains(t *testing.T, err error, fragment string, message ...any) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), fragment) {
		t.Fatalf("error %v does not contain %q%s", err, fragment, testMessage(message))
	}
}

func (testRequirements) Len(t *testing.T, value any, want int, message ...any) {
	t.Helper()
	if reflect.ValueOf(value).Len() != want {
		t.Fatalf("length = %d, want %d%s", reflect.ValueOf(value).Len(), want, testMessage(message))
	}
}

func (testRequirements) NotNil(t *testing.T, value any, message ...any) {
	t.Helper()
	if isNil(value) {
		t.Fatalf("expected non-nil%s", testMessage(message))
	}
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func testMessage(message []any) string {
	if len(message) == 0 {
		return ""
	}
	if format, ok := message[0].(string); ok {
		return ": " + fmt.Sprintf(format, message[1:]...)
	}
	return ": " + fmt.Sprint(message...)
}

type fakeResolver struct {
	mu      sync.Mutex
	answers map[string][]netip.Addr
	errors  map[string]error
	calls   map[string]int
}

func (r *fakeResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if network != "ip" {
		return nil, errors.New("fake resolver only accepts the ip network")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls == nil {
		r.calls = make(map[string]int)
	}
	r.calls[host]++
	if err := r.errors[host]; err != nil {
		return nil, err
	}
	return append([]netip.Addr(nil), r.answers[host]...), nil
}

func (r *fakeResolver) callCount(host string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[host]
}

func publicResolver(hosts ...string) *fakeResolver {
	answers := make(map[string][]netip.Addr, len(hosts))
	for _, host := range hosts {
		answers[host] = []netip.Addr{netip.MustParseAddr("203.0.113.10")}
	}
	return &fakeResolver{answers: answers}
}

func TestRejectsBlockedAddresses(t *testing.T) {
	resolver := &fakeResolver{}
	cases := []string{
		"http://127.0.0.1",
		"http://[::1]",
		"http://169.254.169.254/latest/meta-data",
		"http://169.254.170.2/v2/credentials",
		"http://100.100.100.200/latest/meta-data",
		"http://192.0.0.192/opc/v2/instance",
		"http://[fd00:ec2::254]/latest/meta-data",
		"http://[::ffff:127.0.0.1]",
		"http://[::]",
		"http://[fe80::1]",
		"http://224.0.0.1",
		"http://[ff02::1]",
		"file:///etc/passwd",
		"http://user:pass@example.com",
		"http:///missing-host",
		"http://example.com:0/health",
		"http://example.com:65536/health",
		"http://example.com:/health",
	}
	for _, raw := range cases {
		t.Run(raw, func(t *testing.T) {
			assert.Error(t, ValidateURL(context.Background(), raw, resolver))
		})
	}
	assert.Zero(t, resolver.callCount("example.com"), "syntax and literal-policy failures must not perform DNS")
}

func TestAllowsRFC1918Addresses(t *testing.T) {
	for _, raw := range []string{
		"http://10.0.0.8/health",
		"https://172.16.4.9:8443/health",
		"http://192.168.20.30/health",
	} {
		t.Run(raw, func(t *testing.T) {
			assert.NoError(t, ValidateURL(context.Background(), raw, &fakeResolver{}))
		})
	}
}

func TestRejectsHostnameWhenAnyDNSAnswerIsBlocked(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{
		"mixed.example": {
			netip.MustParseAddr("203.0.113.10"),
			netip.MustParseAddr("127.0.0.1"),
		},
	}}

	err := ValidateURL(context.Background(), "https://mixed.example/health", resolver)

	require.ErrorContains(t, err, "blocked address")
	assert.Equal(t, 1, resolver.callCount("mixed.example"))
}

func TestRejectsResolutionFailuresAndEmptyAnswersWithoutLeakingURL(t *testing.T) {
	const secret = "token=top-secret"
	resolver := &fakeResolver{
		answers: map[string][]netip.Addr{"empty.example": nil},
		errors:  map[string]error{"broken.example": errors.New("resolver exposed upstream detail")},
	}
	for _, raw := range []string{
		"https://broken.example/health?" + secret,
		"https://empty.example/health?" + secret,
	} {
		err := ValidateURL(context.Background(), raw, resolver)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), secret)
		assert.NotContains(t, err.Error(), "upstream detail")
	}
}

func TestResolutionErrorsDoNotWrapArbitraryResolverDetails(t *testing.T) {
	upstream := errors.New("resolver detail containing a secret")
	resolver := &fakeResolver{errors: map[string]error{"broken.example": upstream}}

	err := ValidateURL(context.Background(), "https://broken.example/health", resolver)

	require.Error(t, err)
	assert.False(t, errors.Is(err, upstream))
}

func TestResolverTimeoutIsCategorizedWithoutRetainingResolverDetails(t *testing.T) {
	const secret = "resolver-timeout-secret"
	upstream := &net.DNSError{Err: secret, Name: "secret-host.example", IsTimeout: true}
	resolver := &fakeResolver{errors: map[string]error{"public.example": upstream}}

	_, _, err := resolveURL(context.Background(), "https://public.example/health", resolver)

	require.Error(t, err)
	assert.Equal(t, categoryTimeout, errorCategory(err))
	assert.False(t, errors.Is(err, upstream))
	assert.NotContains(t, err.Error(), secret)
	assert.NotContains(t, err.Error(), "secret-host.example")
}

func TestResolvedAddressesAreDeduplicatedAndSortedDeterministically(t *testing.T) {
	resolver := &fakeResolver{answers: map[string][]netip.Addr{
		"public.example": {
			netip.MustParseAddr("2001:db8::2"),
			netip.MustParseAddr("203.0.113.20"),
			netip.MustParseAddr("203.0.113.10"),
			netip.MustParseAddr("203.0.113.20"),
		},
	}}

	_, addresses, err := resolveURL(context.Background(), "https://public.example/health", resolver)

	require.NoError(t, err)
	require.Len(t, addresses, 3)
	assert.Equal(t, []string{"203.0.113.10", "203.0.113.20", "2001:db8::2"}, addressStrings(addresses))
}

func TestValidateURLHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := ValidateURL(ctx, "https://public.example/health", publicResolver("public.example"))
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.Canceled))
}

func addressStrings(addresses []netip.Addr) []string {
	result := make([]string, len(addresses))
	for i, address := range addresses {
		result[i] = address.String()
	}
	return result
}

func TestValidationErrorsNeverContainEmbeddedCredentialsOrRawQuery(t *testing.T) {
	const raw = "http://very-secret-user:very-secret-pass@127.0.0.1/path?api_key=very-secret-key"
	err := ValidateURL(context.Background(), raw, &fakeResolver{})
	require.Error(t, err)
	for _, secret := range []string{"very-secret-user", "very-secret-pass", "very-secret-key", raw} {
		assert.False(t, strings.Contains(err.Error(), secret), "error leaked %q", secret)
	}
}

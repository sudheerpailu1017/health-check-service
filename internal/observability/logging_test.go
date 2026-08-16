package observability

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func newObservedZap(t *testing.T) (*zap.Logger, *observer.ObservedLogs) {
	t.Helper()
	core, entries := observer.New(zapcore.DebugLevel)
	return zap.New(core), entries
}

func TestLogEventsHaveExactTypedFieldsAndRedactSecrets(t *testing.T) {
	const secret = "sentinel-secret-must-not-appear"
	zapLogger, entries := newObservedZap(t)
	logger := NewLogger(zapLogger)
	endpointID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	scheduledFor := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	status := 204
	valid := []struct {
		message string
		keys    []string
		emit    func() bool
	}{
		{"api_request_completed", []string{"request_id", "method", "route", "status", "duration_ms"}, func() bool {
			return logger.APIRequestCompleted(APIRequestCompletedFields{RequestID: "safe-request-id", Method: "GET", Route: "/api/v1/endpoints/{id}", Status: 200, Duration: 12 * time.Millisecond})
		}},
		{"check_completed", []string{"endpoint_id", "sanitized_host", "outcome", "status_code", "latency_ms", "error_type", "scheduled_for", "worker_owner"}, func() bool {
			return logger.CheckCompleted(CheckCompletedFields{EndpointID: endpointID, URL: "https://User:" + secret + "@ORDERS.Example.COM:8443/health?q=" + secret + "#fragment", Outcome: "healthy", StatusCode: &status, Latency: 25 * time.Millisecond, ErrorType: "none", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"})
		}},
		{"claim_failed", []string{"worker_owner", "error_type", "retry_delay_ms"}, func() bool {
			return logger.ClaimFailed(ClaimFailedFields{WorkerOwner: "pod-a", ErrorType: "internal", RetryDelay: 200 * time.Millisecond})
		}},
		{"result_persistence_failed", []string{"endpoint_id", "error_type", "retry_delay_ms"}, func() bool {
			return logger.ResultPersistenceFailed(ResultPersistenceFailedFields{EndpointID: endpointID, ErrorType: "internal", RetryDelay: 400 * time.Millisecond})
		}},
		{"lease_lost", []string{"endpoint_id", "scheduled_for"}, func() bool {
			return logger.LeaseLost(LeaseLostFields{EndpointID: endpointID, ScheduledFor: scheduledFor})
		}},
		{"worker_panic", []string{"worker_id", "endpoint_id", "stack"}, func() bool {
			return logger.WorkerPanic(WorkerPanicFields{WorkerID: 3, EndpointID: endpointID, Stack: []byte("goroutine 9 [running]:\nworker.run()")})
		}},
		{"database_unavailable", []string{"operation", "error_type", "retry_delay_ms"}, func() bool {
			return logger.DatabaseUnavailable(DatabaseUnavailableFields{Operation: "claim_due", ErrorType: "internal", RetryDelay: 800 * time.Millisecond})
		}},
		{"shutdown_started", []string{"deadline_ms"}, func() bool {
			return logger.ShutdownStarted(ShutdownStartedFields{Deadline: 10 * time.Second})
		}},
		{"shutdown_complete", []string{"deadline_ms", "timed_out"}, func() bool {
			return logger.ShutdownComplete(ShutdownCompleteFields{Deadline: 10 * time.Second, TimedOut: false})
		}},
	}
	for _, event := range valid {
		if !event.emit() {
			t.Fatalf("valid %s event was rejected", event.message)
		}
	}
	all := entries.AllUntimed()
	if len(all) != len(valid) {
		t.Fatalf("log entries = %d, want %d", len(all), len(valid))
	}
	for i, entry := range all {
		if entry.Message != valid[i].message {
			t.Fatalf("entry %d message = %q, want %q", i, entry.Message, valid[i].message)
		}
		fields := entry.ContextMap()
		if len(fields) != len(valid[i].keys) {
			t.Fatalf("%s fields = %#v, want exactly %v", entry.Message, fields, valid[i].keys)
		}
		for _, key := range valid[i].keys {
			if _, ok := fields[key]; !ok {
				t.Fatalf("%s missing field %q: %#v", entry.Message, key, fields)
			}
		}
	}
	checkFields := all[1].ContextMap()
	if checkFields["sanitized_host"] != "orders.example.com" {
		t.Fatalf("sanitized_host = %#v", checkFields["sanitized_host"])
	}
	loggedTime, ok := checkFields["scheduled_for"].(time.Time)
	if !ok || !loggedTime.Equal(scheduledFor) || loggedTime.Location() != time.UTC {
		t.Fatalf("scheduled_for = %#v, want exact UTC time", checkFields["scheduled_for"])
	}
	encoded, err := json.Marshal(all)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{secret, "https://", "User:", ":8443", "/health", "?q=", "#fragment", "Bearer ", "postgres://"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("logs leaked %q: %s", forbidden, encoded)
		}
	}
}

func TestLogCheckCompletedNullableStatusAndValidationFailClosed(t *testing.T) {
	zapLogger, entries := newObservedZap(t)
	logger := NewLogger(zapLogger)
	endpointID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	scheduledFor := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	if !logger.CheckCompleted(CheckCompletedFields{EndpointID: endpointID, URL: "https://safe.example.test/path", Outcome: "error", StatusCode: nil, Latency: 3 * time.Millisecond, ErrorType: "timeout", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"}) {
		t.Fatal("valid transport failure rejected")
	}
	fields := entries.AllUntimed()[0].ContextMap()
	if value, exists := fields["status_code"]; !exists || value != nil {
		t.Fatalf("nullable status_code = %#v, exists=%v", value, exists)
	}
	badStatus := 99
	invalid := []CheckCompletedFields{
		{},
		{EndpointID: endpointID, URL: "https://safe.example", Outcome: "healthy", StatusCode: nil, ErrorType: "none", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"},
		{EndpointID: endpointID, URL: "https://safe.example", Outcome: "error", StatusCode: &badStatus, ErrorType: "timeout", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"},
		{EndpointID: endpointID, URL: "https://safe.example", Outcome: "error", ErrorType: "postgres://secret", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"},
		{EndpointID: endpointID, URL: "https://safe.example", Outcome: "error", ErrorType: "timeout", Latency: -time.Millisecond, ScheduledFor: scheduledFor, WorkerOwner: "pod-a"},
		{EndpointID: endpointID, URL: "https://safe.example", Outcome: "error", ErrorType: "timeout", ScheduledFor: scheduledFor.In(time.FixedZone("secret-zone", 3600)), WorkerOwner: "pod-a"},
		{EndpointID: endpointID, URL: "not a URL with secret", Outcome: "error", ErrorType: "timeout", ScheduledFor: scheduledFor, WorkerOwner: "pod-a"},
	}
	for i, fields := range invalid {
		if logger.CheckCompleted(fields) {
			t.Fatalf("invalid check event %d accepted", i)
		}
	}
	if len(entries.All()) != 1 {
		t.Fatalf("invalid events emitted logs: %#v", entries.AllUntimed())
	}
}

func TestLogWorkerPanicDropsDiagnosticStacksContainingSecrets(t *testing.T) {
	zapLogger, entries := newObservedZap(t)
	logger := NewLogger(zapLogger)
	endpointID := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	for _, stack := range [][]byte{
		[]byte("https://endpoint.example/private"),
		[]byte("Bearer sentinel-token"),
		[]byte("postgres://user:password@database/db"),
	} {
		if logger.WorkerPanic(WorkerPanicFields{WorkerID: 1, EndpointID: endpointID, Stack: stack}) {
			t.Fatalf("secret-bearing stack accepted: %q", stack)
		}
	}
	if entries.Len() != 0 {
		t.Fatalf("secret-bearing stacks emitted logs: %#v", entries.AllUntimed())
	}
}

func TestLogBoundedIdentifiersRejectSecretLikeArbitraryText(t *testing.T) {
	zapLogger, entries := newObservedZap(t)
	logger := NewLogger(zapLogger)
	if logger.ClaimFailed(ClaimFailedFields{WorkerOwner: "postgres://user:password@db", ErrorType: "internal", RetryDelay: time.Second}) {
		t.Fatal("secret-like worker owner accepted")
	}
	if logger.DatabaseUnavailable(DatabaseUnavailableFields{Operation: "postgres://secret/database", ErrorType: "internal", RetryDelay: time.Second}) {
		t.Fatal("secret-like database operation accepted")
	}
	if entries.Len() != 0 {
		t.Fatalf("secret-like identifiers emitted logs: %#v", entries.AllUntimed())
	}
}

func TestProductionLoggerConstructorUsesJSONProductionCore(t *testing.T) {
	logger, err := NewProductionLogger()
	if err != nil || logger == nil {
		t.Fatalf("NewProductionLogger() = (%v, %v)", logger, err)
	}
}

type syncTestCore struct {
	err    error
	panics bool
}

func (*syncTestCore) Enabled(zapcore.Level) bool                                       { return false }
func (c *syncTestCore) With([]zapcore.Field) zapcore.Core                              { return c }
func (*syncTestCore) Check(zapcore.Entry, *zapcore.CheckedEntry) *zapcore.CheckedEntry { return nil }
func (*syncTestCore) Write(zapcore.Entry, []zapcore.Field) error                       { return nil }
func (c *syncTestCore) Sync() error {
	if c.panics {
		panic("sentinel sync panic")
	}
	return c.err
}

func TestLoggerSyncContainsSuccessErrorAndPanic(t *testing.T) {
	if err := NewLogger(zap.NewNop()).Sync(); err != nil {
		t.Fatalf("nop Sync() error = %v", err)
	}
	sentinel := errors.New("sentinel sync error")
	if err := NewLogger(zap.New(&syncTestCore{err: sentinel})).Sync(); !errors.Is(err, sentinel) {
		t.Fatalf("Sync() error = %v, want sentinel", err)
	}
	if err := NewLogger(zap.New(&syncTestCore{panics: true})).Sync(); err == nil {
		t.Fatal("panicking Sync() returned nil error")
	}
	var nilLogger *Logger
	if err := nilLogger.Sync(); err != nil {
		t.Fatalf("nil Logger Sync() = %v, want nil", err)
	}
}

func TestLogAPIRequestAcceptsBoundedRFCMethodsAndRejectsUnsafeText(t *testing.T) {
	zapLogger, entries := newObservedZap(t)
	logger := NewLogger(zapLogger)
	for _, method := range []string{"TRACE", "CONNECT", "CUSTOM-METHOD"} {
		if !logger.APIRequestCompleted(APIRequestCompletedFields{RequestID: "request-1", Method: method, Route: "/healthz", Status: 405, Duration: time.Millisecond}) {
			t.Fatalf("bounded RFC method %q rejected", method)
		}
	}
	for _, method := range []string{"", "contains space", "GET?secret", "method\nsecret", strings.Repeat("A", 33)} {
		if logger.APIRequestCompleted(APIRequestCompletedFields{RequestID: "request-1", Method: method, Route: "/healthz", Status: 405, Duration: time.Millisecond}) {
			t.Fatalf("unsafe method %q accepted", method)
		}
	}
	if entries.Len() != 3 {
		t.Fatalf("API request logs = %d, want 3", entries.Len())
	}
}

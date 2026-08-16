package observability

import (
	"errors"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Logger struct{ logger *zap.Logger }

func NewLogger(logger *zap.Logger) *Logger {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &Logger{logger: logger}
}

func NewProductionLogger() (*Logger, error) {
	logger, err := zap.NewProduction()
	if err != nil {
		return nil, err
	}
	return NewLogger(logger), nil
}

// Sync flushes buffered log entries without allowing a sink panic to escape.
func (l *Logger) Sync() (err error) {
	if l == nil || l.logger == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			err = errors.New("sync logger panic")
		}
	}()
	return l.logger.Sync()
}

type APIRequestCompletedFields struct {
	RequestID, Method, Route string
	Status                   int
	Duration                 time.Duration
}
type CheckCompletedFields struct {
	EndpointID   uuid.UUID
	URL, Outcome string
	StatusCode   *int
	Latency      time.Duration
	ErrorType    string
	ScheduledFor time.Time
	WorkerOwner  string
}
type ClaimFailedFields struct {
	WorkerOwner, ErrorType string
	RetryDelay             time.Duration
}
type ResultPersistenceFailedFields struct {
	EndpointID uuid.UUID
	ErrorType  string
	RetryDelay time.Duration
}
type LeaseLostFields struct {
	EndpointID   uuid.UUID
	ScheduledFor time.Time
}
type WorkerPanicFields struct {
	WorkerID   int
	EndpointID uuid.UUID
	Stack      []byte
}
type DatabaseUnavailableFields struct {
	Operation, ErrorType string
	RetryDelay           time.Duration
}
type ShutdownStartedFields struct{ Deadline time.Duration }
type ShutdownCompleteFields struct {
	Deadline time.Duration
	TimedOut bool
}

func (l *Logger) safe(level string, message string, fields ...zap.Field) (ok bool) {
	if l == nil || l.logger == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	if level == "error" {
		l.logger.Error(message, fields...)
	} else {
		l.logger.Info(message, fields...)
	}
	return true
}

func (l *Logger) APIRequestCompleted(f APIRequestCompletedFields) bool {
	if !safeToken(f.RequestID, 128) || !validMethod(f.Method) || !validRoute(f.Route) || f.Status < 100 || f.Status > 599 || f.Duration < 0 {
		return false
	}
	return l.safe("info", "api_request_completed", zap.String("request_id", f.RequestID), zap.String("method", f.Method), zap.String("route", f.Route), zap.Int("status", f.Status), zap.Int64("duration_ms", f.Duration.Milliseconds()))
}

func (l *Logger) CheckCompleted(f CheckCompletedFields) bool {
	host, ok := sanitizedHostname(f.URL)
	if !ok || f.EndpointID == uuid.Nil || !validCheckLabels(f.Outcome, f.ErrorType) || f.Latency < 0 || !validUTC(f.ScheduledFor) || !safeIdentifier(f.WorkerOwner, 128) {
		return false
	}
	if f.Outcome == "error" {
		if f.StatusCode != nil {
			return false
		}
	} else if f.StatusCode == nil || *f.StatusCode < 100 || *f.StatusCode > 599 {
		return false
	}
	var statusField zap.Field
	if f.StatusCode == nil {
		statusField = zap.Reflect("status_code", nil)
	} else {
		statusField = zap.Int("status_code", *f.StatusCode)
	}
	return l.safe("info", "check_completed", zap.String("endpoint_id", f.EndpointID.String()), zap.String("sanitized_host", host), zap.String("outcome", f.Outcome), statusField, zap.Int64("latency_ms", f.Latency.Milliseconds()), zap.String("error_type", f.ErrorType), zap.Time("scheduled_for", f.ScheduledFor), zap.String("worker_owner", f.WorkerOwner))
}

func (l *Logger) ClaimFailed(f ClaimFailedFields) bool {
	if !safeIdentifier(f.WorkerOwner, 128) || !validErrorType(f.ErrorType) || f.RetryDelay < 0 {
		return false
	}
	return l.safe("error", "claim_failed", zap.String("worker_owner", f.WorkerOwner), zap.String("error_type", f.ErrorType), zap.Int64("retry_delay_ms", f.RetryDelay.Milliseconds()))
}
func (l *Logger) ResultPersistenceFailed(f ResultPersistenceFailedFields) bool {
	if f.EndpointID == uuid.Nil || !validErrorType(f.ErrorType) || f.RetryDelay < 0 {
		return false
	}
	return l.safe("error", "result_persistence_failed", zap.String("endpoint_id", f.EndpointID.String()), zap.String("error_type", f.ErrorType), zap.Int64("retry_delay_ms", f.RetryDelay.Milliseconds()))
}
func (l *Logger) LeaseLost(f LeaseLostFields) bool {
	if f.EndpointID == uuid.Nil || !validUTC(f.ScheduledFor) {
		return false
	}
	return l.safe("error", "lease_lost", zap.String("endpoint_id", f.EndpointID.String()), zap.Time("scheduled_for", f.ScheduledFor))
}
func (l *Logger) WorkerPanic(f WorkerPanicFields) bool {
	if f.WorkerID < 0 || f.EndpointID == uuid.Nil || len(f.Stack) == 0 || len(f.Stack) > 64*1024 || containsSecretMarker(f.Stack) {
		return false
	}
	return l.safe("error", "worker_panic", zap.Int("worker_id", f.WorkerID), zap.String("endpoint_id", f.EndpointID.String()), zap.ByteString("stack", f.Stack))
}
func (l *Logger) DatabaseUnavailable(f DatabaseUnavailableFields) bool {
	if !safeIdentifier(f.Operation, 64) || !validErrorType(f.ErrorType) || f.RetryDelay < 0 {
		return false
	}
	return l.safe("error", "database_unavailable", zap.String("operation", f.Operation), zap.String("error_type", f.ErrorType), zap.Int64("retry_delay_ms", f.RetryDelay.Milliseconds()))
}
func (l *Logger) ShutdownStarted(f ShutdownStartedFields) bool {
	if f.Deadline < 0 {
		return false
	}
	return l.safe("info", "shutdown_started", zap.Int64("deadline_ms", f.Deadline.Milliseconds()))
}
func (l *Logger) ShutdownComplete(f ShutdownCompleteFields) bool {
	if f.Deadline < 0 {
		return false
	}
	return l.safe("info", "shutdown_complete", zap.Int64("deadline_ms", f.Deadline.Milliseconds()), zap.Bool("timed_out", f.TimedOut))
}

func validErrorType(value string) bool {
	switch value {
	case "timeout", "dns", "connection", "tls", "internal":
		return true
	}
	return false
}
func validUTC(value time.Time) bool { return !value.IsZero() && value.Location() == time.UTC }
func validMethod(value string) bool {
	if value == "" || len(value) > 32 {
		return false
	}
	for i := range len(value) {
		character := value[i]
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(character)) {
			continue
		}
		return false
	}
	return true
}
func safeToken(value string, maximum int) bool {
	if value == "" || len(value) > maximum || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("-_.:/", r) {
			continue
		}
		return false
	}
	return true
}
func safeIdentifier(value string, maximum int) bool {
	if value == "" || len(value) > maximum || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}
func validRoute(value string) bool {
	if len(value) == 0 || len(value) > 160 || value[0] != '/' || strings.ContainsAny(value, "?# \\") {
		return value == "unmatched"
	}
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune("/_{}*-.", r) {
			continue
		}
		return false
	}
	return true
}
func sanitizedHostname(raw string) (string, bool) {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return "", false
	}
	host := strings.ToLower(parsed.Hostname())
	if !safeToken(host, 253) {
		return "", false
	}
	return host, true
}
func containsSecretMarker(stack []byte) bool {
	lower := strings.ToLower(string(stack))
	for _, marker := range []string{"http://", "https://", "postgres://", "bearer ", "database_url", "lease_token"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

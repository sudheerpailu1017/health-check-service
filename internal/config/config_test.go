package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost:5432/healthcheck?sslmode=disable")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Checker.WorkerCount != 20 {
		t.Errorf("WorkerCount = %d, want 20", cfg.Checker.WorkerCount)
	}
	if cfg.Checker.MaxClaimBatchSize != 20 {
		t.Errorf("MaxClaimBatchSize = %d, want 20", cfg.Checker.MaxClaimBatchSize)
	}
	if cfg.Checker.RequestTimeout != 5*time.Second {
		t.Errorf("RequestTimeout = %v, want 5s", cfg.Checker.RequestTimeout)
	}
	if cfg.Checker.LeaseDuration != 15*time.Second {
		t.Errorf("LeaseDuration = %v, want 15s", cfg.Checker.LeaseDuration)
	}
	if cfg.Database.MaxOpenConnections != 25 {
		t.Errorf("MaxOpenConnections = %d, want 25", cfg.Database.MaxOpenConnections)
	}
	if cfg.Shutdown.Timeout != 10*time.Second {
		t.Errorf("Shutdown.Timeout = %v, want 10s", cfg.Shutdown.Timeout)
	}
}

func TestLoadRejectsTimeoutNotBelowLease(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("REQUEST_TIMEOUT", "15s")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "request timeout must be shorter than lease duration") {
		t.Fatalf("Load() error = %v, want request timeout validation error", err)
	}
}

// The worker pool reserves the request timeout from every job lease before
// acquiring an outbound token, so a non-positive value must never reach it.
func TestLoadRejectsNonPositiveRequestTimeout(t *testing.T) {
	for _, value := range []string{"0s", "-1s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
			t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
			t.Setenv("REQUEST_TIMEOUT", value)

			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), "request timeout must be positive") {
				t.Fatalf("Load() error = %v, want request timeout positivity error", err)
			}
		})
	}
}

func TestLoadRejectsNonPositiveShutdownTimeout(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("SHUTDOWN_TIMEOUT", "0s")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "shutdown timeout must be positive") {
		t.Fatalf("Load() error = %v, want shutdown timeout validation error", err)
	}
}

func TestLoadRejectsBearerTokenWithFewerThan32UnicodeCharacters(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
	t.Setenv("API_BEARER_TOKEN", strings.Repeat("😀", 9))

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "API bearer token must be at least 32 characters") {
		t.Fatalf("Load() error = %v, want bearer token character-count validation error", err)
	}
}

func TestLoadAcceptsSchedulerTimingBoundaries(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("POLL_INTERVAL", "1s")
	t.Setenv("POLL_JITTER", "0s")
	t.Setenv("EMPTY_POLL_MAX_BACKOFF", "2s")
	t.Setenv("DB_RETRY_INITIAL", "200ms")
	t.Setenv("DB_RETRY_MAX", "2s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Checker.PollInterval != time.Second || cfg.Checker.PollJitter != 0 || cfg.Checker.EmptyPollMaxBackoff != 2*time.Second || cfg.Checker.DBRetryInitial != 200*time.Millisecond || cfg.Checker.DBRetryMax != 2*time.Second {
		t.Fatalf("scheduler timing = %+v, want configured boundary values", cfg.Checker)
	}
}

func TestLoadRejectsSchedulerTimingOutsideContract(t *testing.T) {
	tests := []struct {
		name     string
		variable string
		value    string
		want     string
	}{
		{name: "poll interval", variable: "POLL_INTERVAL", value: "500ms", want: "poll interval must be 1s"},
		{name: "jitter", variable: "POLL_JITTER", value: "201ms", want: "poll jitter must be between 0s and 200ms"},
		{name: "empty poll backoff below minimum", variable: "EMPTY_POLL_MAX_BACKOFF", value: "999ms", want: "empty poll maximum backoff must be between 1s and 2s"},
		{name: "empty poll backoff above maximum", variable: "EMPTY_POLL_MAX_BACKOFF", value: "2001ms", want: "empty poll maximum backoff must be between 1s and 2s"},
		{name: "database retry initial", variable: "DB_RETRY_INITIAL", value: "199ms", want: "database retry durations must be between 200ms and 2s and ordered"},
		{name: "database retry maximum", variable: "DB_RETRY_MAX", value: "2001ms", want: "database retry durations must be between 200ms and 2s and ordered"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://app:secret@localhost/db")
			t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
			t.Setenv(test.variable, test.value)

			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Load() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestLoadOutboundRPSDefaultsToZero(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost:5432/healthcheck?sslmode=disable")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Checker.OutboundRPS != 0 {
		t.Fatalf("OutboundRPS = %d, want 0", cfg.Checker.OutboundRPS)
	}
}

func TestLoadOutboundRPSAcceptsPositive(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost:5432/healthcheck?sslmode=disable")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("OUTBOUND_RPS", "10")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Checker.OutboundRPS != 10 {
		t.Fatalf("OutboundRPS = %d, want 10", cfg.Checker.OutboundRPS)
	}
}

func TestLoadOutboundRPSRejectsNegative(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://app:secret@localhost:5432/healthcheck?sslmode=disable")
	t.Setenv("API_BEARER_TOKEN", "0123456789abcdef0123456789abcdef")
	t.Setenv("OUTBOUND_RPS", "-1")

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want rejection of negative OUTBOUND_RPS")
	}
}
